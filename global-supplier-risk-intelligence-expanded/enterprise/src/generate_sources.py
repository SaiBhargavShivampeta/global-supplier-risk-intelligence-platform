"""Deterministic multi-system source simulator with immutable arrival partitions.

No Databricks or cloud account required. Generates synthetic records only.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import shutil
import tempfile
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc
START = datetime(2024, 1, 1, tzinfo=UTC)
CUTOFF = datetime(2026, 1, 1, tzinfo=UTC)
BASE_FIELDS = ("event_id", "event_at", "arrived_at")
CONTRACTS = {
    "erp_orders": ("csv", BASE_FIELDS + ("order_line_id", "order_id", "supplier_id", "product_id", "facility_id",
                                         "quantity", "unit_price", "currency", "promised_at")),
    "supplier_cdc": ("jsonl", BASE_FIELDS + ("supplier_id", "supplier_version", "operation", "supplier_name",
                                             "country_code", "region", "category", "payment_terms_days", "exposure_index", "active")),
    "logistics_events": ("jsonl", BASE_FIELDS + ("shipment_id", "order_line_id", "carrier_id", "event_type", "quantity")),
    "quality_inspections": ("csv", BASE_FIELDS + ("inspection_id", "shipment_id", "order_line_id", "inspected_units", "defective_units")),
    "finance_events": ("jsonl", BASE_FIELDS + ("invoice_id", "shipment_id", "order_line_id", "event_type", "amount", "currency")),
    "fx_rates": ("csv", BASE_FIELDS + ("rate_date", "currency", "usd_per_unit")),
}
COUNTRIES = [
    ("US", "North America", "USD"), ("MX", "North America", "USD"),
    ("DE", "Europe", "EUR"), ("PL", "Europe", "EUR"),
    ("IN", "APAC", "INR"), ("VN", "APAC", "USD"),
    ("BR", "LATAM", "USD"), ("TR", "EMEA", "EUR"),
]
CATEGORIES = ("electronic", "metal", "packaging", "mechanical", "logistics")

def iso(value: datetime) -> str:
    return value.isoformat(timespec="seconds").replace("+00:00", "Z")

def cents(value: int) -> str:
    return f"{value // 100}.{value % 100:02d}"

def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

def event(event_id, event_at, arrived_at, **payload):
    if arrived_at < event_at:
        raise ValueError("Arrival before event time")
    return {"event_id": event_id, "event_at": iso(event_at), "arrived_at": iso(arrived_at), **payload}

class PartitionWriter:
    def __init__(self, root: Path):
        self.root = root
        self.handles = {}
        self.rows = Counter()
        self.source_counts = Counter()

    def emit(self, source, row):
        format_, fields = CONTRACTS[source]
        if set(fields) != set(row):
            raise ValueError(f"Contract mismatch: {source}")
        partition = row["arrived_at"][:7]
        path = Path(source) / f"arrival_month={partition}" / f"events.{format_}"
        if path not in self.handles:
            full = self.root / path
            full.parent.mkdir(parents=True, exist_ok=True)
            f = full.open("x", encoding="utf-8", newline="")
            writer = csv.DictWriter(f, fieldnames=fields, lineterminator="\n") if format_ == "csv" else None
            if writer is not None:
                writer.writeheader()
            self.handles[path] = (f, writer)
        f, writer = self.handles[path]
        if writer is not None:
            writer.writerow(row)
        else:
            f.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
        self.rows[path] += 1
        self.source_counts[source] += 1

    def finish(self):
        for f, _ in self.handles.values():
            f.close()
        self.handles.clear()
        files = []
        for path, count in sorted(self.rows.items()):
            digest = hashlib.sha256()
            with (self.root / path).open("rb") as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    digest.update(chunk)
            files.append({"path": path.as_posix(), "records": count, "sha256": digest.hexdigest(),
                          "bytes": (self.root / path).stat().st_size})
        return files

    def close(self):
        for f, _ in self.handles.values():
            f.close()
        self.handles.clear()

def generate(output: Path, order_lines: int = 100_000, suppliers: int = 500, seed: int = 42):
    if order_lines < suppliers or suppliers < 2:
        raise ValueError("order_lines must be >= suppliers >= 2")
    output = Path(output).resolve()
    if output.exists():
        raise FileExistsError(f"Refusing to overwrite {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{output.name}-", dir=output.parent))
    writer = PartitionWriter(staging)
    rng = random.Random(seed)
    anomalies = Counter()
    master = []
    shipment_seq = 0

    def emit(source, row, retry=False):
        writer.emit(source, row)
        if retry:
            replica = dict(row, arrived_at=iso(parse_ts(row["arrived_at"]) + timedelta(days=7)))
            writer.emit(source, replica)
            anomalies[f"{source}_duplicate_retry"] += 1

    try:
        for idx in range(1, suppliers + 1):
            sid = f"SUP{idx:06d}"
            country, region, currency = rng.choice(COUNTRIES)
            category = rng.choice(CATEGORIES)
            exposure = round(rng.uniform(.05, .95), 4)
            defect_rate = rng.uniform(.005, .16)
            late_rate = rng.uniform(.03, .42)
            terms = rng.choice([15, 30, 45, 60])
            base = dict(supplier_id=sid, supplier_name=f"Synthetic Supplier {idx:06d}",
                        country_code=country, region=region, category=category, payment_terms_days=terms,
                        exposure_index=exposure, active=True)
            emit("supplier_cdc", event(f"{sid}-V1", START, START, supplier_version=1, operation="I", **base))
            if idx % 5 == 0:
                effective = START + timedelta(days=365 + idx % 30)
                after = dict(base, payment_terms_days=terms + 15,
                             exposure_index=round(min(1, exposure + .08), 4))
                emit("supplier_cdc", event(f"{sid}-V2", effective, effective + timedelta(days=idx % 12),
                                          supplier_version=2, operation="U", **after))
            master.append((sid, currency, defect_rate, late_rate, terms))

        for day in range((CUTOFF - START).days):
            ts = START + timedelta(days=day)
            for currency, base_rate, spread in (("USD", 1, 0), ("EUR", 1.08, .07), ("INR", .012, .0008)):
                rate = base_rate + spread * rng.uniform(-1, 1)
                emit("fx_rates", event(f"FX-{ts:%Y%m%d}-{currency}", ts, ts,
                    rate_date=ts.date().isoformat(), currency=currency, usd_per_unit=f"{rate:.6f}"))

        # Each PO has two lines (last PO may have one), with shared header attributes.
        for i in range(1, order_lines + 1):
            if i % 2 == 1:
                po = f"PO{(i + 1)//2:09d}"
                sid, currency, defect_prob, late_prob, terms = rng.choice(master)
                order_ts = START + timedelta(days=rng.randrange((CUTOFF-START).days), hours=rng.randrange(24))
                promised = order_ts + timedelta(days=rng.randint(5, 24))
                facility = f"FAC{rng.randint(1, 12):03d}"
            line_id = f"POL{i:010d}"
            qty = rng.randint(20, 1500)
            price = rng.randint(400, 12000)
            arrived = order_ts + timedelta(hours=rng.randrange(1, 24))
            if i % 20 == 0:
                arrived += timedelta(days=12)
                anomalies["erp_orders_late_arrival"] += 1
            order = event(f"ERP-{line_id}", order_ts, arrived, order_line_id=line_id, order_id=po,
                          supplier_id=sid, product_id=f"SKU{rng.randint(1, 400):05d}", facility_id=facility,
                          quantity=qty, unit_price=cents(price), currency=currency, promised_at=iso(promised))
            emit("erp_orders", order, retry=i % 200 == 0)
            if i % 500 == 0:
                invalid = dict(order, event_id=f"ERP-BAD-{i}", order_line_id=f"BAD-{i}", order_id=f"BADPO-{i}", quantity=-1)
                emit("erp_orders", invalid)
                anomalies["erp_orders_negative_quantity"] += 1
            if i % 700 == 0:
                invalid = dict(order, event_id=f"ERP-UNKNOWN-{i}", order_line_id=f"UNKNOWN-{i}", order_id=f"UNKNOWNPO-{i}",
                               supplier_id="UNKNOWN")
                emit("erp_orders", invalid)
                anomalies["erp_orders_unknown_supplier"] += 1

            parts = [qty // 2, qty - qty // 2] if i % 10 == 0 else [qty]
            for part in parts:
                shipment_seq += 1
                ship_id = f"SHP{shipment_seq:010d}"
                carrier = f"CAR{rng.randint(1, 30):03d}"
                dispatch = order_ts + timedelta(days=rng.randint(1, 4))
                if dispatch >= CUTOFF:
                    continue
                late = rng.random() < late_prob
                delivery = max(dispatch + timedelta(days=1),
                               promised + timedelta(days=rng.randint(1, 18) if late else -rng.randint(0, 3)))
                dispatch_arrival = dispatch + timedelta(hours=rng.randint(1, 12))
                if shipment_seq % 50 == 0 and delivery < CUTOFF:
                    dispatch_arrival = delivery + timedelta(days=5)
                    anomalies["logistics_events_out_of_order_dispatch"] += 1
                common = dict(shipment_id=ship_id, order_line_id=line_id, carrier_id=carrier, quantity=part)
                emit("logistics_events", event(f"{ship_id}-D", dispatch, dispatch_arrival,
                                             event_type="DISPATCHED", **common), retry=shipment_seq % 300 == 0)
                if delivery >= CUTOFF:
                    continue
                delivered_arrival = delivery + timedelta(hours=rng.randint(1, 12))
                emit("logistics_events", event(f"{ship_id}-R", delivery, delivered_arrival, event_type="DELIVERED", **common))
                inspection_ts = delivery + timedelta(days=rng.randint(0, 3))
                if inspection_ts < CUTOFF and rng.random() < .90:
                    inspected = rng.randint(max(1, part // 2), part)
                    defects = round(rng.gauss(inspected * defect_prob, (inspected * defect_prob * (1-defect_prob)) ** .5))
                    defects = max(0, min(inspected, defects))
                    inspection_id = f"QC-{ship_id}"
                    qc = event(inspection_id, inspection_ts, inspection_ts + timedelta(hours=3),
                               inspection_id=inspection_id, shipment_id=ship_id, order_line_id=line_id,
                               inspected_units=inspected, defective_units=defects)
                    emit("quality_inspections", qc)
                    if shipment_seq % 400 == 0:
                        bad = dict(qc, event_id=f"BAD-{inspection_id}", inspection_id=f"BAD-{inspection_id}",
                                   defective_units=inspected + 1)
                        emit("quality_inspections", bad)
                        anomalies["quality_inspections_defects_exceed_units"] += 1
                issued = delivery + timedelta(days=rng.randint(0, 5))
                if issued >= CUTOFF:
                    continue
                invoice_id = f"INV-{ship_id}"
                finance = dict(invoice_id=invoice_id, shipment_id=ship_id, order_line_id=line_id,
                               amount=cents(part * price), currency=currency)
                emit("finance_events", event(f"{invoice_id}-I", issued, issued + timedelta(hours=1), event_type="ISSUED", **finance))
                pay_ts = issued + timedelta(days=max(1, terms + rng.randint(-5, 25)))
                if pay_ts < CUTOFF and rng.random() < .95:
                    emit("finance_events", event(f"{invoice_id}-P", pay_ts, pay_ts + timedelta(hours=2),
                                                 event_type="PAID", **finance))

        files = writer.finish()
        manifest = {"schema_version": "1.0", "synthetic": True, "seed": seed, "business_cutoff_exclusive": iso(CUTOFF),
                    "requested_order_lines": order_lines, "suppliers": suppliers,
                    "source_counts": dict(sorted(writer.source_counts.items())),
                    "expected_anomalies": dict(sorted(anomalies.items())), "files": files}
        (staging / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if output.exists():
            raise FileExistsError(f"Refusing to overwrite {output}")
        staging.rename(output)
        return manifest
    except BaseException:
        writer.close()
        shutil.rmtree(staging, ignore_errors=True)
        raise

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--order-lines", type=int, default=100_000)
    p.add_argument("--suppliers", type=int, default=500)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    m = generate(a.output, a.order_lines, a.suppliers, a.seed)
    print(json.dumps({k: v for k, v in m.items() if k != "files"}, indent=2))
    print(f"Manifest: {a.output / 'manifest.json'} ({len(m['files'])} files)")

if __name__ == "__main__":
    main()
