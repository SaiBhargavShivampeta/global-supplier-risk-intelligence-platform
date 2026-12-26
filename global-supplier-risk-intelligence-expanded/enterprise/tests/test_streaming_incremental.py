"""SQLite reference for the incremental MERGE source queries, not a Spark runtime test."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from generate_sources import generate
spec=importlib.util.spec_from_file_location("streaming",ROOT/"notebooks"/"09_incremental_streaming_logistics.py")
streaming=importlib.util.module_from_spec(spec); spec.loader.exec_module(streaming)

def merge_source(sql):
    return sql.split("USING (",1)[1].rsplit(") s ON",1)[0].replace("demo.","")

class StreamingTests(unittest.TestCase):
    def test_incremental_cohorts_and_replay(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"source"
            m=generate(root,10000,125,42)
            db=sqlite3.connect(":memory:")
            db.execute("CREATE TABLE stream_ledger(row_id TEXT PRIMARY KEY,event_id TEXT,shipment_id TEXT,order_line_id TEXT,carrier_id TEXT,event_type TEXT,quantity INT,event_at TEXT,arrived_at TEXT,business_hash TEXT,validation_status TEXT)")
            db.execute("CREATE INDEX ledger_event ON stream_ledger(event_id)")
            db.execute("CREATE TABLE changed_events(event_id TEXT,row_id TEXT)")
            db.execute("CREATE TABLE silver_logistics(event_id TEXT PRIMARY KEY,shipment_id TEXT,order_line_id TEXT,carrier_id TEXT,event_type TEXT,quantity INT,event_at TEXT,arrived_at TEXT,canonical_row_id TEXT,business_hash TEXT,event_status TEXT)")
            db.execute("CREATE INDEX silver_shipment ON silver_logistics(shipment_id)")
            db.execute("CREATE TABLE gold_shipments(shipment_id TEXT PRIMARY KEY,dispatch_events INT,delivery_events INT,dispatched_units INT,delivered_units INT,dispatch_received_at TEXT,delivery_received_at TEXT,shipment_status TEXT,out_of_order_receipt BOOLEAN)")
            cohorts=[[],[]]; reference={}
            for entry in m["files"]:
                if not entry["path"].startswith("logistics_events/"):continue
                for n,line in enumerate((root/entry["path"]).read_text().splitlines()):
                    e=json.loads(line)
                    rowid=hashlib.sha256(f"{entry['path']}:{n}".encode()).hexdigest()
                    h=hashlib.sha256(json.dumps({k:v for k,v in e.items() if k!="arrived_at"},sort_keys=True).encode()).hexdigest()
                    data=(rowid,e["event_id"],e["shipment_id"],e["order_line_id"],e["carrier_id"],e["event_type"],e["quantity"],e["event_at"],e["arrived_at"],h,"VALID")
                    cohorts[e["arrived_at"]>="2025-01"].append(data)
                    reference.setdefault(e["event_id"],[]).append(e)
            source1=merge_source(streaming.event_merge_sql("demo"))
            source2=merge_source(streaming.shipment_merge_sql("demo"))
            for cohort in [*cohorts,cohorts[1]]:
                db.execute("DELETE FROM changed_events")
                new=0
                for row in cohort:
                    if db.execute("INSERT OR IGNORE INTO stream_ledger VALUES (?,?,?,?,?,?,?,?,?,?,?)",row).rowcount:
                        db.execute("INSERT INTO changed_events VALUES (?,?)",(row[1],row[0]))
                        new+=1
                db.execute("INSERT OR REPLACE INTO silver_logistics "+source1)
                db.execute("INSERT OR REPLACE INTO gold_shipments "+source2)
            self.assertEqual(new,0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM stream_ledger").fetchone()[0],21792)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM silver_logistics WHERE event_status='ACCEPTED'").fetchone()[0],21756)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM silver_logistics WHERE event_status='CONFLICT'").fetchone()[0],0)
            for event_id,arrived in db.execute("SELECT event_id,arrived_at FROM silver_logistics"):
                self.assertEqual(arrived,min(e["arrived_at"] for e in reference[event_id]))
            self.assertEqual(db.execute("SELECT SUM(delivered_units) FROM gold_shipments").fetchone()[0],
                             sum(events[0]["quantity"] for events in reference.values() if events[0]["event_type"]=="DELIVERED"))

            # Late dispatch, interrupted cursor advance and conflicting correction.
            def receive(row,event,kind,arrival,digest,expected):
                db.execute("DELETE FROM changed_events")
                db.execute("INSERT OR IGNORE INTO stream_ledger VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                           (row,event,"late","line","carrier",kind,4,"2025-01-01",arrival,digest,"VALID"))
                db.execute("INSERT INTO changed_events VALUES (?,?)",(event,row))
                for _ in range(2):  # same CDF window processed twice
                    db.execute("INSERT OR REPLACE INTO silver_logistics "+source1)
                    db.execute("INSERT OR REPLACE INTO gold_shipments "+source2)
                    result=db.execute("""SELECT shipment_status,delivered_units,out_of_order_receipt
                                         FROM gold_shipments WHERE shipment_id='late'""").fetchone()
                    self.assertEqual(result,expected)

            receive("a","received","DELIVERED","2025-01-02","v1",("DELIVERY_BEFORE_DISPATCH",4,0))
            receive("b","sent","DISPATCHED","2025-02-01","v2",("DELIVERED",4,1))
            receive("c","received","DELIVERED","2025-03-01","conflict",("IN_TRANSIT",0,0))
            db.close()

if __name__=="__main__":
    unittest.main()
