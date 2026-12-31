import json
import re
import unittest
from collections import Counter
from zipfile import ZipFile
import prepare as p

D = p.HERE / "Tower.Report/definition"
T = p.HERE / "Tower.SemanticModel/definition"


def read(path):
    return json.loads(path.read_bytes())


class ProjectTests(unittest.TestCase):
    def test_project_references(self):
        link = read(p.HERE / "Tower.pbip")["artifacts"][0]["report"]["path"]
        report = p.HERE / link
        target = read(report / "definition.pbir")["datasetReference"]["byPath"]["path"]
        self.assertTrue((report / target / "definition.pbism").exists())
        self.assertIn("GOLD_FILE", (T / "expressions.tmdl").read_text())

    def test_grain(self):
        rel = (T / "relationships.tmdl").read_text()
        self.assertEqual(rel.count("relationship "), 1)
        self.assertIn("fromColumn: Overdue.SupplierKey", rel)
        self.assertIn("toColumn: Supplier.Supplier", rel)
        self.assertNotIn("bothDirections", rel)
        for table in (T / "tables").glob("*.tmdl"):
            body = table.read_text(encoding="utf8")
            self.assertIn("mode: import", body)
            key = re.search(r"Table.FromRecords\(Gold\[(\w+)\]", body)[1]
            self.assertLessEqual(set(re.findall(r"sourceColumn: (\w+)", body)),
                                 set(p.FIELDS[key].split()))

    def test_pages_and_layout(self):
        pages = read(D / "pages/pages.json")
        self.assertEqual(len(set(pages["pageOrder"])), 6)
        self.assertEqual(pages["pageOrder"][0], pages["activePageName"])
        for index, page in enumerate(pages["pageOrder"]):
            folder = D / "pages" / page
            meta = read(folder / "page.json")
            self.assertEqual(meta["name"], page)
            kinds = Counter()
            for path in (folder / "visuals").glob("*/visual.json"):
                item = read(path)
                kinds[item["visual"]["visualType"]] += 1
                pos = item["position"]
                for coord, size in [("x", "width"), ("y", "height")]:
                    self.assertGreaterEqual(pos[coord], 0)
                    self.assertLessEqual(pos[coord] + pos[size], meta[size])
            self.assertEqual(kinds["pageNavigator"], 1)
            self.assertEqual(kinds["card"], 4)
            self.assertEqual(kinds["tableEx"], 1)
            if index == 1:
                self.assertEqual(kinds["actionButton"], 1)
                binding = meta["pageBinding"]
                self.assertEqual(binding["type"], "Drillthrough")
                self.assertEqual(binding["parameters"][0]["boundFilter"],
                                 meta["filterConfig"]["filters"][0]["name"])

    def test_measures_and_projections(self):
        tables = {f.stem: f.read_text(encoding="utf8") for f in (T / "tables").glob("*.tmdl")}
        for path in (D / "pages").glob("*/visuals/*/visual.json"):
            visual = read(path)["visual"]
            for role in visual.get("query", {}).get("queryState", {}).values():
                for item in role["projections"]:
                    kind, ref = next(iter(item["field"].items()))
                    table = ref["Expression"]["SourceRef"]["Entity"]
                    self.assertIn(f"{kind.lower()} '{ref['Property']}'", tables[table])
        for body in tables.values():
            self.assertNotIn("DirectQuery", body)
            for measure in re.findall(r"measure '([^']+)'", body):
                self.assertIn("[" + measure + "]", (p.HERE / "MEASURES.md").read_text(encoding="utf8"))

    def test_release_data_if_available(self):
        if not (p.LOCAL / "gold.json").is_file():
            self.skipTest("Run prepare.py first")
        data = p.reconcile(read(p.LOCAL / "gold.json"))
        self.assertEqual(sum(int(x["remaining_units"]) for x in data["overdue"]), 15147)
        self.assertEqual(len({x["supplier_id"] for x in data["overdue"]}), 23)
        self.assertEqual(sum(int(x["overdue_open_lines"]) for x in data["suppliers"]
                             if x["risk_probability"] is None), 26)
        self.assertEqual(sum(x["region"] == "Europe" for x in data["suppliers"]), 35)
        self.assertFalse(any("mlflow_run_id" in x for x in data["suppliers"]))
        data["overdue"][0]["supplier_id"] = "orphan"
        with self.assertRaisesRegex(ValueError, "Orphan"):
            p.reconcile(data)

    def test_local_desktop_save_if_available(self):
        path = p.LOCAL / "ControlTower.pbix"
        if not path.exists():
            self.skipTest("Desktop save is local only")
        with ZipFile(path) as z:
            self.assertIsNone(z.testzip())
            self.assertGreater(z.getinfo("DataModel").file_size, 0)
            pages = json.loads(z.read("Report/definition/pages/pages.json"))
            self.assertEqual(pages["pageOrder"], read(D / "pages/pages.json")["pageOrder"])
            self.assertEqual(pages["activePageName"], pages["pageOrder"][0])
            for name in pages["pageOrder"]:
                pg = json.loads(z.read(f"Report/definition/pages/{name}/page.json"))
                self.assertNotIn("SUP000047", str(pg))
                self.assertEqual(pg["displayName"], read(D / "pages" / name / "page.json")["displayName"])
            self.assertEqual(sum(n.endswith("/visual.json") for n in z.namelist()),
                             len(list(D.glob("pages/*/visuals/*/visual.json"))))


if __name__ == "__main__":
    unittest.main()
