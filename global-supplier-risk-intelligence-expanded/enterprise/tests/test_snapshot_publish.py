import importlib.util
import pathlib
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from generate_sources import generate
spec = importlib.util.spec_from_file_location("snapshot_notebook", ROOT / "notebooks" / "00_generate_enterprise_sources.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

class PublishTests(unittest.TestCase):
    def test_publish_and_reject_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            manifest = generate(root / "local", 100, 10)
            target = root / "target"
            module.publish_snapshot(root / "local", target, manifest)
            self.assertTrue((target / "manifest.json").is_file())
            for entry in manifest["files"]:
                self.assertEqual(module.sha256_file(target / entry["path"]), entry["sha256"])
            with self.assertRaises(FileExistsError):
                module.publish_snapshot(root / "local", target, manifest)

    def test_corrupt_source_never_publishes_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            manifest = generate(root / "local", 100, 10)
            (root / "local" / manifest["files"][0]["path"]).write_text("corrupt")
            with self.assertRaises(ValueError):
                module.publish_snapshot(root / "local", root / "target", manifest)
            self.assertFalse((root / "target" / "manifest.json").exists())

if __name__ == "__main__":
    unittest.main()
