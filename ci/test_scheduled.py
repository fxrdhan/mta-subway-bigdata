"""Check isolated target packages, their relative imports and immutable job snapshots."""
import ast
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from ci import releases, stage


class ScheduledTests(unittest.TestCase):
    def test_staged_dependencies_and_isolation(self):
        for role, entry in stage.JOBS.items():
            with self.subTest(role=role), tempfile.TemporaryDirectory() as tmp, \
                    patch.object(releases, "ROOT", Path(tmp)):
                files = {p: Path(p).read_text() for p in releases.paths(role)}
                record = dict(target=role, sha="d"*40, id=42, files=files, digest=releases.digest(files))
                cache = Path(tmp) / (role + ".json")
                cache.write_text(json.dumps(record))
                package = Path(tmp) / "mta_pipeline"
                package.mkdir()
                stage.stage(role, package)
                self.assertFalse((package / ("train.py" if role == "batch" else "__main__.py")).exists())
                for path in package.glob("*.py"):
                    for node in ast.walk(ast.parse(path.read_text())):
                        if isinstance(node, ast.ImportFrom) and node.level == 1:
                            modules = [node.module] if node.module else [n.name for n in node.names]
                            for module in modules:
                                self.assertTrue((package / (module + ".py")).exists(), module)
                source = (package / entry).read_text()
                record["files"]["pipeline/src/mta_pipeline/" + entry] += "\n# corrupted download"
                cache.write_text(json.dumps(record))
                with self.assertRaises(ValueError):
                    stage.stage(role, package)
                self.assertEqual((package / entry).read_text(), source)
                cache.unlink()
                with self.assertRaises(FileNotFoundError):
                    stage.stage(role, package)
