"""Offline checks for the release publisher and workload supervisor."""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from ci import launch, releases


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for mock in [patch.object(releases, "ROOT", self.root),
                     patch.object(releases.gate, "approved",
                                  lambda item, target, old: item["id"] > old),
                     patch.object(releases.gate, "download",
                                  lambda url: self.files[url.split("/" + "a"*40 + "/")[1]].encode())]:
            mock.start()
            self.addCleanup(mock.stop)

    def publish(self, target, number, checksum=None):
        return releases.publish(target, dict(id=number, sha="a"*40, payload={
            "sha256": checksum or releases.digest(self.files)}))

    def test_complete_files_and_independent_roles(self):
        for target, roles in releases.FILES.items():
            self.files = {name: Path(name).read_text() for name in releases.paths(target)}
            self.assertTrue(self.publish(target, 12))
            self.assertFalse(self.publish(target, 11))
            for role, paths in roles.items():
                deployment, _, sources = launch.read(role)
                self.assertEqual(deployment, 12)
                self.assertEqual(set(sources), {Path(p).name for p in paths})
            with self.assertRaises(ValueError):
                self.publish(target, 13, "f"*64)
            self.assertEqual(launch.read(role)[0], 12)
            cache = self.root / (target + ".json")
            bad = json.loads(cache.read_text())
            bad["files"]["unexpected.py"] = "print(1)"
            cache.write_text(json.dumps(bad))
            with self.assertRaises(ValueError):
                launch.read(role)

    def test_invalid_source(self):
        for files in [{"bad.py": "def broken("}, {"bad.py": ""}, {"bad.geojson": '{"features": []}'}]:
            with self.assertRaises((SyntaxError, ValueError)):
                releases.digest(files)

    def test_only_changed_code_restarts(self):
        marker = self.root / "state"
        seen = []
        class FakeChild:
            pid = 4567
            def __init__(self, args, **kwargs):
                seen.append(Path(args[1]).read_text())
            def wait(self, timeout):
                if len(seen) == 2:
                    return 0
                raise subprocess.TimeoutExpired("test", timeout)
        versions = [(1, "a", {"app.py": "one"}), (2, "b", {"app.py": "one"}),
                    (3, "c", {"app.py": "two"})]
        with patch.object(launch, "read", side_effect=versions), patch.object(launch, "shutdown"), \
             patch("signal.signal"), patch("subprocess.Popen", FakeChild), \
             patch("os.replace", side_effect=lambda src, dest: Path(src).rename(marker)):
            self.assertEqual(launch.run("etl", ["python", "/app/app.py"]), 0)
        self.assertEqual(seen, ["one", "two"])
        self.assertEqual(json.loads(marker.read_text())["id"], 3)
