"""No network, app credentials or Kubernetes permissions required."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tubes.superset.k8s import sync_dashboard as app


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.state = Path(self.work.name) / "dashboard-release.json"
        sha = "a" * 40
        self.src = b"print('published')"
        self.item = dict(id=9, sha=sha, ref=sha, environment=app.ENV, production_environment=True,
                         task="deploy", creator={"login": "github-actions[bot]"},
                         payload=dict(run_id=57, attempt=2, sha256=hashlib.sha256(self.src).hexdigest()))
        self.run = dict(id=57, run_attempt=2, event="workflow_dispatch", conclusion="success",
                        head_branch="main", head_sha=sha, head_repository={"full_name": app.REPO},
                        path=".github/workflows/deploy.yml", display_title="Superset deploy · main")
        self.status = dict(state="success", log_url="https://ci.example.org/repos/1/pipeline/3")
        self.data = {
            f"/deployments?environment={app.ENV}&per_page=1": [self.item],
            "/actions/runs/57/attempts/2": self.run,
            "/deployments/9/statuses?per_page=1": [self.status],
            "/git/ref/heads/main": {"object": {"sha": sha}},
        }
        self.served = []
        self.responses = {
            f"https://raw.githubusercontent.com/{app.REPO}/{sha}/tubes/superset/provision_dashboard.py": self.src,
            "http://127.0.0.1:8088/health": b"OK",
        }
        stub = patch.multiple(app, STATE=self.state, github=self.data.__getitem__,
                              download=self.responses.__getitem__, publish=self.served.append)
        stub.start()
        self.addCleanup(stub.stop)

    def test_apply_once_and_restore_offline(self):
        app.sync()
        self.assertEqual(json.loads(self.state.read_text())["deployment"], 9)
        app.sync()
        self.assertEqual(self.served, [self.src])
        self.data.clear()
        app.main("restore")
        self.assertEqual(self.served, [self.src, self.src])

    def test_reject_other_requests(self):
        for obj, field, value in [
            (self.item, "environment", "superset-verify"), (self.item, "creator", {"login": "unknown"}),
            (self.run, "event", "pull_request"), (self.run, "head_branch", "other"),
            (self.run, "display_title", "Superset verify · main"), (self.run, "conclusion", None),
            (self.run, "head_repository", {"full_name": "example/fork"}),
            (self.run, "head_sha", "b"*40), (self.run, "path", "another.yml"),
            (self.status, "state", "failure"), (self.status, "log_url", "https://example.org/"),
            (self.data["/git/ref/heads/main"]["object"], "sha", "c"*40),
        ]:
            with self.subTest(field=field), patch.dict(obj, {field: value}):
                app.sync()
                self.assertFalse(self.served)
                self.assertFalse(self.state.exists())

    def test_fail_closed_and_retry(self):
        with patch.dict(self.item["payload"], {"sha256": "0" * 64}), self.assertRaises(ValueError):
            app.sync()
        self.assertFalse(self.served)
        with patch.object(app, "publish", side_effect=RuntimeError), self.assertRaises(RuntimeError):
            app.sync()
        self.assertFalse(self.state.exists())
        app.sync()
        self.assertEqual(self.served, [self.src])


if __name__ == "__main__":
    unittest.main()
