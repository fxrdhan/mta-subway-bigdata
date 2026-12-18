"""Exercise both CronJob packages in a disposable pod without production credentials."""
import argparse
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
TARGETS = {"batch": "mta-batch-elt", "training": "mta-train"}


def field(target, key, local):
    source = (["create", "--dry-run=client", "-f", str(ROOT / "pipeline/k8s" /
               (TARGETS[target].removeprefix("mta-") + ".yaml"))] if local else
              ["get", "cronjob", TARGETS[target]])
    return subprocess.check_output(["kubectl", "-n", "mta-pipeline", *source, "-o",
        "jsonpath={.spec.jobTemplate.spec.template.spec." + key + "}"], text=True)


def mount(name, path, readonly=False):
    return {"name": name, "mountPath": path, "readOnly": readonly}


def build(local=False):
    volumes = [{"name": n, "emptyDir": {}} for n in ("scratch", "socket", *TARGETS)]
    volumes += [v for v in json.loads(field("batch", "volumes", local))
                if v["name"] in ("mta-releases", "mta-tools")]
    test = (ROOT / "ci/test-jobs.py").read_text()
    init, runners = [], []
    for role in TARGETS:
        stage, = json.loads(field(role, "initContainers", local))
        if stage["command"][-1] != role or stage["name"] != "stage-release":
            raise ValueError(f"Unexpected staging command for {role}")
        # Reuse the actual image and command but give each release a separate package.
        init.append({"name": f"stage-{role}", "image": stage["image"], "command": stage["command"],
                     "securityContext": stage["securityContext"], "resources": stage["resources"],
                     "volumeMounts": [mount(role, "/package"), mount("mta-tools", "/opt/mta", True),
                                      mount("mta-releases", "/releases", True)]})
        install, entry = field(role, "containers[0].args[0]", local).split("&& exec ")
        expected = (
            {"python -m mta_pipeline.train --days 365", "python -m mta_pipeline.train --days 730"}
            if role == "training" else {"python -m mta_pipeline"}
        )
        if not install.startswith("pip install ") or entry.strip() not in expected:
            raise ValueError(f"Unexpected command for {role}")
        # Explicit allowlist. Do not copy the CronJob database, S3 environment or secret references.
        env = dict(PGHOST="/socket", PGUSER="postgres", PGDATABASE="mta_ci_check",
                   PYTHONPATH="/app", LAKE="/scratch/lake", DUCKDB_TEMP="/scratch/tmp",
                   DOWNLOAD_WORKERS="2", DUCKDB_THREADS="2", OMP_NUM_THREADS="1",
                   OPENBLAS_NUM_THREADS="1", PYTHONDONTWRITEBYTECODE="1")
        runners.append({"name": role, "image": field(role, "containers[0].image", local),
                        "command": ["sh", "-ec", install + '&& exec python -c "$1" ' + role,
                                    "test", test],
                        "env": [{"name": key, "value": value} for key, value in env.items()],
                        "volumeMounts": [mount("socket", "/socket"), mount("scratch", "/scratch"),
                                         mount(role, "/app/mta_pipeline", True)],
                        "resources": {"requests": {"cpu": "100m", "memory": "256Mi"},
                                      "limits": {"cpu": "1", "memory": "1Gi"}}})
    # Native Kubernetes sidecar. PostgreSQL accepts only connections over this pod's socket.
    init.append({"name": "postgres", "image": "postgres:16.14", "restartPolicy": "Always",
                 "args": ["postgres", "-c", "listen_addresses="],
                 "env": [{"name": "POSTGRES_DB", "value": "mta_ci_check"},
                         {"name": "POSTGRES_HOST_AUTH_METHOD", "value": "trust"}],
                 "startupProbe": {"exec": {"command": ["pg_isready", "-h", "/var/run/postgresql", "-U", "postgres",
                                                        "-d", "mta_ci_check"]},
                                  "periodSeconds": 3, "failureThreshold": 60},
                 "resources": {"requests": {"cpu": "20m", "memory": "48Mi"},
                               "limits": {"cpu": "500m", "memory": "256Mi"}},
                 "volumeMounts": [mount("socket", "/var/run/postgresql")]})
    template = {"restartPolicy": "Never", "automountServiceAccountToken": False,
                "initContainers": init + [runners[0]], "containers": [runners[1]], "volumes": volumes}
    # Use the same scheduling rules as both jobs, without inheriting their credentials.
    for key in ("nodeSelector", "tolerations"):
        batch, training = (json.loads(field(role, key, local) or "null") for role in TARGETS)
        if batch != training:
            raise ValueError(f"CronJob placement differs for {key}")
        if batch:
            template[key] = batch
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"generateName": "mta-check-jobs-"},
            "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": 900, "activeDeadlineSeconds": 900,
                     "template": {"spec": template}}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true", help="Run a disposable test using installed CronJobs")
    args = parser.parse_args()
    flags = [] if args.run else ["--dry-run=server"]
    name = subprocess.check_output(["kubectl", "-n", "mta-pipeline", "create", "-f", "-", *flags,
                                    "-o", "name"], text=True, input=json.dumps(build(not args.run))).strip()
    print(name, flush=True)
    if args.run:
        base = ["kubectl", "-n", "mta-pipeline"]
        subprocess.run(base + ["wait", "--for=condition=complete", name, "--timeout=930s"], check=True)
        for container in ("stage-batch", "stage-training", "batch", "training"):
            logs = subprocess.check_output(base + ["logs", name, "-c", container], text=True)
            evidence = [line for line in logs.splitlines() if line.startswith(("Staged ", "PASS "))]
            if not evidence:
                raise SystemExit("Missing evidence for " + container)
            print(*evidence, sep="\n")
