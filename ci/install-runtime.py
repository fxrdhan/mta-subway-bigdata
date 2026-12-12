"""Operator bootstrap for the MTA code cache and individual existing workloads."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
APPS = {"streamlit": "mta-app", "producer": "mta-gtfs-producer",
        "etl": "mta-spark-streaming", "elt": "mta-spark-elt"}
SCHEDULED = {"batch": "batch-elt", "training": "train"}
TOOLS = ["ci/stage.py", "ci/launch.py", "ci/releases.py", "ci/release-files.json", "tubes/superset/k8s/sync_dashboard.py"]


def kube(*args, data=None):
    return subprocess.check_output(["kubectl", "-n", "mta-pipeline", *args],
                                   input=data, text=True).strip()


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def install_cache(dry):
    storage = kube("get", "pvc", "spark-checkpoint", "-o", "jsonpath={.spec.storageClassName}")
    require(re.fullmatch(r"[a-z0-9.-]+", storage), "Check shared storage class")
    config = kube("create", "configmap", "mta-release-tools",
                  *["--from-file=" + str(ROOT / path) for path in TOOLS],
                  "--dry-run=client", "-o", "json")
    version = hashlib.sha256(config.encode()).hexdigest()
    manifest = (ROOT / "ci/runtime.yaml").read_text()
    manifest = manifest.replace("STORAGE_CLASS", storage).replace("TOOLS_VERSION", version)
    for resource in (config, manifest):
        print(kube("apply", "-f", "-", *dry, "-o", "name", data=resource))


def install_job(role, dry):
    manifest = ROOT / "pipeline/k8s" / (SCHEDULED[role] + ".yaml")
    name = "mta-" + SCHEDULED[role]
    if not dry:
        kube("exec", "deployment/mta-release-sync", "--", "python", "-Bc",
             "import sys; sys.path.insert(0,'/opt/mta'); import stage; "
             f"stage.launch.read('{role}')")
        require(not kube("get", "cronjob", name, "-o", "jsonpath={.status.active[*].name}"),
                "Wait for the active job to finish")
    # Keep the live schedule, command, resource allocations, credentials and scratch space.
    selector = ".spec.jobTemplate.spec.template.spec."
    def desired(field):
        return json.loads(kube("create", "-f", str(manifest), "--dry-run=client",
                               "-o", "jsonpath={" + selector + field + "}"))
    volumes = [v for v in desired("volumes") if v["name"] in ("code", "mta-tools", "mta-releases")]
    for v in volumes:
        if v["name"] == "code":
            v["configMap"] = None
    updates = {"volumes": volumes, "initContainers": desired("initContainers"),
               "automountServiceAccountToken": False}
    patch = {"spec": {"jobTemplate": {"spec": {"template": {"spec": updates}}}}}
    print(kube("patch", "cronjob", name, "--type=strategic", "--patch-file=/dev/stdin",
               *dry, "-o", "name", data=json.dumps(patch)))


def install_worker(role, dry):
    deployment = APPS[role]
    target = "streamlit" if role == "streamlit" else "streaming"
    if not dry:
        # Never remove the old pod before a complete, verified release exists.
        kube("exec", "deployment/mta-release-sync", "--", "python", "-Bc",
             "import sys; sys.path.insert(0,'/opt/mta'); import launch; "
             f"launch.read('{role}')")
    def field(path):
        return kube("get", "deployment", deployment, "-o", "jsonpath={" + path + "}")
    version = field(".metadata.resourceVersion")
    args = field(".spec.template.spec.containers[0].args[0]")
    if "/opt/mta/launch.py" in args:
        print(deployment, "already configured")
        return
    require(args.count("&& exec ") == 1, "Unexpected startup command")
    entry = {"streamlit": "streamlit_app.py", "producer": "producer.py",
             "etl": "spark_etl.py", "elt": "spark_elt.py"}[role]
    require("/app/" + entry in args, "Unexpected application entrypoint")
    if target == "streaming" and role != "producer":
        require(field(".spec.strategy.type") == "Recreate", "Single-writer strategy required")
    updated = args.replace("&& exec ", f"&& exec python3 -Bu /opt/mta/launch.py {role} ")
    if role == "streamlit" and "--theme.base" not in args:
        theme = re.findall(r"--theme\.[^\s]+", (ROOT / "pipeline/k8s/app.yaml").read_text())
        updated += " " + " ".join(theme)
    base = "/spec/template/spec"
    container = base + "/containers/0"
    changes = [{"op": "test", "path": "/metadata/resourceVersion", "value": version},
               {"op": "replace", "path": container + "/args/0", "value": updated},
               {"op": "add", "path": base + "/automountServiceAccountToken", "value": False},
               {"op": "add", "path": base + "/terminationGracePeriodSeconds", "value": 65}]
    if role == "producer":
        changes.append({"op": "replace", "path": "/spec/strategy", "value": {"type": "Recreate"}})
    for name, mount, spec in [
        ("mta-tools", "/opt/mta", {"configMap": {"name": "mta-release-tools"}}),
        ("mta-releases", "/releases", {"persistentVolumeClaim": {"claimName": "mta-release-cache",
                                                                  "readOnly": True}}),
    ]:
        changes.extend([
            {"op": "add", "path": base + "/volumes/-", "value": {"name": name, **spec}},
            {"op": "add", "path": container + "/volumeMounts/-",
             "value": {"name": name, "mountPath": mount, "readOnly": True}},
        ])
    print(kube("patch", "deployment", deployment, "--type=json", "--patch-file=/dev/stdin",
               *dry, "-o", "name", data=json.dumps(changes)))


if __name__ == "__main__":
    require(not (os.getenv("CI_PIPELINE_EVENT") or os.getenv("GITHUB_ACTIONS")), "Operator use only")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=["cache", *APPS, *SCHEDULED])
    parser.add_argument("--apply", action="store_true", help="Apply to the active kubectl context")
    opts = parser.parse_args()
    flags = [] if opts.apply else ["--dry-run=server"]
    if opts.role == "cache":
        install_cache(flags)
    elif opts.role in SCHEDULED:
        install_job(opts.role, flags)
    else:
        install_worker(opts.role, flags)
