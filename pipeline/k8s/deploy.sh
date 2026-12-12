#!/bin/sh
# Operator bootstrap after installing the release cache and publishing Batch and Training.
# The app needs the Secret mta-app-db (read-only PostgreSQL account) to exist first.
set -eu
cd "$(dirname "$0")/.."
kubectl -n mta-pipeline exec deployment/mta-release-sync -- python -Bc \
  'import sys; sys.path.insert(0, "/opt/mta"); import stage; stage.launch.read("batch"); stage.launch.read("training")'
kubectl apply -f k8s/batch-elt.yaml -f k8s/train.yaml
# A live release-managed Streamlit installation keeps its own launcher and mounts.
volumes=$(kubectl -n mta-pipeline get deployment mta-app --ignore-not-found -o jsonpath='{.spec.template.spec.volumes[*].name}')
case " $volumes " in *" mta-releases "*) exit 0 ;; esac
kubectl -n mta-pipeline create configmap mta-app-code \
  --from-file=app/ --dry-run=client -o yaml | kubectl apply -f -
if kubectl -n mta-pipeline get secret mta-app-db >/dev/null 2>&1; then
  kubectl apply -f k8s/app.yaml
  kubectl -n mta-pipeline rollout restart deployment/mta-app  # pick up a changed ConfigMap
else
  echo "Secret mta-app-db not found; skipping the app" >&2
fi
