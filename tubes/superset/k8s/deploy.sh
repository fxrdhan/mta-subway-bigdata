#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
: "${STORAGE_CLASS:?Set STORAGE_CLASS to the cluster persistent storage class}"
: "${TUNNEL_NAMESPACE:?Set TUNNEL_NAMESPACE to the namespace of cloudflared}"
for name in "$STORAGE_CLASS" "$TUNNEL_NAMESPACE"; do
    [[ "$name" =~ ^[a-z0-9][a-z0-9.-]*$ ]] || exit 1
done

code=(postgres.sh pg_hba.conf serve.sh superset_config.py ../provision_dashboard.py)
config_hash=$(shasum -a 256 "${code[@]}" | shasum -a 256 | cut -d' ' -f1)
cluster=(kubectl -n mta-pipeline)
files=()
for file in "${code[@]}"; do
    files+=("--from-file=$file")
done
"${cluster[@]}" create configmap mta-superset-code "${files[@]}" --dry-run=client -o yaml |
    "${cluster[@]}" apply -f -
sed -e "s/STORAGE_CLASS/$STORAGE_CLASS/" -e "s/TUNNEL_NAMESPACE/$TUNNEL_NAMESPACE/" \
    -e "s/CONFIG_HASH/$config_hash/" server.yaml | "${cluster[@]}" apply -f -
