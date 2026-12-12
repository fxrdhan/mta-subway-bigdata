#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
: "${STORAGE_CLASS:?Set STORAGE_CLASS to the cluster persistent storage class}"
: "${TUNNEL_NAMESPACE:?Set TUNNEL_NAMESPACE to the namespace of cloudflared}"
for name in "$STORAGE_CLASS" "$TUNNEL_NAMESPACE"; do
    [[ "$name" =~ ^[a-z0-9][a-z0-9.-]*$ ]] || exit 1
done

. ./code.sh
cluster=(kubectl -n mta-pipeline)
"${cluster[@]}" create configmap mta-superset-code "${files[@]}" --dry-run=client -o yaml |
    "${cluster[@]}" apply -f -
sed -e "s/STORAGE_CLASS/$STORAGE_CLASS/" -e "s/TUNNEL_NAMESPACE/$TUNNEL_NAMESPACE/" \
    -e "s/CONFIG_HASH/$config_hash/" server.yaml | "${cluster[@]}" apply -f -
