#!/usr/bin/env bash
# Updates an existing installation only. Never restore the mart or apply cluster resources.
set -euo pipefail
cd "$(dirname "$0")/../tubes/superset/k8s"
. ./code.sh
mode=${1:-plan}
case "$mode" in
    plan|dry-run|deploy) ;;
    *) echo 'Expected plan, dry-run or deploy' >&2; exit 2 ;;
esac

ns=mta-pipeline
app=mta-superset
# Rendering is local and does not need credentials.
desired=$(kubectl -n "$ns" create configmap "$app-code" "${files[@]}" --dry-run=client -o json |
    jq -ce '.data | select(length == 6)')
echo "Superset configuration SHA-256 $config_hash"
if [[ $mode == plan ]]; then
    echo 'Configuration rendered. No connection to Kubernetes.'
    exit 0
fi

# Only an operator bootstrapping the server needs a local Kubernetes context.
if [[ -n ${CI_PIPELINE_EVENT:-} || -n ${GITHUB_ACTIONS:-} ]]; then
    echo 'Only plan is available in CI.' >&2
    exit 1
fi

kube() {
    kubectl -n "$ns" --request-timeout=25s "$@"
}

# Compare live values as well as the template hash. Reject concurrent modifications.
current=$(kube get configmap "$app-code" -o json)
workload=$(kube get deployment "$app" -o json)
live_hash=$(jq -r '.spec.template.metadata.annotations["tubes/config-sha256"]' <<<"$workload")
if ! jq --argjson desired "$desired" -e '.data == $desired' <<<"$current" >/dev/null; then
    map_patch=$(jq -c --argjson desired "$desired" '[
        {op:"test",path:"/metadata/resourceVersion",value:.metadata.resourceVersion},
        {op:"replace",path:"/data",value:$desired}
    ]' <<<"$current")
    printf '%s' "$map_patch" | kube patch configmap "$app-code" --type=json --patch-file=/dev/stdin --dry-run=server -o name
fi
if [[ $live_hash != "$config_hash" || -n ${map_patch:-} ]]; then
    deployment_patch=$(jq -c --arg digest "$config_hash" '[
        {op:"test",path:"/metadata/resourceVersion",value:.metadata.resourceVersion},
        {op:"add",path:"/spec/template/metadata/annotations/tubes~1config-sha256",value:$digest}
    ]' <<<"$workload")
    if [[ $live_hash == "$config_hash" ]]; then
        deployment_patch=$(jq -c --arg stamp "$(date -u +%FT%TZ)" \
            '. + [{op:"add",path:"/spec/template/metadata/annotations/kubectl.kubernetes.io~1restartedAt",value:$stamp}]' <<<"$deployment_patch")
    fi
    printf '%s' "$deployment_patch" | kube patch deployment "$app" --type=json --patch-file=/dev/stdin --dry-run=server -o name
    if [[ $mode == deploy ]]; then
        if [[ -n ${map_patch:-} ]]; then
            printf '%s' "$map_patch" | kube patch configmap "$app-code" --type=json --patch-file=/dev/stdin -o name
        fi
        printf '%s' "$deployment_patch" | kube patch deployment "$app" --type=json --patch-file=/dev/stdin -o name
    fi
else
    echo 'Superset code already matches. Skipping restart.'
fi
[[ $mode == deploy ]] || exit 0
for ((try=0; try<90; try++)); do
    state=$(kube get deployment "$app" -o json)
    if jq -e --arg digest "$config_hash" '
        .spec.template.metadata.annotations["tubes/config-sha256"] == $digest and
        .status.observedGeneration == .metadata.generation and
        .spec.replicas == 1 and .status.updatedReplicas == 1 and
        .status.availableReplicas == 1 and .status.readyReplicas == 1 and .status.replicas == 1
    ' <<<"$state" >/dev/null; then
        kube get configmap "$app-code" -o json | jq -e --argjson desired "$desired" '.data == $desired' >/dev/null
        echo 'Superset ready. Deployment and code verified.'
        exit 0
    fi
    sleep 8
done
echo 'Superset did not become ready in time.' >&2
exit 1
