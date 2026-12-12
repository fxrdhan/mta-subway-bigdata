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
    jq -ce '.data | select(length == 5)')
echo "Superset configuration SHA-256 $config_hash"
if [[ $mode == plan ]]; then
    echo 'Configuration rendered. No connection to Kubernetes.'
    exit 0
fi

if [[ -n ${CI_PIPELINE_EVENT:-} ]]; then
    [[ $CI_PIPELINE_EVENT == deployment && $CI_COMMIT_BRANCH == main &&
       $CI_PIPELINE_DEPLOY_TARGET == superset-production && $CI_PIPELINE_DEPLOY_TASK == deploy ]] ||
        { echo 'Unexpected deployment event.' >&2; exit 1; }
    [[ $CI_COMMIT_SHA =~ ^[0-9a-f]{40}$ && $CI_REPO =~ ^[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+$ ]]
    [[ $(git rev-parse HEAD) == "$CI_COMMIT_SHA" &&
       $(git ls-remote "https://github.com/$CI_REPO.git" refs/heads/main | cut -f1) == "$CI_COMMIT_SHA" ]] ||
        { echo 'Deployment superseded. Run the workflow on the current main commit.' >&2; exit 1; }
    : "${MTA_KUBECONFIG:?Configure the deployment-only Woodpecker secret mta_kubeconfig}"
    # Only kubectl needs this value. Do not export it to other programs.
    export -n MTA_KUBECONFIG
fi

kube() {
    if [[ -n ${CI_PIPELINE_EVENT:-} ]]; then
        # Use a separate descriptor so that stdin can carry a JSON patch.
        if ! kubectl --kubeconfig=/dev/fd/3 -n "$ns" --request-timeout=25s "$@" \
            3<<<"$MTA_KUBECONFIG" 2>/dev/null; then
            echo "Kubernetes $1 $2 $3 failed. Check cluster access and release permissions." >&2
            return 1
        fi
    else
        kubectl -n "$ns" --request-timeout=25s "$@"
    fi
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
