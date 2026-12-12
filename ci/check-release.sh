#!/usr/bin/env bash
# Only a GitHub deployment for the current main revision may release a component.
set -euo pipefail
[[ $CI_PIPELINE_EVENT == deployment && $CI_COMMIT_BRANCH == main &&
   $CI_PIPELINE_DEPLOY_TARGET =~ ^(superset|streaming|streamlit|batch|training)-production$ && $CI_PIPELINE_DEPLOY_TASK == deploy ]] ||
    { echo 'Unexpected deployment event.' >&2; exit 1; }
[[ $CI_COMMIT_SHA =~ ^[0-9a-f]{40}$ && $CI_REPO == fxrdhan/mta-subway-bigdata ]]
[[ $(git rev-parse HEAD) == "$CI_COMMIT_SHA" &&
   $(git ls-remote "https://github.com/$CI_REPO.git" refs/heads/main | cut -f1) == "$CI_COMMIT_SHA" ]] ||
    { echo 'Deployment superseded. Run the workflow on the current main commit.' >&2; exit 1; }
component=${CI_PIPELINE_DEPLOY_TARGET%-production}
if [[ $component == superset ]]; then
    files=tubes/superset/provision_dashboard.py
else
    files=$(jq -er --arg component "$component" '.[$component] | add[]' ci/release-files.json | LC_ALL=C sort)
fi
while IFS= read -r file; do
    [[ -s $file && $(wc -c < "$file") -le 262144 ]] || exit 1
    sha256sum "$file"
done <<<"$files"
echo "Validated $component for $CI_COMMIT_SHA. The server syncs after GitHub Actions succeeds."
