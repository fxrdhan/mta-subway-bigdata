#!/usr/bin/env bash
# Only a GitHub deployment for the current main revision may release a dashboard.
set -euo pipefail
[[ $CI_PIPELINE_EVENT == deployment && $CI_COMMIT_BRANCH == main &&
   $CI_PIPELINE_DEPLOY_TARGET == superset-production && $CI_PIPELINE_DEPLOY_TASK == deploy ]] ||
    { echo 'Unexpected deployment event.' >&2; exit 1; }
[[ $CI_COMMIT_SHA =~ ^[0-9a-f]{40}$ && $CI_REPO == fxrdhan/mta-subway-bigdata ]]
[[ $(git rev-parse HEAD) == "$CI_COMMIT_SHA" &&
   $(git ls-remote "https://github.com/$CI_REPO.git" refs/heads/main | cut -f1) == "$CI_COMMIT_SHA" ]] ||
    { echo 'Deployment superseded. Run the workflow on the current main commit.' >&2; exit 1; }
source_file=tubes/superset/provision_dashboard.py
[[ -s $source_file && $(wc -c < "$source_file") -le 262144 ]]
sha256sum "$source_file"
echo "Validated dashboard for $CI_COMMIT_SHA. Superset syncs after GitHub Actions succeeds."
