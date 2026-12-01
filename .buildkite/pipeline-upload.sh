#!/usr/bin/env bash
#
# This script is used to upload the full buildkite pipeline. The steps defined
# in the buildkite UI should simply be:
#
#   steps:
#    - command: ".buildkite/pipeline-upload.sh"
#

set -e
cd "$(dirname "$0")"/..
source ci/_

# rebase-bot approve pushes a channel branch or tag only at a commit whose CI
# already passed on a ci/claude/* branch (unless someone approved past a
# failure). Running it again only repeats that CI, so pass at once and point
# to the earlier run. ci/claude/* builds are that CI, so they always run, and
# a failed lookup builds as usual.
if [[ $BUILDKITE_BRANCH != ci/claude/* ]]; then
  commit=$(git rev-parse HEAD)
  ci_branch=$(git ls-remote origin 'refs/heads/ci/claude/*' 2>/dev/null |
    awk -v c="$commit" '$1 == c { sub("^refs/heads/", "", $2); print $2; exit }') ||
    true
  if [[ -n $ci_branch ]]; then
    url="https://buildkite.com/$BUILDKITE_ORGANIZATION_SLUG"
    url+="/$BUILDKITE_PIPELINE_SLUG/builds?branch=${ci_branch//\//%2F}"
    msg="$commit already passed CI on $ci_branch, so this build reuses"
    msg+=" that result: $url"
    echo "$msg"
    buildkite-agent annotate --style info --context reused-ci "$msg" || true
    exit 0
  fi
fi

_ cargo xtask generate-pipeline
echo +++ pipeline
cat pipeline.yml

_ buildkite-agent pipeline upload pipeline.yml
