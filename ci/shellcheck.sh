#!/usr/bin/env bash
#
# Reference: https://github.com/koalaman/shellcheck/wiki/Directive
set -e

cd "$(dirname "$0")/.."
(
  set -x
  git ls-files -- '.buildkite/hooks' '*.sh' ':(exclude)ci/semver_bash' ':(exclude)ci/codecov-env.sh' \
    | xargs ci/docker-run.sh koalaman/shellcheck:v0.8.0@sha256:4c4427336d2b4bdb054a1e97396fa2e9ca0c329a1f43f831b99bcaae4ac24fcd --color=always --external-sources --shell=bash
)
echo --- ok
