#!/usr/bin/env bash
#
# Makes sure this machine has the CI image named in ci/docker/env.sh, building
# it from ci/docker/Dockerfile when it is missing. Nothing is pulled.
#
# In Buildkite one detached build per image runs under a lock, and every job
# on the machine that needs the image waits for it. Detached, the build
# outlives the job that started it, so a job timeout or cancel does not throw
# it away, and post-checkout's cleanup, which matches BUILDKITE_AGENT_NAME,
# leaves it alone.

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# shellcheck disable=SC1091
source "$here/env.sh"

have_image() {
  docker image inspect "$CI_DOCKER_IMAGE" >/dev/null 2>&1
}

if have_image; then
  exit 0
fi

if [[ -z ${BUILDKITE:-} ]]; then
  exec "$here/build.sh"
fi

state="${XDG_CACHE_HOME:-$HOME/.cache}/jito-ci-image"
mkdir -p "$state"
tag="${CI_DOCKER_IMAGE##*:}"
lock="$state/$tag.lock"
log="$state/$tag.log"

# Start the build unless another job on this machine already has. The build
# inherits fd 9, and with it the lock, which it holds until it exits.
exec 9>>"$lock"
if flock -n 9 && ! have_image; then
  echo "$(date -u +%FT%TZ) job ${BUILDKITE_JOB_ID:-} starts the build" >>"$log"
  setsid env -u BUILDKITE_AGENT_NAME "$here/build.sh" >>"$log" 2>&1 </dev/null &
fi
exec 9>&-

echo "--- Waiting for $CI_DOCKER_IMAGE to build on $(hostname) (log: $log)"
SECONDS=0
polls=0
until have_image; do
  # No build holds the lock and there is still no image: the build failed.
  # The next job that needs the image starts another.
  if flock -n "$lock" true && ! have_image; then
    echo "+++ Building $CI_DOCKER_IMAGE failed. End of $log:"
    tail -n 50 "$log"
    exit 1
  fi
  sleep 15
  if (( ++polls % 20 == 0 )); then
    echo "still building after $((SECONDS / 60)) min: $(tail -n 1 "$log")"
  fi
done
echo "$CI_DOCKER_IMAGE is ready after $((SECONDS / 60)) min"
