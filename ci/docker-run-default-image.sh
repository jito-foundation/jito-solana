#!/usr/bin/env bash

set -e

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# shellcheck disable=SC1091
source "$here/docker/env.sh"

"$here/docker/ensure-image.sh"
exec "$here/docker-run.sh" --nopull "${CI_DOCKER_IMAGE:?}" "$@"
