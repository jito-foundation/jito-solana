Docker image containing rust, rust nightly and some preinstalled packages used in CI

Jito CI builds this image on each machine and never pulls it from a registry.
The image name in `ci/docker/env.sh` hashes the Dockerfile and its build
arguments, so a change to either names a new image, which
`ci/docker/ensure-image.sh` builds the first time a job on that machine needs
it. Other jobs on the machine wait for that build.

#### CLI

1. Edit
   1. `ci/rust-version.sh` for rust and rust nightly version
   2. `ci/docker/env.sh` for some environment variables
   3. `ci/docker/Dockerfile` for some other packages
2. Run `ci/docker/build.sh` to build the image locally, or let CI build it
