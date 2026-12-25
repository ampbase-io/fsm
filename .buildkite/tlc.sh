#!/usr/bin/env bash
# Runs one configuration of docs/spec/check.sh, as root on a Debian machine with 16 cores and 32 GB. TLC's states go
# under TMPDIR.
set -euo pipefail

if ! command -v java >/dev/null; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -q
  apt-get install -yq --no-install-recommends openjdk-17-jre-headless
fi
java -version

# Half of the memory that TLC gets is for the fingerprints, outside the heap.
export JAVA_TOOL_OPTIONS="-Xmx14g -XX:MaxDirectMemorySize=14g \
  -Dtlc2.tool.fp.FPSet.impl=tlc2.tool.fp.OffHeapDiskFPSet"
# The states that wait take most of the disk, and -gzip makes them several times smaller. Checkpoints keep a second
# copy of the fingerprints, and nothing would use them: a job that is run again starts over.
export TLC_FLAGS="-gzip -checkpoint 0"
exec docs/spec/check.sh "$1"
