#!/usr/bin/env bash
# Checks the spec with TLC. README.md says what each name covers.
#
#   check.sh              what a pull request runs: both small configurations, and every broken rule
#   check.sh ownership    one configuration
#   check.sh second-claim one broken rule, with the steps that show it
#
# TLA2TOOLS names a tla2tools.jar to use in place of downloading one. Its checksum is checked either way.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
release=v1.7.4
sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88

# name        nodes versions epochs leases unanswered
holds='
ownership     2     1        2      3      2
resource      2     2        1      2      1
wide          2     2        2      3      1
'
pull_request='ownership resource'

# rule                 nodes versions epochs leases unanswered  the property that has to fail
broken='
unconditional-delete   1     2        1      1      0           LiveRunHoldsLock
reap-without-abort     1     2        1      1      0           LiveRunHoldsLock
blind-abort            1     1        1      1      0           VersionsAreFinal
start-owner            2     1        1      2      1           StartToldTheTruth
second-claim           1     1        1      3      2           NoLateWrite
second-claim           1     1        1      3      2           OwnerHoldsItsRun
unguarded-claim        1     1        1      3      1           OwnerHoldsItsRun
epoch-not-raised       2     1        1      3      1           NoLateWrite
claim-without-death    2     1        1      2      0           OneLiveHolder
no-fence-check         2     1        1      2      0           FinishedByItsOwner
blind-renewal          1     1        1      1      0           EpochsAreFinal
reused-epoch           1     1        2      1      0           EpochsAreFinal
flip-before-entry      1     1        1      1      0           FinishedRunHasEntry
drop-live-marker       1     1        1      1      0           FinishedRunHasMarker
events-before-history  1     1        1      1      0           OutcomeIsKept
'

invariants='TypeOK LiveRunHoldsLock FinishedRunHasEntry FinishedRunHasMarker OutcomeIsKept
  StartToldTheTruth FinishedByItsOwner OwnerHoldsItsRun OneLiveHolder NoLateWrite'
properties='VersionsAreFinal EpochsAreFinal'

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

jar=${TLA2TOOLS:-$work/tla2tools.jar}
[[ -n ${TLA2TOOLS:-} ]] || curl -fsSL --retry 3 -o "$jar" \
  "https://github.com/tlaplus/tlaplus/releases/download/$release/tla2tools.jar"
sha256sum --check --quiet <<<"$sha256  $jar"

# config rule nodes versions epochs leases unanswered invariants properties
config() {
  echo "SPECIFICATION Spec"
  echo "CONSTANTS"
  echo "  Nodes = {$(seq -s, -f 'n%g' "$2")}"
  echo "  Versions = {$(seq -s, -f 'v%g' "$3")}"
  echo "  NoNode = NoNode"
  echo "  NoVersion = NoVersion"
  echo "  MaxEpoch = $4"
  echo "  MaxLease = $5"
  echo "  MaxUnanswered = $6"
  echo "  Broken = {${1:+\"$1\"}}"
  echo "SYMMETRY Symmetry"
  echo "CHECK_DEADLOCK FALSE"
  [[ -z $7 ]] || echo "INVARIANTS $7"
  [[ -z $8 ]] || echo "PROPERTIES $8"
}

# tlc runs what $work/fsm.cfg says, and leaves TLC's own words in $work/out.
tlc() {
  (cd "$here" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto -metadir "$work/states" \
    -config "$work/fsm.cfg" fsm.tla) >"$work/out" 2>&1 || true
}

figures() { grep -E 'distinct states found, 0 states left|^The depth|^Finished in' "$work/out" | sed 's/^/    /' || true; }

check_holds() {
  config "" "$2" "$3" "$4" "$5" "$6" "$invariants" "$properties" >"$work/fsm.cfg"
  tlc
  if ! grep -q '^Model checking completed. No error has been found.' "$work/out"; then
    cat "$work/out"
    echo "FAIL $1"
    return 1
  fi
  echo "ok   $1"
  figures
}

# A broken rule passes when TLC reports the one property it is meant to break, and nothing else will do.
check_broken() {
  local invariant="" property=""
  if [[ " $properties " == *" $7 "* ]]; then property=$7; else invariant=$7; fi
  config "$1" "$2" "$3" "$4" "$5" "$6" "$invariant" "$property" >"$work/fsm.cfg"
  tlc
  if ! grep -qE "^Error: (Invariant|Action property) $7 is violated" "$work/out"; then
    cat "$work/out"
    echo "FAIL $1: $7 was not found broken"
    return 1
  fi
  echo "ok   $1 breaks $7, in $(grep -c '^State [0-9]' "$work/out") states"
  [[ -z ${steps:-} ]] || sed -n '/^Error: The behavior/,/^[0-9]* states generated/p' "$work/out"
}

status=0
found=
while read -r name bounds; do
  [[ -n $name ]] || continue
  [[ ${1:-} == "$name" || ( -z ${1:-} && " $pull_request " == *" $name "* ) ]] || continue
  found=yes
  # shellcheck disable=SC2086
  check_holds "$name" $bounds || status=1
done <<<"$holds"

steps=${1:-}
while read -r rule bounds; do
  [[ -n $rule ]] || continue
  [[ -z ${1:-} || $1 == "$rule" ]] || continue
  found=yes
  # shellcheck disable=SC2086
  check_broken "$rule" $bounds || status=1
done <<<"$broken"

[[ -n $found ]] || { echo "check.sh: there is no $1" >&2; exit 2; }
exit "$status"
