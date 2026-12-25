#!/usr/bin/env bash
# Checks the spec with TLC. README.md says what each name covers.
#
#   check.sh              what a pull request runs: both small configurations, and every broken rule
#   check.sh ownership    one configuration: the others are too long for a pull request
#   check.sh second-claim one broken rule, with the steps that show it
#
# What TLC said is kept in out/<name>.log, which git ignores.
#
# TLA2TOOLS names a tla2tools.jar to use in place of downloading one. Its checksum is checked either way.
# TLC_FLAGS is more options for TLC, such as "-gzip -checkpoint 0".
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
release=v1.7.4
sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88

# restarts is how many of the nodes may register a second time.
#
# name        nodes versions restarts leases unanswered
holds='
ownership     2     1        2        3      2
resource      2     2        0        2      1
two-writes    2     2        0        2      2
one-restart   2     2        1        3      1
wide          2     2        2        3      1
'
pull_request='ownership resource'

# Each has to be found by the steps that controls.md gives, and no others.
#
# rule                 nodes versions restarts leases unanswered  the property that has to fail
broken='
unconditional-delete   1     3        0        1      0           OneRunAtATime
reap-without-abort     1     2        0        1      0           OneRunAtATime
unreserved-start       1     1        0        2      1           OwnerHoldsItsRun
start-owner            2     1        0        2      1           StartToldTheTruth
second-claim           2     1        0        3      2           OwnerHoldsItsRun
earlier-epoch          2     1        0        3      2           OwnerHoldsItsRun
unguarded-claim        2     1        0        3      1           OwnerHoldsItsRun
unguarded-claim        1     1        0        2      2           OwnerHoldsAfterUnknownStart
epoch-not-raised       2     1        0        3      1           NoLateWrite
epoch-not-raised       2     1        0        3      1           NoLateWriteOnceLost
claim-without-death    2     1        0        2      0           OneLiveHolder
claim-any-status       2     1        0        1      0           VersionsAreFinal
no-fence-check         2     1        0        2      0           FinishedByItsOwner
blind-abort            1     1        0        1      0           VersionsAreFinal
blind-renewal          1     1        0        1      0           EpochsAreFinal
reused-epoch           1     1        1        1      0           EpochsAreFinal
reused-live-epoch      1     1        1        1      0           EpochsAdvance
flip-before-entry      1     1        0        1      0           FinishedRunHasEntry
drop-live-marker       1     1        0        1      0           FinishedRunHasMarker
events-before-history  1     1        0        1      0           OutcomeIsKept
'

invariants='TypeOK LiveRunHoldsLock OneRunAtATime FinishedRunHasEntry FinishedRunHasMarker OutcomeIsKept
  StartToldTheTruth FinishedByItsOwner OwnerHoldsItsRun OneLiveHolder NoLateWrite'
properties='VersionsAreFinal EpochsAreFinal EpochsAdvance'

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
logs=$here/out
mkdir -p "$logs"
log=/dev/null
trap 'echo "stopped: $(grep "^Progress" "$log" | tail -1)" >&2; exit 130' INT TERM

jar=${TLA2TOOLS:-$work/tla2tools.jar}
[[ -n ${TLA2TOOLS:-} ]] || curl -fsSL --retry 3 -o "$jar" \
  "https://github.com/tlaplus/tlaplus/releases/download/$release/tla2tools.jar"
sha256sum --check --quiet <<<"$sha256  $jar"

# config rule nodes versions restarts leases unanswered invariants properties
config() {
  echo "SPECIFICATION Spec"
  echo "CONSTANTS"
  echo "  Nodes = {$(seq -s, -f 'n%g' "$2")}"
  echo "  Versions = {$(seq -s, -f 'v%g' "$3")}"
  echo "  NoNode = NoNode"
  echo "  NoVersion = NoVersion"
  echo "  Restarting = {$(seq -s, -f 'n%g' "$4")}"
  echo "  MaxLease = $5"
  echo "  MaxUnanswered = $6"
  echo "  Broken = {${1:+\"$1\"}}"
  echo "SYMMETRY Symmetry"
  echo "VIEW State"
  echo "CHECK_DEADLOCK FALSE"
  [[ -z $7 ]] || echo "INVARIANTS $7"
  [[ -z $8 ]] || echo "PROPERTIES $8"
}

# tlc name workers runs what $work/fsm.cfg says, and leaves TLC's own words in the log of that name and its exit
# status in $ended.
tlc() {
  log=$logs/$1.log
  ended=0
  # shellcheck disable=SC2086
  (cd "$here" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC ${TLC_FLAGS:-} -workers "$2" -metadir "$work/states" \
    -config "$work/fsm.cfg" fsm.tla) >"$log" 2>&1 || ended=$?
}

# ended_with statuses... reports whether TLC came to its own end, with one of them: 0 when it found nothing, 12 for
# an invariant that is violated and 13 for an action property. One that was killed, or that ran out of memory or
# disk, may have said as much by then as one that did not.
ended_with() {
  local status
  for status in "$@"; do
    [[ $ended != "$status" ]] || { grep -q '^Finished in ' "$log" && return; }
  done
  cat "$log"
  echo "TLC ended with status $ended, want $*, and a last line that says when it finished"
  return 1
}

figures() { grep -E 'distinct states found, 0 states left|^The depth|^Finished in' "$log" | sed 's/^/    /' || true; }

check_holds() {
  config "" "$2" "$3" "$4" "$5" "$6" "$invariants" "$properties" >"$work/fsm.cfg"
  tlc "$1" auto
  ended_with 0 || { echo "FAIL $1: TLC did not come to its end without an error"; return 1; }
  if ! grep -q '^Model checking completed. No error has been found.' "$log" || ! grep -q ' 0 states left on queue\.$' "$log"; then
    cat "$log"
    echo "FAIL $1"
    return 1
  fi
  echo "ok   $1"
  figures
}

# taken prints the steps TLC took to break a property, and expected those controls.md gives for it.
taken() { sed -n 's/^\/\\ step = <<\(.*\)>>$/\1/p' "$log" | tr -d '",' | grep -vx Init || true; }

expected() {
  awk -v section="## $1: $2" '/^## / { on = $0 == section } on && /^\| `/ { split($0, cell, "`"); print cell[2] }' \
    "$here/controls.md"
}

# A broken rule passes when TLC reports the one property it is meant to break, by the steps it is meant to be
# broken by. One worker, so that TLC finds the same steps every time.
check_broken() {
  local invariant="" property=""
  if [[ " $properties " == *" $7 "* ]]; then property=$7; else invariant=$7; fi
  config "$1" "$2" "$3" "$4" "$5" "$6" "$invariant" "$property" >"$work/fsm.cfg"
  tlc "$1-$7" 1
  ended_with 12 13 || { echo "FAIL $1: TLC did not come to its end with $7 broken"; return 1; }
  if ! grep -qE "^Error: (Invariant|Action property) $7 is violated" "$log"; then
    cat "$log"
    echo "FAIL $1: $7 was not found broken"
    return 1
  fi
  if ! diff -u --label "$1: controls.md" --label "$1: TLC" <(expected "$1" "$7") <(taken); then
    echo "FAIL $1: $7 is broken by other steps than controls.md gives"
    return 1
  fi
  echo "ok   $1 breaks $7, in $(taken | wc -l) steps"
  [[ -z ${steps:-} ]] || sed -n '/^Error: The behavior/,/^[0-9]* states generated/p' "$log"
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
