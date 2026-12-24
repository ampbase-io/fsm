#!/usr/bin/env bash
# Checks the specs with TLC. README.md says what each name covers, queue.md those that begin with queue, and
# resume.md those that begin with resume, and capacity.md those that begin with capacity.
#
#   check.sh              what a pull request runs: the small configurations, and every broken rule
#   check.sh fsm          the same of one model: fsm, queue, resume or capacity
#   check.sh ownership    one configuration: the others are too long for a pull request
#   check.sh second-claim one broken rule, with the steps that show it
#
# What TLC said is kept in out/<name>.log, which git ignores.
#
# TLA2TOOLS names a tla2tools.jar to use in place of downloading one. Its checksum is checked either way.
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

# late, cancels and regenerated are the model's Late, Cancels and Regenerated. superseded and exclusive are how
# many of the nodes and versions are such.
#
# name         nodes versions restarts leases unanswered capacity late  cancels superseded regenerated exclusive
queue_holds='
queue-node      2 1 1 2 1 1 true  true  1 true  0
queue-pair      2 2 0 1 0 1 true  true  0 false 0
queue-shared    2 2 0 1 1 1 true  true  0 false 0
queue-exclusive 2 2 0 1 1 1 true  true  0 false 2
queue-takeover  2 2 0 2 0 1 true  false 0 false 0
queue-wide      2 2 1 2 1 1 true  true  0 false 0'

# The same columns. These are checked for what has to happen in the end, which takes no symmetry.
queue_live='
queue-progress-node 2 1 1 2 0 1 false false 0 false 0
queue-progress-runs 1 2 1 2 0 1 false false 0 false 0'

# repeats is the transition that is repeated, or - for none.
#
# name        transitions repeats iterations leases unanswered halts
resume_holds='
resume-run      2         2       2          3      2          true
resume-long     3         2       2          3      2          true
'

# design is the model's Design, and without the assumptions that are not made, of those in capacity_assumed. The
# queue has one place. superseded and unrunnable are how many of the nodes and versions are such, and apart is whether
# each run is one node's alone.
#
# name        design without nodes versions restarts leases unanswered superseded regenerated unrunnable apart
capacity_holds='
capacity-registration  F      loop         2 2 0 1 0 0 true  0 false
capacity-restart       F      loop         2 2 1 1 0 0 true  0 false
capacity-takeover      F      loop         2 2 0 2 0 0 true  0 false
capacity-wide          F      loop         2 2 1 1 1 0 true  0 false
capacity-margin        B      -            2 2 0 1 0 0 false 0 false
capacity-follow        D      clocks,no-pause,prompt,loop 2 2 0 2 0 0 false 0 false'
capacity_live='
capacity-progress      F      loop         2 1 0 2 0 0 true  0 false
capacity-apart         F      loop         2 2 0 1 1 0 false 0 true'
capacity_assumed='clocks no-pause prompt one-process no-edits loop'

# The same columns, and the transitions whose COMPLETE storage refuses for good. These are of the rule that nothing
# follows a transition until its end is recorded (#143), which the code compared with does not have. late is a refusal
# of a COMPLETE that is sent again.
resume_recorded='
resume-recorded 2         2       2          3      2          true  -
resume-refused  2         2       2          3      1          true  1
resume-late     2         2       2          3      2          true  late'

# The columns of resume_recorded. An operator may cancel the run, with the rules of #143, #151 and #152.
resume_cancels='
resume-cancel      2      2       2          3      2          false -
resume-cancel-late 2      2       2          3      1          false late'

pull_request='ownership resource
  queue-node queue-pair queue-exclusive queue-progress-node queue-progress-runs
  resume-run resume-long resume-recorded resume-refused resume-late
  resume-cancel resume-cancel-late
  capacity-registration capacity-restart capacity-takeover capacity-margin capacity-follow
  capacity-progress capacity-apart'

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

# rule                     the columns of queue_holds          property
queue_broken='
over-capacity            1 2 0 1 0 1 false false 0 false 0 RosterWithinLimit
second-entry             2 1 0 1 0 2 false false 0 false 0 OneEntryPerRun
unadmitted-claim         1 1 0 1 0 1 false false 0 false 0 ExecutingIsAdmitted
unadmitted-claim         1 2 0 1 0 1 false false 0 false 0 ExecutingWithinLimit
exclusive-stacks         1 2 0 1 0 1 false false 0 false 2 ExclusiveRunsAlone
claim-keeps-entry        2 1 0 1 0 1 false true  0 false 0 NoStrandedEntry
lost-lease-keeps-entry   1 1 0 1 0 1 false false 0 false 0 NoStrandedEntry
no-revision              1 1 0 1 1 1 false false 0 false 0 NoStrandedEntry
leave-writes-nothing     1 1 0 1 1 1 false false 0 false 0 NoStrandedEntry
heartbeat-writes-nothing 2 1 0 1 1 1 true  false 0 false 0 NoStrandedEntry
leave-by-run             1 1 1 2 1 1 false false 0 false 0 ExecutingIsAdmitted
own-entry-reclaimed      1 1 0 1 0 1 true  false 0 false 0 ExecutingIsAdmitted
left-while-executing     2 2 0 1 0 1 true  false 0 false 0 ExecutingWithinLimit
readmit-on-belief        2 1 0 2 0 1 true  false 0 false 0 KeptEntryIsOurs
readmit-on-belief        2 1 0 2 0 1 true  false 0 false 0 FinishedRunHasNoEntry
readmit-without-record   2 1 0 2 0 1 true  true  0 false 0 KeptEntryIsOurs
readmit-without-record   2 1 0 2 0 1 true  false 0 false 0 FinishedRunHasNoEntry
one-lease-ended          2 1 0 1 0 1 true  false 0 false 0 NothingAfterLoss
one-lease-ended          2 1 0 1 0 1 true  false 1 false 0 NothingAfterSupersession
registers-early          1 1 1 1 0 1 false false 0 false 0 RunsReturnFirst
late-news                2 1 1 1 0 1 true  false 0 false 0 SuccessorIsSpared
superseded-returns       1 1 0 1 0 1 false false 1 false 0 SupersededStaysDown
heed-is-proof            2 1 0 2 1 2 false false 0 false 0 LiveRegistrationIsKept
unfenced-dispatch        2 1 0 2 0 1 false true  0 false 0 DispatchedByItsOwner
cancel-takes-started     2 1 0 2 0 1 false true  0 false 0 StartedRunIsNotSettled
generation-ignored       1 1 0 1 0 1 false false 0 true  0 OtherGenerationIsLeft
no-reclaim               1 1 1 1 0 1 false false 0 false 0 NoneIsStarved
'

# rule                    the columns of resume_holds  property
resume_broken='
complete-without-if-match 2 - 1 2 1 false RecordOnlyGrows
unfenced-complete         1 - 1 2 0 false RecordOnlyGrows
unfenced-complete         1 - 1 2 0 false RecordedOnce
manifest-first            1 - 1 1 0 false RecordedEventExists
resume-from-earlier-read  2 - 1 2 0 false NoneRunAgain
resume-past-iterations    2 1 2 2 0 false NoneSkipped
resume-past-iterations    1 1 2 2 0 false FinishedAfterLast
append-tried-again        1 - 1 1 1 false OncePerExecution
refusal-ignored           2 - 1 2 0 false RefusalStops
outcome-ignored           2 - 1 2 0 true  HaltIsFinal
outcome-ignored           2 - 1 2 0 true  OutcomeIsTheFinishers
wins-by-status            1 - 1 2 0 false FinishedOnce
unconfirmed-is-lost       1 - 1 2 1 false WinnerIsTold
'

# The same, of the rule of #143.
resume_recorded_broken='
goes-on-unrecorded        1 - 1 1 1 false FinalizersAwaitTheRecord recorded
goes-on-unrecorded        2 - 1 2 1 false OneRunAgain recorded
records-again             1 - 1 1 1 false RecordedOnce recorded
refusal-is-final          1 - 1 1 1 false RecordedOnce late
asks-only-once            1 - 1 1 1 false RecordedOnce late
stale-dispatch            2 - 1 2 0 false NoneRunAgain 2
iterations-uncounted      2 1 2 2 0 false NoneRunAgain 2
'

# The same, of a cancel that is accepted and does not become the outcome. That is the contract.
resume_cancels_open='
cancel-unheard            1 - 1 1 0 false AcceptedIsKept
cancel-while-finishing    1 - 1 2 0 false KeptWhenOnlyFinishing
cancel-ignored            1 - 1 1 0 false HeardIsKept
'

# Rules about an accepted cancel, broken.
resume_cancels_broken='
takes-over-unasked        1 - 1 2 0 false KeptByTheNextOwner
unread-is-none            1 - 1 2 0 false KeptByTheNextOwner
cancel-after-the-end      1 - 1 1 0 false RecordDecides
'

# What the protocol does not keep, with no rule broken. The steps are held to controls.md as those above are, so
# that a change which comes to keep one of them is seen.
resume_open='
unconfirmed-complete      1 - 1 1 1 false EveryCompleteIsRecorded
orphan-event              1 - 1 2 0 false OneEventEach
loser-wins                1 - 1 1 2 false NoLoserWins
'

# rule                 the columns of capacity_holds  property
capacity_broken='
registers-past-fence   F loop 2 2 1 1 0 0 false 0 false HandlersWithinLimit
no-drain               F loop 2 2 0 1 0 0 false 0 false HandlersWithinLimit
clears-returning       F loop 1 2 0 1 0 0 true  0 false HandlersWithinLimit
by-heartbeat           F loop 2 1 0 1 0 0 false 0 false LiveEntryIsKept
keeps-orphans          F loop 1 1 0 1 1 0 false 0 false EntriesGo
clears-when-admitting  F loop 2 2 0 1 1 0 false 0 true  NoneIsStarved
drops-unbegun          D clocks,no-pause,prompt,loop 2 2 0 1 0 0 false 0 false BegunWithinLimit
gives-back-inherited   D clocks,no-pause,prompt,loop 2 2 0 2 0 0 false 0 false BegunWithinLimit
'

# What each design does not give, with no rule of it broken: without one of its assumptions, or at all.
capacity_open='
without-clocks         F loop,clocks      2 2 0 1 0 0 false 0 false HandlersWithinLimit
without-no-pause       F loop,no-pause    2 2 0 1 0 0 false 0 false HandlersWithinLimit
without-prompt         F loop,prompt      2 2 0 1 0 0 false 0 false HandlersWithinLimit
without-one-process    F loop,one-process 2 2 0 1 0 1 false 0 false HandlersWithinLimit
without-no-edits       F loop,no-edits    1 2 0 1 0 0 false 0 false HandlersWithinLimit
without-loop           B loop             2 2 0 1 0 0 false 0 false HandlersWithinLimit
interleaved            F loop             1 2 0 1 0 0 false 0 false BegunWithinLimit
same-run-twice         D loop             2 1 0 2 0 0 false 0 false HandlersWithinLimit
blocked-queue          D loop             1 2 0 2 0 0 false 1 false NoneIsStarved
'

invariants='TypeOK LiveRunHoldsLock OneRunAtATime FinishedRunHasEntry FinishedRunHasMarker OutcomeIsKept
  StartToldTheTruth FinishedByItsOwner OwnerHoldsItsRun OneLiveHolder NoLateWrite'
properties='VersionsAreFinal EpochsAreFinal EpochsAdvance'

# The last line is of fsm.tla: what its claims and registrations have to keep with the queue around them.
queue_invariants='QTypeOK RosterWithinLimit OneEntryPerRun ExecutingWithinLimit ExecutingIsAdmitted FewAreOwed
  NoStrandedEntry ExclusiveRunsAlone NothingAfterLoss SuccessorIsSpared SupersededStaysDown LiveRegistrationIsKept
  RunsReturnFirst KeptEntryIsOurs DispatchedByItsOwner StartedRunIsNotSettled OtherGenerationIsLeft
  FinishedByItsOwner OwnerHoldsItsRun OneLiveHolder NoLateWrite'
queue_properties='EpochsAreFinal EpochsAdvance'
queue_liveness='NoneIsStarved'

resume_invariants='TypeOK RecordedOnce RecordedEventExists NoneSkipped NoneRunAgain OncePerExecution RefusalStops
  HaltIsFinal FinishedOnce WinnerIsTold FinishedAfterLast OutcomeIsTheFinishers'
resume_properties='RecordOnlyGrows'
recorded_invariants='EveryCompleteIsRecorded FinalizersAwaitTheRecord OneRunAgain RecordDecides'
cancel_invariants='KeptByTheNextOwner'

# D bounds the runs that have begun, and the other two the handlers.
capacity_invariants='CTypeOK RosterWithinLimit OneEntryPerRun'
declare -A capacity_bound=([F]='HandlersWithinLimit LiveEntryIsKept' [B]=HandlersWithinLimit [D]=BegunWithinLimit)
capacity_liveness='EntriesGo NoneIsStarved'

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

names() { seq -s, -f "$1%g" "$2"; }

# constants rule nodes versions restarts leases unanswered
constants() {
  echo "CONSTANTS"
  echo "  Nodes = {$(names n "$2")}"
  echo "  Versions = {$(names v "$3")}"
  echo "  NoNode = NoNode"
  echo "  NoVersion = NoVersion"
  echo "  Restarting = {$(names n "$4")}"
  echo "  MaxLease = $5"
  echo "  MaxUnanswered = $6"
  echo "  Broken = {${1:+\"$1\"}}"
}

# queue_constants capacity late cancels superseded regenerated exclusive
queue_constants() {
  echo "  Capacity = $1"
  echo "  Late = ${2^^}"
  echo "  Cancels = ${3^^}"
  echo "  Superseded = {$(names n "$4")}"
  echo "  Regenerated = ${5^^}"
  echo "  Exclusive = {$(names v "$6")}"
}

# must invariants properties
must() {
  echo "CHECK_DEADLOCK FALSE"
  [[ -z $1 ]] || echo "INVARIANTS $1"
  [[ -z $2 ]] || echo "PROPERTIES $2"
}

# config rule <the columns of holds> invariants properties
config() {
  model=fsm
  { echo "SPECIFICATION Spec"
    constants "${@:1:6}"
    echo "SYMMETRY Symmetry"
    echo "VIEW State"
    must "$7" "$8"; } >"$work/tlc.cfg"
}

# queue_config rule <the columns of queue_holds> invariants properties
queue_config() {
  model=queue
  { echo "SPECIFICATION QSpec"
    constants "${@:1:6}"
    queue_constants "${@:7:6}"
    echo "SYMMETRY QSymmetry"
    echo "VIEW QState"
    must "${13}" "${14}"; } >"$work/tlc.cfg"
}

# live_config rule <the columns of queue_live> properties. The steps are told apart, which costs states, only for
# a broken rule, whose steps are compared.
live_config() {
  model=queue
  { echo "SPECIFICATION QFairSpec"
    constants "${@:1:6}"
    queue_constants "${@:7:6}"
    [[ -n $1 ]] || echo "  Did <- Silent"
    must "" "${13}"; } >"$work/tlc.cfg"
}

# resume_config rule <the columns of resume_holds> invariants properties [<the last column of resume_recorded>
# [cancels]], which are given for the rule of #143 alone. cancels is not empty if an operator may cancel the run.
resume_config() {
  model=resume
  { echo "SPECIFICATION Spec"
    echo "CONSTANTS"
    echo "  Transitions = $2"
    echo "  Repeats = {${3#-}}"
    echo "  Iterations = $4"
    echo "  MaxLease = $5"
    echo "  MaxUnanswered = $6"
    echo "  Halts = ${7^^}"
    [[ -n ${10:-} ]] && echo "  UntilRecorded = TRUE" || echo "  UntilRecorded = FALSE"
    local refused=${10:-}
    [[ $refused == late ]] && echo "  RetryRefused = TRUE" || echo "  RetryRefused = FALSE"
    [[ $refused != late ]] || refused=
    echo "  TooLarge = {${refused#-}}"
    [[ -n ${11:-} ]] && echo "  Cancels = TRUE" || echo "  Cancels = FALSE"
    echo "  Broken = {${1:+\"$1\"}}"
    echo "VIEW State"
    must "$8" "$9"; } >"$work/tlc.cfg"
}

# capacity_config rule <the columns of capacity_holds> invariants liveness. The steps are told apart for a broken
# rule, as in live_config.
capacity_config() {
  model=capacity
  local assumed="" a
  for a in $capacity_assumed; do
    [[ ",$3," == *",$a,"* ]] || assumed+="${assumed:+, }\"$a\""
  done
  { [[ -n ${14} ]] && echo "SPECIFICATION CFairSpec" || echo "SPECIFICATION CSpec"
    constants "$1" "${@:4:5}"
    echo "  Capacity = 1"
    echo "  Design = \"$2\""
    echo "  Assumed = {$assumed}"
    echo "  Superseded = {$(names n "$9")}"
    echo "  Regenerated = ${10^^}"
    echo "  Unrunnable = {$(names v "${11}")}"
    echo "  Apart = ${12^^}"
    if [[ -z ${14} ]]; then
      echo "SYMMETRY CSymmetry"
      echo "VIEW CState"
    elif [[ -z ${15:-} ]]; then
      echo "  Did <- Silent"
    fi
    must "${13}" "${14}"; } >"$work/tlc.cfg"
}

# tlc name workers runs what the last config said, and leaves TLC's own words in the log of that name. Which of
# several ways round a liveness property is broken goes by TLC's hash, which it picks at random. One worker is for
# the runs whose steps are compared, and gets the same one every time.
tlc() {
  local hash=()
  [[ $2 != 1 ]] || hash=(-fp 0)
  log=$logs/$1.log
  (cd "$here" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC "${hash[@]}" -workers "$2" -metadir "$work/states" \
    -config "$work/tlc.cfg" "$model.tla") >"$log" 2>&1 || true
}

figures() { grep -E 'distinct states found, 0 states left|^The depth|^Finished in' "$log" | sed 's/^/    /' || true; }

# check_holds name runs what the last config said, which has to hold.
check_holds() {
  tlc "$1" auto
  if ! grep -q '^Model checking completed. No error has been found.' "$log"; then
    cat "$log"
    echo "FAIL $1"
    return 1
  fi
  echo "ok   $1"
  figures
}

# taken prints the steps TLC took to break a property, and expected those controls.md gives for it. A property
# of what has to happen in the end is broken by steps that go round for ever.
taken() {
  sed -n -e 's/^\/\\ step = <<\(.*\)>>$/\1/p' -e 's/^Back to state \([0-9]*\).*/back to state \1/p' "$log" |
    tr -d '",' | grep -vx Init || true
}

expected() {
  awk -v section="## $1: $2" '/^## / { on = $0 == section } on && /^\| `/ { split($0, cell, "`"); print cell[2] }' \
    "$here/controls.md"
}

# check_broken rule property runs what the last config said. It passes when TLC reports the one property the rule
# is meant to break, by the steps it is meant to be broken by. One worker, so that TLC finds the same steps every
# time.
check_broken() {
  tlc "$1-$2" 1
  if ! grep -qE "^Error: ((Invariant|Action property) $2 is|Temporal properties were) violated" "$log"; then
    cat "$log"
    echo "FAIL $1: $2 was not found broken"
    return 1
  fi
  if ! diff -u --label "$1: controls.md" --label "$1: TLC" <(expected "$1" "$2") <(taken); then
    echo "FAIL $1: $2 is broken by other steps than controls.md gives"
    return 1
  fi
  echo "ok   $1 breaks $2, in $(taken | grep -vc '^back') steps"
  [[ -z ${steps:-} ]] || sed -n '/^Error: The \(following \)*behavior/,/^[0-9]* states generated/p' "$log"
}

wanted=${1:-}
steps=$wanted
[[ ! $wanted =~ ^(fsm|queue|resume|capacity)$ ]] || steps=
status=0
found=

# all_of model: whether everything of that model was asked for.
all_of() { [[ -z $wanted || $wanted == "$1" ]]; }

# asked name model
asked() { [[ -n $1 ]] && { [[ $wanted == "$1" ]] || { all_of "$2" && [[ " ${pull_request//$'\n'/ } " == *" $1 "* ]]; }; }; }

while read -r name columns; do
  asked "$name" fsm || continue
  found=yes
  # shellcheck disable=SC2086
  config "" $columns "$invariants" "$properties"
  check_holds "$name" || status=1
done <<<"$holds"

while read -r name columns; do
  asked "$name" queue || continue
  found=yes
  # shellcheck disable=SC2086
  queue_config "" $columns "$queue_invariants" "$queue_properties"
  check_holds "$name" || status=1
done <<<"$queue_holds"

while read -r name columns; do
  asked "$name" queue || continue
  found=yes
  # shellcheck disable=SC2086
  live_config "" $columns "$queue_liveness"
  check_holds "$name" || status=1
done <<<"$queue_live"

while read -r name columns; do
  asked "$name" resume || continue
  found=yes
  # shellcheck disable=SC2086
  resume_config "" $columns "$resume_invariants" "$resume_properties"
  check_holds "$name" || status=1
done <<<"$resume_holds"

while read -r name columns; do
  asked "$name" capacity || continue
  found=yes
  # shellcheck disable=SC2086
  capacity_config "" $columns "$capacity_invariants ${capacity_bound[${columns%% *}]}" ""
  check_holds "$name" || status=1
done <<<"$capacity_holds"

while read -r name columns; do
  asked "$name" capacity || continue
  found=yes
  # shellcheck disable=SC2086
  capacity_config "" $columns "" "$capacity_liveness"
  check_holds "$name" || status=1
done <<<"$capacity_live"

while read -r name columns; do
  asked "$name" resume || continue
  found=yes
  # shellcheck disable=SC2086
  resume_config "" ${columns% *} "$resume_invariants $recorded_invariants" "$resume_properties" "${columns##* }"
  check_holds "$name" || status=1
done <<<"$resume_recorded"

while read -r name columns; do
  asked "$name" resume || continue
  found=yes
  # shellcheck disable=SC2086
  resume_config "" ${columns% *} "$resume_invariants $recorded_invariants $cancel_invariants" "$resume_properties" "${columns##* }" cancels
  check_holds "$name" || status=1
done <<<"$resume_cancels"

while read -r rule nodes versions restarts leases unanswered property; do
  [[ -n $rule ]] && { all_of fsm || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  invariant="" action=""
  if [[ " $properties " == *" $property "* ]]; then action=$property; else invariant=$property; fi
  config "$rule" "$nodes" "$versions" "$restarts" "$leases" "$unanswered" "$invariant" "$action"
  check_broken "$rule" "$property" || status=1
done <<<"$broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of queue || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  property=${columns##* }
  columns=${columns% *}
  # shellcheck disable=SC2086
  if [[ $property == "$queue_liveness" ]]; then
    live_config "$rule" $columns "$property"
  else
    queue_config "$rule" $columns "$property" ""
  fi
  check_broken "$rule" "$property" || status=1
done <<<"$queue_broken"

# check_resume rule <the columns of resume_holds and the property> [open|recorded|<as in resume_recorded> [cancels]],
# where open has no rule broken, and the others are of the rule of #143. With cancels an operator may cancel the run,
# and so with open in its place, where no rule is broken.
check_resume() {
  local rule=$1 property=$8 invariant="" action="" break=$1 refused=""
  [[ ${9:-} != open && ${10:-} != open ]] || break=""
  case ${9:-} in open) ;; recorded) refused=- ;; *) refused=${9:-} ;; esac
  if [[ " $resume_properties " == *" $property "* ]]; then action=$property; else invariant=$property; fi
  resume_config "$break" "${@:2:6}" "$invariant" "$action" "$refused" "${10:-}"
  check_broken "$rule" "$property"
}

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_resume "$rule" $columns || status=1
done <<<"$resume_broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_resume "$rule" $columns || status=1
done <<<"$resume_recorded_broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_resume "$rule" $columns recorded open || status=1
done <<<"$resume_cancels_open"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_resume "$rule" $columns recorded cancels || status=1
done <<<"$resume_cancels_broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_resume "$rule" $columns open || status=1
done <<<"$resume_open"

# check_capacity rule <the columns of capacity_holds and the property> [open], where open has no rule broken.
check_capacity() {
  local rule=$1 property=${13} invariant="" live="" break=$1
  [[ ${14:-} != open ]] || break=""
  if [[ " $capacity_liveness " == *" $property "* ]]; then live=$property; else invariant=$property; fi
  capacity_config "$break" "${@:2:11}" "$invariant" "$live" steps
  check_broken "$rule" "$property"
}

while read -r rule columns; do
  [[ -n $rule ]] && { all_of capacity || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_capacity "$rule" $columns || status=1
done <<<"$capacity_broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of capacity || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_capacity "$rule" $columns open || status=1
done <<<"$capacity_open"

[[ -n $found ]] || { echo "check.sh: there is no $wanted" >&2; exit 2; }
exit "$status"
