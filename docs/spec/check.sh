#!/usr/bin/env bash
# Checks the specs with TLC. README.md says what each name covers, queue.md those that begin with queue,
# resume.md those that begin with resume, and boltrow.md those that begin with bolt.
#
#   check.sh              what a pull request runs: the small configurations, and every broken rule
#   check.sh fsm          the same of one model: fsm, queue, resume or bolt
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

# without is what is not assumed, of queue_assumed. A row that leaves nothing out is checked for the number of handlers
# too. cancels and regenerated are the model's Cancels and Regenerated. superseded and exclusive are how many of the
# nodes and versions are such.
#
# name         nodes versions restarts leases unanswered capacity without cancels superseded regenerated exclusive
queue_holds='
queue-node      2 1 1 2 0 1 clocks,no-pause,prompt,one-process true  1 true  0
queue-pair      2 2 0 1 0 1 clocks,no-pause,prompt             true  0 true  0
queue-exclusive 2 2 0 1 1 1 clocks,no-pause,prompt             true  0 false 2
queue-limit     2 1 1 2 1 1 -                                  true  0 true  0
queue-handlers  2 2 1 1 0 1 -                                  false 0 true  0
queue-loose     2 1 1 2 1 1 clocks,no-pause,prompt,one-process true  1 true  0
queue-shared    2 2 0 1 1 1 clocks,no-pause,prompt             true  0 true  0
queue-takeover  2 2 0 2 0 1 -                                  false 0 true  0
queue-places    2 2 1 1 1 1 -                                  false 0 true  0
queue-wide      2 2 1 2 1 1 -                                  true  0 true  0'
queue_assumed='clocks no-pause prompt one-process no-edits'

# The same columns. These are checked for what has to happen in the end, which takes no symmetry.
queue_live='
queue-progress-node 2 1 1 2 1 1 - false 0 false 0
queue-progress-runs 1 2 1 2 0 1 - false 0 false 0'

# repeats is the transitions that are repeated, and iterations how often each of those is. halts is whether a body may
# halt the run. refused is the transitions whose COMPLETE storage refuses for good, or late for a refusal of a COMPLETE
# that is sent again.
#
# name        transitions repeats iterations leases unanswered halts refused
resume_holds='
resume-run      2         2       2          3      2          true  -
resume-long     3         2       2          3      2          true  -
resume-refused  2         2       2          3      1          true  1
resume-late     2         2       2          3      2          true  late
'

# The columns of resume_holds. An operator may cancel the run, with the rules of #151 and #152.
resume_cancels='
resume-cancel      2      2       2          3      2          false -
resume-cancel-late 2      2       2          3      1          false late'

# A later build may lack steps of the definition that the run was started with. removable is which, by number, where the
# finisher has the one after the last transition. unfixed is the executions, by lease epoch, of a build that does with a
# missing finisher what the code does now, and gone is what the others do with it. The last column is the properties that
# are checked besides those of every row above, of which a row that begins with a dash has the last alone.
#
# name                    transitions repeats iterations leases unanswered halts cancels removable unfixed gone    property
resume_definitions='
resume-definition         2 2 2 3 1 true  -       1,2,3 -   current ReturnsForAReason,OnlyAFinishEndsIt
resume-definition-refuse  2 - 1 3 1 true  -       1,2,3 -   refuse  ReturnsForAReason,OnlyAFinishEndsIt,FinalizersOfItsStart
resume-definition-mixed   1 1 2 3 1 true  -       1,2   1,2 current FixedReturnsForAReason
resume-definition-cancel  2 - 1 3 1 false cancels 2,3   -   current ReturnsForAReason,OnlyAFinishEndsIt,KeptByTheNextOwner
resume-definition-live    2 2 2 3 0 false -       1,2,3 -   current -IsFinished
resume-mixed-live         1 - 1 3 0 false -       1,2   1,2 current -IsFinished'

# The runs are of one resource id, and shares is whether they have one ACTIVE entry, one after the other.
#
# name          runs shares transitions tries dispatches restarts failures
bolt_holds='
bolt-one        1 true  2 1 3 1 1
bolt-two        2 true  1 1 2 1 1
bolt-apart      2 false 1 0 2 1 1'

pull_request='ownership resource
  queue-node queue-pair queue-exclusive queue-limit queue-handlers queue-progress-node queue-progress-runs
  resume-run resume-long resume-refused resume-late
  resume-cancel resume-cancel-late
  resume-definition resume-definition-refuse resume-definition-mixed resume-definition-cancel
  resume-definition-live resume-mixed-live
  bolt-one bolt-two bolt-apart'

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

# Those that begin with without have no rule broken, and show that what is left out is needed.
#
# rule                     the columns of queue_holds          property
queue_broken='
over-capacity            1 2 0 1 0 1 - false 0 false 0 RosterWithinLimit
second-entry             2 1 0 1 0 2 - false 0 false 0 OneEntryPerRun
unadmitted-claim         1 1 0 1 0 1 - false 0 false 0 ExecutingIsAdmitted
unadmitted-claim         1 2 0 1 0 1 - false 0 false 0 HandlersWithinLimit
exclusive-stacks         1 2 0 1 0 1 - false 0 false 2 ExclusiveRunsAlone
claim-keeps-entry        2 1 0 1 0 1 - true  0 false 0 NoStrandedEntry
lost-lease-keeps-entry   1 1 0 1 0 1 - false 0 false 0 NoStrandedEntry
no-revision              1 1 0 1 1 1 - false 0 false 0 NoStrandedEntry
leave-writes-nothing     1 1 0 1 1 1 - false 0 false 0 NoStrandedEntry
left-once                1 1 0 1 1 1 - false 0 false 0 NoStrandedEntry
left-once                1 2 0 1 1 1 - false 0 false 0 NoneIsStarved
leave-by-run             1 1 1 2 1 1 - false 0 false 0 ExecutingIsAdmitted
left-while-executing     1 2 0 1 0 1 - false 0 true  0 HandlersWithinLimit
drops-live               2 2 0 1 0 1 - false 0 false 0 LiveEntryIsKept
never-vacated            1 1 1 1 0 1 - false 0 false 0 NoneIsStarved
no-drain                 2 2 0 1 0 1 - false 0 false 0 HandlersWithinLimit
registers-early          2 2 1 1 0 1 - false 0 false 0 HandlersWithinLimit
closes-early             2 2 0 1 0 1 - false 0 false 0 HandlersWithinLimit
without-clocks           2 2 0 1 0 1 clocks      false 0 false 0 HandlersWithinLimit
without-no-pause         2 2 0 1 0 1 no-pause    false 0 false 0 HandlersWithinLimit
without-prompt           2 2 0 1 0 1 prompt      false 0 false 0 HandlersWithinLimit
without-one-process      2 2 0 1 0 1 one-process false 1 false 0 HandlersWithinLimit
without-no-edits         2 2 0 1 0 1 no-edits    false 0 false 0 HandlersWithinLimit
superseded-returns       1 1 0 1 0 1 one-process false 1 false 0 SupersededStaysDown
heed-is-proof            2 1 0 2 1 2 - false 0 false 0 LiveRegistrationIsKept
unfenced-dispatch        2 1 0 2 0 1 clocks true 0 false 0 DispatchedByItsOwner
cancel-takes-started     2 1 0 2 0 1 - true  0 false 0 StartedRunIsNotSettled
generation-ignored       1 1 0 1 0 1 - false 0 true  0 OtherGenerationIsLeft
'

# rule                    the columns of resume_holds but the last, the property, and that column if it is not -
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
goes-on-unrecorded        1 - 1 1 1 false EveryCompleteIsRecorded
goes-on-unrecorded        1 - 1 1 1 false FinalizersAwaitTheRecord
goes-on-unrecorded        2 - 1 2 1 false OneRunAgain
records-again             1 - 1 1 1 false RecordedOnce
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

# The columns of resume_definitions. A fix of the first two of the table below that has one of these rules broken.
resume_definitions_broken='
recorded-finisher-is-done 1 - 1 3 0 false -       2 1,2 current FixedReturnsForAReason
stand-in-is-not-seen      1 - 1 2 0 false cancels 2 -   current RecordDecides
'

# The same, with no rule broken: what the code does now with a run whose finisher the definition lacks, and what becomes
# of such a run under either of the ways to fix that.
resume_definitions_open='
renamed-end               1 - 1 3 0 false -       2 1,2,3 current ReturnsForAReason
renamed-end               1 - 1 3 0 false -       2 1,2,3 current WholeDefinitionEndsIt
renamed-end-halted        1 - 1 2 0 true  -       2 1,2   current ReturnsForAReason
other-finalizers          1 - 1 2 0 false -       2 -     current FinalizersOfItsStart
refused-for-ever          1 - 1 2 0 false -       2 -     refuse  -IsFinished
'

# rule                    the columns of bolt_holds  property
bolt_broken='
dispatch-is-never-stale   1 true  2 0 2 0 1 NoneRunAgain
attempts-uncounted        1 true  1 1 2 0 1 StaleRunsNothing
settled-row-is-not-asked  1 true  1 0 1 0 1 SettledRunsNothing
entry-is-not-asked        2 true  1 0 1 0 0 SettledRunsNothing
evicts-an-unfinished-row  2 false 1 0 1 0 1 SettledRunsNothing
row-is-seeded-again       1 true  1 0 2 0 1 SettledRunsNothing
row-is-seeded-again       1 true  1 0 2 0 0 StartedIsNotSettled
forget-drops-the-row      1 true  1 0 2 0 0 WaitingHasItsRow
settle-takes-a-started-run 1 true 1 0 1 0 0 StartedIsNotSettled
does-not-ask              1 true  1 1 2 1 0 AcceptedIsKept
two-at-once               1 true  1 0 2 0 0 OneAtATime
'

# With no rule broken.
bolt_open='
at-once-is-not-asked      1 true  1 0 2 0 1 AcceptedIsKeptAtOnce
'

# What the protocol does not keep, with no rule broken. The steps are held to controls.md as those above are, so
# that a change which comes to keep one of them is seen.
resume_open='
orphan-event              1 - 1 2 0 false OneEventEach
loser-wins                1 - 1 1 2 false NoLoserWins
'

invariants='TypeOK LiveRunHoldsLock OneRunAtATime FinishedRunHasEntry FinishedRunHasMarker OutcomeIsKept
  StartToldTheTruth FinishedByItsOwner OwnerHoldsItsRun OneLiveHolder NoLateWrite'
properties='VersionsAreFinal EpochsAreFinal EpochsAdvance'

# The last line is of fsm.tla: what its claims and registrations have to keep with the queue around them.
queue_invariants='QTypeOK RosterWithinLimit OneEntryPerRun ExecutingIsAdmitted LiveEntryIsKept NoStrandedEntry
  ExclusiveRunsAlone SupersededStaysDown LiveRegistrationIsKept DispatchedByItsOwner StartedRunIsNotSettled
  OtherGenerationIsLeft
  FinishedByItsOwner OwnerHoldsItsRun OneLiveHolder NoLateWrite'
queue_properties='EpochsAreFinal EpochsAdvance'
queue_liveness='NoneIsStarved'

resume_invariants='TypeOK RecordedOnce RecordedEventExists NoneSkipped NoneRunAgain OncePerExecution RefusalStops
  HaltIsFinal FinishedOnce WinnerIsTold FinishedAfterLast OutcomeIsTheFinishers EveryCompleteIsRecorded
  FinalizersAwaitTheRecord OneRunAgain RecordDecides'
resume_properties='RecordOnlyGrows'
cancel_invariants='KeptByTheNextOwner'

bolt_invariants='TypeOK EntryIsTheRun FinishedOnce NoneRunAgain OneAtATime StaleRunsNothing SettledRunsNothing
  StartedIsNotSettled WaitingHasItsRow AcceptedIsKept'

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

# queue_constants capacity without cancels superseded regenerated exclusive
queue_constants() {
  local assumed="" a
  for a in $queue_assumed; do
    [[ ",$2," == *",$a,"* ]] || assumed+="${assumed:+, }\"$a\""
  done
  echo "  Capacity = $1"
  echo "  Assumed = {$assumed}"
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

# resume_config rule <the columns of resume_holds but the last> invariants properties refused [cancels] [removable
# unfixed gone]. cancels is not empty if an operator may cancel the run. A property of liveness takes fairness.
resume_config() {
  model=resume
  { [[ $9 == IsFinished ]] && echo "SPECIFICATION FairSpec" || echo "SPECIFICATION Spec"
    echo "CONSTANTS"
    echo "  Transitions = $2"
    echo "  Repeats = {${3#-}}"
    echo "  Iterations = $4"
    echo "  MaxLease = $5"
    echo "  MaxUnanswered = $6"
    echo "  Halts = ${7^^}"
    local refused=${10}
    [[ $refused == late ]] && echo "  RetryRefused = TRUE" || echo "  RetryRefused = FALSE"
    [[ $refused != late ]] || refused=
    echo "  TooLarge = {${refused#-}}"
    [[ -n ${11:-} ]] && echo "  Cancels = TRUE" || echo "  Cancels = FALSE"
    echo "  Removable = {${12:-}}"
    echo "  Unfixed = {${13:-}}"
    echo "  Gone = \"${14:-current}\""
    echo "  Broken = {${1:+\"$1\"}}"
    echo "VIEW State"
    must "$8" "$9"; } >"$work/tlc.cfg"
}

# bolt_config rule <the columns of bolt_holds> invariants
bolt_config() {
  model=boltrow
  { echo "SPECIFICATION Spec"
    echo "CONSTANTS"
    echo "  Runs = {$(names "" "$2")}"
    echo "  Shares = ${3^^}"
    echo "  Transitions = $4"
    echo "  MaxTries = $5"
    echo "  MaxDispatches = $6"
    echo "  MaxRestarts = $7"
    echo "  MaxFailures = $8"
    echo "  Broken = {${1:+\"$1\"}}"
    echo "VIEW State"
    must "$9" ""; } >"$work/tlc.cfg"
}

# tlc name workers runs what the last config said, and leaves TLC's own words in the log of that name and its exit
# status in $ended.
tlc() {
  local hash=()
  [[ $2 != 1 ]] || hash=(-fp 0)
  log=$logs/$1.log
  ended=0
  # shellcheck disable=SC2086
  (cd "$here" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC ${TLC_FLAGS:-} "${hash[@]}" -workers "$2" \
    -metadir "$work/states" -config "$work/tlc.cfg" "$model.tla") >"$log" 2>&1 || ended=$?
}

# ended_with statuses... reports whether TLC came to its own end, with one of them: 0 when it found nothing, 12 for
# an invariant that is violated and 13 for an action property or one of liveness. One that was killed, or that ran
# out of memory or disk, may have said as much by then as one that did not.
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

# check_holds name runs what the last config said, which has to hold.
check_holds() {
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
  ended_with 12 13 || { echo "FAIL $1: TLC did not come to its end with $2 broken"; return 1; }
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
[[ ! $wanted =~ ^(fsm|queue|resume|bolt)$ ]] || steps=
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
  limit=
  [[ $columns != *" - "* ]] || limit=HandlersWithinLimit
  # shellcheck disable=SC2086
  queue_config "" $columns "$queue_invariants $limit" "$queue_properties"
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
  resume_config "" ${columns% *} "$resume_invariants" "$resume_properties" "${columns##* }"
  check_holds "$name" || status=1
done <<<"$resume_holds"

while read -r name columns; do
  asked "$name" resume || continue
  found=yes
  # shellcheck disable=SC2086
  resume_config "" ${columns% *} "$resume_invariants $cancel_invariants" "$resume_properties" "${columns##* }" cancels
  check_holds "$name" || status=1
done <<<"$resume_cancels"

# definition_config rule <the columns of resume_definitions> [alone], where alone is to check the last column alone.
definition_config() {
  local invariants="" actions="" property=${12//,/ } cancels=${8#-}
  [[ -n ${13:-} || $property == -* ]] || { invariants=$resume_invariants actions=$resume_properties; }
  if [[ $property == *IsFinished ]]; then actions=IsFinished; else invariants+=" $property"; fi
  resume_config "$1" "${@:2:6}" "$invariants" "$actions" - "$cancels" "${9#-}" "${10#-}" "${11}"
}

while read -r name columns; do
  asked "$name" resume || continue
  found=yes
  # shellcheck disable=SC2086
  definition_config "" $columns
  check_holds "$name" || status=1
done <<<"$resume_definitions"

while read -r name columns; do
  asked "$name" bolt || continue
  found=yes
  # shellcheck disable=SC2086
  bolt_config "" $columns "$bolt_invariants"
  check_holds "$name" || status=1
done <<<"$bolt_holds"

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

# check_resume rule <the columns of resume_holds but the last> property [refused|open [cancels|open]], where open has no
# rule broken. With a last one an operator may cancel the run.
check_resume() {
  local rule=$1 property=$8 invariant="" action="" break=$1 refused=${9:--}
  [[ ${9:-} != open && ${10:-} != open ]] || break=""
  [[ $refused != open ]] || refused=-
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
  check_resume "$rule" $columns - open || status=1
done <<<"$resume_cancels_open"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_resume "$rule" $columns - cancels || status=1
done <<<"$resume_cancels_broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  check_resume "$rule" $columns open || status=1
done <<<"$resume_open"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  property=${columns##* }
  # shellcheck disable=SC2086
  definition_config "$rule" $columns alone
  check_broken "$rule" "${property#-}" || status=1
done <<<"$resume_definitions_broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of resume || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  property=${columns##* }
  # shellcheck disable=SC2086
  definition_config "" $columns alone
  check_broken "$rule" "${property#-}" || status=1
done <<<"$resume_definitions_open"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of bolt || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  bolt_config "$rule" $columns
  check_broken "$rule" "${columns##* }" || status=1
done <<<"$bolt_broken"

while read -r rule columns; do
  [[ -n $rule ]] && { all_of bolt || [[ $wanted == "$rule" ]]; } || continue
  found=yes
  # shellcheck disable=SC2086
  bolt_config "" $columns
  check_broken "$rule" "${columns##* }" || status=1
done <<<"$bolt_open"

[[ -n $found ]] || { echo "check.sh: there is no $wanted" >&2; exit 2; }
exit "$status"
