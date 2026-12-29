------------------------------ MODULE boltrow ------------------------------
(* What the BoltDB store knows of a run in memory, and who may execute or settle the run by it. boltrow.md says how to
   run it, what the properties mean and what is left out.

   It stands alone. A step is one call of the store, or one body: the store does each of its calls under one lock, with
   one transaction (boltStore, store.go), so nothing comes in between. What does come in between calls is what this is
   about: a dispatch waits for its turn while the run goes on, ends or is canceled. *)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Runs,           \* the runs of one resource id, numbered from 1
    Shares,         \* whether they share an ACTIVE entry, and so come one after the other. Runs that stack in a queue, or
                    \* that are of different actions, have one each (activeKey)
    Transitions,    \* how many a run has
    MaxTries,       \* failed attempts of a run that are recorded
    MaxDispatches,  \* dispatches of a run
    MaxRestarts,    \* times that the process stops and starts again
    MaxFailures,    \* writes that storage fails
    Broken          \* rules that are not kept, for the configurations that must fail

VARIABLES
    entry,          \* the ACTIVE entry of each run: the run it names, or 0, and whether a cancel is recorded on it
    record,         \* the events of each run: ends of transitions, failed attempts, and how it finished
    row,            \* the run's row in memory: its state, and how many dispatches go by it
    dispatch,       \* what each dispatch goes by, and how far it is
    executing,      \* the dispatch of each run that is registered, or 0
    accepted,       \* the runs whose cancel the store has taken
    taken,          \* the runs that a cancel took to settle, in this process: whoever waits for one has been told
    restarts, failures,
    wrong,          \* what was done that may not be, by name
    step            \* the last action, for TLC to print and not part of the state (State)

State == <<entry, record, row, dispatch, executing, accepted, taken, restarts, failures, wrong>>
vars == <<State, step>>
Did(what) == step' = what
Ids == 1..MaxDispatches
Wrong(names) == wrong' = wrong \cup names

NoRow == [state |-> "none", holders |-> 0]
NoDispatch == [at |-> "none", ends |-> 0, tries |-> 0, halted |-> FALSE, waited |-> FALSE]

Init ==
    /\ entry = [k \in Runs |-> [run |-> 0, halt |-> FALSE]]
    /\ record = [r \in Runs |-> [started |-> FALSE, ends |-> 0, tries |-> 0, finish |-> "none"]]
    /\ row = [r \in Runs |-> NoRow]
    /\ dispatch = [r \in Runs |-> [d \in Ids |-> NoDispatch]]
    /\ executing = [r \in Runs |-> 0]
    /\ accepted = {}
    /\ taken = {}
    /\ restarts = 0
    /\ failures = 0
    /\ wrong = {}
    /\ step = <<"Init">>

Key(r) == IF Shares THEN 1 ELSE r            \* activeKey
Halt(r) == entry[Key(r)].halt
Live(r) == entry[Key(r)].run = r             \* activeIn
Gone(r) == entry' = [entry EXCEPT ![Key(r)] = [run |-> 0, halt |-> FALSE]]
Free(r) == {d \in Ids : dispatch[r][d].at = "none"}
Max(a, b) == IF a > b THEN a ELSE b
Next1(S) == CHOOSE d \in S : \A x \in S : d <= x
Fails == failures < MaxFailures /\ failures' = failures + 1

-----------------------------------------------------------------------------
(* START (record). The resource has one ACTIVE entry, so the run before has finished. The rows of finished runs go: of
   those whose row says that they are over, but that their entry still names, none may (activeIn). *)
Start(r) ==
    /\ ~record[r].started
    /\ \A q \in Runs : q < r => record[q].started
    /\ entry[Key(r)].run = 0
    /\ entry' = [entry EXCEPT ![Key(r)] = [run |-> r, halt |-> FALSE]]
    /\ record' = [record EXCEPT ![r].started = TRUE]
    /\ row' = [q \in Runs |-> IF q = r THEN [state |-> "pending", holders |-> 1]
                              ELSE IF row[q].state = "complete" /\ (~Live(q) \/ "evicts-an-unfinished-row" \in Broken)
                              THEN NoRow ELSE row[q]]
    /\ dispatch' = [dispatch EXCEPT ![r][1] = [NoDispatch EXCEPT !.at = "waits"]]
    /\ UNCHANGED <<executing, accepted, taken, restarts, failures, wrong>>

(* A Resume reads the record and takes a hold of the row, or makes one (Active, resumedState). *)
Scan(r) ==
    /\ Live(r)
    /\ Free(r) # {}
    /\ dispatch' = [dispatch EXCEPT ![r][Next1(Free(r))] =
                       [at |-> "scanned", ends |-> record[r].ends, tries |-> record[r].tries, halted |-> FALSE,
                        waited |-> TRUE]]
    /\ row' = [row EXCEPT ![r] =
         IF @.state # "none" /\ "row-is-seeded-again" \notin Broken THEN [@ EXCEPT !.holders = @ + 1]
         ELSE [state |-> IF record[r].ends + record[r].tries > 0 \/ Halt(r) THEN "running" ELSE "pending",
               holders |-> 1]]
    /\ UNCHANGED <<entry, record, executing, accepted, taken, restarts, failures, wrong>>

(* It dispatches the run, or cannot, and gives its hold up (resumeOne, ForgetRun). *)
Dispatch(r, d) ==
    /\ dispatch[r][d].at = "scanned"
    /\ dispatch' = [dispatch EXCEPT ![r][d].at = "waits"]
    /\ UNCHANGED <<entry, record, row, executing, accepted, taken, restarts, failures, wrong>>

Forget(r, d) ==
    /\ dispatch[r][d].at = "scanned"
    /\ dispatch' = [dispatch EXCEPT ![r][d].at = "over"]
    /\ row' = [row EXCEPT ![r] =
         IF "forget-drops-the-row" \in Broken THEN NoRow
         ELSE IF @.state \in {"none", "complete"} THEN @
         ELSE IF @.holders > 1 THEN [@ EXCEPT !.holders = @ - 1] ELSE NoRow]
    /\ UNCHANGED <<entry, record, executing, accepted, taken, restarts, failures, wrong>>

-----------------------------------------------------------------------------
(* The dispatch's turn has come. One execution of a run at a time (register). *)
Register(r, d) ==
    /\ dispatch[r][d].at = "waits"
    /\ IF executing[r] = 0 \/ "two-at-once" \in Broken
       THEN /\ executing' = [executing EXCEPT ![r] = d]
            /\ dispatch' = [dispatch EXCEPT ![r][d].at = "registered"]
       ELSE /\ dispatch' = [dispatch EXCEPT ![r][d].at = "over"]
            /\ UNCHANGED executing
    /\ UNCHANGED <<entry, record, row, accepted, taken, restarts, failures, wrong>>

(* What another dispatch has recorded since this one read the record. *)
WentOn(r, d) == record[r].ends # dispatch[r][d].ends \/ record[r].tries # dispatch[r][d].tries
Seen(r, d) ==
    \/ "dispatch-is-never-stale" \notin Broken /\ record[r].ends # dispatch[r][d].ends
    \/ {"dispatch-is-never-stale", "attempts-uncounted"} \cap Broken = {} /\ record[r].tries # dispatch[r][d].tries

(* What a dispatch has left to run is by what it read, and not by the record (remaining, resumeAt). *)
Left(r, d) == dispatch[r][d].ends < Transitions

Leave(r, d) ==
    /\ executing' = [executing EXCEPT ![r] = IF @ = d THEN 0 ELSE @]
    /\ dispatch' = [dispatch EXCEPT ![r][d].at = "over"]

(* SetRunning, by the row and the entry. *)
SetRunning(r, d) ==
    /\ dispatch[r][d].at = "registered"
    /\ IF \/ row[r].state = "complete" /\ "settled-row-is-not-asked" \notin Broken
          \/ ~Live(r) /\ "entry-is-not-asked" \notin Broken
          \/ Seen(r, d)
       THEN Leave(r, d) /\ UNCHANGED <<row, wrong>>
       ELSE /\ row' = [row EXCEPT ![r] = [state |-> "running", holders |-> IF @.holders = 0 THEN 1 ELSE @.holders]]
            /\ dispatch' = [dispatch EXCEPT ![r][d].at = IF @ = "registered" /\ dispatch[r][d].waited THEN "asks"
                                                        ELSE "executes"]
            /\ Wrong( (IF r \in taken THEN {"executes a settled run"} ELSE {})
                 \cup (IF record[r].finish # "none" THEN {"executes a finished run"} ELSE {})
                 \cup (IF WentOn(r, d) THEN {"executes from an old record"} ELSE {}))
            /\ UNCHANGED executing
    /\ UNCHANGED <<entry, record, accepted, taken, restarts, failures>>

(* applyRecordedCancel: a run that waited is asked for a cancel on its entry, if a transition is left. *)
Ask(r, d) ==
    /\ dispatch[r][d].at = "asks"
    /\ dispatch' = [dispatch EXCEPT ![r][d] = [@ EXCEPT !.at = "executes",
         !.halted = @ \/ (Live(r) /\ Halt(r) /\ Left(r, d) /\ "does-not-ask" \notin Broken)]]
    /\ UNCHANGED <<entry, record, row, executing, accepted, taken, restarts, failures, wrong>>

-----------------------------------------------------------------------------
Works(r, d) == dispatch[r][d].at = "executes" /\ ~dispatch[r][d].halted /\ Left(r, d)

(* An attempt fails, and is recorded with its retry index (retry). *)
Fail(r, d) ==
    /\ Works(r, d)
    /\ record[r].tries < MaxTries
    /\ record' = [record EXCEPT ![r].tries = @ + 1]
    /\ dispatch' = [dispatch EXCEPT ![r][d].tries = @ + 1]
    /\ UNCHANGED <<entry, row, executing, accepted, taken, restarts, failures, wrong>>

(* A transition ends, and that is recorded (canceller). *)
Complete(r, d) ==
    /\ Works(r, d)
    /\ record' = [record EXCEPT ![r].ends = Max(@, dispatch[r][d].ends + 1)]
    /\ dispatch' = [dispatch EXCEPT ![r][d].ends = @ + 1]
    /\ Wrong(IF dispatch[r][d].ends < record[r].ends THEN {"runs a recorded transition"} ELSE {})
    /\ UNCHANGED <<entry, row, executing, accepted, taken, restarts, failures>>

(* Storage refuses what the execution records, and it gives the run up (giveUp). The row stays as it is: only a backend
   with leases gives something back. *)
GiveUp(r, d) ==
    /\ dispatch[r][d].at = "executes"
    /\ Fails
    /\ Leave(r, d)
    /\ UNCHANGED <<entry, record, row, accepted, taken, restarts, wrong>>

(* The finisher's FINISH. One from a run that its entry does not name records nothing (record, errRunSettled). *)
Finish(r, d) ==
    /\ dispatch[r][d].at = "executes"
    /\ dispatch[r][d].halted \/ ~Left(r, d)
    /\ Leave(r, d)
    /\ IF Live(r)
       THEN /\ record' = [record EXCEPT ![r].finish = IF dispatch[r][d].halted THEN "canceled" ELSE "succeeded"]
            /\ Gone(r)
            /\ row' = [row EXCEPT ![r].state = "complete"]
            /\ Wrong(IF record[r].finish # "none" THEN {"finishes a run twice"} ELSE {})
       ELSE /\ row' = [row EXCEPT ![r] = IF @.state \in {"pending", "running"} THEN NoRow ELSE @]
            /\ UNCHANGED <<entry, record, wrong>>
    /\ UNCHANGED <<accepted, taken, restarts, failures>>

-----------------------------------------------------------------------------
(* Cancel (requestCancel). A run that waits to start is taken, by its row, and settled with a FINISH, which may fail.
   Another has the cancel recorded on its entry. *)
Take(r) ==
    /\ row[r].state = "pending" \/ ("settle-takes-a-started-run" \in Broken /\ row[r].state = "running")
    /\ row' = [row EXCEPT ![r].state = "complete"]
    /\ taken' = taken \cup {r}
    /\ Wrong(IF record[r].ends + record[r].tries > 0 \/ \E d \in Ids : dispatch[r][d].at = "executes"
             THEN {"settles a run that started"} ELSE {})

Settled(r) ==
    /\ record' = [record EXCEPT ![r].finish = "settled"]
    /\ Gone(r)

CancelWaiting(r) ==
    /\ Live(r)
    /\ Take(r)
    /\ Settled(r)
    /\ accepted' = accepted \cup {r}
    /\ UNCHANGED <<dispatch, executing, restarts, failures>>

CancelWaitingFails(r) ==
    /\ Live(r)
    /\ Take(r)
    /\ Fails
    /\ UNCHANGED <<entry, record, dispatch, executing, accepted, restarts>>

(* Sent again after that. The row is of a settled run whose entry is still there (resettle). *)
CancelAgain(r) ==
    /\ row[r].state = "complete"
    /\ Live(r)
    /\ Settled(r)
    /\ accepted' = accepted \cup {r}
    /\ UNCHANGED <<row, dispatch, executing, taken, restarts, failures, wrong>>

CancelStarted(r) ==
    /\ row[r].state = "running"
    /\ Live(r)
    /\ ~Halt(r)
    /\ entry' = [entry EXCEPT ![Key(r)].halt = TRUE]
    /\ accepted' = accepted \cup {r}
    /\ dispatch' = [dispatch EXCEPT ![r] = [d \in Ids |->
         IF executing[r] = d /\ @[d].at \in {"registered", "asks", "executes"} /\ Left(r, d)
         THEN [@[d] EXCEPT !.halted = TRUE] ELSE @[d]]]
    /\ UNCHANGED <<record, row, executing, taken, restarts, failures, wrong>>

-----------------------------------------------------------------------------
(* The process stops, whenever that is. What is in memory goes. *)
Restart ==
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ row' = [r \in Runs |-> NoRow]
    /\ taken' = {}
    /\ executing' = [r \in Runs |-> 0]
    /\ dispatch' = [r \in Runs |-> [d \in Ids |-> IF dispatch[r][d].at = "none" THEN NoDispatch
                                                 ELSE [NoDispatch EXCEPT !.at = "over"]]]
    /\ UNCHANGED <<entry, record, accepted, failures, wrong>>

Next ==
    \/ \E r \in Runs :
         \/ Start(r) /\ Did(<<"Start", r>>)
         \/ Scan(r) /\ Did(<<"Scan", r, Next1(Free(r))>>)
         \/ CancelWaiting(r) /\ Did(<<"CancelWaiting", r>>)
         \/ CancelWaitingFails(r) /\ Did(<<"CancelWaitingFails", r>>)
         \/ CancelAgain(r) /\ Did(<<"CancelAgain", r>>)
         \/ CancelStarted(r) /\ Did(<<"CancelStarted", r>>)
         \/ \E d \in Ids :
              \/ Dispatch(r, d) /\ Did(<<"Dispatch", r, d>>)
              \/ Forget(r, d) /\ Did(<<"Forget", r, d>>)
              \/ Register(r, d) /\ Did(<<"Register", r, d>>)
              \/ SetRunning(r, d) /\ Did(<<"SetRunning", r, d>>)
              \/ Ask(r, d) /\ Did(<<"Ask", r, d>>)
              \/ Fail(r, d) /\ Did(<<"Fail", r, d>>)
              \/ Complete(r, d) /\ Did(<<"Complete", r, d>>)
              \/ GiveUp(r, d) /\ Did(<<"GiveUp", r, d>>)
              \/ Finish(r, d) /\ Did(<<"Finish", r, d>>)
    \/ Restart /\ Did(<<"Restart">>)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Finished(r) == record[r].finish # "none"
Going(d) == d.at \in {"asks", "executes"}

TypeOK ==
    /\ \A k \in Runs : entry[k].run \in {0} \cup Runs
    /\ \A r \in Runs : /\ row[r].state \in {"none", "pending", "running", "complete"}
                       /\ record[r].finish \in {"none", "succeeded", "canceled", "settled"}
                       /\ executing[r] \in {0} \cup Ids

(* The entry names a run until that is finished, and then no more. *)
EntryIsTheRun == \A r \in Runs : Live(r) <=> record[r].started /\ ~Finished(r)

FinishedOnce == "finishes a run twice" \notin wrong
NoneRunAgain == "runs a recorded transition" \notin wrong
OneAtATime == \A r \in Runs : Cardinality({d \in Ids : Going(dispatch[r][d])}) <= 1

(* A dispatch executes only what nobody has gone on with since it read the record. *)
StaleRunsNothing == "executes from an old record" \notin wrong

(* A run that a cancel settled, or that is finished, is executed no more. *)
SettledRunsNothing == {"executes a settled run", "executes a finished run"} \cap wrong = {}

(* A settle runs no finalizers, so it takes only a run that never started. *)
StartedIsNotSettled == "settles a run that started" \notin wrong

(* Cancel and Wait know a run by its row. So one that a dispatch waits with, or executes, has one. *)
WaitingHasItsRow ==
    \A r \in Runs : \A d \in Ids :
        Live(r) /\ dispatch[r][d].at \in {"waits", "registered", "asks", "executes"} /\ executing[r] \in {0, d}
        => row[r].state # "none"

(* Once a cancel is taken, no execution that begins after it goes on with a transition, if its dispatch waited. *)
Ignores(r, d) == r \in accepted /\ dispatch[r][d].at = "executes" /\ Left(r, d) /\ ~dispatch[r][d].halted
AcceptedIsKept == \A r \in Runs : \A d \in Ids : dispatch[r][d].waited => ~Ignores(r, d)

(* This does not hold, and boltrow.md says when: a run's own Start dispatches it at once, and does not ask. *)
AcceptedIsKeptAtOnce == \A r \in Runs : \A d \in Ids : ~Ignores(r, d)
=============================================================================
