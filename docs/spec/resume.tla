------------------------------- MODULE resume -------------------------------
(* What a run's record says of its transitions, and what the next owner does with it: a run is executed, its
   owner stops or loses it at any point, and another goes on from the manifest. resume.md says how to run it,
   what the properties mean and what is left out.

   It stands alone. How a run is claimed, and that a registration is dead before another takes it, is
   fsm.tla's to check. Here a run may be claimed at any moment, and what matters of an owner is its lease epoch.
   So an execution is named by that: exec[e] is the one that lease epoch e began. One that has lost its run
   goes on until a write of it is refused, or takes no further step, which is a crash.

   A step is one storage request, or one body. A compare-and-swap that is answered is one step with the read
   before it, as in fsm.tla. *)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Transitions,        \* how many a run has. They are numbered from 1
    Repeats,            \* the ones that are repeated (RepeatWhile), as a set
    Iterations,         \* how often each of those is, before its predicate says that it is done
    MaxLease,           \* the highest lease epoch: how many executions there may be
    MaxUnanswered,      \* writes that storage does not answer
    Halts,              \* whether a body may halt the run: an abort, or a cancel that reached it
    TooLarge,           \* the transitions whose COMPLETE storage refuses for good
    RetryRefused,       \* whether storage may refuse a COMPLETE that is sent again, for good, after an attempt that
                        \* it did not answer
    Cancels,            \* whether an operator may cancel the run, which is accepted before any execution hears of it
    Removable,          \* the steps that the definition of a later build may lack, by number. The finisher is Finisher
    Unfixed,            \* the executions, by lease epoch, that are of a build that stands in for a finisher it lacks
                        \* as for any other transition (missing, fsm.go)
    Gone,               \* what the other builds do with a run whose finisher they lack: "current" ends it with the
                        \* finalizers of their own definition, "none" with no finalizers, and "refuse" leaves it
    Broken              \* rules that are not kept, for the configurations that must fail

VARIABLES
    manifest,           \* runs/<version>, as far as it tells of progress
    events,             \* the event objects, each written once
    exec,               \* the execution of each lease epoch
    flying,             \* unanswered writes of the manifest that have not landed
    unanswered,         \* how many writes there have been that nobody answered
    applied,            \* the events that the manifest took in, in that order: the run's record
    dropped,            \* the COMPLETEs whose execution went on without knowing that they were recorded
    ran,                \* the bodies that ran: which execution, transition and iteration
    skipped,            \* the transitions that an execution stood in for, since its definition lacks them
    asked,              \* the lease epoch at which a cancel was accepted, or 0: the sentinel, cancel/<version>, or
                        \* on BoltDB requested_halt of the ACTIVE entry
    heard,              \* the executions whose context a cancel has ended
    unheard,            \* the executions whose finisher began without a cancel that had been accepted
    wrong,              \* what was done that may not be, by name
    step                \* the last action, for TLC to print and not part of the state (State)

Progress == <<manifest, events, exec, flying, unanswered, applied, dropped, ran, skipped, wrong>>
cancel == <<asked, heard, unheard>>
State == <<Progress, cancel>>
vars == <<State, step>>
Did(what) == step' = what

-----------------------------------------------------------------------------
(* A place is a transition and the index of an iteration. A repeated transition has one more place than it
   has iterations: there its predicate says that it is done, and no body runs. *)
Place(t, i) == [t |-> t, i |-> i]
HasBody(p) == p.t \notin Repeats \/ p.i < Iterations
Places == {Place(t, i) : t \in 1..Transitions, i \in 0..Iterations} \
          {Place(t, i) : t \in (1..Transitions) \ Repeats, i \in 1..Iterations}
Bodies == {p \in Places : HasBody(p)}
Before(p, q) == p.t < q.t \/ (p.t = q.t /\ p.i < q.i)

(* The finisher is a step of the run too, and START records its name with those of the transitions. *)
Finisher == Transitions + 1

After(p) == IF p.t \in Repeats /\ HasBody(p) THEN Place(p.t, p.i + 1) ELSE Place(p.t + 1, 0)

(* An event is of its place, and of the execution that wrote it. A COMPLETE of an iteration counts it
   (iterations_completed); one of a predicate that is done, or of a transition that is not repeated, counts
   none. *)
Event(kind, e, p) == [kind |-> kind, lease |-> e, at |-> p]
Counts(p) == IF p.t \in Repeats /\ HasBody(p) THEN p.i + 1 ELSE 0

None == [t |-> 0, by |-> 0]      \* no outcome recorded: the run succeeded, or goes on

NoExec == [at |-> "none", place |-> Place(0, 0), halt |-> None, lacks |-> {}]

-----------------------------------------------------------------------------
(* The manifest, and what it folds an event into (appendMidRun, commitFinish).
     owner       the lease epoch of its owner, or 0 when it was given back
     lease       the lease epoch, which outlives the owner
     completed   completed_states, each named once
     counts      iterations, only of a transition that is not done
     outcome     error, halt_kind and error_state. Here it is where the run halted, and which execution said so
     end         end_event_key: the execution whose FINISH won
     writes      how often it was written. No value of it comes back *)

NextOf(m) ==    \* resumeAt (store.go)
    IF m.completed = <<>> THEN Place(1, 0)
    ELSE LET last == m.completed[Len(m.completed)] IN
         IF m.counts[last] # 0 /\ "resume-past-iterations" \notin Broken
         THEN Place(last, m.counts[last]) ELSE Place(last + 1, 0)

Fold(m, event, halt) ==
    CASE event.kind = "FINISH" ->
           [m EXCEPT !.status = "finished", !.end = event.lease, !.writes = @ + 1,
                     !.outcome = IF halt = None THEN @ ELSE halt]
      [] OTHER ->
           [m EXCEPT !.writes = @ + 1,
                     !.completed = IF \E k \in 1..Len(@) : @[k] = event.at.t THEN @ ELSE Append(@, event.at.t),
                     !.counts[event.at.t] = IF event.kind = "COMPLETE" THEN Counts(event.at) ELSE @,
                     !.outcome = IF event.kind = "CANCEL" THEN halt ELSE @]

Init ==
    /\ manifest = [status |-> "live", owner |-> 0, lease |-> 0, completed |-> <<>>,
                   counts |-> [t \in 1..Finisher |-> 0], outcome |-> None, end |-> 0, writes |-> 0]
    /\ events = {}
    /\ exec = [e \in 1..MaxLease |-> NoExec]
    /\ flying = {}
    /\ unanswered = 0
    /\ applied = <<>>
    /\ dropped = {}
    /\ ran = {}
    /\ skipped = {}
    /\ asked = 0
    /\ heard = {}
    /\ unheard = {}
    /\ wrong = {}
    /\ step = <<"Init">>

Wrong(names) == wrong' = wrong \cup names
At(e, where) == exec' = [exec EXCEPT ![e].at = where]
Unanswered == unanswered < MaxUnanswered /\ unanswered' = unanswered + 1

(* checkFence. *)
Ours(e) == manifest.status = "live" /\ manifest.owner = e /\ manifest.lease = e

-----------------------------------------------------------------------------
(* A claim, and what it resumes from: the manifest that its own write left (claimReserved, manifestResource,
   remaining). The owner before it is dead, or gave the run back. *)

(* Whether execution e has something in the place of its finisher that is none (missing, whose finishes is false). *)
StandsIn(e, lacks) == Finisher \in lacks /\ e \in Unfixed

(* Where an execution goes that has only its finisher left. To one without a finisher that is a step like another,
   which runs nothing and is recorded as done. A run that has halted skips it, as it does the rest. After it there is
   nothing, and the run loop returns. *)
Ending(e, x) ==
    CASE ~StandsIn(e, x.lacks) -> [x EXCEPT !.at = "finalizers"]
      [] x.halt = None /\ x.place.t < Finisher -> [x EXCEPT !.at = "body", !.place = Place(Finisher, 0)]
      [] x.halt = None /\ x.place.t = Finisher /\ x.at = "claimed" -> [x EXCEPT !.at = "body"]
      [] OTHER -> [x EXCEPT !.at = "returned"]

(* resumeAt goes by the record. One that has the finisher as done leaves nothing, whatever the definition has. *)
NothingLeft(e, m) ==
    /\ \E k \in 1..Len(m.completed) : m.completed[k] = Finisher
    /\ e \in Unfixed \/ "recorded-finisher-is-done" \in Broken

Resumed(e, m, lacks) ==
    LET p == NextOf(m)
        x == [at |-> "claimed", place |-> p, lacks |-> lacks,
              halt |-> IF "outcome-ignored" \in Broken THEN None ELSE m.outcome]
        y == IF p.t > Transitions \/ x.halt # None THEN Ending(e, x) ELSE [x EXCEPT !.at = "body"] IN
    IF NothingLeft(e, m) THEN [x EXCEPT !.at = "returned"]
    ELSE IF Finisher \in lacks /\ e \notin Unfixed /\ Gone = "refuse" THEN [x EXCEPT !.at = "refuses"]
    ELSE IF y.at = "body" /\ Cancels /\ m.lease # 0 /\ "takes-over-unasked" \notin Broken THEN [y EXCEPT !.at = "asks"]
    ELSE y

(* The first execution is of the build that started the run, and lacks nothing. A run that another build claims first
   is one whose first owner stopped before it did anything. *)
Lacks(e) == IF e = 1 THEN {{}} ELSE SUBSET Removable

RECURSIVE FoldAll(_, _)
FoldAll(m, record) == IF record = <<>> THEN m ELSE FoldAll(Fold(m, Head(record), None), Tail(record))

(* What a read before the claim may have seen: the record as it was earlier. *)
Earlier(m) == {FoldAll([m EXCEPT !.completed = <<>>, !.counts = [t \in 1..Finisher |-> 0]],
                       SubSeq(applied, 1, k)) : k \in 0..Len(applied)}

(* On BoltDB an execution is a dispatch, and one may have been queued with what the record said earlier. It starts
   once the one before it has returned (register), and SetRunning refuses it if more has been recorded since. The
   rules broken: it does not, or it goes by the transitions recorded and not by their iterations. *)
Snapshots(m) ==
    LET returned == \A d \in 1..m.lease : exec[d].at = "stopped" IN
    CASE "resume-from-earlier-read" \in Broken -> Earlier(m)
      [] "stale-dispatch" \in Broken /\ returned -> Earlier(m)
      [] "iterations-uncounted" \in Broken /\ returned -> {s \in Earlier(m) : s.completed = m.completed}
      [] OTHER -> {m}

Claim ==
    /\ manifest.status = "live"
    /\ manifest.lease < MaxLease
    /\ LET e == manifest.lease + 1 IN
       /\ manifest' = [manifest EXCEPT !.owner = e, !.lease = e, !.writes = @ + 1]
       /\ \E m \in Snapshots(manifest), lacks \in Lacks(e) :
            exec' = [exec EXCEPT ![e] = Resumed(e, m, lacks)]
    /\ UNCHANGED <<events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

-----------------------------------------------------------------------------
(* The run loop: iterate, execute (fsm.go), the repeat gate (repeat.go) and the canceller (interceptor.go).

   A body that fails is tried again in place, and is one step here however often. *)

Recorded(p, by) == \E k \in 1..Len(applied) :
    applied[k].kind # "FINISH" /\ applied[k].at = p /\ applied[k].lease \in by

(* #151, #152: a run that another execution had, and that has a transition left, is asked for an accepted cancel
   before that runs (applyRecordedCancel). The question is put until it is answered. The rule broken: a read that
   failed is taken for none. *)
Ask(e) ==
    /\ exec[e].at = "asks"
    /\ \/ exec' = [exec EXCEPT ![e] = IF asked = 0 THEN [@ EXCEPT !.at = "body"]
                                    ELSE Ending(e, [@ EXCEPT !.halt = [t |-> exec[e].place.t, by |-> e]])]
       \/ "unread-is-none" \in Broken /\ At(e, "body")
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* An accepted cancel ends the context of an execution (sweepCancellations, cancelRunning). A handler that it
   reaches may return an error, and halts, or ignore it. *)
Hear(e) ==
    /\ asked # 0
    /\ e \notin heard
    /\ exec[e].at \in {"body", "event", "record"}
    /\ heard' = heard \cup {e}
    /\ UNCHANGED <<Progress, asked, unheard>>

MayHalt == Halts \/ asked # 0

(* No body runs, and no predicate, on a context that has ended (newTransition, gate.run). *)
BodyRefused(e) ==
    /\ exec[e].at = "body"
    /\ e \in heard
    /\ exec' = [exec EXCEPT ![e].at = "event", ![e].halt = [t |-> exec[e].place.t, by |-> e]]
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

Body(e) ==
    LET p == exec[e].place IN
    /\ exec[e].at \in {"body", "refused"}
    /\ e \notin heard
    /\ p.t \notin exec[e].lacks
    /\ \E halt \in IF MayHalt THEN {TRUE, FALSE} ELSE {FALSE} :
         exec' = [exec EXCEPT ![e].at = "event",
                              ![e].halt = IF halt /\ HasBody(p) THEN [t |-> p.t, by |-> e] ELSE None]
    /\ ran' = IF HasBody(p) THEN ran \cup {<<e, p>>} ELSE ran
    /\ Wrong( (IF HasBody(p) /\ Recorded(p, 1..e) THEN {"ran a recorded body"} ELSE {})
         \cup (IF <<e, p>> \in ran THEN {"ran a body twice"} ELSE {})
         \cup (IF exec[e].at = "refused" THEN {"ran after it was refused"} ELSE {})
         \cup (IF manifest.lease = e /\ manifest.outcome # None THEN {"ran past a halt"} ELSE {}))
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, skipped>>

(* missing: the definition lacks the transition, so nothing runs, and it is recorded as done, all its iterations
   with it. *)
LastOf(t) == Place(t, IF t \in Repeats THEN Iterations ELSE 0)
Skip(e) ==
    /\ exec[e].at = "body"
    /\ e \notin heard
    /\ exec[e].place.t \in exec[e].lacks
    /\ exec' = [exec EXCEPT ![e].at = "event", ![e].place = LastOf(@.t)]
    /\ skipped' = skipped \cup {<<e, exec[e].place.t>>}
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, wrong>>

EventOf(e) == Event(IF exec[e].halt # None THEN "CANCEL" ELSE "COMPLETE", e, exec[e].place)

(* appendMidRun puts the event, and then writes the manifest. *)
Refused(e) == exec[e].place.t \in TooLarge /\ exec[e].halt = None

PutEvent(e) ==
    /\ exec[e].at = "event"
    /\ ~Refused(e)
    /\ events' = IF "manifest-first" \in Broken THEN events ELSE events \cup {EventOf(e)}
    /\ At(e, "record")
    /\ UNCHANGED <<manifest, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* Where the execution goes once its event is recorded, or not known to be. A cancel that the handler ignored halts
   the run then, unless that was the end of its last transition: the record says that it succeeded, as it would to
   whoever resumed it (execute). The rule broken is #143 as it was at cfb9a17. *)
GoOn(e, x) ==
    LET p == After(x.place)
        unseen == StandsIn(e, x.lacks) \/ ("stand-in-is-not-seen" \in Broken /\ Finisher \in x.lacks)
        over == p.t > Transitions /\ ~unseen /\ "cancel-after-the-end" \notin Broken IN
    IF x.halt = None /\ e \in heard /\ ~over
    THEN Ending(e, [x EXCEPT !.halt = [t |-> x.place.t, by |-> e]])
    ELSE IF x.halt # None \/ p.t > Transitions THEN Ending(e, x)
    ELSE [x EXCEPT !.at = "body", !.place = p]
Onward(e) == GoOn(e, exec[e])

(* What becomes of an append that storage did not confirm: it is sent again under the same key, for as long as the run
   is the execution's (recordEnd). The rules broken: the body is run again with it, or the execution goes on with its
   record lacking the event, as the code did before #143. *)
Unconfirmed(e, again) ==
    CASE "append-tried-again" \in Broken -> At(e, "body") /\ UNCHANGED dropped
      [] "goes-on-unrecorded" \in Broken -> /\ dropped' = dropped \cup {EventOf(e).at}
                                            /\ exec' = [exec EXCEPT ![e] = Onward(e)]
      [] OTHER -> At(e, again) /\ UNCHANGED dropped

(* The event was not put, or nobody knows. *)
PutEventFails(e) ==
    /\ exec[e].at = "event"
    /\ Unanswered
    /\ \E there \in {TRUE, FALSE} : events' = IF there THEN events \cup {EventOf(e)} ELSE events
    /\ Unconfirmed(e, "event")
    /\ UNCHANGED <<manifest, flying, applied, ran, skipped, wrong>>

MayRecord(e) ==
    \/ Ours(e)
    \/ "unfenced-complete" \in Broken /\ manifest.status = "live"

(* The manifest names this event already, by an append that was not answered. *)
IsLatest(e) == applied # <<>> /\ applied[Len(applied)] = EventOf(e)

(* The CANCEL's own write finds that the COMPLETE it stands in for was taken in after all (errReplacedRecorded). *)
CompleteWasRecorded(e) ==
    /\ RetryRefused
    /\ applied # <<>> /\ applied[Len(applied)] = Event("COMPLETE", e, exec[e].place)
    /\ {"refusal-is-final", "asks-only-once"} \cap Broken = {}

FoundRecorded(e) ==
    /\ exec[e].at = "record"
    /\ Ours(e)
    /\ IsLatest(e)
    /\ "records-again" \notin Broken
    /\ exec' = [exec EXCEPT ![e] = Onward(e)]
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

Record(e) ==
    /\ exec[e].at = "record"
    /\ MayRecord(e)
    /\ ~IsLatest(e) \/ "records-again" \in Broken
    /\ exec[e].halt = None \/ ~CompleteWasRecorded(e)
    /\ manifest' = Fold(manifest, EventOf(e), exec[e].halt)
    /\ applied' = Append(applied, EventOf(e))
    /\ exec' = [exec EXCEPT ![e] = Onward(e)]
    /\ UNCHANGED <<events, flying, unanswered, dropped, ran, skipped, wrong>>

(* The write of the manifest is sent, and not answered. *)
RecordUnanswered(e) ==
    /\ exec[e].at = "record"
    /\ MayRecord(e)
    /\ ~IsLatest(e)
    /\ exec[e].halt = None \/ ~CompleteWasRecorded(e)
    /\ Unanswered
    /\ flying' = flying \cup {[expect |-> manifest, new |-> Fold(manifest, EventOf(e), exec[e].halt),
                               event |-> EventOf(e)]}
    /\ Unconfirmed(e, "record")
    /\ UNCHANGED <<manifest, events, applied, ran, skipped, wrong>>

(* Another has the run, or it is finished: ErrLeaseLost, errRunSettled. The execution stops. *)
RecordRefused(e) ==
    /\ exec[e].at = "record"
    /\ ~MayRecord(e)
    /\ exec' = [exec EXCEPT ![e] =
         IF "refusal-ignored" \in Broken /\ Onward(e).at = "body" THEN [Onward(e) EXCEPT !.at = "refused"]
         ELSE [@ EXCEPT !.at = "stopped"]]
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* an operator's cancel that arrives while the end of a transition is being recorded waits for that. The
   finalizers are next, and the FINISH carries the cancel. *)
CancelWaits(e) ==
    /\ Halts
    /\ exec[e].at = "body"
    /\ applied # <<>> /\ applied[Len(applied)].lease = e
    /\ exec' = [exec EXCEPT ![e] = Ending(e, [@ EXCEPT !.halt = [t |-> exec[e].place.t, by |-> e]])]
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* storage refuses the COMPLETE for good. The run halts there, and a CANCEL is recorded in place of the
   COMPLETE (haltOnRefusal). *)
CancelInstead(e) ==
    /\ exec[e].at = "event"
    /\ Refused(e)
    /\ exec' = [exec EXCEPT ![e].halt = [t |-> exec[e].place.t, by |-> e]]
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* An attempt was not answered, and may have been taken in or may yet be. The next is refused where it puts the
   event again, before it has read the manifest. The first alternative is not needed to break refusal-is-final, and
   without it that is broken by the steps that a review of #143 gave. *)
Tried(e) ==
    \/ \E w \in flying : w.event = EventOf(e) /\ "refusal-is-final" \notin Broken
    \/ IsLatest(e)

(* A refusal stands only once a read of the manifest does not find the event there (confirmRefusal). *)
RetryIsRefused(e) ==
    /\ RetryRefused
    /\ exec[e].at = "record"
    /\ exec[e].halt = None
    /\ Tried(e)
    /\ exec' = [exec EXCEPT ![e] =
         IF IsLatest(e) /\ Ours(e) /\ "refusal-is-final" \notin Broken THEN Onward(e)
         ELSE [@ EXCEPT !.at = "event", !.halt = [t |-> exec[e].place.t, by |-> e]]]
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

FoundCompleted(e) ==
    /\ exec[e].at = "record"
    /\ exec[e].halt # None
    /\ Ours(e)
    /\ CompleteWasRecorded(e)
    /\ exec' = [exec EXCEPT ![e] = GoOn(e, [exec[e] EXCEPT !.halt = None])]
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* The CANCEL is refused too. The run is given back with no FINISH (giveUp). *)
GiveUp(e) ==
    /\ exec[e].at = "event"
    /\ exec[e].place.t \in TooLarge \/ RetryRefused
    /\ exec[e].halt # None
    /\ manifest' = IF Ours(e) THEN [manifest EXCEPT !.owner = 0, !.writes = @ + 1] ELSE manifest
    /\ At(e, "stopped")
    /\ UNCHANGED <<events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* The build lacks the finisher, and leaves the run to one that has it. *)
HandBack(e) ==
    /\ exec[e].at = "refuses"
    /\ manifest' = IF Ours(e) THEN [manifest EXCEPT !.owner = 0, !.writes = @ + 1] ELSE manifest
    /\ At(e, "stopped")
    /\ UNCHANGED <<events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

-----------------------------------------------------------------------------
(* FINISH: the finisher runs the finalizers, and then appendFinish. *)

Finalize(e) ==
    /\ exec[e].at = "finalizers"
    /\ events' = events \cup {Event("FINISH", e, Place(0, 0))}
    /\ At(e, "finish")
    /\ unheard' = IF asked # 0 /\ exec[e].halt = None THEN unheard \cup {e} ELSE unheard
    /\ UNCHANGED <<manifest, flying, unanswered, applied, dropped, ran, skipped, wrong, asked, heard>>

FinishEvent(e) == Event("FINISH", e, Place(0, 0))

Finish(e) ==
    /\ exec[e].at = "finish"
    /\ Ours(e)
    /\ manifest' = Fold(manifest, FinishEvent(e), exec[e].halt)
    /\ applied' = Append(applied, FinishEvent(e))
    /\ At(e, "finished")
    /\ UNCHANGED <<events, flying, unanswered, dropped, ran, skipped, wrong>>

(* Somebody's FINISH was first, or another has the run. *)
FinishRefused(e) ==
    /\ exec[e].at = "finish"
    /\ ~Ours(e)
    /\ At(e, IF "wins-by-status" \in Broken /\ manifest.status = "finished" THEN "finished" ELSE "stopped")
    /\ UNCHANGED <<manifest, events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

FinishUnanswered(e) ==
    /\ exec[e].at = "finish"
    /\ Ours(e)
    /\ Unanswered
    /\ flying' = flying \cup {[expect |-> manifest, new |-> Fold(manifest, FinishEvent(e), exec[e].halt),
                               event |-> FinishEvent(e)]}
    /\ At(e, "reconcile")
    /\ UNCHANGED <<manifest, events, applied, dropped, ran, skipped, wrong>>

(* reconcileFinish: its own FINISH is what the manifest names, or the run is given back, or it is another's. *)
Reconcile(e) ==
    /\ exec[e].at = "reconcile"
    /\ manifest' = IF Ours(e) /\ "unconfirmed-is-lost" \notin Broken
                   THEN [manifest EXCEPT !.owner = 0, !.writes = @ + 1] ELSE manifest
    /\ At(e, IF manifest.status = "finished" /\ manifest.end = e THEN "finished" ELSE "stopped")
    /\ UNCHANGED <<events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

(* Storage does not answer the release. The execution is told that it lost, and the release is sent until it is
   answered (freeSlot, resendRelease). The flip may land before that. *)
ReleaseUnanswered(e) ==
    /\ exec[e].at = "reconcile"
    /\ Unanswered
    /\ At(e, "releasing")
    /\ UNCHANGED <<manifest, events, flying, applied, dropped, ran, skipped, wrong>>

ReleaseAgain(e) ==
    /\ exec[e].at = "releasing"
    /\ manifest' = IF Ours(e) THEN [manifest EXCEPT !.owner = 0, !.writes = @ + 1] ELSE manifest
    /\ At(e, IF manifest.status = "finished" /\ manifest.end = e THEN "won unknown" ELSE "stopped")
    /\ UNCHANGED <<events, flying, unanswered, applied, dropped, ran, skipped, wrong>>

-----------------------------------------------------------------------------
Land(w) ==
    /\ w \in flying
    /\ flying' = flying \ {w}
    /\ IF manifest = w.expect \/ ("complete-without-if-match" \in Broken /\ w.event.kind # "FINISH")
       THEN manifest' = w.new /\ applied' = Append(applied, w.event)
       ELSE UNCHANGED <<manifest, applied>>
    /\ UNCHANGED <<events, exec, unanswered, dropped, ran, skipped, wrong>>

(* requestCancel: it is durable, and the caller has been told that it is taken. One of a run that no execution has
   begun settles it, which is queue.tla's to check. *)
Cancel ==
    /\ Cancels
    /\ asked = 0
    /\ manifest.status = "live"
    /\ manifest.lease # 0
    /\ asked' = manifest.lease
    /\ UNCHANGED <<Progress, heard, unheard>>

Moves ==
    \/ Claim /\ Did(<<"Claim", manifest.lease + 1>>)
    \/ \E e \in 1..MaxLease :
         \/ Body(e) /\ Did(<<IF HasBody(exec[e].place) THEN "Body" ELSE "RepeatDone", e,
                             exec[e].place.t, exec[e].place.i>>)
         \/ Skip(e) /\ Did(<<"Skip", e, exec[e].place.t>>)
         \/ HandBack(e) /\ Did(<<"HandBack", e>>)
         \/ PutEvent(e) /\ Did(<<"PutEvent", e, exec[e].place.t, exec[e].place.i>>)
         \/ PutEventFails(e) /\ Did(<<"PutEventFails", e, exec[e].place.t, exec[e].place.i>>)
         \/ Record(e) /\ Did(<<"Record", e, exec[e].place.t, exec[e].place.i>>)
         \/ RecordUnanswered(e) /\ Did(<<"RecordUnanswered", e, exec[e].place.t, exec[e].place.i>>)
         \/ RecordRefused(e) /\ Did(<<"RecordRefused", e, exec[e].place.t, exec[e].place.i>>)
         \/ FoundRecorded(e) /\ Did(<<"FoundRecorded", e, exec[e].place.t, exec[e].place.i>>)
         \/ Ask(e) /\ Did(<<"Ask", e>>)
         \/ BodyRefused(e) /\ Did(<<"BodyRefused", e, exec[e].place.t, exec[e].place.i>>)
         \/ CancelWaits(e) /\ Did(<<"CancelWaits", e>>)
         \/ GiveUp(e) /\ Did(<<"GiveUp", e, exec[e].place.t, exec[e].place.i>>)
         \/ RetryIsRefused(e) /\ Did(<<"RetryIsRefused", e, exec[e].place.t, exec[e].place.i>>)
         \/ FoundCompleted(e) /\ Did(<<"FoundCompleted", e, exec[e].place.t, exec[e].place.i>>)
         \/ CancelInstead(e) /\ Did(<<"CancelInstead", e, exec[e].place.t, exec[e].place.i>>)
         \/ Finish(e) /\ Did(<<"Finish", e>>)
         \/ FinishRefused(e) /\ Did(<<"FinishRefused", e>>)
         \/ FinishUnanswered(e) /\ Did(<<"FinishUnanswered", e>>)
         \/ Reconcile(e) /\ Did(<<"Reconcile", e>>)
         \/ ReleaseUnanswered(e) /\ Did(<<"ReleaseUnanswered", e>>)
         \/ ReleaseAgain(e) /\ Did(<<"ReleaseAgain", e>>)
    \/ \E w \in flying : Land(w) /\ Did(<<"Land", w.event.kind, w.event.lease>>)

Next ==
    \/ Moves /\ UNCHANGED cancel
    \/ \E e \in 1..MaxLease : Finalize(e) /\ Did(<<"Finalize", e>>)
    \/ \E e \in 1..MaxLease : Hear(e) /\ Did(<<"Hear", e>>)
    \/ Cancel /\ Did(<<"Cancel">>)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ manifest.status \in {"live", "finished"}
    /\ manifest.owner \in {0, manifest.lease}
    /\ \A e \in 1..MaxLease :
         /\ exec[e].at \in {"none", "asks", "body", "refused", "event", "record", "finalizers", "finish", "reconcile",
                            "releasing", "finished", "won unknown", "stopped", "refuses", "returned"}
         /\ exec[e].lacks \subseteq 1..Finisher
         /\ (exec[e].at = "none") = (e > manifest.lease)

IsProgress(k) == applied[k].kind # "FINISH"
Finished == manifest.status = "finished"

(* A transition, or an iteration of one, is recorded once. *)
RecordedOnce ==
    \A j, k \in 1..Len(applied) :
        IsProgress(j) /\ IsProgress(k) /\ applied[j].at = applied[k].at => j = k

(* An event the manifest took in was written before that. *)
RecordedEventExists == \A k \in 1..Len(applied) : applied[k] \in events

(* What is recorded is recorded by the execution that has the run, and nothing recorded is undone. *)
RecordOnlyGrows ==
    [][ /\ applied' # applied => applied'[Len(applied')].lease = manifest.lease
        /\ manifest'.lease >= manifest.lease
        /\ Len(manifest'.completed) >= Len(manifest.completed)
        /\ SubSeq(manifest'.completed, 1, Len(manifest.completed)) = manifest.completed
        /\ Finished => manifest' = manifest ]_<<manifest, applied>>

(* No body runs before every one that comes before it has run, in this execution or an earlier one. One of a transition
   that a definition lacked may not have, once that is recorded. *)
StoodInFor(p) == \E x \in skipped : x[2] = p.t /\ Recorded(LastOf(p.t), {x[1]})
NoneSkipped ==
    \A x \in ran : \A p \in Bodies :
        Before(p, x[2]) => StoodInFor(p) \/ \E y \in ran : y[2] = p /\ y[1] <= x[1]

(* An execution runs no body that was recorded when it took the run, or that it recorded, and none twice. *)
NoneRunAgain == "ran a recorded body" \notin wrong
OncePerExecution == "ran a body twice" \notin wrong
RefusalStops == "ran after it was refused" \notin wrong
HaltIsFinal == "ran past a halt" \notin wrong

(* One FINISH is the run's. Whoever is told that its FINISH won is the one the manifest names, and the one it
   names is not told that it lost once its release is confirmed. *)
FinishedOnce ==
    /\ \A j, k \in 1..Len(applied) : ~IsProgress(j) /\ ~IsProgress(k) => j = k
    /\ \A e \in 1..MaxLease : exec[e].at = "finished" => Finished /\ manifest.end = e
WinnerIsTold == Finished => exec[manifest.end].at # "stopped"

(* A run that succeeded ran every body, and recorded each. Under goes-on-unrecorded it may lack those whose recording
   storage did not confirm. *)
FinishedAfterLast ==
    Finished /\ manifest.outcome = None =>
        /\ \A p \in Bodies : StoodInFor(p) \/ \E x \in ran : x[2] = p
        /\ \A p \in Places : Recorded(p, 1..MaxLease) \/ p \in dropped \/ StoodInFor(p)

(* The outcome is the one that the execution which finished the run had computed, or resumed with. *)
OutcomeIsTheFinishers == Finished => manifest.outcome = exec[manifest.end].halt

(* The record decides: a run whose last transition was recorded as done ends with its own outcome, whichever execution
   finishes it and whatever has reached that one. *)
LastPlace == LastOf(Transitions)
LastIsDone == \E k \in 1..Len(applied) : applied[k].kind = "COMPLETE" /\ applied[k].at = LastPlace
RecordDecides == Finished => (manifest.outcome = None <=> LastIsDone)

(* #151, #152: a cancel that was accepted before an execution took the run is not lost if that had a transition left. *)
RecordedSome(e) == \E k \in 1..Len(applied) : IsProgress(k) /\ applied[k].lease = e
KeptByTheNextOwner ==
    Finished /\ manifest.outcome = None /\ asked # 0 /\ asked < manifest.end => ~RecordedSome(manifest.end)

(* A run that succeeded has the COMPLETE of every transition in its record. *)
EveryCompleteIsRecorded ==
    Finished /\ manifest.outcome = None => \A p \in Places : Recorded(p, 1..MaxLease) \/ StoodInFor(p)

-----------------------------------------------------------------------------
(* A change of the definition between owners.

   An execution that returns has recorded the run's FINISH or was stopped. "returned" is where the run loop has nothing
   left and did neither: nobody executes the run, its owner keeps the lease, and Wait hangs. *)
ReturnsForAReason == \A e \in 1..MaxLease : exec[e].at # "returned"
FixedReturnsForAReason == \A e \in 1..MaxLease : exec[e].at = "returned" => e \in Unfixed

(* A build that has the whole definition can end the run, whatever others did before. *)
WholeDefinitionEndsIt == \A e \in 1..MaxLease : exec[e].lacks = {} => exec[e].at # "returned"

(* No record says that every step is done, the finisher among them, of a run that is not finished. *)
OnlyAFinishEndsIt == Finished \/ \A k \in 1..Len(manifest.completed) : manifest.completed[k] # Finisher

(* Which finalizers ran is not a rule of the protocol: what a build does whose definition lacks them is Gone. *)
FinalizersOfItsStart == Finished => Finisher \notin exec[manifest.end].lacks

(* A run that goes on being resumed is finished, if storage answers and no owner stops for good. *)
Executing(e) ==
    \/ Body(e) \/ Skip(e) \/ BodyRefused(e) \/ PutEvent(e) \/ Record(e) \/ RecordRefused(e) \/ HandBack(e)
    \/ Finish(e) \/ FinishRefused(e) \/ Finalize(e)
FairSpec == Spec /\ WF_vars(Claim /\ Next) /\ \A e \in 1..MaxLease : WF_vars(Executing(e) /\ Next)
IsFinished == <>Finished

-----------------------------------------------------------------------------
(* No finalizer runs, and nothing is finished, before the end of every body that the execution ran is recorded. *)
FinalizersAwaitTheRecord ==
    \A e \in 1..MaxLease :
        exec[e].at \in {"finalizers", "finish", "reconcile", "releasing", "finished", "won unknown"} =>
        \A p \in Bodies : <<e, p>> \in ran => Recorded(p, 1..MaxLease)

(* An execution runs again one body at most that an earlier one had run: the one it resumed at. *)
OneRunAgain ==
    \A e \in 1..MaxLease :
        Cardinality({p \in Bodies : <<e, p>> \in ran /\ \E d \in 1..(e-1) : <<d, p>> \in ran}) <= 1

(* These do not hold, and resume.md says what does. check.sh has the steps that show it. *)

NoLoserWins == Finished => exec[manifest.end].at \notin {"releasing", "won unknown", "stopped"}
OneEventEach == \A a, b \in events : a.kind = "COMPLETE" /\ b.kind = "COMPLETE" /\ a.at = b.at => a = b

(* Nor do these: a cancel takes effect when it stops an execution before the last transition is over, and to be
   accepted, or to reach the handler of that one, is not that. The run succeeds though a cancel was accepted before
   its finisher began: at all, where that execution had only the finisher left, and where its context had ended. *)
Unheard == Finished /\ manifest.outcome = None /\ manifest.end \in unheard
AcceptedIsKept == ~Unheard
KeptWhenOnlyFinishing == ~(Unheard /\ asked < manifest.end /\ ~RecordedSome(manifest.end))
HeardIsKept == Finished /\ manifest.outcome = None => manifest.end \notin heard
=============================================================================
