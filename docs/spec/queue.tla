------------------------------- MODULE queue -------------------------------
(* Queue admission: the roster of one queue, the claim that goes through it, re-admission, and the end of a
   node's registration. queue.md says how to run it, what the properties mean and what is left out.

   It extends fsm.tla, whose claims, releases, fencing and registrations are used as they are. A run here is
   one whose queued START is durable and left it without an owner: START itself is fsm.tla's to check. So is
   what follows the flip, and a FINISH here is the flip alone.

   A step is as in fsm.tla. A roster write is a compare-and-swap that every other roster write refuses,
   because each raises the revision (casQueue, objstore_queue.go). So the read before it and the write are
   one step, unless something else than the roster is asked in between. *)
EXTENDS fsm, FiniteSets

CONSTANTS
    Capacity,           \* the queue's limit
    Exclusive,          \* the versions that hold their resource's lock exclusively (Run.stacks), all of one
                        \* resource. The others stack: each has a lock of its own
    Late,               \* whether the entry of a run that a live node holds may be taken for stale
    Cancels,            \* whether runs that wait may be canceled
    Superseded,         \* the nodes whose id another process may register
    Regenerated         \* whether a manifest may become one of another storage generation

VARIABLES
    roster,             \* queues/<name>: its entries
    rosterFlying,       \* roster writes on their way: what each was read as, and what it puts
    token,              \* each node's acquisition of each run, as far as the queue goes
    leaving,            \* each node's entries to give back for runs whose slot it no longer has
    exec,               \* the registration a run's goroutine was begun under, 0 for none
    started,            \* the runs whose manifest says RUNNING
    news,               \* the registration a node has read is over, and has yet to act on, 0 for none
    known,              \* a registration a node goes on with though it has acted on its end: a broken rule's
    other,              \* the nodes whose id another process has registered since
    excused,            \* entries nobody will give back: their holder crashed, or its removal went unanswered
    owed,               \* runs that execute without the entry they had, which was taken for stale
    wrong               \* what was done that may not be, by name

admissions == <<roster, rosterFlying, token, leaving, exec, started, news, known, other, excused, owed, wrong>>
QState == <<State, admissions>>
qvars == <<QState, step>>

(* What fsm.tla has and no step here changes. *)
unused == <<lock, events, entry, markers, history, start, reaping>>

-----------------------------------------------------------------------------
(* An entry is named by its admission's identity (QueueJob.admission). An identity is never used twice, which
   here is that it is none that anything still names. *)

Entry(n, v, k) == <<n, v, k>>
RunOf(e) == e[2]
IDs == 1..4

(* A token's at is
     idle        the node has none
     reserved    a claim pass has the slot, and has yet to be admitted (claimQueued)
     admitted    its entry is on the roster, and its claim is next
     ending      its slot is kept until its entry is given back (leaveUnclaimed, endRelease)
     run         the claim was sent. Whether it is held is the slot's to say (fsm.tla)
     asked       held. A re-admission has read the roster, and then a manifest that names it (stillOurs)
     sent        held. The write that adds its entry is on its way
     check       held. The node's own record is next (checkRegistration)
     giveback    held. The record says that the registration is over
     ceded       being released, and its owner may not be cleared yet. That is asked again (resendRelease),
                 and the entry does not wait for it (endRelease)
     settling    a cancel claimed it, without admission (claimPending)
     unwinding   not held, and its goroutine has yet to return (leaseUnwinding)
   Its id is that of the admission recorded on it, 0 for none (recordAdmission). *)
NoToken == [at |-> "idle", id |-> 0]
Readmitting == {"asked", "sent", "check", "giveback"}

TokenEntry(n, v) == IF token[n][v].id = 0 THEN {} ELSE {Entry(n, v, token[n][v].id)}
InFlight == UNION {w.puts : w \in rosterFlying}

FreshId(n, v) ==
    CHOOSE k \in IDs :
        /\ Entry(n, v, k) \notin roster \cup InFlight \cup leaving[n] \cup TokenEntry(n, v) \cup excused
        /\ \A j \in 1..(k-1) :
             Entry(n, v, j) \in roster \cup InFlight \cup leaving[n] \cup TokenEntry(n, v) \cup excused

Admitted(v) == \E e \in roster : RunOf(e) = v
Room == Cardinality(roster) < Capacity

Held(n, v) == slot[n][v].state = "held"
Ours(n, v) == ~Fenced(n, v)

(* A goroutine at work that no other node may be running beside: its registration is not dead yet. *)
Executing(n, v) == exec[n][v] # 0 /\ ~Dead([node |-> n, epoch |-> exec[n][v]])

(* The entry of a run that a live node is claiming, holding or giving back. A held one's heartbeat is renewed,
   and the others are over within a lease timeout, unless Late says otherwise. Nobody renews the entry of a run
   whose lease was lost, however long its goroutine takes to return. *)
Current(e) ==
    LET n == e[1]
        v == e[2]
    IN
    /\ e \in TokenEntry(n, v)
    /\ token[n][v].at # "unwinding"
    /\ registered[n] # 0
    /\ ~Dead(Me(n))

-----------------------------------------------------------------------------
QInit ==
    /\ Init
    /\ roster = {}
    /\ rosterFlying = {}
    /\ token = [n \in Nodes |-> [v \in Versions |-> NoToken]]
    /\ leaving = [n \in Nodes |-> {}]
    /\ exec = [n \in Nodes |-> [v \in Versions |-> 0]]
    /\ started = {}
    /\ news = [n \in Nodes |-> 0]
    /\ known = [n \in Nodes |-> 0]
    /\ other = {}
    /\ excused = {}
    /\ owed = {}
    /\ wrong = {}

Set(n, v, at, id) == [token EXCEPT ![n][v] = [at |-> at, id |-> id]]
Now(n, v, at) == [token EXCEPT ![n][v].at = at]

(* A roster write that lands, over the tokens as the step leaves them. The revision it raises refuses every
   write that is on its way. A re-admission that was going by the roster as it was begins again (casQueue). *)
Refuse(tokens, puts) ==
    [n \in Nodes |-> [v \in Versions |->
        LET t == tokens[n][v] IN
        CASE t.at = "asked" /\ "readmit-on-belief" \notin Broken -> [t EXCEPT !.at = "run"]
          [] t.at = "sent" /\ Entry(n, v, t.id) \notin puts /\ "no-revision" \notin Broken ->
               [at |-> "run", id |-> 0]
          [] OTHER -> t]]

StillFlying == IF "no-revision" \in Broken THEN rosterFlying ELSE {}

WriteRoster(puts, tokens) ==
    /\ roster' = puts
    /\ rosterFlying' = StillFlying
    /\ token' = Refuse(tokens, puts)

SendRoster(puts) == rosterFlying' = rosterFlying \cup {[expect |-> roster, puts |-> puts]}

Unanswered == unanswered < MaxUnanswered /\ unanswered' = unanswered + 1

(* What the ghosts keep: only what is still there to be named. *)
Excuse(more) == excused' = (excused \cup more) \cap (roster' \cup UNION {w.puts : w \in rosterFlying'})
Wrong(name, when) == wrong' = IF when THEN wrong \cup {name} ELSE wrong

(* An action of a node that has already learned that its registration is over. *)
AfterLoss(n) == registered[n] # 0 /\ registered[n] = known[n]

-----------------------------------------------------------------------------
(* The runs. *)

(* A queued START, whole. Its key carries its version unless it is exclusive (objectStore.lockKey), so an
   exclusive one waits for the lock. That the lock keeps it out is fsm.tla's to check. *)
Submit(v) ==
    /\ runs[v] = Empty
    /\ v \in Exclusive /\ "exclusive-stacks" \notin Broken =>
         \A u \in Exclusive : runs[u].status \notin {"live", "regenerated"}
    /\ runs' = [runs EXCEPT ![v] = Owned(NoOwner, 0)]
    /\ UNCHANGED <<unused, record, registered, slot, flying, unanswered, violated, admissions>>

(* Something rewrites a manifest as one of another storage generation: an operator, or a build that should not
   share the bucket. Nothing in the protocol does. *)
Regenerate(v) ==
    /\ Regenerated
    /\ runs[v].status = "live"
    /\ runs' = [runs EXCEPT ![v].status = "regenerated"]
    /\ UNCHANGED <<unused, record, registered, slot, flying, unanswered, violated, admissions>>

-----------------------------------------------------------------------------
(* The claim of a queued run: claimQueued, admit (objstore_lease.go, objstore_queue.go). *)

SlotFree(n, v) == MayReserve(n, v) /\ token[n][v] = NoToken /\ exec[n][v] = 0

(* mayTake asks the manifest that the scan read, and then the slot is reserved. *)
Reserve(n, v) ==
    /\ SlotFree(n, v)
    /\ Claimable(n, v)
    /\ token' = Now(n, v, "reserved")
    /\ Wrong("after loss", AfterLoss(n))
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed>>

MayAdmit(v) ==
    /\ ~Admitted(v) \/ "second-entry" \in Broken
    /\ Room \/ "over-capacity" \in Broken

Admit(n, v) ==
    /\ token[n][v].at = "reserved"
    /\ MayAdmit(v)
    /\ LET k == FreshId(n, v) IN WriteRoster(roster \cup {Entry(n, v, k)}, Set(n, v, "admitted", k))
    /\ Excuse({})
    /\ UNCHANGED <<State, leaving, exec, started, news, known, other, owed, wrong>>

(* The write went unanswered, and the claim gives back the admission that it may have. *)
AdmitUnanswered(n, v) ==
    /\ token[n][v].at = "reserved"
    /\ MayAdmit(v)
    /\ Unanswered
    /\ LET k == FreshId(n, v) IN
       /\ SendRoster(roster \cup {Entry(n, v, k)})
       /\ token' = Set(n, v, "ending", k)
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, flying, violated, roster, leaving, exec, started,
                   news, known, other, excused, owed, wrong>>

(* The queue is full, or another admission of the run is still on the roster. *)
Refused(n, v) ==
    /\ token[n][v].at = "reserved"
    /\ ~MayAdmit(v)
    /\ token' = Set(n, v, "idle", 0)
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

MayClaim(n, v) == token[n][v].at = "admitted" \/ ("unadmitted-claim" \in Broken /\ token[n][v].at = "reserved")

ClaimQueued(n, v) ==
    /\ MayClaim(n, v)
    /\ Claim(n, v)
    /\ token' = Now(n, v, "run")
    /\ Wrong("after loss", AfterLoss(n))
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed>>

ClaimQueuedUnanswered(n, v) ==
    /\ MayClaim(n, v)
    /\ ClaimUnanswered(n, v)
    /\ token' = Now(n, v, "run")
    /\ Wrong("after loss", AfterLoss(n))
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed>>

(* The slot is kept until the entry is given back. *)
End(n, v) == IF token[n][v].id = 0 \/ "claim-keeps-entry" \in Broken THEN NoToken
             ELSE [token[n][v] EXCEPT !.at = "ending"]

ClaimLost(n, v) ==
    /\ token[n][v].at = "admitted"
    /\ ~Claimable(n, v)
    /\ token' = [token EXCEPT ![n][v] = End(n, v)]
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

ResolveQueued(n, v) ==
    /\ ResolveClaim(n, v)
    /\ token' = IF slot'[n][v] = FreeSlot THEN [token EXCEPT ![n][v] = End(n, v)] ELSE token
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

-----------------------------------------------------------------------------
(* Giving an entry back: leaveQueue. It goes by the entry's identity, and writes the roster even if the entry
   is not there: the write that adds it may be on its way. *)

Without(entries) ==
    IF "leave-by-run" \in Broken
    THEN {e \in roster : ~\E gone \in entries : RunOf(e) = RunOf(gone)}
    ELSE roster \ entries

LeaveRoster(e, tokens) ==
    IF "leave-writes-nothing" \in Broken /\ e \notin roster
    THEN token' = tokens /\ UNCHANGED <<roster, rosterFlying>>
    ELSE WriteRoster(Without({e}), tokens)

MayLeave(n, v) == token[n][v].id # 0 /\ token[n][v].at \in {"ending", "ceded"}
AfterLeaving(n, v) == IF token[n][v].at = "ending" THEN Set(n, v, "idle", 0) ELSE Set(n, v, "ceded", 0)

Leave(n, v) ==
    /\ MayLeave(n, v)
    /\ LeaveRoster(Entry(n, v, token[n][v].id), AfterLeaving(n, v))
    /\ Excuse({})
    /\ UNCHANGED <<State, leaving, exec, started, news, known, other, owed, wrong>>

(* Nothing asks again: the entry goes once it is stale, unless the write lands. *)
LeaveUnanswered(n, v) ==
    /\ MayLeave(n, v)
    /\ Unanswered
    /\ SendRoster(Without({Entry(n, v, token[n][v].id)}))
    /\ token' = AfterLeaving(n, v)
    /\ UNCHANGED roster
    /\ Excuse({Entry(n, v, token[n][v].id)})
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, flying, violated, leaving, exec, started, news,
                   known, other, owed, wrong>>

(* The same for a run whose slot is gone: leaveLost, and cleanUpFinished. *)
LeaveLost(n, e) ==
    /\ e \in leaving[n]
    /\ LeaveRoster(e, token)
    /\ leaving' = [leaving EXCEPT ![n] = @ \ {e}]
    /\ Excuse({})
    /\ UNCHANGED <<State, exec, started, news, known, other, owed, wrong>>

LeaveLostUnanswered(n, e) ==
    /\ e \in leaving[n]
    /\ Unanswered
    /\ SendRoster(Without({e}))
    /\ leaving' = [leaving EXCEPT ![n] = @ \ {e}]
    /\ UNCHANGED <<roster, token>>
    /\ Excuse({e})
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, flying, violated, exec, started, news, known,
                   other, owed, wrong>>

(* reclaimStaleJobs, which any roster write of a claim or a heartbeat does first. A node spares the entries of
   the leases it holds, however late (holdsEntry). *)
Reclaim(n, e) ==
    /\ "no-reclaim" \notin Broken
    /\ registered[n] # 0
    /\ e \in roster
    /\ Late \/ ~Current(e)
    /\ LET own == Held(n, RunOf(e)) /\ e \in TokenEntry(n, RunOf(e)) IN
       /\ ~own \/ "own-entry-reclaimed" \in Broken
       /\ owed' = IF Executing(e[1], e[2]) /\ e \in TokenEntry(e[1], e[2]) /\ ~own
                  THEN owed \cup {<<e[1], e[2]>>} ELSE owed
    /\ WriteRoster(roster \ {e}, token)
    /\ Excuse({})
    /\ UNCHANGED <<State, leaving, exec, started, news, known, other, wrong>>

-----------------------------------------------------------------------------
(* Execution. *)

(* beginExecution and SetRunning. The write is fenced by what the manifest says. Its lost answer is left out:
   the run is then given back (Release), whether or not RUNNING is what the manifest came to say. *)
Dispatch(n, v) ==
    /\ Held(n, v)
    /\ token[n][v].at \notin {"settling", "idle"}
    /\ exec[n][v] = 0
    /\ Ours(n, v) \/ "unfenced-dispatch" \in Broken
    /\ exec' = [exec EXCEPT ![n][v] = registered[n]]
    /\ started' = started \cup {v}
    /\ owed' = IF token[n][v].id # 0 /\ TokenEntry(n, v) \subseteq roster THEN owed ELSE
               IF "unadmitted-claim" \in Broken THEN owed ELSE owed \cup {<<n, v>>}
    /\ wrong' = wrong \cup (IF AfterLoss(n) THEN {"after loss"} ELSE {})
                      \cup (IF AfterLoss(n) /\ n \in other THEN {"after supersession"} ELSE {})
                      \cup (IF Ours(n, v) THEN {} ELSE {"dispatched another's run"})
    /\ UNCHANGED <<State, roster, rosterFlying, token, leaving, news, known, other, excused>>

(* What a node does with the entry of a run whose slot it no longer has, and no goroutine of which runs. *)
LeaveLater(n, v) ==
    leaving' = IF "lost-lease-keeps-entry" \in Broken THEN leaving ELSE [leaving EXCEPT ![n] = @ \cup TokenEntry(n, v)]

EndSlot(n, v) == slot' = [slot EXCEPT ![n][v] = FreeSlot]

(* SetRunning is refused: another node has the run. The slot ends, and the goroutine has done nothing. *)
DispatchRefused(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] = 0
    /\ ~Ours(n, v)
    /\ EndSlot(n, v)
    /\ token' = Set(n, v, "idle", 0)
    /\ LeaveLater(n, v)
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated, roster, rosterFlying, exec,
                   started, news, known, other, excused, owed, wrong>>

(* A write of the run is refused by its manifest (checkFence). The lease ends, and the goroutine is stopped. *)
WriteRefused(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ ~Ours(n, v)
    /\ EndSlot(n, v)
    /\ token' = Now(n, v, "unwinding")
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated, roster, rosterFlying,
                   leaving, exec, started, news, known, other, excused, owed, wrong>>

(* endExecution, for a run whose lease was lost: leaveLost gives its entry back only now. *)
ExecutionReturns(n, v) ==
    /\ token[n][v].at = "unwinding"
    /\ exec' = [exec EXCEPT ![n][v] = 0]
    /\ owed' = owed \ {<<n, v>>}
    /\ token' = Set(n, v, "idle", 0)
    /\ LeaveLater(n, v)
    /\ UNCHANGED <<State, roster, rosterFlying, started, news, known, other, excused, wrong>>

(* A FINISH that won: the flip, and then cleanUpFinished frees the entry whose identity the token has. *)
Finish(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ \/ Ours(n, v)
       \/ /\ "generation-ignored" \in Broken
          /\ runs[v].status = "regenerated"
          /\ runs[v].owner = Me(n)
    /\ Wrong("wrote over another generation", runs[v].status = "regenerated")
    /\ runs' = [runs EXCEPT ![v] = Finished(n, v)]
    /\ EndSlot(n, v)
    /\ exec' = [exec EXCEPT ![n][v] = 0]
    /\ owed' = owed \ {<<n, v>>}
    /\ token' = Set(n, v, "idle", 0)
    /\ LeaveLater(n, v)
    /\ UNCHANGED <<unused, record, registered, flying, unanswered, violated, roster, rosterFlying, started, news,
                   known, other, excused>>

(* reconcileFinish gives the lease back. *)
FinishUnanswered(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ Ours(n, v)
    /\ Send(Write(n, v, Finished(n, v), "flip"))
    /\ slot' = [slot EXCEPT ![n][v].state = "releasing"]
    /\ exec' = [exec EXCEPT ![n][v] = 0]
    /\ owed' = owed \ {<<n, v>>}
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<bucket, registered, start, reaping, violated, roster, rosterFlying, leaving, started, news,
                   known, other, excused, wrong>>

(* A run is given back: its resume failed, or its cancel could not be settled. *)
GiveBack(n, v) ==
    /\ exec[n][v] = 0
    /\ Release(n, v)
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

ClearQueued(n, v) ==
    /\ ClearOwner(n, v)
    /\ token' = [token EXCEPT ![n][v] = End(n, v)]
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

ClearQueuedUnanswered(n, v) ==
    /\ ClearOwnerUnanswered(n, v)
    /\ token' = Now(n, v, "ceded")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

(* The manifest could not be read, so nothing was sent. *)
ClearFails(n, v) ==
    /\ slot[n][v].state = "releasing"
    /\ token[n][v].at # "ceded"
    /\ token' = Now(n, v, "ceded")
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

StopReleasingQueued(n, v) ==
    /\ StopReleasing(n, v)
    /\ token' = [token EXCEPT ![n][v] = End(n, v)]
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

-----------------------------------------------------------------------------
(* A cancel of a run that waits: cancelPending. It claims the run without admission, and only one that never
   started, and then settles it. *)

NeverStarted(v) == v \notin started \/ "cancel-takes-started" \in Broken

CancelClaim(n, v) ==
    /\ Cancels
    /\ SlotFree(n, v)
    /\ NeverStarted(v)
    /\ Claim(n, v)
    /\ token' = Now(n, v, "settling")
    /\ Wrong("after loss", AfterLoss(n))
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed>>

CancelClaimUnanswered(n, v) ==
    /\ Cancels
    /\ SlotFree(n, v)
    /\ NeverStarted(v)
    /\ ClaimUnanswered(n, v)
    /\ token' = Now(n, v, "settling")
    /\ Wrong("after loss", AfterLoss(n))
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed>>

(* cancelOwnedRun: a FINISH that is refused once the run has started (errRunStarted). *)
SettleCancel(n, v) ==
    /\ token[n][v].at = "settling"
    /\ Held(n, v)
    /\ Ours(n, v)
    /\ NeverStarted(v)
    /\ runs' = [runs EXCEPT ![v] = Finished(n, v)]
    /\ EndSlot(n, v)
    /\ token' = Set(n, v, "idle", 0)
    /\ Wrong("settled a started run", v \in started)
    /\ UNCHANGED <<unused, record, registered, flying, unanswered, violated, roster, rosterFlying, leaving, exec,
                   started, news, known, other, excused, owed>>

-----------------------------------------------------------------------------
(* The heartbeat of the queue, and re-admission: renewAdmissions, readmit. *)

(* An admission found gone. The roster is written, which refuses the write that may yet add it. *)
NoticeGone(n, v) ==
    /\ Held(n, v)
    /\ token[n][v].at = "run"
    /\ token[n][v].id # 0
    /\ Entry(n, v, token[n][v].id) \notin roster
    /\ IF "heartbeat-writes-nothing" \in Broken
       THEN token' = Set(n, v, "run", 0) /\ UNCHANGED <<roster, rosterFlying>>
       ELSE WriteRoster(roster, Set(n, v, "run", 0))
    /\ Excuse({})
    /\ UNCHANGED <<State, leaving, exec, started, news, known, other, owed, wrong>>

(* The roster is read, and then the manifest (stillOurs). *)
Ask(n, v) ==
    /\ Held(n, v)
    /\ token[n][v] = [at |-> "run", id |-> 0]
    /\ MayAdmit(v)
    /\ Ours(n, v)
    /\ token' = Now(n, v, "asked")
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, news, known, other, excused, owed, wrong>>

(* The roster is as it was when it was read, or the step before this is taken again (Refuse). *)
Readmit(n, v) ==
    /\ Held(n, v)
    /\ token[n][v].at = "asked"
    /\ MayAdmit(v)
    /\ LET k == FreshId(n, v) IN
       /\ SendRoster(roster \cup {Entry(n, v, k)})
       /\ token' = Set(n, v, "sent", k)
    /\ Wrong("after loss", AfterLoss(n))
    /\ UNCHANGED <<State, roster, leaving, exec, started, news, known, other, excused, owed>>

ReadmitUnanswered(n, v) ==
    /\ token[n][v].at = "sent"
    /\ Unanswered
    /\ token' = Now(n, v, "check")
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, flying, violated, roster, rosterFlying, leaving,
                   exec, started, news, known, other, excused, owed, wrong>>

(* A re-admission is over, and leaves its entry where it is. The entry of a run of another generation is
   given back by the write of the run that finds it so (endSettled). *)
Kept(n, v) ==
    /\ token' = Now(n, v, "run")
    /\ LET stale == TokenEntry(n, v) \subseteq roster /\ ~Ours(n, v) /\ runs[v].status # "regenerated" IN
       wrong' = wrong \cup (IF stale THEN {"kept another's entry"} ELSE {})
                      \cup (IF stale /\ Terminal(runs[v]) THEN {"kept a finished run's entry"} ELSE {})

Unchecked == "readmit-on-belief" \in Broken \/ "readmit-without-record" \in Broken

(* checkRegistration: the node's own record, once the entry may be there. *)
CheckRecord(n, v) ==
    /\ Held(n, v)
    /\ token[n][v].at = "check"
    /\ IF Dead(Me(n)) /\ ~Unchecked
       THEN /\ token' = Now(n, v, "giveback")
            /\ news' = [news EXCEPT ![n] = registered[n]]
            /\ UNCHANGED wrong
       ELSE Kept(n, v) /\ UNCHANGED news
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, known, other, excused, owed>>

(* The record was not read. The entry stays until the node learns more. *)
CheckUnanswered(n, v) ==
    /\ Held(n, v)
    /\ token[n][v].at = "check"
    /\ Unanswered
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, flying, violated, roster, rosterFlying, leaving,
                   exec, started, news, known, other, excused, owed, wrong>>

-----------------------------------------------------------------------------
(* The end of a registration: endRegistration, loseRegistration (objstore_node.go), for whatever reason. *)

(* What becomes of each token of n. One being released keeps its slot, and is released all the same. A
   goroutine at work keeps its entry, except where a re-admission has read that the registration is over. *)
Kin(n, v) ==
    LET t == token[n][v] IN
    CASE slot[n][v].state = "releasing" -> "stays"
      [] t.at = "unwinding" -> "stays"
      [] exec[n][v] = 0 -> "leaves"
      [] t.at = "giveback" -> "leaves its entry"
      [] "left-while-executing" \in Broken /\ t.at \in {"sent", "check"} -> "leaves its entry"
      [] OTHER -> "unwinds"

EndTokens(n) ==
    /\ token' = [token EXCEPT ![n] = [v \in Versions |->
         CASE Kin(n, v) = "stays" -> token[n][v]
           [] Kin(n, v) = "leaves" -> NoToken
           [] Kin(n, v) = "leaves its entry" -> [at |-> "unwinding", id |-> 0]
           [] OTHER -> [token[n][v] EXCEPT !.at = "unwinding"]]]
    /\ leaving' = IF "lost-lease-keeps-entry" \in Broken THEN leaving ELSE [leaving EXCEPT ![n] =
         @ \cup UNION {TokenEntry(n, v) : v \in {u \in Versions : Kin(n, u) \in {"leaves", "leaves its entry"}}}]

(* It lapsed, or the renewal found the record fenced or another's. *)
Lose(n) ==
    /\ LoseRegistration(n)
    /\ EndTokens(n)
    /\ UNCHANGED <<roster, rosterFlying, exec, started, news, known, other, excused, owed, wrong>>

(* The re-admission that read of it ends the registration that it read of, and no later one. *)
EndRegistration(n) ==
    /\ news[n] # 0
    /\ news' = [news EXCEPT ![n] = 0]
    /\ IF registered[n] # 0 /\ (registered[n] = news[n] \/ "late-news" \in Broken)
          /\ "one-lease-ended" \notin Broken
       THEN /\ LoseRegistration(n)
            /\ EndTokens(n)
            /\ Wrong("ended a successor", registered[n] # news[n])
            /\ UNCHANGED known
       ELSE /\ UNCHANGED <<State, wrong>>
            /\ known' = IF registered[n] = news[n] THEN [known EXCEPT ![n] = news[n]] ELSE known
            /\ token' = [token EXCEPT ![n] = [v \in Versions |->
                 IF token[n][v].at = "giveback" THEN [at |-> "run", id |-> 0] ELSE token[n][v]]]
            /\ leaving' = [leaving EXCEPT ![n] =
                 @ \cup UNION {TokenEntry(n, v) : v \in {u \in Versions : token[n][u].at = "giveback"}}]
    /\ UNCHANGED <<roster, rosterFlying, exec, started, other, excused, owed>>

(* heedOwner: a manifest that names another owner only has the renewal run, which is Lose. The rule broken:
   it is taken for proof. *)
HeedOwner(n, v) ==
    /\ "heed-is-proof" \in Broken
    /\ registered[n] # 0
    /\ slot[n][v].state \in {"held", "releasing"}
    /\ slot[n][v].epoch = registered[n]
    /\ runs[v].status = "live"
    /\ runs[v].owner \notin {NoOwner, Me(n)}
    /\ slot[n][v].state = "releasing" => runs[v].lease # slot[n][v].lease - 1  \* clearOwner's pending
    /\ LoseRegistration(n)
    /\ EndTokens(n)
    /\ Wrong("ended a live registration", ~Dead(Me(n)))
    /\ UNCHANGED <<roster, rosterFlying, exec, started, news, known, other, excused, owed>>

(* attemptRegistration. While the record of the last registration is good, neither fenced nor expired, it waits for
   the runs of that one to return (errRunsReturning). Expiry is not modelled: a node that registers over its own
   expired record does what FenceNode and then this step do, as a peer may fence that record. A node whose id
   another process has taken registers no more. *)
RegisterAgain(n) ==
    /\ LET returned == record[n].fenced \/ \A v \in Versions : exec[n][v] = 0 IN
       /\ returned \/ "registers-early" \in Broken
       /\ Wrong("registered over its own run", ~returned)
    /\ n \notin other
    /\ Register(n)
    /\ UNCHANGED <<roster, rosterFlying, token, leaving, exec, started, news, known, other, excused, owed>>

(* The rule broken: it registers over the other, which the bound of fsm.tla on epochs would not let it. *)
RegisterOverOther(n) ==
    /\ "superseded-returns" \in Broken
    /\ n \in other
    /\ registered[n] = 0
    /\ record' = [record EXCEPT ![n] = [epoch |-> @.epoch + 1, fenced |-> FALSE]]
    /\ registered' = [registered EXCEPT ![n] = record[n].epoch + 1]
    /\ Wrong("registered over another", TRUE)
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, slot, start, reaping, flying, unanswered,
                   violated, roster, rosterFlying, token, leaving, exec, started, news, known, other, excused, owed>>

(* Another process registers n's id. What that one does then is not modelled. *)
Supersede(n) ==
    /\ n \in Superseded \ other
    /\ record[n].epoch < 2
    /\ record' = [record EXCEPT ![n] = [epoch |-> @.epoch + 1, fenced |-> FALSE]]
    /\ other' = other \cup {n}
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, registered, slot, start, reaping, flying,
                   unanswered, violated, roster, rosterFlying, token, leaving, exec, started, news, known,
                   excused, owed, wrong>>

FenceNode(n) == Fence(n) /\ UNCHANGED admissions

CrashNode(n) ==
    /\ Crash(n)
    /\ token' = [token EXCEPT ![n] = [v \in Versions |-> NoToken]]
    /\ leaving' = [leaving EXCEPT ![n] = {}]
    /\ exec' = [exec EXCEPT ![n] = [v \in Versions |-> 0]]
    /\ owed' = {x \in owed : x[1] # n}
    /\ news' = [news EXCEPT ![n] = 0]
    /\ known' = [known EXCEPT ![n] = 0]
    /\ other' = other \ {n}
    /\ UNCHANGED <<roster, rosterFlying, started, wrong>>
    /\ Excuse(leaving[n] \cup UNION {TokenEntry(n, v) : v \in Versions})

-----------------------------------------------------------------------------
(* A roster write arrives: a re-admission's, or one whose sender was not told. *)
LandRoster(w) ==
    /\ w \in rosterFlying
    /\ roster = w.expect
    /\ roster' = w.puts
    /\ rosterFlying' = StillFlying \ {w}
    /\ LET told == [n \in Nodes |-> [v \in Versions |->
             IF token[n][v].at = "sent" /\ TokenEntry(n, v) \subseteq w.puts THEN [token[n][v] EXCEPT !.at = "check"]
             ELSE token[n][v]]]
       IN token' = Refuse(told, w.puts)
    /\ owed' = {x \in owed : ~TokenEntry(x[1], x[2]) \subseteq w.puts \/ token[x[1]][x[2]].id = 0}
    /\ Excuse({})
    /\ UNCHANGED <<State, leaving, exec, started, news, known, other, wrong>>

LandWrite(w) == Land(w) /\ UNCHANGED admissions

-----------------------------------------------------------------------------
Run(n, v) ==
    \/ Reserve(n, v) /\ Did(<<"Reserve", n, v>>)
    \/ Admit(n, v) /\ Did(<<"Admit", n, v>>)
    \/ AdmitUnanswered(n, v) /\ Did(<<"AdmitUnanswered", n, v>>)
    \/ Refused(n, v) /\ Did(<<"Refused", n, v>>)
    \/ ClaimQueued(n, v) /\ Did(<<"ClaimQueued", n, v>>)
    \/ ClaimQueuedUnanswered(n, v) /\ Did(<<"ClaimQueuedUnanswered", n, v>>)
    \/ ClaimLost(n, v) /\ Did(<<"ClaimLost", n, v>>)
    \/ ResolveQueued(n, v) /\ Did(<<"ResolveQueued", n, v>>)
    \/ Leave(n, v) /\ Did(<<"Leave", n, v>>)
    \/ LeaveUnanswered(n, v) /\ Did(<<"LeaveUnanswered", n, v>>)
    \/ Dispatch(n, v) /\ Did(<<"Dispatch", n, v>>)
    \/ DispatchRefused(n, v) /\ Did(<<"DispatchRefused", n, v>>)
    \/ WriteRefused(n, v) /\ Did(<<"WriteRefused", n, v>>)
    \/ ExecutionReturns(n, v) /\ Did(<<"ExecutionReturns", n, v>>)
    \/ Finish(n, v) /\ Did(<<"Finish", n, v>>)
    \/ FinishUnanswered(n, v) /\ Did(<<"FinishUnanswered", n, v>>)
    \/ GiveBack(n, v) /\ Did(<<"GiveBack", n, v>>)
    \/ ClearQueued(n, v) /\ Did(<<"ClearQueued", n, v>>)
    \/ ClearQueuedUnanswered(n, v) /\ Did(<<"ClearQueuedUnanswered", n, v>>)
    \/ ClearFails(n, v) /\ Did(<<"ClearFails", n, v>>)
    \/ StopReleasingQueued(n, v) /\ Did(<<"StopReleasingQueued", n, v>>)
    \/ CancelClaim(n, v) /\ Did(<<"CancelClaim", n, v>>)
    \/ CancelClaimUnanswered(n, v) /\ Did(<<"CancelClaimUnanswered", n, v>>)
    \/ SettleCancel(n, v) /\ Did(<<"SettleCancel", n, v>>)
    \/ NoticeGone(n, v) /\ Did(<<"NoticeGone", n, v>>)
    \/ Ask(n, v) /\ Did(<<"Ask", n, v>>)
    \/ Readmit(n, v) /\ Did(<<"Readmit", n, v>>)
    \/ ReadmitUnanswered(n, v) /\ Did(<<"ReadmitUnanswered", n, v>>)
    \/ CheckRecord(n, v) /\ Did(<<"CheckRecord", n, v>>)
    \/ CheckUnanswered(n, v) /\ Did(<<"CheckUnanswered", n, v>>)
    \/ HeedOwner(n, v) /\ Did(<<"HeedOwner", n, v>>)

QNext ==
    \/ \E v \in Versions :
         \/ Submit(v) /\ Did(<<"Submit", v>>)
         \/ Regenerate(v) /\ Did(<<"Regenerate", v>>)
    \/ \E n \in Nodes, v \in Versions : Run(n, v)
    \/ \E n \in Nodes :
         \/ \E e \in leaving[n] : LeaveLost(n, e) /\ Did(<<"LeaveLost", n, e[2]>>)
         \/ \E e \in leaving[n] : LeaveLostUnanswered(n, e) /\ Did(<<"LeaveLostUnanswered", n, e[2]>>)
         \/ \E e \in roster : Reclaim(n, e) /\ Did(<<"Reclaim", n, e[1], e[2]>>)
         \/ Lose(n) /\ Did(<<"Lose", n>>)
         \/ EndRegistration(n) /\ Did(<<"EndRegistration", n>>)
         \/ RegisterAgain(n) /\ Did(<<"RegisterAgain", n>>)
         \/ RegisterOverOther(n) /\ Did(<<"RegisterOverOther", n>>)
         \/ Supersede(n) /\ Did(<<"Supersede", n>>)
         \/ FenceNode(n) /\ Did(<<"FenceNode", n>>)
         \/ CrashNode(n) /\ Did(<<"CrashNode", n>>)
    \/ \E w \in flying : LandWrite(w) /\ Did(<<"LandWrite", w.kind, w.version>>)
    \/ \E w \in rosterFlying : LandRoster(w) /\ Did(<<"LandRoster">>)

QSpec == QInit /\ [][QNext]_qvars

QSymmetry ==
    {p \in Alike : {p[n] : n \in Superseded} = Superseded}
    \cup {p \in Permutations(Versions) : {p[v] : v \in Exclusive} = Exclusive}

(* For liveness: every step of the protocol that stays possible is taken in the end. Faults never have to
   happen: a write that goes unanswered, a crash, the fencing of a node that is registered, a lapse, another
   process or generation. Nor does a node that has none have to register again. *)
Progress(n, v) ==
    \/ Reserve(n, v) \/ Admit(n, v) \/ Refused(n, v) \/ ClaimQueued(n, v) \/ ClaimLost(n, v)
    \/ ResolveQueued(n, v) \/ Leave(n, v) \/ Dispatch(n, v) \/ DispatchRefused(n, v) \/ WriteRefused(n, v)
    \/ ExecutionReturns(n, v) \/ Finish(n, v) \/ ClearQueued(n, v) \/ StopReleasingQueued(n, v)
    \/ SettleCancel(n, v)

Fairness ==
    /\ \A n \in Nodes, v \in Versions : WF_QState(Progress(n, v))
    /\ \A n \in Nodes : WF_QState(\E e \in leaving[n] : LeaveLost(n, e))
    /\ \A n \in Nodes : WF_QState(\E e \in roster : ~Current(e) /\ Reclaim(n, e))
    (* A node that has no registration renews no record, and its peers fence one that has expired. *)
    /\ \A n \in Nodes : WF_QState(registered[n] = 0 /\ FenceNode(n))
(* Did, for liveness: the steps are not told apart, as they are nowhere else than in VIEW. *)
Silent(what) == step' = step

QFairSpec == QSpec /\ Fairness

(* An unfinished run that no node is claiming, holding or giving back, and a node that could run it. The
   bound on lease epochs is the model's. *)
Waiting(v) ==
    /\ runs[v].status = "live"
    /\ runs[v].lease < MaxLease
    /\ \E n \in Nodes : registered[n] # 0 /\ ~Dead(Me(n))
    /\ \A n \in Nodes : slot[n][v] = FreeSlot

PlaceFree == Cardinality({e \in roster : Current(e)}) < Capacity

(* No run waits forever while the queue has a place that no live node's run has. *)
NoneIsStarved == \A v \in Versions : ~<>[](Waiting(v) /\ PlaceFree)

-----------------------------------------------------------------------------
QTypeOK ==
    /\ \A v \in Versions : runs[v].status \in {"none", "live", "finished", "regenerated"}
    /\ \A n \in Nodes, v \in Versions :
         /\ slot[n][v].state \in {"none", "claiming", "held", "releasing"}
         /\ token[n][v].at \in {"idle", "reserved", "admitted", "ending"} => slot[n][v] = FreeSlot
         /\ token[n][v].at \in Readmitting \cup {"settling"} => slot[n][v].state # "none"
         /\ token[n][v].at = "ceded" => slot[n][v].state = "releasing"
         /\ slot[n][v].state # "none" => token[n][v].at \notin {"idle", "reserved", "admitted", "ending"}
         /\ token[n][v].at = "unwinding" <=> (exec[n][v] # 0 /\ slot[n][v] = FreeSlot)

(* The limit. The roster never holds more than the queue's capacity. *)
RosterWithinLimit == Cardinality(roster) <= Capacity
OneEntryPerRun == \A a, b \in roster : RunOf(a) = RunOf(b) => a = b

(* No more runs than that execute, of those that execute under a registration that is not dead, but for the
   ones whose entry was taken for stale all the same (owed). *)
ExecutingWithinLimit ==
    Cardinality({x \in Nodes \X Versions : Executing(x[1], x[2]) /\ x \notin owed}) <= Capacity

(* What gives that: a run that executes has its entry, with the same exceptions. *)
ExecutingIsAdmitted ==
    \A n \in Nodes, v \in Versions :
        Executing(n, v) /\ <<n, v>> \notin owed =>
            /\ token[n][v].id # 0
            /\ TokenEntry(n, v) \subseteq roster

(* While heartbeats arrive in time, the only exceptions are runs whose lease was lost and whose goroutine took
   longer than a lease timeout to return. *)
FewAreOwed ==
    Late \/ \A x \in owed : Executing(x[1], x[2]) => token[x[1]][x[2]].at = "unwinding"

(* Every entry is one that somebody will give back, or that is left to go stale for a reason known (excused). *)
Named == UNION ({TokenEntry(n, v) : n \in Nodes, v \in Versions} \cup {leaving[n] : n \in Nodes})
NoStrandedEntry == roster \subseteq Named \cup excused

(* An unfinished exclusive run is the only one of its resource. *)
ExclusiveRunsAlone ==
    \A a, b \in Exclusive : runs[a].status = "live" /\ runs[b].status = "live" => a = b

NothingAfterLoss == "after loss" \notin wrong
NothingAfterSupersession == "after supersession" \notin wrong   \* the part of it where another has the id
SuccessorIsSpared == "ended a successor" \notin wrong
LiveRegistrationIsKept == "ended a live registration" \notin wrong
SupersededStaysDown == "registered over another" \notin wrong
RunsReturnFirst == "registered over its own run" \notin wrong
KeptEntryIsOurs == "kept another's entry" \notin wrong
FinishedRunHasNoEntry == "kept a finished run's entry" \notin wrong   \* the part of it after a FINISH
DispatchedByItsOwner == "dispatched another's run" \notin wrong
StartedRunIsNotSettled == "settled a started run" \notin wrong
OtherGenerationIsLeft == "wrote over another generation" \notin wrong
=============================================================================
