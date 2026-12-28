------------------------------- MODULE queue -------------------------------
(* Queue admission: the roster of one queue, the claim that goes through it, and what the end of a node's
   registration does to both. queue.md says how to run it, what the properties mean and what is left out.

   It extends fsm.tla, whose claims, releases, fencing and registrations are used as they are. A run here is
   one whose queued START is durable and left it without an owner: START itself is fsm.tla's to check. So is
   what follows the flip, and a FINISH here is the flip alone.

   A step is as in fsm.tla. A roster write is a compare-and-swap that every other roster write refuses,
   because each raises the revision (casQueue, objstore_queue.go). So the read before it and the write are
   one step. *)
EXTENDS fsm, FiniteSets

CONSTANTS
    Capacity,           \* the queue's limit
    Exclusive,          \* the versions that hold their resource's lock exclusively (Run.stacks), all of one
                        \* resource. The others stack: each has a lock of its own
    Assumed,            \* what is taken to be so of the world: see Assumptions
    Cancels,            \* whether runs that wait may be canceled
    Superseded,         \* the nodes whose id another process may register, unless one-process is assumed
    Regenerated         \* whether a manifest may become one of another storage generation

(* Each is an order between two moments. queue.md says what in the code is to give it.
     clocks       a peer that takes the expiry, or the drain time after it, to be over is right
     no-pause     a node has ended its runs' contexts by the time its record expires
     prompt       a handler returns within the drain time of that, or of its context ending
     one-process  no two live processes have one node id
     no-edits     nobody but the library writes the roster *)
Assumptions == {"clocks", "no-pause", "prompt", "one-process", "no-edits"}
ASSUME Assumed \subseteq Assumptions
Assume(what) == what \in Assumed

VARIABLES
    roster,             \* queues/<name>: its entries
    rosterFlying,       \* roster writes on their way: what each was read as, and what it puts
    token,              \* each node's acquisition of each run, as far as the queue goes
    leaving,            \* each node's entries to give back for runs whose slot it no longer has
    exec,               \* the registration a run's goroutine was begun under, 0 for none
    started,            \* the runs whose manifest says RUNNING
    age,                \* how far each registration's record is: "renewed", "expired" or "drained"
    other,              \* the nodes whose id another process has registered since
    gone,               \* the nodes whose process has closed or crashed, and has not started again
    wrong               \* what was done that may not be, by name

admissions == <<roster, rosterFlying, token, leaving, exec, started, age, other, gone, wrong>>
QState == <<State, admissions>>
qvars == <<QState, step>>

(* What fsm.tla has and no step here changes. *)
unused == <<lock, events, entry, markers, history, start, reaping>>

-----------------------------------------------------------------------------
(* An entry is <<node, epoch, run, id>>: the registration it was added under, and its admission's identity
   (QueueJob). An identity is never used twice, which here is that it is none that anything still names. *)

NoEntry == <<NoNode, 0, NoVersion, 0>>
RunOf(e) == e[3]
Owner(e) == [node |-> e[1], epoch |-> e[2]]
Epochs == 1..2
IDs == 1..4

(* A token's at is
     idle        the node has none
     reserved    a claim pass has the slot, and has yet to be admitted (claimQueued)
     admitted    its entry is on the roster, and its claim is next
     ending      its slot is kept until its entry is given back (leaveUnclaimed, endRelease)
     run         the claim was sent. Whether it is held is the slot's to say (fsm.tla)
     ceded       being released, and its owner may not be cleared yet. That is asked again (resendRelease),
                 and the entry does not wait for it (endRelease)
     settling    a cancel claimed it, without admission (claimPending)
     unwinding   not held, and its goroutine has yet to return (leaseUnwinding)
   Its entry is the admission recorded on it (recordAdmission). *)
NoToken == [at |-> "idle", entry |-> NoEntry]

TokenEntry(n, v) == IF token[n][v].entry = NoEntry THEN {} ELSE {token[n][v].entry}
Has(n) == leaving[n] \cup UNION {TokenEntry(n, v) : v \in Versions}
Known == roster \cup UNION {w.puts : w \in rosterFlying} \cup UNION {Has(n) : n \in Nodes}

Fresh(n, v) ==
    LET free == IDs \ {e[4] : e \in {x \in Known : Owner(x) = Me(n) /\ RunOf(x) = v}}
    IN <<n, registered[n], v, CHOOSE k \in free : \A j \in free : k <= j>>

Held(n, v) == slot[n][v].state = "held"
Ours(n, v) == ~Fenced(n, v)

-----------------------------------------------------------------------------
QInit ==
    /\ Init
    /\ roster = {}
    /\ rosterFlying = {}
    /\ token = [n \in Nodes |-> [v \in Versions |-> NoToken]]
    /\ leaving = [n \in Nodes |-> {}]
    /\ exec = [n \in Nodes |-> [v \in Versions |-> 0]]
    /\ started = {}
    /\ age = [n \in Nodes |-> [e \in Epochs |-> "renewed"]]
    /\ other = {}
    /\ gone = {}
    /\ wrong = {}

Set(n, v, at, e) == [token EXCEPT ![n][v] = [at |-> at, entry |-> e]]
Now(n, v, at) == [token EXCEPT ![n][v].at = at]

(* The revision a roster write raises refuses every write that is on its way. *)
StillFlying == IF "no-revision" \in Broken THEN rosterFlying ELSE {}
WriteRoster(puts) == roster' = puts /\ rosterFlying' = StillFlying

(* A roster write whose sender is not told what became of it. *)
SendRoster(puts) ==
    /\ unanswered < MaxUnanswered
    /\ unanswered' = unanswered + 1
    /\ rosterFlying' = rosterFlying \cup {[expect |-> roster, puts |-> puts]}
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, flying, violated, roster>>

Wrong(name, when) == wrong' = IF when THEN wrong \cup {name} ELSE wrong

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
   share the bucket. Nothing in the protocol does. It is here as the way that a live node loses one lease and
   not its registration. *)
Regenerate(v) ==
    /\ Regenerated
    /\ runs[v].status = "live"
    /\ runs' = [runs EXCEPT ![v].status = "regenerated"]
    /\ UNCHANGED <<unused, record, registered, slot, flying, unanswered, violated, admissions>>

-----------------------------------------------------------------------------
(* Time. A record is renewed until it is not, and then it expires, and then the drain time passes. *)

(* Its process runs, and goes by that registration. *)
Goes(n, e) == registered[n] = e

(* A node ends its registration, and its runs' contexts, before its record can expire (lapse). One that is
   paused does not. *)
Expire(n, e) ==
    /\ e <= record[n].epoch
    /\ age[n][e] = "renewed"
    /\ Goes(n, e) => ~Assume("no-pause")
    /\ age' = [age EXCEPT ![n][e] = "expired"]
    /\ UNCHANGED <<State, roster, rosterFlying, token, leaving, exec, started, other, gone, wrong>>

Drain(n, e) ==
    /\ age[n][e] = "expired"
    /\ Assume("prompt") => Goes(n, e) \/ \A v \in Versions : exec[n][v] # e
    /\ age' = [age EXCEPT ![n][e] = "drained"]
    /\ UNCHANGED <<State, roster, rosterFlying, token, leaving, exec, started, other, gone, wrong>>

(* What a peer's clock says of them. *)
Expired(o) == ~Assume("clocks") \/ age[o.node][o.epoch] # "renewed"
Drained(o) == ~Assume("clocks") \/ age[o.node][o.epoch] = "drained"

-----------------------------------------------------------------------------
(* The claim of a queued run: claimQueued, admitQueued, admit (objstore_lease.go, objstore_queue.go). *)

SlotFree(n, v) == MayReserve(n, v) /\ token[n][v] = NoToken /\ exec[n][v] = 0

(* mayTake asks the manifest that the scan read, and then the slot is reserved. *)
Reserve(n, v) ==
    /\ SlotFree(n, v)
    /\ Claimable(n, v)
    /\ token' = Now(n, v, "reserved")
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

(* dropVacated and vacated: the entries that n may take for over. One of its own is once it has a later
   registration. Another node's is once that has a later one, or is fenced and has had its drain time. *)
Own(n) == {e \in roster : e[1] = n /\ e[2] < registered[n] /\ "never-vacated" \notin Broken}
Peers(n) ==
    {e \in roster : e[1] # n /\ "never-vacated" \notin Broken /\
        \/ record[e[1]].epoch > e[2]
        \/ Dead(Owner(e)) /\ (Drained(Owner(e)) \/ "no-drain" \in Broken)
        \/ "drops-live" \in Broken}

(* A pass has judged some of the owners, and drops the entries that it can. It judges the others before it takes
   the queue for full. *)
MayAdmit(left, v) ==
    /\ \A e \in left : RunOf(e) # v \/ "second-entry" \in Broken
    /\ Cardinality(left) < Capacity \/ "over-capacity" \in Broken

Admit(n, v) ==
    /\ token[n][v].at = "reserved"
    /\ \E judged \in SUBSET Peers(n) :
         LET left == (roster \ Own(n)) \ judged IN
         /\ MayAdmit(left, v)
         /\ WriteRoster(left \cup {Fresh(n, v)})
         /\ Wrong("dropped a live node's entry", \E e \in judged : ~Dead(Owner(e)))
    /\ token' = Set(n, v, "admitted", Fresh(n, v))
    /\ UNCHANGED <<State, leaving, exec, started, age, other, gone>>

(* The write went unanswered, and the claim gives back the admission that it may have. *)
AdmitUnanswered(n, v) ==
    /\ token[n][v].at = "reserved"
    /\ \E judged \in SUBSET Peers(n) :
         LET left == (roster \ Own(n)) \ judged IN
         /\ MayAdmit(left, v)
         /\ SendRoster(left \cup {Fresh(n, v)})
         /\ Wrong("dropped a live node's entry", \E e \in judged : ~Dead(Owner(e)))
    /\ token' = Set(n, v, "ending", Fresh(n, v))
    /\ UNCHANGED <<leaving, exec, started, age, other, gone>>

(* The queue is full, or another admission of the run is still on the roster. *)
Refused(n, v) ==
    /\ token[n][v].at = "reserved"
    /\ ~MayAdmit((roster \ Own(n)) \ Peers(n), v)
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

MayClaim(n, v) == token[n][v].at = "admitted" \/ ("unadmitted-claim" \in Broken /\ token[n][v].at = "reserved")

ClaimQueued(n, v) ==
    /\ MayClaim(n, v)
    /\ Claim(n, v)
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

ClaimQueuedUnanswered(n, v) ==
    /\ MayClaim(n, v)
    /\ ClaimUnanswered(n, v)
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

(* The slot is kept until the entry is given back. *)
End(n, v) == IF token[n][v].entry = NoEntry \/ "claim-keeps-entry" \in Broken THEN NoToken
             ELSE [token[n][v] EXCEPT !.at = "ending"]

ClaimLost(n, v) ==
    /\ token[n][v].at = "admitted"
    /\ ~Claimable(n, v)
    /\ token' = [token EXCEPT ![n][v] = End(n, v)]
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

ResolveQueued(n, v) ==
    /\ ResolveClaim(n, v)
    /\ token' = IF slot'[n][v] = FreeSlot THEN [token EXCEPT ![n][v] = End(n, v)] ELSE token
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

-----------------------------------------------------------------------------
(* Giving an entry back: releaseQueued, leaveQueue. It goes by the entry's identity, and writes the roster even
   if the entry is not there: the write that adds it may be on its way. *)

Without(e) == IF "leave-by-run" \in Broken THEN {x \in roster : RunOf(x) # RunOf(e)} ELSE roster \ {e}

LeaveRoster(e) ==
    IF "leave-writes-nothing" \in Broken /\ e \notin roster
    THEN UNCHANGED <<roster, rosterFlying>>
    ELSE WriteRoster(Without(e))

MayLeave(n, v) == token[n][v].entry # NoEntry /\ token[n][v].at \in {"ending", "ceded"}
AfterLeaving(n, v) == Set(n, v, IF token[n][v].at = "ending" THEN "idle" ELSE "ceded", NoEntry)

Leave(n, v) ==
    /\ MayLeave(n, v)
    /\ LeaveRoster(token[n][v].entry)
    /\ token' = AfterLeaving(n, v)
    /\ UNCHANGED <<State, leaving, exec, started, age, other, gone, wrong>>

(* It is sent again, apart from the run (leaveLater). *)
Again(n, more) == IF "left-once" \in Broken THEN leaving ELSE [leaving EXCEPT ![n] = @ \cup more]

LeaveUnanswered(n, v) ==
    /\ MayLeave(n, v)
    /\ SendRoster(Without(token[n][v].entry))
    /\ token' = AfterLeaving(n, v)
    /\ leaving' = Again(n, {token[n][v].entry})
    /\ UNCHANGED <<exec, started, age, other, gone, wrong>>

(* The same for a run whose slot is gone: leaveLost, cleanUpFinished, and leaveLater itself. One that goes
   unanswered there stays to be sent again. *)
LeaveLost(n, e) ==
    /\ e \in leaving[n]
    /\ LeaveRoster(e)
    /\ leaving' = [leaving EXCEPT ![n] = @ \ {e}]
    /\ UNCHANGED <<State, token, exec, started, age, other, gone, wrong>>

LeaveLostUnanswered(n, e) ==
    /\ e \in leaving[n]
    /\ SendRoster(Without(e))
    /\ leaving' = IF "left-once" \in Broken THEN [leaving EXCEPT ![n] = @ \ {e}] ELSE leaving
    /\ UNCHANGED <<token, exec, started, age, other, gone, wrong>>

(* leaveLater ends with the registration that the entry names. *)
StopLeaving(n, e) ==
    /\ e \in leaving[n]
    /\ ~Goes(n, e[2])
    /\ leaving' = [leaving EXCEPT ![n] = @ \ {e}]
    /\ UNCHANGED <<State, roster, rosterFlying, token, exec, started, age, other, gone, wrong>>

(* An operator's hand. *)
Edit(e) ==
    /\ ~Assume("no-edits")
    /\ e \in roster
    /\ WriteRoster(roster \ {e})
    /\ UNCHANGED <<State, token, leaving, exec, started, age, other, gone, wrong>>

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
    /\ Wrong("dispatched another's run", ~Ours(n, v))
    /\ UNCHANGED <<State, roster, rosterFlying, token, leaving, age, other, gone>>

(* What a node does with the entry of a run whose slot it no longer has, and no goroutine of which runs. *)
LeaveLater(n, v) ==
    leaving' = IF "lost-lease-keeps-entry" \in Broken THEN leaving
               ELSE [leaving EXCEPT ![n] = @ \cup TokenEntry(n, v)]

EndSlot(n, v) == slot' = [slot EXCEPT ![n][v] = FreeSlot]

(* SetRunning is refused: another node has the run. The slot ends, and the goroutine has done nothing. *)
DispatchRefused(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] = 0
    /\ ~Ours(n, v)
    /\ EndSlot(n, v)
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ LeaveLater(n, v)
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated, roster, rosterFlying, exec,
                   started, age, other, gone, wrong>>

(* A write of the run is refused by its manifest (checkFence). The lease ends, and the goroutine is stopped. *)
WriteRefused(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ ~Ours(n, v)
    /\ EndSlot(n, v)
    /\ IF "left-while-executing" \in Broken
       THEN token' = Set(n, v, "unwinding", NoEntry) /\ LeaveLater(n, v)
       ELSE token' = Now(n, v, "unwinding") /\ UNCHANGED leaving
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated, roster, rosterFlying,
                   exec, started, age, other, gone, wrong>>

(* endExecution, for a run whose lease was lost: leaveLost gives its entry back only now. *)
ExecutionReturns(n, v) ==
    /\ token[n][v].at = "unwinding"
    /\ exec' = [exec EXCEPT ![n][v] = 0]
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ LeaveLater(n, v)
    /\ UNCHANGED <<State, roster, rosterFlying, started, age, other, gone, wrong>>

(* A FINISH that won: the flip, and then cleanUpFinished frees the entry that the token has. *)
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
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ LeaveLater(n, v)
    /\ UNCHANGED <<unused, record, registered, flying, unanswered, violated, roster, rosterFlying, started, age,
                   other, gone>>

(* reconcileFinish gives the lease back. *)
FinishUnanswered(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ Ours(n, v)
    /\ Send(Write(n, v, Finished(n, v), "flip"))
    /\ slot' = [slot EXCEPT ![n][v].state = "releasing"]
    /\ exec' = [exec EXCEPT ![n][v] = 0]
    /\ UNCHANGED <<bucket, registered, start, reaping, violated, roster, rosterFlying, token, leaving, started,
                   age, other, gone, wrong>>

(* A run is given back: its resume failed, or its cancel could not be settled. *)
GiveBack(n, v) ==
    /\ exec[n][v] = 0
    /\ Release(n, v)
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

ClearQueued(n, v) ==
    /\ ClearOwner(n, v)
    /\ token' = [token EXCEPT ![n][v] = End(n, v)]
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

ClearQueuedUnanswered(n, v) ==
    /\ ClearOwnerUnanswered(n, v)
    /\ token' = Now(n, v, "ceded")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

(* The manifest could not be read, so nothing was sent. *)
ClearFails(n, v) ==
    /\ slot[n][v].state = "releasing"
    /\ token[n][v].at # "ceded"
    /\ token' = Now(n, v, "ceded")
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

StopReleasingQueued(n, v) ==
    /\ StopReleasing(n, v)
    /\ token' = [token EXCEPT ![n][v] = End(n, v)]
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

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
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

CancelClaimUnanswered(n, v) ==
    /\ Cancels
    /\ SlotFree(n, v)
    /\ NeverStarted(v)
    /\ ClaimUnanswered(n, v)
    /\ token' = Now(n, v, "settling")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, gone, wrong>>

(* cancelOwnedRun: a FINISH that is refused once the run has started (errRunStarted). *)
SettleCancel(n, v) ==
    /\ token[n][v].at = "settling"
    /\ Held(n, v)
    /\ Ours(n, v)
    /\ NeverStarted(v)
    /\ runs' = [runs EXCEPT ![v] = Finished(n, v)]
    /\ EndSlot(n, v)
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ Wrong("settled a started run", v \in started)
    /\ UNCHANGED <<unused, record, registered, flying, unanswered, violated, roster, rosterFlying, leaving, exec,
                   started, age, other, gone>>

-----------------------------------------------------------------------------
(* The end of a registration, and the next: objstore_node.go. *)

(* endRegistration, loseRegistration, for whatever reason: it lapsed, the renewal found the record fenced or
   another's, or the store closes. A slot being released is released all the same. A goroutine at work keeps its
   entry. Any other claim or lease gives its own back, once. *)
EndTokens(n) ==
    LET stays(v) == slot[n][v].state = "releasing" \/ token[n][v].at = "unwinding"
        after(v) == IF stays(v) THEN token[n][v] ELSE
                    IF exec[n][v] # 0 THEN [token[n][v] EXCEPT !.at = "unwinding"] ELSE NoToken
    IN
    /\ token' = [token EXCEPT ![n] = [v \in Versions |-> after(v)]]
    /\ leaving' = [leaving EXCEPT ![n] =
         @ \cup UNION {TokenEntry(n, v) : v \in {u \in Versions : after(u) = NoToken}}]

Lose(n) ==
    /\ LoseRegistration(n)
    /\ EndTokens(n)
    /\ UNCHANGED <<roster, rosterFlying, exec, started, age, other, gone, wrong>>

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
    /\ UNCHANGED <<roster, rosterFlying, exec, started, age, other, gone>>

(* A peer fences a node whose record has expired (judge, fence). *)
FenceNode(n) ==
    /\ Expired([node |-> n, epoch |-> record[n].epoch])
    /\ Fence(n)
    /\ UNCHANGED admissions

(* handOver, fenceSelf and clearExpiry: a node that closes, once it has no goroutine at work (quiet), writes a
   record that is fenced and has expired, or takes the expiry off the one a peer fenced. The entries that it could
   not remove before have nothing to wait for. Its process does no more. *)
CloseNode(n) ==
    /\ registered[n] = 0
    /\ n \notin other \cup gone
    /\ \A v \in Versions : exec[n][v] = 0 \/ "closes-early" \in Broken
    /\ gone' = gone \cup {n}
    /\ record' = [record EXCEPT ![n].fenced = TRUE]
    /\ age' = [age EXCEPT ![n][record[n].epoch] = "drained"]
    /\ slot' = [slot EXCEPT ![n] = [v \in Versions |-> FreeSlot]]
    /\ token' = [token EXCEPT ![n] = [v \in Versions |-> IF exec[n][v] # 0 THEN token[n][v] ELSE NoToken]]
    /\ leaving' = [leaving EXCEPT ![n] = {}]
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, registered, start, reaping, flying, unanswered,
                   violated, roster, rosterFlying, exec, started, other, wrong>>

(* attemptRegistration: a later epoch gives the node's places away at once, so it waits for the queued runs of
   the last one to return, or to have had their drain time, whatever its record says (draining). Before #148 it
   waited only while that was neither fenced nor expired (returning). A node whose id another process has taken
   registers no more. *)
RegisterAgain(n) ==
    /\ n \notin other
    /\ \A v \in Versions : IF exec[n][v] = 0 THEN TRUE ELSE
         \/ age[n][exec[n][v]] = "drained"
         \/ "registers-early" \in Broken /\ (record[n].fenced \/ age[n][exec[n][v]] = "expired")
    /\ Register(n)
    /\ gone' = gone \ {n}
    /\ UNCHANGED <<roster, rosterFlying, token, leaving, exec, started, age, other, wrong>>

(* The rule broken: it registers over the other, which the bound of fsm.tla on epochs would not let it. *)
RegisterOverOther(n) ==
    /\ "superseded-returns" \in Broken
    /\ n \in other
    /\ registered[n] = 0
    /\ record' = [record EXCEPT ![n] = [epoch |-> @.epoch + 1, fenced |-> FALSE]]
    /\ registered' = [registered EXCEPT ![n] = record[n].epoch + 1]
    /\ Wrong("registered over another", TRUE)
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, slot, start, reaping, flying, unanswered,
                   violated, roster, rosterFlying, token, leaving, exec, started, age, other, gone>>

(* Another process registers n's id. What that one does then is not modelled. *)
Supersede(n) ==
    /\ ~Assume("one-process")
    /\ n \in Superseded \ other
    /\ record[n].epoch < 2
    /\ record' = [record EXCEPT ![n] = [epoch |-> @.epoch + 1, fenced |-> FALSE]]
    /\ other' = other \cup {n}
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, registered, slot, start, reaping, flying,
                   unanswered, violated, roster, rosterFlying, token, leaving, exec, started, age, gone, wrong>>

(* Its goroutines are gone with it. *)
CrashNode(n) ==
    /\ Crash(n)
    /\ token' = [token EXCEPT ![n] = [v \in Versions |-> NoToken]]
    /\ leaving' = [leaving EXCEPT ![n] = {}]
    /\ exec' = [exec EXCEPT ![n] = [v \in Versions |-> 0]]
    /\ other' = other \ {n}
    /\ gone' = gone \cup {n}
    /\ UNCHANGED <<roster, rosterFlying, started, age, wrong>>

-----------------------------------------------------------------------------
LandRoster(w) ==
    /\ w \in rosterFlying
    /\ roster = w.expect
    /\ roster' = w.puts
    /\ rosterFlying' = StillFlying \ {w}
    /\ UNCHANGED <<State, token, leaving, exec, started, age, other, gone, wrong>>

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
    \/ HeedOwner(n, v) /\ Did(<<"HeedOwner", n, v>>)

QNext ==
    \/ \E v \in Versions :
         \/ Submit(v) /\ Did(<<"Submit", v>>)
         \/ Regenerate(v) /\ Did(<<"Regenerate", v>>)
    \/ \E n \in Nodes, v \in Versions : Run(n, v)
    \/ \E n \in Nodes :
         \/ \E e \in leaving[n] : LeaveLost(n, e) /\ Did(<<"LeaveLost", n, RunOf(e)>>)
         \/ \E e \in leaving[n] : LeaveLostUnanswered(n, e) /\ Did(<<"LeaveLostUnanswered", n, RunOf(e)>>)
         \/ \E e \in leaving[n] : StopLeaving(n, e) /\ Did(<<"StopLeaving", n, RunOf(e)>>)
         \/ \E e \in Epochs : Expire(n, e) /\ Did(<<"Expire", n, e>>)
         \/ \E e \in Epochs : Drain(n, e) /\ Did(<<"Drain", n, e>>)
         \/ Lose(n) /\ Did(<<"Lose", n>>)
         \/ RegisterAgain(n) /\ Did(<<"RegisterAgain", n>>)
         \/ RegisterOverOther(n) /\ Did(<<"RegisterOverOther", n>>)
         \/ Supersede(n) /\ Did(<<"Supersede", n>>)
         \/ FenceNode(n) /\ Did(<<"FenceNode", n>>)
         \/ CloseNode(n) /\ Did(<<"CloseNode", n>>)
         \/ CrashNode(n) /\ Did(<<"CrashNode", n>>)
    \/ \E e \in roster : Edit(e) /\ Did(<<"Edit", e[1], RunOf(e)>>)
    \/ \E w \in flying : LandWrite(w) /\ Did(<<"LandWrite", w.kind, w.version>>)
    \/ \E w \in rosterFlying : LandRoster(w) /\ Did(<<"LandRoster">>)

QSpec == QInit /\ [][QNext]_qvars

QSymmetry ==
    {p \in Alike : {p[n] : n \in Superseded} = Superseded}
    \cup {p \in Permutations(Versions) : {p[v] : v \in Exclusive} = Exclusive}

(* For liveness: every step of the protocol that stays possible is taken in the end. Faults never have to
   happen: a write that goes unanswered, a crash, the end of a registration, another process or generation, an
   operator. Nor does a node that has none have to register again. *)
Progress(n, v) ==
    \/ Reserve(n, v) \/ Admit(n, v) \/ Refused(n, v) \/ ClaimQueued(n, v) \/ ClaimLost(n, v)
    \/ ResolveQueued(n, v) \/ Leave(n, v) \/ Dispatch(n, v) \/ DispatchRefused(n, v) \/ WriteRefused(n, v)
    \/ ExecutionReturns(n, v) \/ Finish(n, v) \/ ClearQueued(n, v) \/ StopReleasingQueued(n, v)
    \/ SettleCancel(n, v)

Fairness ==
    /\ \A n \in Nodes, v \in Versions : WF_QState(Progress(n, v))
    /\ \A n \in Nodes : WF_QState(\E e \in leaving[n] : Goes(n, e[2]) /\ LeaveLost(n, e))
    (* A node that has no registration renews no record. That expires, a peer fences it, and time goes on. *)
    /\ \A n \in Nodes : WF_QState(registered[n] = 0 /\ FenceNode(n))
    /\ \A n \in Nodes, e \in Epochs : WF_QState(~Goes(n, e) /\ (Expire(n, e) \/ Drain(n, e)))
(* Did, for liveness: the steps are not told apart, as they are nowhere else than in VIEW. *)
Silent(what) == step' = step

QFairSpec == QSpec /\ Fairness

(* An unfinished run that no node is claiming, holding or giving back, and a node that could run it. The
   bound on lease epochs is the model's. *)
Waiting(v) ==
    /\ runs[v].status = "live"
    /\ \A u \in Versions : runs[u].status = "live" => runs[u].lease < MaxLease
    /\ \E n \in Nodes : registered[n] # 0 /\ ~Dead(Me(n))
    /\ \A n \in Nodes : slot[n][v] = FreeSlot

(* A place that some run of a live process has: one it is claiming, running or giving back. *)
PlaceFree == Cardinality({e \in roster : e \in Has(e[1])}) < Capacity

(* No run waits forever while the queue has a place that no run of a live process has. *)
NoneIsStarved == \A v \in Versions : ~<>[](Waiting(v) /\ PlaceFree)

-----------------------------------------------------------------------------
QTypeOK ==
    /\ \A v \in Versions : runs[v].status \in {"none", "live", "finished", "regenerated"}
    /\ \A n \in Nodes, v \in Versions :
         /\ slot[n][v].state \in {"none", "claiming", "held", "releasing"}
         /\ token[n][v].at \in {"idle", "reserved", "admitted", "ending"} => slot[n][v] = FreeSlot
         /\ token[n][v].at = "settling" => slot[n][v].state # "none"
         /\ token[n][v].at = "ceded" => slot[n][v].state = "releasing"
         /\ slot[n][v].state # "none" => token[n][v].at \notin {"idle", "reserved", "admitted", "ending"}
         /\ token[n][v].at = "unwinding" <=> (exec[n][v] # 0 /\ slot[n][v] = FreeSlot)

(* The limit. The roster never holds more than the queue's capacity, nor two entries of one run. *)
RosterWithinLimit == Cardinality(roster) <= Capacity
OneEntryPerRun == \A a, b \in roster : RunOf(a) = RunOf(b) => a = b

(* What is promised of the handlers, if all of Assumptions are so: no more of them run than the limit, whatever
   their registrations have come to. *)
HandlersWithinLimit == Cardinality({x \in Nodes \X Versions : exec[x[1]][x[2]] # 0}) <= Capacity

(* What holds without them, but for no-edits: a handler has its entry on the roster until its registration is dead,
   and nobody but its own node takes that away. *)
ExecutingIsAdmitted ==
    \A n \in Nodes, v \in Versions :
        exec[n][v] # 0 /\ ~Dead([node |-> n, epoch |-> exec[n][v]]) =>
            token[n][v].entry # NoEntry /\ token[n][v].entry \in roster
LiveEntryIsKept == "dropped a live node's entry" \notin wrong

(* While a registration stands nobody but its node may remove its entries, so there is none that the node does
   not know of. Those of one that is over are vacated. *)
NoStrandedEntry == \A e \in roster : Goes(e[1], e[2]) => e \in Has(e[1])

(* An unfinished exclusive run is the only one of its resource. *)
ExclusiveRunsAlone ==
    \A a, b \in Exclusive : runs[a].status = "live" /\ runs[b].status = "live" => a = b

LiveRegistrationIsKept == "ended a live registration" \notin wrong
SupersededStaysDown == "registered over another" \notin wrong
DispatchedByItsOwner == "dispatched another's run" \notin wrong
StartedRunIsNotSettled == "settled a started run" \notin wrong
OtherGenerationIsLeft == "wrote over another generation" \notin wrong
=============================================================================
