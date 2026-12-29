-------------------------------- MODULE fsm --------------------------------
(* The object backend's protocol for the runs of one resource: START and its abort, registration and
   fencing, claims, FINISH, and the archive pass. README.md says how to run it, what it leaves out and
   how to change it.

   Ref is docs/rfc-object-storage-commit-and-discovery-reference.md, and Live is
   docs/rfc-addendum-node-liveness.md. Each action names its section and the function it is of.

   A step is one storage request, with whatever its sender does before the next. A compare-and-swap that
   is answered is one step with the read before it: it lands only if what was read is still there, and
   its sender goes by nothing else that can change back. So is one that an owner sends without a read, on
   what it remembers of the manifest (knownObjects): refused, it reads. One that is NOT answered stays in flight, as the
   value it expects and the value it puts, and may land at any later step or never. The expectation is a
   value and not a revision, because on Tigris an ETag is a hash of the body.

   A process that stops is one that takes no further step, which every action here allows. Crash is only
   for a node that starts again. *)
EXTENDS Naturals, TLC

CONSTANTS
    Nodes, Versions,
    NoNode, NoVersion,
    Restarting,         \* the nodes that may register a second time
    MaxLease,           \* the highest lease epoch a claim may write
    MaxUnanswered,      \* writes that storage does not answer
    Broken              \* rules that are not kept, for the configurations that must fail

(* The generation of the storage layout this describes. spec_test.go compares it with storageGeneration
   (objstore_format.go): whoever raises that looks here. *)
StorageGeneration == 1018

VARIABLES
    lock,               \* the version the resource's lock names
    runs,               \* runs/<version>
    record,             \* nodes/<node>: its epoch, and whether that is fenced
    events,             \* the FINISH events of each version, by the finisher that wrote them
    entry,              \* the versions with a runs-by-resource entry
    markers,            \* the due markers of each version, by finisher
    history,            \* the finisher each version's history record is of
    registered,         \* the epoch each node believes it is registered at, 0 for none
    slot,               \* each node's lease slot for each version, and the registration it was taken under
    start,              \* the START of each version: how far it is, and whose
    reaping,            \* versions whose lock a reader is about to delete: a broken rule's alone
    flying,             \* unanswered writes that have not landed
    unanswered,         \* how many there have been
    violated,           \* writes that landed after their sender decided against them: see NoLateWrite
    step                \* the last action, for TLC to print and not part of the state (State). Declared
                        \* last, so that Symmetry goes by the others

bucket == <<lock, runs, record, events, entry, markers, history>>
State == <<bucket, registered, slot, start, reaping, flying, unanswered, violated>>
vars == <<State, step>>

-----------------------------------------------------------------------------
(* Records. *)

NoOwner == [node |-> NoNode, epoch |-> 0]
NoFinish == [node |-> NoNode, lease |-> 0]

Empty == [status |-> "none", owner |-> NoOwner, lease |-> 0, end |-> NoFinish]
Aborted == [Empty EXCEPT !.status = "aborted"]
Compact(m) == [Empty EXCEPT !.status = "archived", !.end = m.end]
Owned(o, lease) == [Empty EXCEPT !.status = "live", !.owner = o, !.lease = lease]

IsRun(m) == m.status \in {"live", "finished", "archived"}
Terminal(m) == m.status \in {"finished", "archived"}

(* A slot's state is one leaseState (objstore_lease.go), less what tells a queue or a goroutine apart. Its
   epoch is that of the registration it was taken under (acquisition). A node takes a slot only when it
   is registered and has none for the version (reserve), whether for a START or for a claim, so it never
   claims a run it is starting.
     starting    a START has it, until its caller is told (leaseClaiming)
     claiming    a claim went unanswered, and resolveClaim has yet to say what became of it (leaseClaiming)
     held        the lease is installed, and the run executes
     flipping    its FINISH's records are written
     releasing   clearOwner is being sent, until it is answered *)
FreeSlot == [state |-> "none", lease |-> 0, epoch |-> 0]

Me(n) == [node |-> n, epoch |-> registered[n]]

Slot(n, state, lease) == [state |-> state, lease |-> lease, epoch |-> registered[n]]

(* reserve: what a START and a claim both ask before anything else. *)
MayReserve(n, v) ==
    /\ registered[n] # 0
    /\ slot[n][v] = FreeSlot \/ ("unreserved-start" \in Broken /\ slot[n][v].state = "starting")

(* Death is final: an epoch is fenced for good, and never used again. Live, Death. *)
Dead(o) == \/ record[o.node].epoch > o.epoch
           \/ record[o.node].epoch = o.epoch /\ record[o.node].fenced

FinishOf(n, v) == [node |-> n, lease |-> slot[n][v].lease]

-----------------------------------------------------------------------------
Init ==
    /\ lock = NoVersion
    /\ runs = [v \in Versions |-> Empty]
    /\ record = [n \in Nodes |-> [epoch |-> 1, fenced |-> FALSE]]
    /\ events = [v \in Versions |-> {}]
    /\ entry = {}
    /\ markers = [v \in Versions |-> {}]
    /\ history = [v \in Versions |-> NoFinish]
    /\ registered = [n \in Nodes |-> 1]
    /\ slot = [n \in Nodes |-> [v \in Versions |-> FreeSlot]]
    /\ start = [v \in Versions |-> [at |-> "idle", owner |-> NoOwner, loose |-> FALSE]]
    /\ reaping = {}
    /\ flying = {}
    /\ unanswered = 0
    /\ violated = {}
    /\ step = <<"Init">>

(* Send leaves a write in flight: its sender was not told, and it lands later or never. *)
Send(write) ==
    /\ unanswered < MaxUnanswered
    /\ unanswered' = unanswered + 1
    /\ flying' = flying \cup {write}

(* A compare-and-swap of runs/<v> sent from a slot. by is the owner the slot is of, and decided whether it
   has said what became of the write. A node has one slot for a version at a time, so the writes of one
   owner that are not decided are all its slot's. *)
Write(n, v, new, kind) ==
    [kind |-> kind, version |-> v, expect |-> runs[v], new |-> new,
     by |-> [node |-> n, epoch |-> IF slot[n][v] = FreeSlot THEN registered[n] ELSE slot[n][v].epoch],
     decided |-> FALSE]

(* The slot of n for v ends, or is held: whoever sent its writes now acts as if none of them will land. It
   stays so whatever the node does next. A sender that stops because its registration is over has decided
   nothing: nobody goes by the owner it wrote. *)
Decide(n, v) ==
    flying' = {IF w.version = v /\ w.by = [node |-> n, epoch |-> slot[n][v].epoch]
               THEN [w EXCEPT !.decided = TRUE] ELSE w : w \in flying}

-----------------------------------------------------------------------------
(* START. Ref, Lifecycle and START outcomes; writeStart, settleStart (objstore_start.go).

   start[v].at goes from idle through
     locking     before or at takeLock
     creating    the lock is its own, and the manifest's create is next
     settling    it failed, and before that create was sent
     asking      it failed, and that create was sent
   to what its caller is told:
     ok, aborted, unknown (StartUnknownError), or failed, which is any other error;
   or to stopped, when its process did.
   Its event and parent link are left out, and so is the abort's marker, which only brings the archive
   pass to those two. *)

At(v, where) == start' = [start EXCEPT ![v].at = where]

(* appendStart returns. The slot it reserved becomes the lease's if the run is this START's to run
   (leaseStarted), and is given up otherwise (claimAbandoned). Neither is done to a slot that the loss of
   the registration has ended. Whose the START was matters after that only when it is unknown
   (OwnerHoldsItsRun). *)
Return(v, answer, mine) ==
    LET o == start[v].owner IN
    /\ start' = [start EXCEPT ![v] =
         [at |-> answer, owner |-> IF answer = "unknown" THEN o ELSE NoOwner, loose |-> FALSE]]
    /\ slot' = [slot EXCEPT ![o.node][v] =
         IF @.state # "starting" THEN @
         ELSE IF mine THEN [@ EXCEPT !.state = "held"] ELSE FreeSlot]

(* appendStart reserves the version's slot before it sends anything. *)
BeginStart(n, v) ==
    /\ start[v].at = "idle"
    /\ MayReserve(n, v)
    /\ start' = [start EXCEPT ![v] = [at |-> "locking", owner |-> Me(n), loose |-> FALSE]]
    /\ slot' = [slot EXCEPT ![n][v] = Slot(n, "starting", 1)]
    /\ UNCHANGED <<bucket, registered, reaping, flying, unanswered, violated>>

(* takeLock: a create, or finding its own unanswered one. *)
TakeLock(v) ==
    /\ start[v].at = "locking"
    /\ \/ lock = NoVersion
       \/ lock = v
    /\ lock' = v
    /\ At(v, "creating")
    /\ UNCHANGED <<runs, record, events, entry, markers, history, registered, slot, reaping, flying,
                   unanswered, violated>>

TakeLockUnanswered(v) ==
    /\ start[v].at = "locking"
    /\ Send([kind |-> "lock", version |-> v, expect |-> Empty, new |-> Empty, by |-> NoOwner,
             decided |-> FALSE])
    /\ start' = [start EXCEPT ![v].loose = TRUE]
    /\ UNCHANGED <<bucket, registered, slot, reaping, violated>>

(* It gives up, for whatever reason: the resource is taken, or its time is up. Nothing has to be settled
   when no write is loose. *)
GiveUpStart(v) ==
    /\ \/ start[v].at = "locking"
       \/ start[v].at = "creating"
    /\ IF start[v].at = "locking" /\ ~start[v].loose
       THEN Return(v, "failed", FALSE)
       ELSE At(v, "settling") /\ UNCHANGED slot
    /\ UNCHANGED <<bucket, registered, reaping, flying, unanswered, violated>>

(* The commit. *)
Commit(v) ==
    /\ start[v].at = "creating"
    /\ IF runs[v] = Empty
       THEN /\ runs' = [runs EXCEPT ![v] = Owned(start[v].owner, 1)]
            /\ Return(v, "ok", TRUE)
       ELSE /\ At(v, "asking")
            /\ UNCHANGED <<runs, slot>>
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, reaping, flying,
                   unanswered, violated>>

CommitUnanswered(v) ==
    /\ start[v].at = "creating"
    /\ runs[v] = Empty
    /\ Send([kind |-> "create", version |-> v, expect |-> Empty, new |-> Owned(start[v].owner, 1),
             by |-> NoOwner, decided |-> FALSE])
    /\ At(v, "asking")
    /\ UNCHANGED <<bucket, registered, slot, reaping, violated>>

(* #68: a START did not reserve, so a claim here could take the run between the landing of the create,
   which is CommitUnanswered and Land, and its answer, which is this. It installed its lease all the
   same. *)
CommitReturns(v) ==
    LET o == start[v].owner IN
    /\ "unreserved-start" \in Broken
    /\ start[v].at = "asking"
    /\ runs[v].status = "live"
    /\ registered[o.node] = o.epoch
    /\ start' = [start EXCEPT ![v] = [at |-> "ok", owner |-> NoOwner, loose |-> FALSE]]
    /\ slot' = [slot EXCEPT ![o.node][v] = Slot(o.node, "held", 1)]
    /\ UNCHANGED <<bucket, registered, reaping, flying, unanswered, violated>>

(* occupyVersion: it aborts its own version, or reads what is there. A START that finds itself committed
   says so, whoever has the run by then (startCommitted). *)
Settle(v) ==
    /\ start[v].at \in {"settling", "asking"}
    /\ IF runs[v] = Empty THEN runs' = [runs EXCEPT ![v] = Aborted] ELSE UNCHANGED runs
    /\ LET mine == runs[v].status = "live" /\ runs[v].owner = start[v].owner /\ runs[v].lease = 1 IN
       CASE runs[v] \in {Empty, Aborted} -> Return(v, "aborted", FALSE)
         [] "start-owner" \in Broken /\ runs[v].status = "live" /\ ~mine -> Return(v, "failed", FALSE)
         [] OTHER -> Return(v, "ok", mine)
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, reaping, flying,
                   unanswered, violated>>

(* An abort over a record that is there already can never land, so it is not worth sending here. *)
SettleUnanswered(v) ==
    /\ start[v].at \in {"settling", "asking"}
    /\ runs[v] = Empty
    /\ Send([kind |-> "abort", version |-> v, expect |-> Empty, new |-> Aborted, by |-> NoOwner,
             decided |-> FALSE])
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, violated>>

(* It could neither abort nor read. *)
StopAsking(v) ==
    /\ start[v].at \in {"settling", "asking"}
    /\ Return(v, IF start[v].at = "asking" THEN "unknown" ELSE "failed", FALSE)
    /\ UNCHANGED <<bucket, registered, reaping, flying, unanswered, violated>>

-----------------------------------------------------------------------------
(* Locks. Ref, Lifecycle, Abort; settleHolder and abortStart (objstore_abort.go), reapTerminalLock and
   releaseLock (objstore_store.go). *)

(* A reader of the lock aborts a START that is overdue. Age only says when to try, so it may be at any
   moment. *)
AbortOverdue(v) ==
    /\ lock = v
    /\ runs[v] = Empty \/ ("blind-abort" \in Broken /\ runs[v].status = "live")
    /\ "reap-without-abort" \notin Broken
    /\ runs' = [runs EXCEPT ![v] = Aborted]
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, slot, start, reaping,
                   flying, unanswered, violated>>

Over(v) == Terminal(runs[v]) \/ runs[v] = Aborted

(* Whoever reads the lock over a version that is over, a scan, another START or the finisher itself,
   deletes it under the ETag it read. Over is for good, so however late the delete, all that matters is
   whether the lock still names the version. *)
Reap(v) ==
    /\ lock = v
    /\ Over(v)
    /\ lock' = NoVersion
    /\ UNCHANGED <<runs, record, events, entry, markers, history, registered, slot, start, reaping,
                   flying, unanswered, violated>>

(* The two ways it was once done, where what matters can change between the read and the delete, so each
   is a step. The finisher deleted the lock whatever it named by then. A reader deleted that of an overdue
   START, if it was still the lock it had read, and wrote nothing to stop the START. *)
DecideReap(v) ==
    /\ lock = v
    /\ v \notin reaping
    /\ \/ "unconditional-delete" \in Broken /\ runs[v].status = "finished"
       \/ "reap-without-abort" \in Broken /\ runs[v] = Empty
    /\ reaping' = reaping \cup {v}
    /\ UNCHANGED <<bucket, registered, slot, start, flying, unanswered, violated>>

ReapDecided(v) ==
    /\ v \in reaping
    /\ reaping' = reaping \ {v}
    /\ lock' = IF lock = v \/ "unconditional-delete" \in Broken THEN NoVersion ELSE lock
    /\ UNCHANGED <<runs, record, events, entry, markers, history, registered, slot, start, flying,
                   unanswered, violated>>

-----------------------------------------------------------------------------
(* Nodes. Live, Registration and renewal, Death; objstore_node.go. *)

(* Anyone may fence a node whose record has expired, and it may fence itself (fence, fenceSelf). Time is
   not modelled, so it may be at any moment, before the node has noticed that it lost its registration. *)
Fence(n) ==
    /\ ~record[n].fenced
    /\ record' = [record EXCEPT ![n].fenced = TRUE]
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, registered, slot, start, reaping,
                   flying, unanswered, violated>>

(* renew: a compare-and-swap, so it is refused once the record is fenced. What it changes, the expiry, is
   not modelled, so the renewal that is right changes nothing here. *)
Renew(n) ==
    /\ "blind-renewal" \in Broken
    /\ registered[n] = record[n].epoch
    /\ record[n].fenced
    /\ record' = [record EXCEPT ![n].fenced = FALSE]
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, registered, slot, start, reaping,
                   flying, unanswered, violated>>

(* endRegistration: every lease and reservation of the node ends at once, whoever learned that the
   registration is over. A START goes on, under the epoch it captured, and so does a release, whose slot
   is refused to any claim until it ends. *)
LoseRegistration(n) ==
    /\ registered[n] # 0
    /\ registered' = [registered EXCEPT ![n] = 0]
    /\ slot' = [slot EXCEPT ![n] =
         [v \in Versions |-> IF slot[n][v].state = "releasing" THEN slot[n][v] ELSE FreeSlot]]
    /\ UNCHANGED <<bucket, start, reaping, flying, unanswered, violated>>

MayRegisterAgain(n) == n \in Restarting /\ record[n].epoch < 2

(* The process of a node stops, and what it was doing with it. Its requests may still land. *)
Crash(n) ==
    /\ MayRegisterAgain(n)
    /\ registered' = [registered EXCEPT ![n] = 0]
    /\ slot' = [slot EXCEPT ![n] = [v \in Versions |-> FreeSlot]]
    /\ start' = [v \in Versions |->
         IF start[v].owner.node = n /\ start[v].at # "unknown"
         THEN [at |-> "stopped", owner |-> NoOwner, loose |-> FALSE] ELSE start[v]]
    /\ UNCHANGED <<bucket, reaping, flying, unanswered, violated>>

(* attemptRegistration: always at an epoch the counter never gave out (issueEpoch), whether or not the
   last one was fenced. *)
Register(n) ==
    /\ registered[n] = 0
    /\ MayRegisterAgain(n)
    /\ LET again == \/ "reused-epoch" \in Broken /\ record[n].fenced
                    \/ "reused-live-epoch" \in Broken /\ ~record[n].fenced
           epoch == IF again THEN record[n].epoch ELSE record[n].epoch + 1
       IN
       /\ record' = [record EXCEPT ![n] = [epoch |-> epoch, fenced |-> FALSE]]
       /\ registered' = [registered EXCEPT ![n] = epoch]
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, slot, start, reaping, flying,
                   unanswered, violated>>

-----------------------------------------------------------------------------
(* Claims. Live, Ownership and takeover; claimReserved, resolveClaim, clearOwner (objstore_lease.go).
   A cancel of a run that never started claims it in the same way (claimPending). *)

(* claimable, which is asked of a run whose slot the claim has reserved. So a node takes what its own
   registration owns only when it has lost track of it, as after a START that is unknown. *)
Claimable(n, v) ==
    LET m == runs[v] IN
    /\ m.status = "live" \/ ("claim-any-status" \in Broken /\ m = Aborted)
    /\ m.lease < MaxLease
    /\ \/ m.owner = NoOwner
       \/ m.owner.node = n /\ m.owner.epoch <= registered[n]
       \/ m.owner.node \notin {n, NoNode} /\ (Dead(m.owner) \/ "claim-without-death" \in Broken)

Claim(n, v) ==
    /\ MayReserve(n, v)
    /\ Claimable(n, v)
    /\ runs' = [runs EXCEPT ![v] = Owned(Me(n), runs[v].lease + 1)]
    /\ slot' = [slot EXCEPT ![n][v] = Slot(n, "held", runs[v].lease + 1)]
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, start, reaping, flying,
                   unanswered, violated>>

ClaimUnanswered(n, v) ==
    /\ MayReserve(n, v)
    /\ Claimable(n, v)
    /\ LET lease == runs[v].lease + 1 IN
       /\ Send(Write(n, v, Owned(Me(n), lease), "claim"))
       /\ slot' = [slot EXCEPT ![n][v] = Slot(n, "claiming", lease)]
    /\ UNCHANGED <<bucket, registered, start, reaping, violated>>

ClaimedAt(n, v, lease) ==
    runs[v].status = "live" /\ runs[v].owner = Me(n) /\ runs[v].lease = lease

(* #104: a claim that was refused by its own earlier write sent another over it. *)
ClaimAgain(n, v) ==
    /\ "second-claim" \in Broken
    /\ slot[n][v].state = "claiming"
    /\ ClaimedAt(n, v, slot[n][v].lease)
    /\ runs[v].lease < MaxLease
    /\ LET lease == runs[v].lease + 1 IN
       /\ Send(Write(n, v, Owned(Me(n), lease), "claim"))
       /\ slot' = [slot EXCEPT ![n][v].lease = lease]
    /\ UNCHANGED <<bucket, registered, start, reaping, violated>>

(* What a claim went by before #104 was fixed: any lease epoch at which the run named it. One is the epoch
   of its own first write, which its second is still over (second-claim). The other is a lease its node
   had lost track of, which only a START leaves, and a START's lease epoch is always 1 (earlier-epoch). *)
AdoptsEarlier(n, v) ==
    /\ ClaimedAt(n, v, runs[v].lease)
    /\ \/ "second-claim" \in Broken /\ runs[v].lease > 1
       \/ "earlier-epoch" \in Broken /\ runs[v].lease = 1

(* resolveClaim reads the manifest. A claim that is not seen to have landed is given back as though it
   had. *)
ResolveClaim(n, v) ==
    /\ slot[n][v].state = "claiming"
    /\ slot' = [slot EXCEPT ![n][v] =
         CASE Terminal(runs[v]) -> FreeSlot
           [] ClaimedAt(n, v, slot[n][v].lease) -> [@ EXCEPT !.state = "held"]
           [] AdoptsEarlier(n, v) -> [@ EXCEPT !.state = "held", !.lease = runs[v].lease]
           [] "unguarded-claim" \in Broken -> FreeSlot
           [] OTHER -> [@ EXCEPT !.state = "releasing"]]
    /\ IF slot'[n][v].state = "releasing" THEN UNCHANGED flying ELSE Decide(n, v)
    /\ UNCHANGED <<bucket, registered, start, reaping, unanswered, violated>>

(* The node gives a run back: a failed resume, or a FINISH it cannot record. *)
Release(n, v) ==
    /\ slot[n][v].state = "held"
    /\ slot' = [slot EXCEPT ![n][v].state = "releasing"]
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated>>

(* clearOwner, sent until it is answered, under the registration the slot was taken under. A manifest one
   lease epoch short is one that the claim was written over, and the claim may be on its way: raising the
   epoch leaves it nothing to match. *)
Short(n, v) == runs[v].lease = slot[n][v].lease - 1

MayClear(n, v) ==
    LET s == slot[n][v] IN
    /\ runs[v].status = "live"
    /\ \/ runs[v].owner = [node |-> n, epoch |-> s.epoch] /\ runs[v].lease <= s.lease
       \/ Short(n, v)

Cleared(n, v) ==
    Owned(NoOwner, IF Short(n, v) /\ "epoch-not-raised" \notin Broken THEN slot[n][v].lease ELSE runs[v].lease)

ClearOwner(n, v) ==
    /\ slot[n][v].state = "releasing"
    /\ runs' = IF MayClear(n, v) THEN [runs EXCEPT ![v] = Cleared(n, v)] ELSE runs
    /\ slot' = [slot EXCEPT ![n][v] = FreeSlot]
    /\ Decide(n, v)
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, start, reaping, unanswered,
                   violated>>

ClearOwnerUnanswered(n, v) ==
    /\ slot[n][v].state = "releasing"
    /\ MayClear(n, v)
    /\ Send(Write(n, v, Cleared(n, v), "release"))
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, violated>>

(* resendRelease: a release that was not answered is not sent again once its registration is over. *)
StopReleasing(n, v) ==
    /\ slot[n][v].state = "releasing"
    /\ slot[n][v].epoch # registered[n]
    /\ slot' = [slot EXCEPT ![n][v] = FreeSlot]
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated>>

-----------------------------------------------------------------------------
(* FINISH. Ref, Lifecycle and FINISH outcome and recovery; commitFinish, reconcileFinish
   (objstore_store.go). A lease records one FINISH: one that is not confirmed gives the lease back. *)

FinishRecords(f, v) ==
    /\ events' = [events EXCEPT ![v] = @ \cup {f}]
    /\ entry' = IF "flip-before-entry" \in Broken THEN entry ELSE entry \cup {v}
    /\ markers' = [markers EXCEPT ![v] = @ \cup {f}]

RecordFinish(n, v) ==
    /\ slot[n][v].state = "held"
    /\ FinishRecords(FinishOf(n, v), v)
    /\ slot' = [slot EXCEPT ![n][v].state = "flipping"]
    /\ UNCHANGED <<lock, runs, record, history, registered, start, reaping, flying, unanswered, violated>>

RecordFinishUnanswered(n, v) ==
    /\ slot[n][v].state = "held"
    /\ Send([kind |-> "records", version |-> v, expect |-> Empty,
             new |-> [Empty EXCEPT !.end = FinishOf(n, v)], by |-> NoOwner, decided |-> FALSE])
    /\ slot' = [slot EXCEPT ![n][v].state = "releasing"]
    /\ UNCHANGED <<bucket, registered, start, reaping, violated>>

(* checkFence. *)
Fenced(n, v) == ~(runs[v].status = "live" /\ runs[v].owner = Me(n) /\ runs[v].lease = slot[n][v].lease)

Finished(n, v) == [runs[v] EXCEPT !.status = "finished", !.end = FinishOf(n, v)]

(* The commit. One that is refused ends the lease. *)
Flip(n, v) ==
    /\ slot[n][v].state = "flipping"
    /\ IF ~Fenced(n, v) \/ ("no-fence-check" \in Broken /\ runs[v].status = "live")
       THEN runs' = [runs EXCEPT ![v] = Finished(n, v)]
       ELSE UNCHANGED runs
    /\ slot' = [slot EXCEPT ![n][v] = FreeSlot]
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, start, reaping, flying,
                   unanswered, violated>>

(* reconcileFinish gives the lease back, which also refuses the flip if it has yet to land. *)
FlipUnanswered(n, v) ==
    /\ slot[n][v].state = "flipping"
    /\ ~Fenced(n, v)
    /\ Send(Write(n, v, Finished(n, v), "flip"))
    /\ slot' = [slot EXCEPT ![n][v].state = "releasing"]
    /\ UNCHANGED <<bucket, registered, start, reaping, violated>>

-----------------------------------------------------------------------------
(* After the flip. Ref, Lifecycle, Archive; cleanUpFinished, compactRun (objstore_archive.go). Whoever
   does these goes by a terminal manifest it has read, which never changes but to its compact record, so
   it does not matter who, or how late. *)

WriteHistory(v) ==
    /\ runs[v].status = "finished"
    /\ history[v] = NoFinish
    /\ history' = [history EXCEPT ![v] = runs[v].end]
    /\ UNCHANGED <<lock, runs, record, events, entry, markers, registered, slot, start, reaping, flying,
                   unanswered, violated>>

(* The pass comes to a run by the marker its manifest names. *)
Due(v) == runs[v].status = "finished" /\ runs[v].end \in markers[v]

DeleteEvents(v) ==
    /\ Due(v)
    /\ history[v] # NoFinish \/ "events-before-history" \in Broken
    /\ events[v] # {}
    /\ events' = [events EXCEPT ![v] = {}]
    /\ UNCHANGED <<lock, runs, record, entry, markers, history, registered, slot, start, reaping, flying,
                   unanswered, violated>>

CompactRun(v) ==
    /\ Due(v)
    /\ history[v] # NoFinish
    /\ events[v] = {}
    /\ runs' = [runs EXCEPT ![v] = Compact(@)]
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, slot, start, reaping,
                   flying, unanswered, violated>>

(* The marker of a run that is archived, or that finished under another. That of a live run is kept: its
   FINISH may yet land. dropOutrunMarker also asks that the marker the manifest names is there, which
   FinishedRunHasMarker says it always is. *)
DropMarker(v) ==
    /\ \E f \in markers[v] :
         /\ \/ runs[v].status = "archived"
            \/ runs[v].status = "finished" /\ runs[v].end # f
            \/ runs[v].status = "live" /\ "drop-live-marker" \in Broken
         /\ markers' = [markers EXCEPT ![v] = @ \ {f}]
    /\ UNCHANGED <<lock, runs, record, events, entry, history, registered, slot, start, reaping, flying,
                   unanswered, violated>>

-----------------------------------------------------------------------------
(* A write whose sender was not told arrives. *)

Land(write) ==
    /\ write \in flying
    /\ flying' = flying \ {write}
    /\ LET v == write.version IN
       CASE write.kind = "lock" ->
              /\ lock' = IF lock = NoVersion THEN v ELSE lock
              /\ UNCHANGED <<runs, events, entry, markers, violated>>
         [] write.kind = "records" ->
              /\ FinishRecords(write.new.end, v)
              /\ UNCHANGED <<lock, runs, violated>>
         [] OTHER ->
              /\ IF runs[v] = write.expect
                 THEN /\ runs' = [runs EXCEPT ![v] = write.new]
                      /\ violated' = IF ~write.decided THEN violated ELSE violated \cup
                           {[kind |-> write.kind, lost |-> registered[write.by.node] # write.by.epoch]}
                 ELSE UNCHANGED <<runs, violated>>
              /\ UNCHANGED <<lock, events, entry, markers>>
    /\ UNCHANGED <<record, history, registered, slot, start, reaping, unanswered>>

-----------------------------------------------------------------------------
Did(what) == step' = what

Next ==
    \/ \E n \in Nodes, v \in Versions :
         \/ BeginStart(n, v) /\ Did(<<"BeginStart", n, v>>)
         \/ Claim(n, v) /\ Did(<<"Claim", n, v>>)
         \/ ClaimUnanswered(n, v) /\ Did(<<"ClaimUnanswered", n, v>>)
         \/ ClaimAgain(n, v) /\ Did(<<"ClaimAgain", n, v>>)
         \/ ResolveClaim(n, v) /\ Did(<<"ResolveClaim", n, v>>)
         \/ Release(n, v) /\ Did(<<"Release", n, v>>)
         \/ ClearOwner(n, v) /\ Did(<<"ClearOwner", n, v>>)
         \/ ClearOwnerUnanswered(n, v) /\ Did(<<"ClearOwnerUnanswered", n, v>>)
         \/ StopReleasing(n, v) /\ Did(<<"StopReleasing", n, v>>)
         \/ RecordFinish(n, v) /\ Did(<<"RecordFinish", n, v>>)
         \/ RecordFinishUnanswered(n, v) /\ Did(<<"RecordFinishUnanswered", n, v>>)
         \/ Flip(n, v) /\ Did(<<"Flip", n, v>>)
         \/ FlipUnanswered(n, v) /\ Did(<<"FlipUnanswered", n, v>>)
    \/ \E v \in Versions :
         \/ TakeLock(v) /\ Did(<<"TakeLock", v>>)
         \/ TakeLockUnanswered(v) /\ Did(<<"TakeLockUnanswered", v>>)
         \/ GiveUpStart(v) /\ Did(<<"GiveUpStart", v>>)
         \/ Commit(v) /\ Did(<<"Commit", v>>)
         \/ CommitUnanswered(v) /\ Did(<<"CommitUnanswered", v>>)
         \/ CommitReturns(v) /\ Did(<<"CommitReturns", v>>)
         \/ Settle(v) /\ Did(<<"Settle", v>>)
         \/ SettleUnanswered(v) /\ Did(<<"SettleUnanswered", v>>)
         \/ StopAsking(v) /\ Did(<<"StopAsking", v>>)
         \/ AbortOverdue(v) /\ Did(<<"AbortOverdue", v>>)
         \/ Reap(v) /\ Did(<<"Reap", v>>)
         \/ DecideReap(v) /\ Did(<<"DecideReap", v>>)
         \/ ReapDecided(v) /\ Did(<<"ReapDecided", v>>)
         \/ WriteHistory(v) /\ Did(<<"WriteHistory", v>>)
         \/ DeleteEvents(v) /\ Did(<<"DeleteEvents", v>>)
         \/ CompactRun(v) /\ Did(<<"CompactRun", v>>)
         \/ DropMarker(v) /\ Did(<<"DropMarker", v>>)
    \/ \E n \in Nodes :
         \/ Fence(n) /\ Did(<<"Fence", n>>)
         \/ Renew(n) /\ Did(<<"Renew", n>>)
         \/ LoseRegistration(n) /\ Did(<<"LoseRegistration", n>>)
         \/ Crash(n) /\ Did(<<"Crash", n>>)
         \/ Register(n) /\ Did(<<"Register", n>>)
    \/ \E w \in flying : Land(w) /\ Did(<<"Land", w.kind, w.version>>)

Spec == Init /\ [][Next]_vars

(* For safety alone: which version is which does not matter, nor which node, among those that may do the
   same. *)
Alike == {p \in Permutations(Nodes) : {p[n] : n \in Restarting} = Restarting}
Symmetry == Alike \cup Permutations(Versions)

-----------------------------------------------------------------------------
(* What must hold in every state. The letters are those of Ref, Invariants. *)

TypeOK ==
    /\ lock \in Versions \cup {NoVersion}
    /\ \A v \in Versions :
         /\ runs[v].status \in {"none", "live", "finished", "archived", "aborted"}
         /\ runs[v].lease \in 0..MaxLease
         /\ (runs[v].owner.node = NoNode) = (runs[v].owner.epoch = 0)
         /\ start[v].at \in {"idle", "locking", "creating", "settling", "asking",
                             "ok", "aborted", "unknown", "failed", "stopped"}
    /\ \A n \in Nodes, v \in Versions :
         /\ slot[n][v].state \in {"none", "starting", "claiming", "held", "flipping", "releasing"}
         /\ slot[n][v].state \notin {"none", "releasing"} => slot[n][v].epoch = registered[n]

(* K: an unfinished run holds its lock, so a resource never has two. The second is what the first is
   for. *)
LiveRunHoldsLock == \A v \in Versions : runs[v].status = "live" => lock = v
OneRunAtATime == \A a, b \in Versions : runs[a].status = "live" /\ runs[b].status = "live" => a = b

(* T: a finished run has its resource entry. *)
FinishedRunHasEntry == \A v \in Versions : Terminal(runs[v]) => v \in entry

(* G: a finished run has the marker it names, until it is archived. *)
FinishedRunHasMarker == \A v \in Versions : runs[v].status = "finished" => runs[v].end \in markers[v]

(* R: a finished run's FINISH event exists until its history does, and history is of the FINISH that
   won. *)
OutcomeIsKept ==
    \A v \in Versions : Terminal(runs[v]) =>
        IF history[v] = NoFinish THEN runs[v].end \in events[v] ELSE history[v] = runs[v].end

(* What a START told its caller. A run it called failed never was one, now or later. *)
StartToldTheTruth ==
    \A v \in Versions :
        /\ start[v].at = "ok" => IsRun(runs[v])
        /\ start[v].at = "aborted" => runs[v] = Aborted
        /\ start[v].at = "failed" => ~IsRun(runs[v])

(* E3: a run is finished by the owner it had. An owner that lost it to a takeover cannot. *)
FinishedByItsOwner ==
    \A v \in Versions : runs[v].status = "finished" =>
        runs[v].end = [node |-> runs[v].owner.node, lease |-> runs[v].lease]

(* A run that names a registration a node believes it has is that node's at the same lease epoch, or
   being taken or given back. What #104 broke: a live owner that did not hold its run, or was fenced by
   its own late write.

   A START that could not say what became of it may leave such a run, which that node's next claim pass
   takes (Claimable). That is the run as the START wrote it, at lease epoch 1. One at a later epoch was
   written by a claim, which has to be held or given back whatever the START before it said. *)
LeftByStart(n, v) ==
    slot[n][v] = FreeSlot /\ start[v].at = "unknown" /\ start[v].owner = Me(n) /\ runs[v].lease = 1

HoldsIfOwner(n, v) ==
    (runs[v].status = "live" /\ registered[n] # 0 /\ runs[v].owner = Me(n)) =>
        \/ slot[n][v].state \in {"held", "flipping"} /\ slot[n][v].lease = runs[v].lease
        \/ slot[n][v].state \in {"starting", "claiming", "releasing"} /\ slot[n][v].epoch = registered[n]
        \/ LeftByStart(n, v)

(* The second is the part of it where this node's START of the run is unknown. *)
OwnerHoldsItsRun == \A v \in Versions, n \in Nodes : HoldsIfOwner(n, v)
OwnerHoldsAfterUnknownStart ==
    \A v \in Versions, n \in Nodes : start[v].at = "unknown" /\ start[v].owner = Me(n) => HoldsIfOwner(n, v)

(* Two nodes hold a run only when the registration of one is dead. *)
OneLiveHolder ==
    \A v \in Versions, a, b \in Nodes :
        ( /\ a # b
          /\ slot[a][v].state \in {"held", "flipping"} /\ slot[b][v].state \in {"held", "flipping"} )
        => Dead(Me(a)) \/ Dead(Me(b))

(* The rule for late writes: a claim, a release or a flip that lands after its sender decided what became
   of it changes nothing. The second is the part of it where the sender's registration has ended since. *)
NoLateWrite == violated = {}
NoLateWriteOnceLost == \A w \in violated : ~w.lost

(* What must hold of every step. *)

(* C, A and O: a version is used once, finished is final, and the outcome never changes. *)
VersionStep(v) ==
    LET before == runs[v]
        after == runs'[v]
    IN
    /\ before.status = "aborted" => after = before
    /\ before.status = "live" => after.status \in {"live", "finished"}
    /\ before.status = "finished" => after = before \/ after = Compact(before)
    /\ before.status = "archived" => after = before
    (* The compact record drops the lease epoch. Until then it never falls. *)
    /\ after.status # "archived" => after.lease >= before.lease
VersionsAreFinal == [][\A v \in Versions : VersionStep(v)]_runs

(* A registration is at an epoch above every earlier one of its node, fenced or not. *)
EpochsAdvance ==
    [][\A n \in Nodes :
         registered'[n] \notin {0, registered[n]} => registered'[n] > record[n].epoch]_<<record, registered>>

(* An epoch is fenced for good. *)
EpochsAreFinal ==
    [][\A n \in Nodes :
         /\ record'[n].epoch >= record[n].epoch
         /\ record[n].fenced /\ record'[n].epoch = record[n].epoch => record'[n].fenced]_record
=============================================================================
