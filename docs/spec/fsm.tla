-------------------------------- MODULE fsm --------------------------------
(* The object backend's protocol for the runs of one resource: START and its abort, registration and
   fencing, claims, FINISH, and the archive pass. README.md says how to run it, what it leaves out and
   how to change it.

   Ref is docs/rfc-object-storage-commit-and-discovery-reference.md, and Live is
   docs/rfc-addendum-node-liveness.md. Each action names its section and the function it is of.

   A step is one storage request, with whatever its sender does before the next. A compare-and-swap that
   is answered is one step with the read before it: it lands only if what was read is still there, and
   its sender goes by nothing else that can change back. One that is NOT answered stays in flight, as the
   value it expects and the value it puts, and may land at any later step or never. The expectation is a
   value and not a revision, because on Tigris an ETag is a hash of the body.

   A crash needs no action. A process that takes no further step is one behaviour of every action here,
   and what else a crash does to a node is LoseRegistration. *)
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
StorageGeneration == 1016

VARIABLES
    lock,               \* the version the resource's lock names
    runs,               \* runs/<version>
    record,             \* nodes/<node>: its epoch, and whether that is fenced
    events,             \* the FINISH events of each version, by the finisher that wrote them
    entry,              \* the versions with a runs-by-resource entry
    markers,            \* the due markers of each version, by finisher
    history,            \* the finisher each version's history record is of
    registered,         \* the epoch each node believes it is registered at, 0 for none
    slot,               \* each node's lease slot for each version
    start,              \* the START of each version: how far it is, and whose
    reaping,            \* versions whose lock is to be deleted whatever it names: a broken rule's alone
    flying,             \* unanswered writes that have not landed
    unanswered,         \* how many there have been
    violated            \* the write rules a step has broken: see NoLateWrite

bucket == <<lock, runs, record, events, entry, markers, history>>
vars == <<bucket, registered, slot, start, reaping, flying, unanswered, violated>>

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

(* A slot's state is one leaseState (objstore_lease.go), less what tells a queue or a goroutine apart.
     claiming    a claim went unanswered, and resolveClaim has yet to say what became of it
     held        the lease is installed, and the run executes
     flipping    its FINISH's records are written
     releasing   clearOwner is being sent, until it is answered *)
FreeSlot == [state |-> "none", lease |-> 0]

Me(n) == [node |-> n, epoch |-> registered[n]]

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

(* Send leaves a write in flight: its sender was not told, and it lands later or never. *)
Send(write) ==
    /\ unanswered < MaxUnanswered
    /\ unanswered' = unanswered + 1
    /\ flying' = flying \cup {write}

Answered == UNCHANGED <<flying, unanswered>>

(* A compare-and-swap of runs/<v>, whichever step sends it. by is the slot it is sent from, for
   NoLateWrite. *)
Write(v, new, kind, by) ==
    [kind |-> kind, version |-> v, expect |-> runs[v], new |-> new, by |-> by]
NoSlot == [node |-> NoNode, epoch |-> 0, lease |-> 0]
SlotOf(n, v) == [node |-> n, epoch |-> registered[n], lease |-> slot[n][v].lease]

-----------------------------------------------------------------------------
(* START. Ref, Lifecycle and START outcomes; writeStart, settleStart (objstore_start.go).

   start[v].at goes from idle through
     locking     before or at takeLock
     creating    the lock is its own, and the manifest's create is next
     settling    it failed, and before that create was sent
     asking      it failed, and that create was sent
   to what its caller is told:
     ok, aborted, unknown (StartUnknownError), or failed, which is any other error.
   Its event and parent link are left out, and so is the abort's marker, which only brings the archive
   pass to those two. *)

At(v, where) == start' = [start EXCEPT ![v].at = where]

(* Its answer. Whose it was matters after that only when it was unknown (OwnerHoldsItsRun). *)
Tell(v, answer) ==
    start' = [start EXCEPT ![v] =
        [at |-> answer, owner |-> IF answer = "unknown" THEN @.owner ELSE NoOwner, loose |-> FALSE]]

BeginStart(n, v) ==
    /\ start[v].at = "idle"
    /\ registered[n] # 0
    /\ start' = [start EXCEPT ![v] = [at |-> "locking", owner |-> Me(n), loose |-> FALSE]]
    /\ UNCHANGED <<bucket, registered, slot, reaping, flying, unanswered, violated>>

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
    /\ Send([kind |-> "lock", version |-> v, expect |-> Empty, new |-> Empty, by |-> NoSlot])
    /\ start' = [start EXCEPT ![v].loose = TRUE]
    /\ UNCHANGED <<bucket, registered, slot, reaping, violated>>

(* It gives up, for whatever reason: the resource is taken, or its time is up. Nothing has to be settled
   when no write is loose. *)
GiveUpStart(v) ==
    /\ \/ start[v].at = "locking"
       \/ start[v].at = "creating"
    /\ IF start[v].at = "locking" /\ ~start[v].loose THEN Tell(v, "failed") ELSE At(v, "settling")
    /\ UNCHANGED <<bucket, registered, slot, reaping, flying, unanswered, violated>>

(* leaseStarted: the lease is installed only under the registration the START captured. *)
Install(v) ==
    LET o == start[v].owner IN
    IF registered[o.node] = o.epoch /\ slot[o.node][v] = FreeSlot
    THEN slot' = [slot EXCEPT ![o.node][v] = [state |-> "held", lease |-> 1]]
    ELSE UNCHANGED slot

(* The commit. *)
Commit(v) ==
    /\ start[v].at = "creating"
    /\ IF runs[v] = Empty
       THEN /\ runs' = [runs EXCEPT ![v] = Owned(start[v].owner, 1)]
            /\ Tell(v, "ok")
            /\ Install(v)
       ELSE /\ At(v, "asking")
            /\ UNCHANGED <<runs, slot>>
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, reaping, flying,
                   unanswered, violated>>

CommitUnanswered(v) ==
    /\ start[v].at = "creating"
    /\ Send([kind |-> "create", version |-> v, expect |-> Empty, new |-> Owned(start[v].owner, 1),
             by |-> NoSlot])
    /\ At(v, "asking")
    /\ UNCHANGED <<bucket, registered, slot, reaping, violated>>

(* occupyVersion: it aborts its own version, or reads what is there. A START that finds itself committed
   says so, whoever has the run by then (startCommitted). *)
Settle(v) ==
    /\ start[v].at \in {"settling", "asking"}
    /\ CASE runs[v] = Empty ->
              /\ runs' = [runs EXCEPT ![v] = Aborted]
              /\ Tell(v, "aborted")
              /\ UNCHANGED slot
         [] runs[v] = Aborted ->
              /\ Tell(v, "aborted")
              /\ UNCHANGED <<runs, slot>>
         [] runs[v].status = "live" ->
              LET mine == runs[v].owner = start[v].owner /\ runs[v].lease = 1 IN
              /\ Tell(v, IF "start-owner" \in Broken /\ ~mine THEN "failed" ELSE "ok")
              /\ IF mine THEN Install(v) ELSE UNCHANGED slot
              /\ UNCHANGED runs
         [] OTHER ->
              /\ Tell(v, "ok")
              /\ UNCHANGED <<runs, slot>>
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, reaping, flying,
                   unanswered, violated>>

SettleUnanswered(v) ==
    /\ start[v].at \in {"settling", "asking"}
    /\ Send([kind |-> "abort", version |-> v, expect |-> Empty, new |-> Aborted, by |-> NoSlot])
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, violated>>

(* It could neither abort nor read. *)
StopAsking(v) ==
    /\ start[v].at \in {"settling", "asking"}
    /\ Tell(v, IF start[v].at = "asking" THEN "unknown" ELSE "failed")
    /\ UNCHANGED <<bucket, registered, slot, reaping, flying, unanswered, violated>>

-----------------------------------------------------------------------------
(* Locks. Ref, Lifecycle, Abort; settleHolder and abortStart (objstore_abort.go), reapTerminalLock and
   releaseLock (objstore_store.go). *)

(* A reader of the lock aborts a START that is overdue. Age only says when to try, so it may be at any
   moment. *)
AbortOverdue(v) ==
    /\ lock = v
    /\ runs[v] = Empty \/ ("blind-abort" \in Broken /\ runs[v].status = "live")
    /\ IF "reap-without-abort" \in Broken
       THEN /\ lock' = NoVersion
            /\ UNCHANGED runs
       ELSE /\ runs' = [runs EXCEPT ![v] = Aborted]
            /\ UNCHANGED lock
    /\ UNCHANGED <<record, events, entry, markers, history, registered, slot, start, reaping, flying,
                   unanswered, violated>>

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

(* The same without the condition. Several readers may have decided to, each to delete in its own time,
   so once one has, a delete may come at any later moment, and again. *)
DecideReap(v) ==
    /\ "unconditional-delete" \in Broken
    /\ lock = v
    /\ v \notin reaping
    /\ Over(v)
    /\ reaping' = reaping \cup {v}
    /\ UNCHANGED <<bucket, registered, slot, start, flying, unanswered, violated>>

ReapBlindly(v) ==
    /\ v \in reaping
    /\ lock' = NoVersion
    /\ UNCHANGED <<runs, record, events, entry, markers, history, registered, slot, start, reaping,
                   flying, unanswered, violated>>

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

(* loseRegistrationLocked: every lease and reservation ends. A START goes on, under the epoch it
   captured. Also what is left of a node after a crash. *)
LoseRegistration(n) ==
    /\ registered[n] # 0
    /\ registered' = [registered EXCEPT ![n] = 0]
    /\ slot' = [slot EXCEPT ![n] = [v \in Versions |-> FreeSlot]]
    /\ UNCHANGED <<bucket, start, reaping, flying, unanswered, violated>>

(* attemptRegistration: always at an epoch the counter never gave out. *)
Register(n) ==
    /\ registered[n] = 0
    /\ n \in Restarting
    /\ record[n].epoch < 2
    /\ LET epoch == IF "reused-epoch" \in Broken THEN record[n].epoch ELSE record[n].epoch + 1 IN
       /\ record' = [record EXCEPT ![n] = [epoch |-> epoch, fenced |-> FALSE]]
       /\ registered' = [registered EXCEPT ![n] = epoch]
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, slot, start, reaping, flying,
                   unanswered, violated>>

-----------------------------------------------------------------------------
(* Claims. Live, Ownership and takeover; claimReserved, resolveClaim, clearOwner (objstore_lease.go).
   A cancel of a run that never started claims it in the same way (claimPending). *)

(* claimable. A node may take what its own registration owns when it has no slot for it. *)
Claimable(n, v) ==
    LET m == runs[v] IN
    /\ m.status = "live"
    /\ m.lease < MaxLease
    /\ \/ m.owner = NoOwner
       \/ m.owner.node = n /\ m.owner.epoch <= registered[n]
       \/ m.owner.node \notin {n, NoNode} /\ (Dead(m.owner) \/ "claim-without-death" \in Broken)

Claim(n, v) ==
    /\ registered[n] # 0
    /\ slot[n][v] = FreeSlot
    /\ Claimable(n, v)
    /\ runs' = [runs EXCEPT ![v] = Owned(Me(n), runs[v].lease + 1)]
    /\ slot' = [slot EXCEPT ![n][v] = [state |-> "held", lease |-> runs[v].lease + 1]]
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, start, reaping, flying,
                   unanswered, violated>>

ClaimUnanswered(n, v) ==
    /\ registered[n] # 0
    /\ slot[n][v] = FreeSlot
    /\ Claimable(n, v)
    /\ LET lease == runs[v].lease + 1 IN
       /\ Send(Write(v, Owned(Me(n), lease), "claim", [node |-> n, epoch |-> registered[n], lease |-> lease]))
       /\ slot' = [slot EXCEPT ![n][v] = [state |-> "claiming", lease |-> lease]]
    /\ UNCHANGED <<bucket, registered, start, reaping, violated>>

ClaimedAt(n, v, lease) ==
    runs[v].status = "live" /\ runs[v].owner = Me(n) /\ runs[v].lease = lease

(* #104: a claim that was refused by its own earlier write sent another over it, and went by whichever of
   the two it then read. *)
ClaimAgain(n, v) ==
    /\ "second-claim" \in Broken
    /\ slot[n][v].state = "claiming"
    /\ ClaimedAt(n, v, slot[n][v].lease)
    /\ runs[v].lease < MaxLease
    /\ LET lease == runs[v].lease + 1 IN
       /\ Send(Write(v, Owned(Me(n), lease), "claim", [node |-> n, epoch |-> registered[n], lease |-> lease]))
       /\ slot' = [slot EXCEPT ![n][v].lease = lease]
    /\ UNCHANGED <<bucket, registered, start, reaping, violated>>

(* resolveClaim reads the manifest. A claim that is not seen to have landed is given back as though it
   had. *)
ResolveClaim(n, v) ==
    /\ slot[n][v].state = "claiming"
    /\ slot' = [slot EXCEPT ![n][v] =
         CASE Terminal(runs[v]) -> FreeSlot
           [] ClaimedAt(n, v, slot[n][v].lease) -> [@ EXCEPT !.state = "held"]
           [] "second-claim" \in Broken /\ ClaimedAt(n, v, runs[v].lease) ->
                [state |-> "held", lease |-> runs[v].lease]
           [] "unguarded-claim" \in Broken -> FreeSlot
           [] OTHER -> [@ EXCEPT !.state = "releasing"]]
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated>>

(* The node gives a run back: a failed resume, or a FINISH it cannot record. *)
Release(n, v) ==
    /\ slot[n][v].state = "held"
    /\ slot' = [slot EXCEPT ![n][v].state = "releasing"]
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated>>

(* clearOwner, sent until it is answered. A manifest one lease epoch short is one that the claim was
   written over, and the claim may be on its way: raising the epoch leaves it nothing to match. *)
ClearOwner(n, v) ==
    LET m == runs[v]
        s == slot[n][v]
        ours == m.owner = Me(n) /\ m.lease <= s.lease
        pending == m.lease = s.lease - 1
        cleared == Owned(NoOwner, IF pending /\ "epoch-not-raised" \notin Broken THEN s.lease ELSE m.lease)
    IN
    /\ s.state = "releasing"
    /\ \/ /\ m.status = "live"
          /\ ours \/ pending
          /\ \/ /\ runs' = [runs EXCEPT ![v] = cleared]
                /\ slot' = [slot EXCEPT ![n][v] = FreeSlot]
                /\ Answered
             \/ /\ Send(Write(v, cleared, "release", SlotOf(n, v)))
                /\ UNCHANGED <<runs, slot>>
       \/ /\ m.status # "live" \/ ~(ours \/ pending)
          /\ slot' = [slot EXCEPT ![n][v] = FreeSlot]
          /\ UNCHANGED runs
          /\ Answered
    /\ UNCHANGED <<lock, record, events, entry, markers, history, registered, start, reaping, violated>>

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
             new |-> [Empty EXCEPT !.end = FinishOf(n, v)], by |-> NoSlot])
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
    /\ Send(Write(v, Finished(n, v), "flip", SlotOf(n, v)))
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
   FINISH may yet land. *)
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

(* A claim's or a release's sender has decided what became of its write once its slot is no longer
   waiting for it. A node that lost its registration decided nothing. *)
Undecided(write) ==
    LET s == slot[write.by.node][write.version] IN
    \/ registered[write.by.node] # write.by.epoch
    \/ s.lease = write.by.lease /\ s.state \in {"claiming", "releasing"}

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
                      /\ violated' = IF write.kind \in {"claim", "release"} /\ ~Undecided(write)
                                     THEN violated \cup {write.kind} ELSE violated
                 ELSE UNCHANGED <<runs, violated>>
              /\ UNCHANGED <<lock, events, entry, markers>>
    /\ UNCHANGED <<record, history, registered, slot, start, reaping, unanswered>>

-----------------------------------------------------------------------------
Next ==
    \/ \E n \in Nodes, v \in Versions :
         \/ BeginStart(n, v)
         \/ Claim(n, v) \/ ClaimUnanswered(n, v) \/ ClaimAgain(n, v) \/ ResolveClaim(n, v)
         \/ Release(n, v) \/ ClearOwner(n, v)
         \/ RecordFinish(n, v) \/ RecordFinishUnanswered(n, v)
         \/ Flip(n, v) \/ FlipUnanswered(n, v)
    \/ \E v \in Versions :
         \/ TakeLock(v) \/ TakeLockUnanswered(v) \/ GiveUpStart(v)
         \/ Commit(v) \/ CommitUnanswered(v)
         \/ Settle(v) \/ SettleUnanswered(v) \/ StopAsking(v)
         \/ AbortOverdue(v) \/ Reap(v) \/ DecideReap(v) \/ ReapBlindly(v)
         \/ WriteHistory(v) \/ DeleteEvents(v) \/ CompactRun(v) \/ DropMarker(v)
    \/ \E n \in Nodes : Fence(n) \/ Renew(n) \/ LoseRegistration(n) \/ Register(n)
    \/ \E write \in flying : Land(write)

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
                             "ok", "aborted", "unknown", "failed"}
    /\ \A n \in Nodes, v \in Versions :
         /\ slot[n][v].state \in {"none", "claiming", "held", "flipping", "releasing"}
         /\ registered[n] = 0 => slot[n][v] = FreeSlot

(* K: an unfinished run holds its lock, so a resource never has two. *)
LiveRunHoldsLock == \A v \in Versions : runs[v].status = "live" => lock = v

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
   its own late write. A START that could not say what became of it may leave such a run, which that
   node's next claim pass takes (Claimable). *)
OwnerHoldsItsRun ==
    \A v \in Versions, n \in Nodes :
        (runs[v].status = "live" /\ registered[n] # 0 /\ runs[v].owner = Me(n)) =>
            \/ slot[n][v].state \in {"held", "flipping"} /\ slot[n][v].lease = runs[v].lease
            \/ slot[n][v].state \in {"claiming", "releasing"}
            \/ slot[n][v] = FreeSlot /\ start[v].owner = Me(n)
                 /\ start[v].at \in {"settling", "asking", "unknown"}

(* Two nodes hold a run only when the registration of one is dead. *)
OneLiveHolder ==
    \A v \in Versions, a, b \in Nodes :
        ( /\ a # b
          /\ slot[a][v].state \in {"held", "flipping"} /\ slot[b][v].state \in {"held", "flipping"} )
        => Dead(Me(a)) \/ Dead(Me(b))

(* The rule for late writes: a claim or a release that lands after its sender decided what became of it
   changes nothing. *)
NoLateWrite == violated = {}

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

(* An epoch is registered once, and fenced for good. *)
EpochsAreFinal ==
    [][\A n \in Nodes :
         /\ record'[n].epoch >= record[n].epoch
         /\ record[n].fenced /\ record'[n].epoch = record[n].epoch => record'[n].fenced]_record
=============================================================================
