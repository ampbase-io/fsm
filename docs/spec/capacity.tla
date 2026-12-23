------------------------------ MODULE capacity ------------------------------
(* What a queue's limit could promise of the handlers that run, under three designs that are not built. They are
   those of docs/notes/queue-capacity-contract.md (the note), by its letters. capacity.md says how to run it, what
   the properties mean, and what a model without a clock can say of deadlines. queue.tla is the code as it is.

   It extends fsm.tla, as queue.tla does: a run here is one whose queued START is durable, and a FINISH is the
   flip alone. Re-admission, cancels and the roster heartbeat of queue.tla are not here.

     F  a roster entry names the registration it was added under. A peer drops it once that registration is dead,
        and the drain time past the expiry its owner wrote. A node drops its own that no run of it has
     B  an entry goes stale by its heartbeat, which a peer waits out for longer: a lease timeout, a heartbeat
        and the drain time
     D  an entry stays with its run until that is finished, and whoever takes the run over takes the entry *)
EXTENDS fsm, FiniteSets

CONSTANTS
    Capacity,           \* the queue's limit
    Design,             \* "F", "B" or "D"
    Assumed,            \* what is taken to be so of the world: see Assumptions
    Superseded,         \* the nodes whose id another process may register, unless one-process is assumed
    Regenerated,        \* whether a manifest may be refused to its live owner, which then has lost its lease
    Unrunnable,         \* the versions that nobody can run again once they have begun
    Apart               \* whether each run is one node's alone, as where nodes run different FSMs of a queue

(* Each is an order between two moments, which the note has a number for:
     clocks       a peer that takes the expiry, or the drain time after it, to be over is right. Its clock runs
                  ahead of the owner's by less than the margins
     no-pause     a node has ended its runs' contexts by the time its record expires
     prompt       a handler returns within the drain time of that, or of its context ending
     one-process  no two live processes have one node id
     no-edits     nobody but the library writes the roster
     loop         a node's roster heartbeats are in time while it is registered. For B alone *)
Assumptions == {"clocks", "no-pause", "prompt", "one-process", "no-edits", "loop"}
ASSUME Assumed \subseteq Assumptions /\ Design \in {"F", "B", "D"}

VARIABLES
    roster,             \* queues/<name>: its entries
    rosterFlying,       \* unanswered roster writes: what each was read as, and what it puts
    token,              \* each node's admission of each run
    leaving,            \* each node's entries to give back for runs whose slot it no longer has
    exec,               \* the registration a run's handler was begun under, 0 for none
    started,            \* the runs whose manifest says RUNNING
    age,                \* how far each registration's record is: "renewed", "expired" or "drained"
    other,              \* the nodes whose id another process has registered since
    wrong               \* what was done that may not be, by name

capacityVars == <<roster, rosterFlying, token, leaving, exec, started, age, other, wrong>>
CState == <<State, capacityVars>>
cvars == <<CState, step>>
unused == <<lock, events, entry, markers, history, start, reaping>>

-----------------------------------------------------------------------------
(* An entry is <<node, epoch, run, id, inherited>>, the last for D alone. A token's at is
     idle, admitted, ending, run, unwinding     as in queue.tla
   and its entry is the admission recorded on it. *)
NoEntry == <<NoNode, 0, NoVersion, 0, FALSE>>
NoToken == [at |-> "idle", entry |-> NoEntry]
RunOf(e) == e[3]
Owner(e) == [node |-> e[1], epoch |-> e[2]]
Epochs == 1..2
IDs == 1..4

TokenEntry(n, v) == IF token[n][v].entry = NoEntry THEN {} ELSE {token[n][v].entry}
Has(n) == leaving[n] \cup UNION {TokenEntry(n, v) : v \in Versions}
Known == roster \cup UNION {w.puts : w \in rosterFlying} \cup UNION {Has(n) : n \in Nodes}
Fresh(n, v, inherited) ==
    LET named == {e[4] : e \in {x \in Known : Owner(x) = Me(n) /\ RunOf(x) = v}}
        free == IDs \ named
    IN <<n, registered[n], v, CHOOSE k \in free : \A j \in free : k <= j, inherited>>

Held(n, v) == slot[n][v].state = "held"
Ours(n, v) == ~Fenced(n, v)
Room == Cardinality(roster) < Capacity
Of(v) == {e \in roster : RunOf(e) = v}
Assume(what) == what \in Assumed

CInit ==
    /\ Init
    /\ roster = {}
    /\ rosterFlying = {}
    /\ token = [n \in Nodes |-> [v \in Versions |-> NoToken]]
    /\ leaving = [n \in Nodes |-> {}]
    /\ exec = [n \in Nodes |-> [v \in Versions |-> 0]]
    /\ started = {}
    /\ age = [n \in Nodes |-> [e \in Epochs |-> "renewed"]]
    /\ other = {}
    /\ wrong = {}

Set(n, v, at, e) == [token EXCEPT ![n][v] = [at |-> at, entry |-> e]]
Now(n, v, at) == [token EXCEPT ![n][v].at = at]
WriteRoster(puts) == roster' = puts /\ rosterFlying' = {}
SendRoster(puts) ==
    /\ unanswered < MaxUnanswered
    /\ unanswered' = unanswered + 1
    /\ rosterFlying' = rosterFlying \cup {[expect |-> roster, puts |-> puts]}
    /\ UNCHANGED <<bucket, registered, slot, start, reaping, flying, violated, roster>>
Wrong(name, when) == wrong' = IF when THEN wrong \cup {name} ELSE wrong

Submit(v) ==
    /\ runs[v] = Empty
    /\ runs' = [runs EXCEPT ![v] = Owned(NoOwner, 0)]
    /\ UNCHANGED <<unused, record, registered, slot, flying, unanswered, violated, capacityVars>>

(* A manifest that refuses its owner while the registration is live. Another storage generation is one way. *)
Regenerate(v) ==
    /\ Regenerated
    /\ runs[v].status = "live"
    /\ runs' = [runs EXCEPT ![v].status = "regenerated"]
    /\ UNCHANGED <<unused, record, registered, slot, flying, unanswered, violated, capacityVars>>

-----------------------------------------------------------------------------
(* Time. A record is renewed until it is not, and then it expires, and then the drain time passes. *)

(* Its process runs, and goes by that registration. *)
Goes(n, e) == registered[n] = e

(* A node ends its registration, and its runs' contexts, before the record can expire (PR 121). One that is
   paused does not. *)
Expire(n, e) ==
    /\ e <= record[n].epoch
    /\ age[n][e] = "renewed"
    /\ Goes(n, e) => ~Assume("no-pause")
    /\ age' = [age EXCEPT ![n][e] = "expired"]
    /\ UNCHANGED <<State, roster, rosterFlying, token, leaving, exec, started, other, wrong>>

Drain(n, e) ==
    /\ age[n][e] = "expired"
    /\ Assume("prompt") => Goes(n, e) \/ \A v \in Versions : exec[n][v] # e
    /\ age' = [age EXCEPT ![n][e] = "drained"]
    /\ UNCHANGED <<State, roster, rosterFlying, token, leaving, exec, started, other, wrong>>

Expired(o) == ~Assume("clocks") \/ age[o.node][o.epoch] # "renewed"
Drained(o) == ~Assume("clocks") \/ age[o.node][o.epoch] = "drained"

-----------------------------------------------------------------------------
(* What may be dropped from the roster, by whom. *)

(* Whose run it is, where each is one node's alone. *)
Runs(n, v) == Apart => n = (CHOOSE f \in [Versions -> Nodes] : \A u, w \in Versions : f[u] = f[w] => u = w)[v]

(* The node would claim the run, if the queue had room. *)
Wants(n, v) ==
    /\ Runs(n, v)
    /\ MayReserve(n, v) /\ token[n][v] = NoToken /\ exec[n][v] = 0
    /\ Claimable(n, v)
    /\ v \in Unrunnable => v \notin started

(* Rule 2 of F: an entry that names this node's registration, and that nothing here has. A run whose handler is
   still to return has its own. *)
OwnOrphan(m, e) ==
    /\ "keeps-orphans" \notin Broken
    /\ "clears-when-admitting" \in Broken => \E v \in Versions : Wants(m, v)
    /\ Owner(e) = Me(m)
    /\ e \notin Has(m) \/ ("clears-returning" \in Broken /\ token[m][RunOf(e)].at = "unwinding")

(* A later epoch is a death at once, with no expiry left to wait from. *)
DroppableF(m, e) ==
    \/ OwnOrphan(m, e)
    \/ record[e[1]].epoch > e[2]
    \/ Dead(Owner(e)) /\ (Drained(Owner(e)) \/ "no-drain" \in Broken)
    \/ "by-heartbeat" \in Broken

(* Nobody renews an entry that no run has. *)
DroppableB(m, e) ==
    \/ ~Assume("loop")
    \/ e \notin Has(e[1])
    \/ Drained(Owner(e))
    \/ "no-drain" \in Broken /\ Expired(Owner(e)) /\ age[e[1]][e[2]] # "renewed"

(* D: an entry stays with its run until the run is finished, whether or not it had begun. A dead owner may not know
   that it is dead, and it can still claim and dispatch a run that no manifest refuses it. So nobody but the node
   that made room for the entry may give it back, and that only while the run has not begun. *)
Stays(e) ==
    /\ Design = "D"
    /\ ~Terminal(runs[RunOf(e)])
    /\ RunOf(e) \in started \/ (e[5] /\ "gives-back-inherited" \notin Broken)

DroppableD(m, e) ==
    /\ e \notin Has(e[1]) \/ Dead(Owner(e))
    /\ Terminal(runs[RunOf(e)]) \/ ("drops-unbegun" \in Broken /\ RunOf(e) \notin started)

Droppable(m, e) ==
    CASE Design = "F" -> DroppableF(m, e)
      [] Design = "B" -> DroppableB(m, e)
      [] Design = "D" -> DroppableD(m, e)

Drop(m, e) ==
    /\ registered[m] # 0
    /\ e \in roster
    /\ ~(e[1] = m /\ Held(m, RunOf(e)) /\ e \in Has(m))
    /\ Droppable(m, e)
    /\ WriteRoster(roster \ {e})
    /\ Wrong("dropped a live node's entry", e[1] # m /\ ~Dead(Owner(e)))
    /\ UNCHANGED <<State, token, leaving, exec, started, age, other>>

(* An operator's hand. *)
Edit(e) ==
    /\ ~Assume("no-edits")
    /\ e \in roster
    /\ WriteRoster(roster \ {e})
    /\ UNCHANGED <<State, token, leaving, exec, started, age, other, wrong>>

-----------------------------------------------------------------------------
(* The claim of a queued run. *)

(* D: the entry of a run whose owner is gone, or that nobody has, is its next owner's to take. *)
Inherited(v) == IF Design = "D" THEN {e \in Of(v) : e \notin Has(e[1]) \/ Dead(Owner(e))} ELSE {}

MayAdmit(n, v) ==
    /\ Wants(n, v)
    /\ Of(v) \subseteq Inherited(v)
    /\ Room \/ Of(v) # {}

Admit(n, v) ==
    /\ MayAdmit(n, v)
    /\ LET e == Fresh(n, v, Of(v) # {}) IN
       /\ WriteRoster((roster \ Of(v)) \cup {e})
       /\ token' = Set(n, v, "admitted", e)
    /\ UNCHANGED <<State, leaving, exec, started, age, other, wrong>>

AdmitUnanswered(n, v) ==
    /\ MayAdmit(n, v)
    /\ LET e == Fresh(n, v, Of(v) # {}) IN
       /\ SendRoster((roster \ Of(v)) \cup {e})
       /\ token' = Set(n, v, "ending", e)
    /\ UNCHANGED <<leaving, exec, started, age, other, wrong>>

ClaimQueued(n, v) ==
    /\ token[n][v].at = "admitted"
    /\ Claim(n, v)
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, wrong>>

ClaimQueuedUnanswered(n, v) ==
    /\ token[n][v].at = "admitted"
    /\ ClaimUnanswered(n, v)
    /\ token' = Now(n, v, "run")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, wrong>>

ClaimLost(n, v) ==
    /\ token[n][v].at = "admitted"
    /\ ~Claimable(n, v)
    /\ token' = Now(n, v, "ending")
    /\ UNCHANGED <<State, roster, rosterFlying, leaving, exec, started, age, other, wrong>>

Freed(n, v) == IF slot'[n][v] = FreeSlot THEN Now(n, v, "ending") ELSE token

ResolveQueued(n, v) ==
    /\ ResolveClaim(n, v)
    /\ token' = Freed(n, v)
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, wrong>>

-----------------------------------------------------------------------------
(* Giving an entry back. *)
Remove(e) == IF Stays(e) THEN UNCHANGED <<roster, rosterFlying>> ELSE WriteRoster(roster \ {e})

Leave(n, v) ==
    /\ token[n][v].at = "ending"
    /\ Remove(token[n][v].entry)
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ UNCHANGED <<State, leaving, exec, started, age, other, wrong>>

LeaveUnanswered(n, v) ==
    /\ token[n][v].at = "ending"
    /\ ~Stays(token[n][v].entry)
    /\ SendRoster(roster \ {token[n][v].entry})
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ UNCHANGED <<leaving, exec, started, age, other, wrong>>

LeaveLost(n, e) ==
    /\ e \in leaving[n]
    /\ Remove(e)
    /\ leaving' = [leaving EXCEPT ![n] = @ \ {e}]
    /\ UNCHANGED <<State, token, exec, started, age, other, wrong>>

LeaveLostUnanswered(n, e) ==
    /\ e \in leaving[n]
    /\ ~Stays(e)
    /\ SendRoster(roster \ {e})
    /\ leaving' = [leaving EXCEPT ![n] = @ \ {e}]
    /\ UNCHANGED <<token, exec, started, age, other, wrong>>

-----------------------------------------------------------------------------
(* Execution. The same steps as in queue.tla. *)

Dispatch(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] = 0
    /\ Ours(n, v)
    /\ exec' = [exec EXCEPT ![n][v] = registered[n]]
    /\ started' = started \cup {v}
    /\ UNCHANGED <<State, roster, rosterFlying, token, leaving, age, other, wrong>>

EndSlot(n, v) == slot' = [slot EXCEPT ![n][v] = FreeSlot]
LeaveLater(n, v) == leaving' = [leaving EXCEPT ![n] = @ \cup TokenEntry(n, v)]
Returned(n, v) == exec' = [exec EXCEPT ![n][v] = 0]

DispatchRefused(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] = 0
    /\ ~Ours(n, v)
    /\ EndSlot(n, v)
    /\ token' = Now(n, v, "ending")
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated, roster, rosterFlying, leaving,
                   exec, started, age, other, wrong>>

WriteRefused(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ ~Ours(n, v)
    /\ EndSlot(n, v)
    /\ token' = Now(n, v, "unwinding")
    /\ UNCHANGED <<bucket, registered, start, reaping, flying, unanswered, violated, roster, rosterFlying, leaving,
                   exec, started, age, other, wrong>>

ExecutionReturns(n, v) ==
    /\ token[n][v].at = "unwinding"
    /\ Returned(n, v)
    /\ token' = Set(n, v, "idle", NoEntry)
    /\ LeaveLater(n, v)
    /\ UNCHANGED <<State, roster, rosterFlying, started, age, other, wrong>>

Finish(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ Ours(n, v)
    /\ runs' = [runs EXCEPT ![v] = Finished(n, v)]
    /\ EndSlot(n, v)
    /\ Returned(n, v)
    /\ token' = Now(n, v, "ending")
    /\ UNCHANGED <<unused, record, registered, flying, unanswered, violated, roster, rosterFlying, leaving, started,
                   age, other, wrong>>

FinishUnanswered(n, v) ==
    /\ Held(n, v)
    /\ exec[n][v] # 0
    /\ Ours(n, v)
    /\ Send(Write(n, v, Finished(n, v), "flip"))
    /\ slot' = [slot EXCEPT ![n][v].state = "releasing"]
    /\ Returned(n, v)
    /\ UNCHANGED <<bucket, registered, start, reaping, violated, roster, rosterFlying, token, leaving, started, age,
                   other, wrong>>

(* A run is given back: its resume failed, or its node shuts down once the handler has returned. *)
GiveBack(n, v) ==
    /\ Release(n, v)
    /\ Returned(n, v)
    /\ UNCHANGED <<roster, rosterFlying, token, leaving, started, age, other, wrong>>

ClearQueued(n, v) ==
    /\ ClearOwner(n, v)
    /\ token' = Now(n, v, "ending")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, wrong>>

StopReleasingQueued(n, v) ==
    /\ StopReleasing(n, v)
    /\ token' = Now(n, v, "ending")
    /\ UNCHANGED <<roster, rosterFlying, leaving, exec, started, age, other, wrong>>

-----------------------------------------------------------------------------
(* Registrations. *)

(* It ends for whatever reason. A handler at work goes on, and its entry stays until it returns. *)
Lose(n) ==
    /\ LoseRegistration(n)
    /\ LET stays(v) == slot[n][v].state = "releasing" \/ token[n][v].at = "unwinding"
           at(v) == IF stays(v) THEN token[n][v] ELSE
                    IF exec[n][v] # 0 THEN [token[n][v] EXCEPT !.at = "unwinding"] ELSE NoToken
       IN /\ token' = [token EXCEPT ![n] = [v \in Versions |-> at(v)]]
          /\ leaving' = [leaving EXCEPT ![n] = @ \cup UNION {TokenEntry(n, v) : v \in {u \in Versions : at(u) = NoToken}}]
    /\ UNCHANGED <<roster, rosterFlying, exec, started, age, other, wrong>>

(* A peer fences a node whose record has expired. A node that has ended its own registration may too. *)
FenceNode(n) ==
    /\ Expired([node |-> n, epoch |-> record[n].epoch]) \/ ~Goes(n, record[n].epoch)
    /\ Fence(n)
    /\ UNCHANGED capacityVars

(* Rule 1 of F: its next registration, which is a death of this one at once, waits for the handlers to return, or
   for the drain time to be over. errRunsReturning waits as long as that, but not once the record is fenced. *)
MayRegister(n) ==
    LET e == record[n].epoch IN
    \/ \A v \in Versions : exec[n][v] = 0
    \/ age[n][e] = "drained"
    \/ "registers-past-fence" \in Broken /\ record[n].fenced
    \/ Design = "D"

RegisterAgain(n) ==
    /\ MayRegister(n)
    /\ n \notin other
    /\ Register(n)
    /\ UNCHANGED capacityVars

Supersede(n) ==
    /\ ~Assume("one-process")
    /\ n \in Superseded \ other
    /\ record[n].epoch < 2
    /\ record' = [record EXCEPT ![n] = [epoch |-> @.epoch + 1, fenced |-> FALSE]]
    /\ other' = other \cup {n}
    /\ UNCHANGED <<lock, runs, events, entry, markers, history, registered, slot, start, reaping, flying, unanswered,
                   violated, roster, rosterFlying, token, leaving, exec, started, age, wrong>>

(* Its handlers are gone with it. *)
CrashNode(n) ==
    /\ Crash(n)
    /\ token' = [token EXCEPT ![n] = [v \in Versions |-> NoToken]]
    /\ leaving' = [leaving EXCEPT ![n] = {}]
    /\ exec' = [exec EXCEPT ![n] = [v \in Versions |-> 0]]
    /\ other' = other \ {n}
    /\ UNCHANGED <<roster, rosterFlying, started, age, wrong>>

LandRoster(w) ==
    /\ w \in rosterFlying
    /\ roster = w.expect
    /\ WriteRoster(w.puts)
    /\ UNCHANGED <<State, token, leaving, exec, started, age, other, wrong>>

LandWrite(w) == Land(w) /\ UNCHANGED capacityVars

-----------------------------------------------------------------------------
Run(n, v) ==
    \/ Admit(n, v) /\ Did(<<"Admit", n, v>>)
    \/ AdmitUnanswered(n, v) /\ Did(<<"AdmitUnanswered", n, v>>)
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
    \/ StopReleasingQueued(n, v) /\ Did(<<"StopReleasingQueued", n, v>>)

CNext ==
    \/ \E v \in Versions :
         \/ Submit(v) /\ Did(<<"Submit", v>>)
         \/ Regenerate(v) /\ Did(<<"Regenerate", v>>)
    \/ \E n \in Nodes, v \in Versions : Run(n, v)
    \/ \E n \in Nodes :
         \/ \E e \in leaving[n] : LeaveLost(n, e) /\ Did(<<"LeaveLost", n, e[3]>>)
         \/ \E e \in leaving[n] : LeaveLostUnanswered(n, e) /\ Did(<<"LeaveLostUnanswered", n, e[3]>>)
         \/ \E e \in roster : Drop(n, e) /\ Did(<<"Drop", n, e[1], e[3]>>)
         \/ \E e \in Epochs : Expire(n, e) /\ Did(<<"Expire", n, e>>)
         \/ \E e \in Epochs : Drain(n, e) /\ Did(<<"Drain", n, e>>)
         \/ Lose(n) /\ Did(<<"Lose", n>>)
         \/ RegisterAgain(n) /\ Did(<<"RegisterAgain", n>>)
         \/ Supersede(n) /\ Did(<<"Supersede", n>>)
         \/ FenceNode(n) /\ Did(<<"FenceNode", n>>)
         \/ CrashNode(n) /\ Did(<<"CrashNode", n>>)
    \/ \E e \in roster : Edit(e) /\ Did(<<"Edit", e[1], e[3]>>)
    \/ \E w \in flying : LandWrite(w) /\ Did(<<"LandWrite", w.kind, w.version>>)
    \/ \E w \in rosterFlying : LandRoster(w) /\ Did(<<"LandRoster">>)

CSpec == CInit /\ [][CNext]_cvars

(* Not for runs that are apart: there a node and its run go together. *)
CSymmetry ==
    {p \in Alike : {p[n] : n \in Superseded} = Superseded}
    \cup {p \in Permutations(Versions) : {p[v] : v \in Unrunnable} = Unrunnable}

Progress(n, v) ==
    \/ Admit(n, v) \/ ClaimQueued(n, v) \/ ClaimLost(n, v) \/ ResolveQueued(n, v) \/ Leave(n, v) \/ Dispatch(n, v)
    \/ DispatchRefused(n, v) \/ WriteRefused(n, v) \/ ExecutionReturns(n, v) \/ Finish(n, v) \/ ClearQueued(n, v)
    \/ StopReleasingQueued(n, v)

(* Faults never have to happen, and time passes for a record that nobody renews. *)
Fairness ==
    /\ \A n \in Nodes, v \in Versions : WF_CState(Progress(n, v))
    /\ \A n \in Nodes : WF_CState(\E e \in leaving[n] : LeaveLost(n, e))
    /\ \A n \in Nodes : WF_CState(\E e \in roster : Drop(n, e))
    /\ \A n \in Nodes : WF_CState(registered[n] = 0 /\ FenceNode(n))
    /\ \A n \in Nodes, e \in Epochs : WF_CState(~Goes(n, e) /\ (Expire(n, e) \/ Drain(n, e)))
Silent(what) == step' = step
CFairSpec == CSpec /\ Fairness

-----------------------------------------------------------------------------
CTypeOK ==
    /\ \A n \in Nodes, v \in Versions :
         /\ token[n][v].at \in {"idle", "admitted", "ending", "run", "unwinding"}
         /\ token[n][v].at = "idle" <=> token[n][v].entry = NoEntry
         /\ slot[n][v].state # "none" <=> token[n][v].at = "run"
         /\ token[n][v].at = "unwinding" <=> (exec[n][v] # 0 /\ slot[n][v] = FreeSlot)

RosterWithinLimit == Cardinality(roster) <= Capacity
OneEntryPerRun == \A a, b \in roster : RunOf(a) = RunOf(b) => a = b

(* (i) The handlers that run, whatever their registration has come to. *)
HandlersWithinLimit == Cardinality({x \in Nodes \X Versions : exec[x[1]][x[2]] # 0}) <= Capacity

(* (iii) *)
LiveEntryIsKept == "dropped a live node's entry" \notin wrong

(* What D gives, and it alone: runs that have begun and are not finished. *)
BegunWithinLimit == Cardinality({v \in started : runs[v].status = "live"}) <= Capacity

SomeNode == \E n \in Nodes : registered[n] # 0 /\ ~Dead(Me(n))

(* (iv) An entry that nothing has any more goes in the end, while there is a node. For D, that of a run which is
   not over is its next owner's. *)
Left(e) == e \notin Has(e[1]) /\ (Design = "D" => Terminal(runs[RunOf(e)]))
EntriesGo == ~<>[](SomeNode /\ \E e \in roster : Left(e))

(* No run waits for ever while there is a node that can run it, and a place no run of a live process has. One that
   waits only because a run has come to the highest lease epoch is the model's doing. *)
Waiting(v) ==
    /\ runs[v].status = "live"
    /\ \A u \in Versions : runs[u].status = "live" => runs[u].lease < MaxLease
    /\ v \in Unrunnable => v \notin started
    /\ \A n \in Nodes : slot[n][v] = FreeSlot
Taken == {e \in roster : e \in Has(e[1])}
NoneIsStarved ==
    \A v \in Versions :
        ~<>[](/\ \E n \in Nodes : registered[n] # 0 /\ ~Dead(Me(n)) /\ Runs(n, v)
              /\ Waiting(v) /\ Cardinality(Taken) < Capacity)
=============================================================================
