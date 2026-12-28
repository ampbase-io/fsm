package fsm

import (
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/oklog/ulid/v2"
)

// Rules of rules_test.go that Vergo cannot model, said in a way that it might. The library is unchanged.

// RuleClaimLeavesAValidEpoch, with no verdicts in place of an empty map.
func RuleClaimLeavesAValidEpochNoMap(leaseEpoch, ownerEpoch int64, ownerNode string, running bool) bool {
	s := &objectStore{node: "here"}
	m := &fsmv1.RunManifest{
		Status: fsmv1.RunState_RUN_STATE_PENDING, Generation: storageGeneration,
		LeaseEpoch: leaseEpoch, OwnerNode: ownerNode, OwnerEpoch: ownerEpoch,
	}
	if running {
		m.Status = fsmv1.RunState_RUN_STATE_RUNNING
	}
	if s.claimable(ulid.ULID{}, m, &registration{epoch: 1}, nil) != nil {
		return true
	}
	after := &fsmv1.RunManifest{Generation: storageGeneration, LeaseEpoch: leaseEpoch + 1, OwnerNode: "here", OwnerEpoch: 1}
	return invalidOwnership(after) == ""
}

// RuleResumeGoesForward, for a record of any length and no repeat.
func RuleResumeGoesForwardNoRepeat(names []string, done int) bool {
	if done < 0 || done > len(names) {
		return true
	}
	i := resumeAt(names, names[:done], nil)
	return i >= 0 && i <= len(names)
}

// A kind of halt reads back as itself, but for a handoff and those no version knows.
func RuleHaltKindRoundTrips(kind int32) bool {
	k := fsmv1.HaltKind(kind)
	if kind < 1 || kind > 6 || k == fsmv1.HaltKind_HALT_KIND_HANDOFF {
		return true
	}
	return outcomeKind(outcomeError(k, "x")) == k
}

// An archived run is terminal, is never claimed, and keeps its outcome and its lock's options.
func RuleCompactIsTerminal(queue, message string, exclusive bool, kind int32) bool {
	c := compactRecord(&fsmv1.RunManifest{Queue: queue, Exclusive: exclusive, Error: message, HaltKind: fsmv1.HaltKind(kind)})
	return manifestTerminal(c) && !runnable(c) && c.GetError() == message && c.GetHaltKind() == fsmv1.HaltKind(kind) &&
		c.GetQueue() == queue && c.GetExclusive() == exclusive
}
