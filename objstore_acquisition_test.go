package fsm

import (
	"errors"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"google.golang.org/protobuf/proto"
)

func TestStaleAcquisition(t *testing.T) {
	for _, op := range []string{"dispatch", "transition", "finish", "forget", "cancel"} {
		t.Run(op, func(t *testing.T) {
			s := newLeaseHarness(t).store("worker", time.Minute)
			old := startRun(t, s, "stale")
			releaseAll(t.Context(), s)
			if _, err := claimVersion(t.Context(), s, old.StartVersion, verdicts{}); err != nil {
				t.Fatal(err)
			}
			before := mustManifest(t, s, old.StartVersion)
			var err error
			want := ErrLeaseLost
			switch op {
			case "dispatch":
				err = s.SetRunning(t.Context(), old)
			case "transition":
				err = appendComplete(s, old)
			case "finish":
				err = appendFinished(s, old)
			case "forget":
				want = nil
				err = s.ForgetRun(old)
			case "cancel":
				want = nil
				err = s.cancelOwnedRun(t.Context(), old.token, errors.New("stale cancel"))
			}
			if !errors.Is(err, want) {
				t.Errorf("stale operation returned %v", err)
			}
			if !owns(s, old.StartVersion) || !proto.Equal(before, mustManifest(t, s, old.StartVersion)) {
				t.Error("stale operation disturbed the successor")
			}
		})
	}
}

func TestReleaseLeavesTerminalManifest(t *testing.T) {
	s := newLeaseHarness(t).store("worker", time.Minute)
	run := startRun(t, s, "terminal")
	before, err := s.casManifest(t.Context(), run.StartVersion, func(m *fsmv1.RunManifest) error {
		m.Status = fsmv1.RunState_RUN_STATE_COMPLETE
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	releaseAll(t.Context(), s)
	if !proto.Equal(before, mustManifest(t, s, run.StartVersion)) {
		t.Error("terminal manifest changed")
	}
	if got := slot(s, run.StartVersion); got != leaseFree {
		t.Errorf("slot is %v after the release met the terminal manifest, want leaseFree", got)
	}
}

func TestStaleLeaseCleanup(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.queueStore("worker", time.Minute, map[string]int{"q": 1})
	run := startQueuedRun(t, s, "cleanup", "q")
	claim := func() *acquisition {
		t.Helper()
		c, won := s.claimEntry(t.Context(), deployKey, scanOne(t, s), verdicts{})
		if !won {
			t.Fatal("claim lost")
		}
		return acquisitionOf(c.resource.token)
	}
	old := claim()
	releaseAll(t.Context(), s)
	if err := s.renewAdmissions(t.Context(), "q", []*acquisition{old}); err != nil {
		t.Fatal(err)
	}
	s.readmit(t.Context(), "q", old)
	q, _, err := s.getQueue(t.Context(), "q")
	if err != nil {
		t.Fatal(err)
	}
	if findJob(q, run.StartVersion) != nil {
		t.Error("old heartbeat resurrected the released admission")
	}
	current := claim()
	s.releaseLease(t.Context(), old, 0)
	q, _, err = s.getQueue(t.Context(), "q")
	if err != nil || findJob(q, run.StartVersion) == nil {
		t.Fatalf("stale release removed the successor's slot: %v", err)
	}

	s.noteDeletedSignals(current, []string{"current"})
	s.noteDeletedSignals(old, []string{"old"})
	s.forgetDeletedSignals(old, []string{"current"})
	if ids := s.deletedSignals(current); len(ids) != 1 || ids[0] != "current" {
		t.Errorf("stale bookkeeping changed successor signals: %v", ids)
	}
	if ids := s.deletedSignals(old); len(ids) != 0 {
		t.Errorf("stale token read successor signals: %v", ids)
	}

	if !s.beginRelease(current) {
		t.Fatal("current acquisition no longer held")
	}
	s.advance(old, releaseEnded)
	if _, err := claimVersion(t.Context(), s, run.StartVersion, verdicts{}); !errors.Is(err, errClaimLost) {
		t.Fatalf("old timer cleared a newer deferral: %v", err)
	}
}
