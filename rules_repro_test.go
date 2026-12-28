package fsm

import (
	"context"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// TestResumeIndexOfAnUnlistedRepeat is RuleResumeIndexIsUsable's failing input as an ordinary test: a record
// whose last completed transition repeats and is not among the run's transitions. The library writes no such
// record. One that is damaged so ends the process of whoever lists the active runs, instead of being
// reported as unusable. It FAILS on main: it is evidence, not a regression test.
func TestResumeIndexOfAnUnlistedRepeat(t *testing.T) {
	s := newLeaseHarness(t).store("node-a", 10*time.Second)
	run := startQueuedRun(t, s, "damaged-1", "")
	setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) {
		m.CompletedStates = []string{"unlisted"}
		m.Iterations = map[string]uint32{"unlisted": 1}
	})
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("ListActive panicked over a damaged manifest: %v", r)
		}
	}()
	active, err := s.ListActive(context.Background())
	t.Logf("ListActive = %d runs, %v", len(active), err)
}
