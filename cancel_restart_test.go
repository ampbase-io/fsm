package fsm

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"go.etcd.io/bbolt"
)

// TestRestartAppliesTheCancel verifies BoltDB keeps a cancel of a running run across a crash: the resume
// applies it before another transition runs. The cancel reaches the run's context only after the crash
// here, so its record is all the resume has. TestTakeoverAppliesTheCancel is the object backend's.
func TestRestartAppliesTheCancel(t *testing.T) {
	for unrecorded, canceled := range map[string]bool{ // the event the run crashes before: whether a cancel then is in time
		"COMPLETE first":   true,
		"COMPLETE stage 2": true,
		"COMPLETE last":    true,
		"FINISH done":      false,
	} {
		t.Run(unrecorded, func(t *testing.T) {
			b := newBoltBackend(t)
			before, stop := b.newManager(nil)
			reached := make(chan struct{})
			reach := sync.OnceFunc(func() { close(reached) })
			faultAppends(before).set(func(event *fsmv1.StateEvent) error {
				if eventName(event) != unrecorded {
					return nil
				}
				reach()
				return errStorageDown
			}, nil)
			start, _, _ := stagedFSM(t, before, &steps{})
			version := startStaged(t, start)
			within(t, reached, 5*time.Second, unrecorded)
			for _, reason := range []string{"operator", "another"} { // the first stands
				if err := before.store.requestCancel(context.Background(), version, &CancelError{Reason: reason}); err != nil {
					t.Fatal(err)
				}
			}
			stop()

			after, _ := b.newManager(nil)
			faultAppends(after)
			ran := &steps{}
			_, resume, _ := stagedFSM(t, after, ran)
			if err := resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			err := waitFor(after, version)
			if canceled {
				mustCancelError(t, err, "operator", "Wait")
			} else if err != nil {
				t.Errorf("Wait = %v, want the run's own outcome", err)
			}
			if got, want := ran.all(), []string{"finalizer"}; !slices.Equal(got, want) {
				t.Errorf("ran %q after the restart, want %q", got, want)
			}
		})
	}
}

// TestCancelMeetsAWaitingDispatch verifies a cancel of a resumed run that waits for a slot is applied when
// it gets one, though the dispatch was made before the cancel.
func TestCancelMeetsAWaitingDispatch(t *testing.T) {
	b := newBoltBackend(t)
	before, stop := b.newManager(map[string]int{"q": 1})
	second := make(chan struct{}, 1)
	start, _ := startedFSM(t, before, "waiting", make(chan struct{}, 1), second, make(chan RunErr, 1))
	version, err := start(context.Background(), "waiting-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
	if err != nil {
		t.Fatal(err)
	}
	within(t, second, 5*time.Second, "the second transition")
	stop()

	after, _ := b.newManager(map[string]int{"q": 1})
	holding := make(chan struct{}, 1)
	hold, _ := startedFSM(t, after, "holds-the-slot", make(chan struct{}, 1), holding, make(chan RunErr, 1))
	holder, err := hold(context.Background(), "holder-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
	if err != nil {
		t.Fatal(err)
	}
	within(t, holding, 5*time.Second, "the run that holds the slot")
	finalized := make(chan RunErr, 1)
	second = make(chan struct{}, 1)
	_, resume := startedFSM(t, after, "waiting", make(chan struct{}, 1), second, finalized)
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, v := range []struct {
		run  string
		stop func() error
	}{
		{"the waiting run", func() error { return after.Cancel(context.Background(), version, "operator") }},
		{"the holder", func() error { return after.Cancel(context.Background(), holder, "make room") }},
	} {
		if err := v.stop(); err != nil {
			t.Fatalf("Cancel of %s = %v", v.run, err)
		}
	}
	mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizers").Err, "operator", "the finalizers")
	if !noSignal(second) {
		t.Error("a transition ran after the cancel")
	}
}

// TestCancelThatIsNotRecordedIsRefused verifies Cancel answers the error of a BoltDB file that takes no
// write, and leaves the run executing: nil would promise what a crash then loses.
func TestCancelThatIsNotRecordedIsRefused(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	second := make(chan struct{}, 1)
	start, _ := startedFSM(t, m, "unrecorded", make(chan struct{}, 1), second, make(chan RunErr, 1))
	version, err := start(context.Background(), "unrecorded-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, second, 5*time.Second, "the second transition")
	s := m.store.(*boltStore)
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		key, err := activeKey(Run{ID: "unrecorded-1", Action: "unrecorded", TypeName: "orderReq", StartVersion: version})
		if err != nil {
			return err
		}
		return tx.Bucket(activeBucket).Put(key, []byte("\xff"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.Cancel(context.Background(), version, "operator"); err == nil {
		t.Error("Cancel = nil for a cancel that was not recorded")
	}
	if _, executing := m.executing(version); !executing {
		t.Error("the run was canceled")
	}
}
