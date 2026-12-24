package fsm

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// TestLateCancel verifies which cancels are too late: those of a run whose last COMPLETE is durable, though
// Cancel returned nil. The record decides, and not what the owner knows of it: the run ends alike whether
// its owner goes on or stops and the run is resumed. While an earlier transition is being recorded the
// cancel is the outcome. That is the contract: Cancel says the request is taken, Wait how the run ended.
func TestLateCancel(t *testing.T) { runBackends(t, testLateCancel) }

func testLateCancel(t *testing.T, b *backend) {
	if b.name == "object" {
		b = newObjectBackendWith(t, quietLeases) // no sweep for cancels meanwhile
	}
	const last = "COMPLETE last"
	for name, tc := range map[string]struct {
		landed   string // the event that is durable, and not yet acknowledged, as the cancel arrives
		crash    bool   // the owner stops then, and the run is resumed
		remote   bool   // on the object backend another node takes the cancel, and the owner is yet to read it
		canceled bool
	}{
		"the last transition, the owner goes on":            {landed: last},
		"the last transition, the owner stops":              {landed: last, crash: true},
		"the last transition, the owner goes on, by a peer": {landed: last, remote: true},
		"the last transition, the owner stops, by a peer":   {landed: last, crash: true, remote: true},
		"the first transition":                              {landed: "COMPLETE first", canceled: true},
		"an iteration":                                      {landed: "COMPLETE stage 2", canceled: true},
		"the end of the iterations":                         {landed: "COMPLETE stage", canceled: true},
	} {
		t.Run(name, func(t *testing.T) {
			owner, stop := b.newManager(nil)
			t.Cleanup(stop) // a BoltDB file has one process at a time
			landed, release := loseAnswer(t, faultAppends(owner), tc.landed)
			ran := &steps{}
			start, _, _ := stagedFSM(t, owner, ran)
			version := startStaged(t, start)
			within(t, landed, 5*time.Second, tc.landed)

			node := owner
			if tc.remote && b.name == "object" {
				var stopPeer func()
				node, stopPeer = b.newManager(nil)
				t.Cleanup(stopPeer)
			}
			if err := node.Cancel(context.Background(), version, "operator"); err != nil {
				t.Fatalf("Cancel = %v", err)
			}

			waiter := owner
			if tc.crash {
				run, _ := owner.executing(version)
				run.stop(ErrShutdown)
				release()
				stop()
				waiter, stop = b.newManager(nil)
				t.Cleanup(stop)
				faultAppends(waiter)
				_, resume, _ := stagedFSM(t, waiter, ran)
				if err := resume(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			release()
			switch err := waitFor(waiter, version); {
			case tc.canceled:
				mustCancelError(t, err, "operator", "Wait")
			case err != nil:
				t.Errorf("Wait = %v, want the run's own outcome", err)
			}
			if got := ran.all(); tc.canceled && slices.Contains(got, "last") {
				t.Errorf("ran %q after the cancel", got)
			}
		})
	}
}

// TestLateCancelOfARepeatedLastTransition verifies a last transition that repeats is over with the COMPLETE
// that ends its iterations, and not with that of an iteration.
func TestLateCancelOfARepeatedLastTransition(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		for landed, canceled := range map[string]bool{"COMPLETE stage 2": true, "COMPLETE stage": false} {
			t.Run(landed, func(t *testing.T) {
				m, stop := b.newManager(nil)
				t.Cleanup(stop)
				faults := faultAppends(m)
				at, release := loseAnswer(t, faults, landed)
				start, _, err := m.Register[orderReq, orderResp]("repeats-last").
					Start("first", noOp[orderReq, orderResp]).
					To("stage", noOp[orderReq, orderResp], RepeatWhile(fewerThan(2))).
					End("done").
					Build(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				version := startStaged(t, start)
				within(t, at, 5*time.Second, landed)
				if err := m.Cancel(context.Background(), version, "operator"); err != nil {
					t.Fatalf("Cancel = %v", err)
				}
				release()
				if err := waitFor(m, version); isA[*CancelError](err) != canceled {
					t.Errorf("Wait = %v, canceled: %v", err, canceled)
				}
				if n := faults.times("CANCEL stage"); n != 0 {
					t.Error("another iteration began after the cancel")
				}
			})
		}
	})
}

// loseAnswer has the append of the named event recorded and its answer lost. The channel closes once it is
// recorded, and the append returns once release is called.
func loseAnswer(t *testing.T, faults *appendFaults, name string) (recorded <-chan struct{}, release func()) {
	landed, gate := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	park := sync.OnceFunc(func() { close(landed); <-gate })
	var once sync.Once
	faults.set(nil, func(event *fsmv1.StateEvent) (err error) {
		if eventName(event) == name {
			once.Do(func() { park(); err = errStorageDown })
		}
		return err
	})
	return landed, release
}
