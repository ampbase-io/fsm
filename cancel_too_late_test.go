package fsm

import (
	"context"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// TestCancelAfterTheLastTransitionIsTooLate verifies a run that has completed its last transition finishes
// with its own outcome though Cancel returned nil, also when it is resumed. That is the contract: Cancel
// says the request is taken, Wait says how the run ended.
func TestCancelAfterTheLastTransitionIsTooLate(t *testing.T) {
	runBackends(t, testCancelAfterTheLastTransitionIsTooLate)
}

func testCancelAfterTheLastTransitionIsTooLate(t *testing.T, b *backend) {
	if b.name == "object" {
		b = newObjectBackendWith(t, quietLeases) // the owner does not sweep for cancels meanwhile
	}
	for name, crash := range map[string]bool{
		"the owner is about to finish it":         false,
		"the owner stops, and the run is resumed": true,
	} {
		t.Run(name, func(t *testing.T) {
			owner, stop := b.newManager(nil)
			t.Cleanup(stop) // a BoltDB file has one process at a time
			faults := faultAppends(owner)
			reached, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			t.Cleanup(release)
			park := sync.OnceFunc(func() { close(reached); <-gate })
			faults.set(func(event *fsmv1.StateEvent) error {
				if eventName(event) == "FINISH done" && !crash {
					park()
				}
				return nil
			}, func(event *fsmv1.StateEvent) error {
				if eventName(event) != "COMPLETE last" || !crash {
					return nil
				}
				park()
				return errStorageDown
			})
			start, _, _ := stagedFSM(t, owner, &steps{})
			version := startStaged(t, start)
			within(t, reached, 5*time.Second, "the end of the last transition")

			// On the object backend another node takes the cancel, and the owner is yet to read it.
			node := owner
			if b.name == "object" {
				node, _ = b.newManager(nil)
			}
			if err := node.Cancel(context.Background(), version, "operator"); err != nil {
				t.Fatalf("Cancel = %v", err)
			}

			waiter := owner
			if crash {
				run, _ := owner.executing(version)
				run.stop(ErrShutdown)
				release()
				stop()
				waiter, stop = b.newManager(nil)
				t.Cleanup(stop)
				faultAppends(waiter)
				_, resume, _ := stagedFSM(t, waiter, &steps{})
				if err := resume(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			release()
			if err := waitFor(waiter, version); err != nil {
				t.Errorf("Wait = %v, want the run's own outcome", err)
			}
		})
	}
}
