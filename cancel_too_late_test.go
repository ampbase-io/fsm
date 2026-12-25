package fsm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// TestCancelTheLastStepIgnores verifies a cancel that reaches the last transition while it executes is too
// late if the transition succeeds all the same: the record holds its COMPLETE and no cancel, so the run
// ends alike whether its owner goes on or stops there. One that ends the transition is the outcome, and
// so is one that finds another step owed: a later transition, or a repetition not said to be over.
func TestCancelTheLastStepIgnores(t *testing.T) { runBackends(t, testCancelTheLastStepIgnores) }

func testCancelTheLastStepIgnores(t *testing.T, b *backend) {
	heartbeat := 20 * time.Millisecond
	if b.name == "object" {
		b = newObjectBackendWith(t, func(cfg *ObjectStorageConfig) { cfg.HeartbeatPeriod = heartbeat })
	}
	const done = "COMPLETE stage" // the predicate said the repetition is over
	for name, tc := range map[string]struct {
		at       string // where the cancel lands: the predicate asked at done, or the body whose COMPLETE this is
		heeds    bool
		crash    bool // the owner stops once that is recorded, and the run is resumed
		canceled bool
	}{
		"the last, ignored":                              {at: "COMPLETE last"},
		"the last, ignored, the owner stops":             {at: "COMPLETE last", crash: true},
		"the last, heeded":                               {at: "COMPLETE last", heeds: true, canceled: true},
		"an earlier one, ignored":                        {at: "COMPLETE first", canceled: true},
		"a repeated last, in its last body":              {at: "COMPLETE stage 1", canceled: true},
		"a repeated last, in its last body, owner stops": {at: "COMPLETE stage 1", crash: true, canceled: true},
		"a repeated last, over":                          {at: done},
		"a repeated last, over, owner stops":             {at: done, crash: true},
		"a repeated last, the predicate heeds":           {at: done, heeds: true, canceled: true},
	} {
		for _, peer := range []bool{false, true} {
			if b.name != "object" && (peer || tc.crash && tc.canceled) {
				continue // BoltDB has no peers, and forgets a cancel in a crash
			}
			t.Run(fmt.Sprintf("%s, by a peer: %v", name, peer), func(t *testing.T) {
				entered, leave := make(chan context.Context, 1), make(chan struct{})
				var once sync.Once
				step := func(ctx context.Context, event string) (err error) {
					if event == tc.at {
						once.Do(func() {
							entered <- ctx
							<-leave
							if tc.heeds {
								err = ctx.Err()
							}
						})
					}
					return err
				}
				body := func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					event := "COMPLETE " + req.Run().CurrentState
					if req.Run().CurrentState == "stage" {
						event += " 1"
					}
					return nil, step(ctx, event)
				}
				build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
					fsm := m.Register[orderReq, orderResp]("last-step").Start("first", body)
					if strings.Contains(tc.at, "stage") {
						fsm = fsm.To("stage", body, RepeatWhile(func(ctx context.Context, req *Request[orderReq, orderResp]) (Repeat, error) {
							if req.Run().Iteration == 0 {
								return RepeatAgain(), nil
							}
							return RepeatDone(), step(ctx, done)
						}))
					} else {
						fsm = fsm.To("last", body)
					}
					start, resume, err := fsm.End("done").Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					return start, resume
				}

				heartbeat = 20 * time.Millisecond
				owner, stop := b.newManager(nil)
				t.Cleanup(stop)
				var landed <-chan struct{}
				release := func() {}
				if tc.crash {
					landed, release = loseAnswer(t, faultAppends(owner), tc.at)
				}
				start, _ := build(owner)
				version := startStaged(t, start)
				ctx := within(t, entered, 5*time.Second, "the step")
				node := owner
				if peer {
					var stopPeer func()
					node, stopPeer = b.newManager(nil)
					t.Cleanup(stopPeer)
				}
				if err := node.Cancel(context.Background(), version, "operator"); err != nil {
					t.Fatalf("Cancel = %v", err)
				}
				within(t, ctx.Done(), 5*time.Second, "the cancel to reach the step")
				close(leave)

				waiter := owner
				if tc.crash {
					within(t, landed, 5*time.Second, tc.at)
					run, _ := owner.executing(version)
					run.stop(ErrShutdown)
					release()
					stop()
					heartbeat = time.Hour // so no sweep finds the cancel for the resume
					waiter, stop = b.newManager(nil)
					t.Cleanup(stop)
					_, resume := build(waiter)
					if err := resume(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				err := waitFor(waiter, version)
				if tc.canceled {
					mustCancelError(t, err, "operator", "Wait")
				} else if err != nil {
					t.Errorf("Wait = %v, want the run's own outcome", err)
				}
			})
		}
	}
}

// TestCancelWhileTheStartIsRecorded verifies a cancel that lands while a dispatch records that the run
// started ends the run there: it must not cut that write off, which hands the run back to whichever node
// claims next.
func TestCancelWhileTheStartIsRecorded(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		for _, takenOver := range []bool{false, true} {
			t.Run(fmt.Sprintf("taken over: %v", takenOver), func(t *testing.T) {
				second, finalized := make(chan struct{}, 1), make(chan RunErr, 1)
				build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
					return startedFSM(t, m, "canceled-at-start", make(chan struct{}, 2), second, finalized)
				}
				m, stop := b.newManager(nil)
				t.Cleanup(stop)
				if !takenOver {
					cancelAtStart(t, m)
				}
				start, _ := build(m)
				version, err := start(context.Background(), fmt.Sprintf("order-%v", takenOver), NewRequest(&orderReq{}, &orderResp{}))
				if err != nil {
					t.Fatal(err)
				}
				if takenOver {
					within(t, second, 5*time.Second, "the second transition")
					stop()
					m, stop = b.newManager(nil)
					t.Cleanup(stop)
					cancelAtStart(t, m)
					_, resume := build(m)
					if err := resume(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizers").Err, "operator", "the finalizers")
				mustCancelError(t, waitFor(m, version), "operator", "Wait")
			})
		}
	})
}

// TestCancelMeetsARemovedTransition verifies a run whose next transition the definition no longer has keeps the
// operator's reason when a cancel ends it there. The cancel comes from an initializer, so after the dispatch
// has asked for a recorded one and before the transition.
func TestCancelMeetsARemovedTransition(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		entered, finalized := make(chan struct{}, 1), make(chan RunErr, 1)
		wait := func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		finalizer := WithFinalizers(func(_ context.Context, _ *Request[orderReq, orderResp], err RunErr) { finalized <- err })

		before, stop := b.newManager(nil)
		t.Cleanup(stop)
		start, _, err := before.Register[orderReq, orderResp]("reshaped").
			Start("first", noOp[orderReq, orderResp]).To("removed", wait).End("done", finalizer).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		version := startStaged(t, start)
		within(t, entered, 5*time.Second, "the transition to be removed")
		stop()

		after, stop := b.newManager(nil)
		t.Cleanup(stop)
		cancel := func(ctx context.Context, req *Request[orderReq, orderResp]) context.Context {
			if err := after.Cancel(context.Background(), req.Run().StartVersion, "operator"); err != nil {
				t.Errorf("Cancel = %v", err)
			}
			return ctx
		}
		_, resume, err := after.Register[orderReq, orderResp]("reshaped").
			Start("first", noOp[orderReq, orderResp], WithInitializers(cancel)).End("done", finalizer).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizers").Err, "operator", "the finalizers")
		mustCancelError(t, waitFor(after, version), "operator", "Wait")
	})
}

// cancelAtStart cancels each run the manager dispatches as its start is about to be recorded. Call it
// before an FSM is built.
func cancelAtStart(t *testing.T, m *Manager) {
	cancel := func(run Run) {
		if err := m.Cancel(context.Background(), run.StartVersion, "operator"); err != nil {
			t.Errorf("Cancel = %v", err)
		}
	}
	switch s := m.store.(type) {
	case *boltStore:
		m.store = &hookedBolt{boltStore: s, starting: cancel}
	case *objectStore:
		m.store = &hookedObject{objectStore: s, starting: cancel}
	}
}

type hookedBolt struct {
	*boltStore
	starting func(Run)
}

func (s *hookedBolt) SetRunning(ctx context.Context, run Run) error {
	s.starting(run)
	return s.boltStore.SetRunning(ctx, run)
}

type hookedObject struct {
	*objectStore
	starting func(Run)
}

func (s *hookedObject) SetRunning(ctx context.Context, run Run) error {
	s.starting(run)
	return s.objectStore.SetRunning(ctx, run)
}

// TestPredicateIsNotAskedOnceCanceled verifies a cancel that lands before a predicate is asked is in time, as
// one that lands before a body starts is: a RepeatDone given after it would make it too late.
func TestPredicateIsNotAskedOnceCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	asked := false
	g := gate[orderReq, orderResp]{predicate: func(context.Context, *Request[orderReq, orderResp]) (Repeat, error) {
		asked = true
		return RepeatDone(), nil
	}}
	if _, err := g.run(ctx, NewRequest(&orderReq{}, &orderResp{})); !errors.Is(err, context.Canceled) || asked {
		t.Errorf("err = %v, asked: %v", err, asked)
	}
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
