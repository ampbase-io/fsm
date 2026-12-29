package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
)

// TestRetriesAreTheTransitionsOwn verifies what RetryFromContext answers in a run that goes on after a crash:
// the retry index at the step it is in, so what the record has at the step the run crashed in, and zero at
// the first attempt at any other, each iteration of a repeated transition and the finalizers included. A new
// Manager resumes the run, which on the object backend is another node that takes it over.
//
// In the first life one step fails three times, and the run crashes in one step, the same or a later one.
func TestRetriesAreTheTransitionsOwn(t *testing.T) {
	for name, tc := range map[string]struct {
		fails   string // three times, before it succeeds or, if it is the one the run crashes in, blocks
		aborts  string // instead of succeeding
		crashes string
		cancel  bool     // recorded as it crashes
		after   []string // each step's first attempt, and the retries it finds
	}{
		"in the transition that failed": {
			fails: "first", crashes: "first",
			after: []string{"initializer 3", "first 3", "second 0", "repeated 1 0", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the transition after it": {
			fails: "first", crashes: "second",
			after: []string{"initializer 0", "second 0", "repeated 1 0", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the iteration that failed": {
			fails: "repeated 1", crashes: "repeated 1",
			after: []string{"initializer 3", "repeated 1 3", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the iteration after it": {
			fails: "repeated 1", crashes: "repeated 2",
			after: []string{"initializer 0", "repeated 2 0", "last 0", "finalizer 0"},
		},
		"in the transition after a repeated one": {
			fails: "repeated 2", crashes: "last",
			after: []string{"initializer 0", "last 0", "finalizer 0"},
		},
		"in the finalizers of a run that halted": {
			fails: "second", aborts: "second", crashes: "finalizer",
			after: []string{"initializer 0", "finalizer 0"},
		},
		"in the finalizers, whose FINISH failed": {
			fails: "finalizer", crashes: "finalizer",
			after: []string{"initializer 3", "finalizer 3"},
		},
		"in the finalizers of a run that halted, whose FINISH failed": {
			aborts: "second", fails: "finalizer", crashes: "finalizer",
			after: []string{"initializer 3", "finalizer 3"},
		},
		"in the transition that failed, then canceled": {
			fails: "first", crashes: "first", cancel: true,
			after: []string{"initializer 3", "finalizer 0"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				var (
					mu      sync.Mutex
					found   []string
					resumed bool
				)
				crashing := make(chan struct{})
				crash := sync.OnceFunc(func() { close(crashing) })
				// step is what the named step does at an attempt.
				step := func(ctx context.Context, name string) error {
					n := RetryFromContext(ctx)
					switch {
					case resumed:
						mu.Lock()
						defer mu.Unlock()
						found = append(found, fmt.Sprintf("%s %d", name, n))
						return nil
					case name == tc.fails && n < 3:
						return fmt.Errorf("attempt %d", n)
					case name == tc.crashes:
						crash()
						<-ctx.Done()
						return ctx.Err()
					case name == tc.aborts:
						return Abort(errors.New("no more"))
					}
					return nil
				}
				body := func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					name := req.Run().CurrentState
					if name == "repeated" {
						name = fmt.Sprintf("repeated %d", req.Run().Iteration+1)
					}
					return nil, step(ctx, name)
				}
				build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
					start, resume, err := m.Register[orderReq, orderResp]("retries").
						Start("first", body, WithInitializers(func(ctx context.Context, _ *Request[orderReq, orderResp]) context.Context {
							if resumed {
								step(ctx, "initializer")
							}
							return ctx
						})).
						To("second", body).
						To("repeated", body, RepeatWhile(fewerThan(2))).
						To("last", body).
						End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) {
							step(ctx, "finalizer")
						})).Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					return start, resume
				}

				before, stop := b.newManager(nil)
				refused := 0
				faultAppends(before).set(func(event *fsmv1.StateEvent) error {
					if event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
						return nil
					}
					refused++ // the crash comes first
					return fmt.Errorf("refused %d", refused)
				}, nil)
				start, _ := build(before)
				version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
				if err != nil {
					t.Fatal(err)
				}
				within(t, crashing, 10*time.Second, tc.crashes)
				if tc.cancel {
					stopCanceled(t, b, before, stop, version)
				} else {
					stop()
				}

				resumed = true
				after, _ := b.newManager(nil)
				_, resume := build(after)
				if err := resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				switch err := waitFor(after, version); {
				case tc.cancel:
					mustCancelError(t, err, "operator", "Wait")
				case (err != nil) != (tc.aborts != ""):
					t.Errorf("Wait = %v", err)
				}
				mu.Lock()
				defer mu.Unlock()
				if !slices.Equal(found, tc.after) {
					t.Errorf("after the crash found %q, want %q", found, tc.after)
				}
			})
		})
	}
}

// TestPolicyOfTheNextTransitionStartsAfresh verifies a retry policy that goes by RetryFromContext runs the body
// of a transition that comes after one the run was resumed in past the policy's bound.
func TestPolicyOfTheNextTransitionStartsAfresh(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		bounded := WithInterceptors[orderReq, orderResp](func(next TransitionFunc) TransitionFunc {
			return func(ctx context.Context, req AnyRequest) (AnyResponse, error) {
				if RetryFromContext(ctx) >= 2 {
					return nil, Abort(errors.New("out of attempts"))
				}
				return next(ctx, req)
			}
		})
		resumed, ran, reached := false, false, make(chan struct{})
		build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
			start, resume, err := m.Register[orderReq, orderResp]("policy").
				Start("first", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					switch n := RetryFromContext(ctx); {
					case resumed:
						return nil, nil
					case n < 3:
						return nil, fmt.Errorf("attempt %d", n)
					}
					close(reached)
					<-ctx.Done()
					return nil, ctx.Err()
				}).
				To("second", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					ran = true
					return nil, nil
				}, bounded).End("done").Build(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			return start, resume
		}
		before, stop := b.newManager(nil)
		start, _ := build(before)
		version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
		if err != nil {
			t.Fatal(err)
		}
		within(t, reached, 10*time.Second, "the attempt after three failed ones")
		stop()

		resumed = true
		after, _ := b.newManager(nil)
		_, resume := build(after)
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := waitFor(after, version); err != nil {
			t.Errorf("Wait = %v, want the second transition within its policy", err)
		}
		if !ran {
			t.Error("the second transition did not run")
		}
	})
}

// TestRetriesOfACanceledRunsFinisher verifies the retries of a finisher are its own after the crash of a run
// that was sent to it by a cancel it found recorded: nothing in the run's record says that it left its transition.
func TestRetriesOfACanceledRunsFinisher(t *testing.T) {
	runBackends(t, testRetriesOfACanceledRunsFinisher)
}

func testRetriesOfACanceledRunsFinisher(t *testing.T, b *backend) {
	life, found := 1, make(chan uint64, 1)
	entered, failed := make(chan struct{}), make(chan struct{})
	build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
		start, resume, err := m.Register[orderReq, orderResp]("canceled-finisher").
			Start("first", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			}).
			End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) {
				switch n := RetryFromContext(ctx); {
				case life == 3:
					found <- n
				case n == 3:
					close(failed)
					<-ctx.Done()
				}
			})).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return start, resume
	}
	first, stop := b.newManager(nil)
	start, _ := build(first)
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, entered, 5*time.Second, "the transition")
	stopCanceled(t, b, first, stop, version)

	life = 2
	second, stop := b.newManager(nil)
	refused := 0
	faultAppends(second).set(func(event *fsmv1.StateEvent) error {
		if event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
			return nil
		}
		refused++
		return fmt.Errorf("refused %d", refused)
	}, nil)
	_, resume := build(second)
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	within(t, failed, 10*time.Second, "three failed attempts at the finish")
	stop()

	life = 3
	third, _ := b.newManager(nil)
	_, resume = build(third)
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := within(t, found, 10*time.Second, "the finalizers"); got != 3 {
		t.Errorf("the finalizers found %d retries, want the 3 of their own", got)
	}
	mustCancelError(t, waitFor(third, version), "operator", "Wait")
}

// TestStaleDispatchRestoresNoRetries verifies a dispatch that waited for a runner while another one failed at the
// step the run is in, and then gave the run up, does not go on at the retries it was made from: it is refused, and
// a new resume finds those recorded. BoltDB only: TestClaimHasTheRetriesOfItsWrite is the object backend's.
func TestStaleDispatchRestoresNoRetries(t *testing.T) {
	const refused = "run went on since this dispatch was made, leaving it to a later resume"
	logs := &logCapture{}
	b := newBoltBackend(t)
	b.configureManager = func(cfg *Config) { cfg.Logger = slog.New(slog.NewTextHandler(logs, nil)) }
	m, _ := b.newManager(map[string]int{"q": 1})
	faults := faultAppends(m)
	faults.set(func(event *fsmv1.StateEvent) error { // neither its end nor its halt can be recorded
		if event.GetType() == fsmv1.EventType_EVENT_TYPE_ERROR {
			return nil
		}
		return bbolt.ErrValueTooLarge
	}, nil)
	var (
		mu       sync.Mutex
		attempts []uint64
		entered  = make(chan struct{})
		gate     = make(chan struct{})
	)
	seen := func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(attempts)
	}
	start, resume, err := m.Register[orderReq, orderResp]("stale").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			n := RetryFromContext(ctx)
			mu.Lock()
			attempts = append(attempts, n)
			first := len(attempts) == 1
			mu.Unlock()
			if first {
				close(entered)
				<-gate
			}
			if n < 3 {
				return nil, fmt.Errorf("attempt %d", n)
			}
			return nil, nil
		}).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
	if err != nil {
		t.Fatal(err)
	}
	within(t, entered, 5*time.Second, "the first dispatch")
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(gate)
	eventually(t, 10*time.Second, func() bool {
		return len(linesWithMessage(logs.lines(), refused)) > 0 || len(seen()) > 4
	}, "the second dispatch did not begin")
	if got, want := seen(), []uint64{0, 1, 2, 3}; !slices.Equal(got, want) {
		t.Fatalf("attempts at retries %v, want %v and the second dispatch refused", got, want)
	}

	faults.set(nil, nil)
	if err := resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := waitFor(m, version); err != nil {
		t.Fatal(err)
	}
	if got, want := seen(), []uint64{0, 1, 2, 3, 3}; !slices.Equal(got, want) {
		t.Errorf("attempts at retries %v, want %v", got, want)
	}
}

// TestClaimHasTheRetriesOfItsWrite verifies the object backend has no such dispatch: a claim whose scan read the
// run's manifest before its owner recorded failed attempts resumes from the manifest it takes the run with, and
// once it has the run, the owner before it can record none.
func TestClaimHasTheRetriesOfItsWrite(t *testing.T) {
	h, ctx := newLeaseHarness(t), context.Background()
	owner, claimer := h.store("node-a", time.Minute), h.store("node-b", time.Minute)
	run := startRun(t, owner, "order-1")
	fail := func(retries uint64) error {
		_, err := owner.Append(ctx, run, &fsmv1.StateEvent{
			Type: fsmv1.EventType_EVENT_TYPE_ERROR, Id: run.ID, ResourceType: run.TypeName, Action: run.Action,
			State: "created", Error: fmt.Sprintf("attempt %d", retries), RetryCount: retries,
		})
		return err
	}
	scanned := mustManifest(t, claimer, run.StartVersion)
	for n := range uint64(3) {
		if err := fail(n); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.ForgetRun(run); err != nil {
		t.Fatal(err)
	}
	hold := lockHold{key: claimer.lockKey(run), version: run.StartVersion}
	claimed, err := claimer.claimManifest(ctx, lockEntry{lockHold: hold, manifest: scanned}, verdicts{})
	if err != nil {
		t.Fatal(err)
	}
	if claimed.retryCount != 3 || claimed.retried != "created" {
		t.Errorf("claimed at retry %d of %q, want 3 of created", claimed.retryCount, claimed.retried)
	}
	if err := fail(3); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("the owner before it recorded a failed attempt: %v, want %v", err, ErrLeaseLost)
	}
}

// TestSignalLeavesAWaitingDispatchGood verifies a signal sent to a run while its dispatch waits for a slot is no
// progress of the run's: the dispatch executes it, and the run receives the signal.
func TestSignalLeavesAWaitingDispatchGood(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, _ := b.newManager(map[string]int{"q": 1})
		holding, done := make(chan struct{}, 1), make(chan struct{})
		if _, err := blockingFSM(t, m, "holder", holding, done)(context.Background(), "holder-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q")); err != nil {
			t.Fatal(err)
		}
		within(t, holding, 10*time.Second, "the run that holds the slot")
		start, _, err := m.Register[orderReq, orderResp]("signaled").
			Start("work", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				select {
				case <-testAdvance.Receive(req):
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}).End("done", acceptTestSignals()).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := testAdvance.Send(context.Background(), m, version, &command{}); err != nil {
			t.Fatal(err)
		}
		close(done)
		if err := waitFor(m, version); err != nil {
			t.Errorf("Wait = %v", err)
		}
	})
}

// TestFirstErrorIsRecordedWhateverItSays verifies the first failed attempt at a transition is recorded: there is
// no error before it that its message could repeat.
func TestFirstErrorIsRecordedWhateverItSays(t *testing.T) {
	for _, message := range []string{"initial error", ""} {
		t.Run("saying "+message, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				reached, went := make(chan struct{}), make(chan uint64, 1)
				build := func(m *Manager, resumed bool) (Start[orderReq, orderResp], Resume) {
					start, resume, err := m.Register[orderReq, orderResp]("first-error").
						Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
							switch n := RetryFromContext(ctx); {
							case resumed:
								went <- n
								return nil, nil
							case n == 0:
								return nil, errors.New(message)
							}
							close(reached)
							<-ctx.Done()
							return nil, ctx.Err()
						}).End("done").Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					return start, resume
				}
				before, stop := b.newManager(nil)
				start, _ := build(before, false)
				if _, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{})); err != nil {
					t.Fatal(err)
				}
				within(t, reached, 10*time.Second, "the attempt after a failed one")
				stop()
				after, _ := b.newManager(nil)
				_, resume := build(after, true)
				if err := resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				if got := within(t, went, 10*time.Second, "the resumed run"); got != 1 {
					t.Errorf("resumed at retry %d, want 1", got)
				}
			})
		})
	}
}

// TestFinisherTakesNoStepsRetries verifies the finalizers of a run begin at no retries though the definition it is
// resumed under gives its End the name of the step that the run had failed at.
func TestFinisherTakesNoStepsRetries(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		before, stop := b.newManager(nil)
		reached := make(chan struct{})
		start, _, err := before.Register[orderReq, orderResp]("renamed").
			Start("first", noOp[orderReq, orderResp]).
			To("second", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				if n := RetryFromContext(ctx); n < 3 {
					return nil, fmt.Errorf("attempt %d", n)
				}
				close(reached)
				<-ctx.Done()
				return nil, ctx.Err()
			}).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		version := startStaged(t, start)
		within(t, reached, 10*time.Second, "the attempt after three failed ones")
		stop()

		after, _ := b.newManager(nil)
		found := make(chan uint64, 1)
		_, resume, err := after.Register[orderReq, orderResp]("renamed").Start("first", noOp[orderReq, orderResp]).
			End("second", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) { found <- RetryFromContext(ctx) })).
			Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := within(t, found, 10*time.Second, "the finalizers"); got != 0 {
			t.Errorf("the finalizers found %d retries, want none of the step's", got)
		}
		waitRun(t, after, version)
	})
}

// TestHaltedFinisherKeepsItsRetries verifies the finalizers of a run that halted go on at the retries recorded of
// them, though a step that the run skips has the name of the definition's End.
func TestHaltedFinisherKeepsItsRetries(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		before, stop := b.newManager(nil)
		run := Run{ID: "order-1", Action: "renamed", TypeName: "orderReq", StartVersion: ulid.Make()}
		started := &startRecord{Resource: []byte("{}"), Transitions: []string{"first", "second", "done"}}
		record := func(event *fsmv1.StateEvent) *fsmv1.StateEvent {
			event.Id, event.ResourceType, event.Action = run.ID, run.TypeName, run.Action
			return event
		}
		if _, err := before.store.Start(context.Background(), run, record(&fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_START}), started); err != nil {
			t.Fatal(err)
		}
		run.token = started.token
		if err := before.store.SetRunning(context.Background(), run); err != nil {
			t.Fatal(err)
		}
		for _, event := range []*fsmv1.StateEvent{
			{Type: fsmv1.EventType_EVENT_TYPE_CANCEL, State: "first", ErrorState: "first", Error: "no more", HaltKind: fsmv1.HaltKind_HALT_KIND_ABORT},
			{Type: fsmv1.EventType_EVENT_TYPE_ERROR, State: "second", Error: "refused", RetryCount: 2},
		} {
			if _, err := before.store.Append(context.Background(), run, record(event)); err != nil {
				t.Fatal(err)
			}
		}
		stop()

		after, _ := b.newManager(nil)
		found := make(chan uint64, 1)
		_, resume, err := after.Register[orderReq, orderResp]("renamed").Start("first", noOp[orderReq, orderResp]).
			End("second", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) { found <- RetryFromContext(ctx) })).
			Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := within(t, found, 10*time.Second, "the finalizers"); got != 3 {
			t.Errorf("the finalizers found %d retries, want the 3 of their own", got)
		}
	})
}

// stopCanceled stops m with a cancel recorded of a run that it executes, and leaves that to the next dispatch to
// apply. On the object backend another node records it once m has stopped, since m's sweep would apply it. BoltDB
// has one process, which records it before it stops.
func stopCanceled(t *testing.T, b *backend, m *Manager, stop func(), version ulid.ULID) {
	t.Helper()
	if b.name == "bolt" {
		if _, err := m.store.requestCancel(context.Background(), version, &CancelError{Reason: "operator"}); err != nil {
			t.Fatal(err)
		}
		stop()
		return
	}
	stop()
	canceler, stopCanceler := b.newManager(nil)
	defer stopCanceler()
	if err := canceler.Cancel(context.Background(), version, "operator"); err != nil {
		t.Fatal(err)
	}
}
