package fsm

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	"github.com/oklog/ulid/v2"
)

// TestCancelBeforeTheRunBegins verifies, for each way a run comes to its first transition at its first lease
// epoch, that a cancel accepted while it waited is applied, and what asking for it costs. The canceling node
// has lost its registration, so it can record the cancel and not settle the run. A run started at once has not
// waited, and nothing is read for it. TestCancelAsTheRunIsStarted has its cancel, TestTakeoverAppliesTheCancel
// the later epochs.
func TestCancelBeforeTheRunBegins(t *testing.T) {
	for name, tc := range map[string]struct {
		opts      func(blocker ulid.ULID) []StartOptionsFn
		atOnce    bool
		elsewhere bool // another node executes it
	}{
		"started at once":           {atOnce: true, opts: func(ulid.ULID) []StartOptionsFn { return nil }},
		"queued":                    {opts: func(ulid.ULID) []StartOptionsFn { return []StartOptionsFn{WithQueue("jobs")} }},
		"queued, claimed by a peer": {elsewhere: true, opts: func(ulid.ULID) []StartOptionsFn { return []StartOptionsFn{WithQueue("jobs")} }},
		"delayed": {opts: func(ulid.ULID) []StartOptionsFn {
			return []StartOptionsFn{WithDelayedStart(time.Now().Add(time.Second))}
		}},
		"after another run": {opts: func(after ulid.ULID) []StartOptionsFn { return []StartOptionsFn{WithRunAfter(after)} }},
	} {
		for _, cancel := range []bool{false, true} {
			if cancel && tc.atOnce {
				continue
			}
			t.Run(name+map[bool]string{false: ", not canceled", true: ", canceled"}[cancel], func(t *testing.T) {
				t.Parallel()
				b, wire := wiredBackend(t)
				releasing := make(chan struct{})
				release := sync.OnceFunc(func() { close(releasing) })
				var ran atomic.Int32
				build := func(m *Manager) (Start[orderReq, orderResp], Resume) {
					start, resume, err := m.Register[orderReq, orderResp]("begins").
						Start("work", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
							if req.Run().ID == "blocker" {
								<-releasing
								return nil, nil
							}
							ran.Add(1)
							return nil, nil
						}).End("done").Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					return start, resume
				}
				queues := map[string]int{"jobs": 1}
				if tc.elsewhere {
					queues = nil // it submits the run, and cannot execute it
				}
				node, stop := b.newManager(queues)
				t.Cleanup(stop)
				t.Cleanup(release) // before the node stops, so that the blocker returns
				executing := wire()
				cancelIt := func(version ulid.ULID) {
					canceler, stopCanceler := b.newManager(nil)
					t.Cleanup(stopCanceler)
					loseRegistration(canceler.store.(*objectStore))
					if err := canceler.Cancel(context.Background(), version, "operator"); err != nil {
						t.Errorf("Cancel = %v", err)
					}
				}
				store := node.store.(*objectStore)
				start, _ := build(node)
				begin := func(id string, opts ...StartOptionsFn) ulid.ULID {
					return startWithin(t, start, id, opts...)
				}
				var blocker ulid.ULID
				if !tc.elsewhere {
					blocker = begin("blocker", WithQueue("jobs"))
					eventually(t, 5*time.Second, func() bool { _, ok := node.executing(blocker); return ok }, "the blocker")
				}
				version := begin("target", tc.opts(blocker)...)
				if cancel {
					cancelIt(version)
				}
				release()
				waiter := node
				if tc.elsewhere {
					stop()
					waiter, stop = b.newManager(map[string]int{"jobs": 1})
					t.Cleanup(stop)
					executing = wire()
					_, resume := build(waiter)
					if err := resume(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				err := waitFor(waiter, version)
				if cancel {
					mustCancelError(t, err, "operator", "Wait")
				} else if err != nil {
					t.Errorf("Wait = %v", err)
				}
				if got, want := ran.Load() == 0, cancel; got != want {
					t.Errorf("the handler ran %d times, canceled: %v", ran.Load(), cancel)
				}
				want := 1
				if tc.atOnce {
					want = 0
				}
				if n := count(executing.requests(), "GET "+store.cancelKey(version)); n != want {
					t.Errorf("the cancel was read %d times, want %d", n, want)
				}
			})
		}
	}
}

// wiredBackend is an object backend whose nodes neither sweep nor claim on a timer, and the wire of the last
// node made.
func wiredBackend(t *testing.T) (*backend, func() *formatWire) {
	var wire *formatWire
	bucket := fake.NewS3(t)
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		quietLeases(cfg)
		wire = newFormatWire(bucket)
		cfg.Bucket, cfg.Client = bucket.Bucket(), wire.client()
	})
	return b, func() *formatWire { return wire }
}

// TestCancelAsTheRunIsStarted verifies a cancel that another node records between the commit of a run's START
// and the answer to it ends the run as one that arrives just after does: the handler has begun, and the
// owner's sweep ends its context.
func TestCancelAsTheRunIsStarted(t *testing.T) {
	b := newObjectBackendWith(t, quietLeases)
	m, stop := b.newManager(nil)
	t.Cleanup(stop)
	m.store = &namedEarly{objectStore: m.store.(*objectStore), committed: func(version ulid.ULID) {
		canceler, stopCanceler := b.newManager(nil)
		t.Cleanup(stopCanceler)
		if err := canceler.Cancel(context.Background(), version, "operator"); err != nil {
			t.Errorf("Cancel = %v", err)
		}
	}}
	began := make(chan struct{})
	start, _, err := m.Register[orderReq, orderResp]("window").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			close(began)
			<-ctx.Done()
			return nil, ctx.Err()
		}).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, began, 5*time.Second, "the handler")
	m.sweepCancellations(context.Background(), m.store.(cancelSweeper)) // as the next heartbeat does
	mustCancelError(t, waitFor(m, version), "operator", "Wait")
}

// startWithin starts a run, and fails the test if Start does not answer.
func startWithin(t *testing.T, start Start[orderReq, orderResp], id string, opts ...StartOptionsFn) ulid.ULID {
	t.Helper()
	type answer struct {
		version ulid.ULID
		err     error
	}
	answered := make(chan answer, 1)
	go func() {
		version, err := start(context.Background(), id, NewRequest(&orderReq{}, &orderResp{}), opts...)
		answered <- answer{version, err}
	}()
	got := within(t, answered, 5*time.Second, "Start to answer")
	if got.err != nil {
		t.Fatal(got.err)
	}
	return got.version
}

// TestStartAnswersOnceItsRunIsReachable verifies a run started at once is registered by the time its caller
// learns the version, so that a cancel sent then on the same node ends it at once. Its goroutine is held up
// before it registers.
func TestStartAnswersOnceItsRunIsReachable(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		m, stop := b.newManager(nil)
		t.Cleanup(stop)
		switch s := m.store.(type) {
		case *boltStore:
			m.store = &lateBolt{s}
		case *objectStore:
			m.store = &lateObject{s}
		}
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		start, _, err := m.Register[orderReq, orderResp]("reachable").
			Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				<-release
				return nil, nil
			}).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := m.executing(startWithin(t, start, "order-1")); !ok {
			t.Error("Start answered before its run could be canceled")
		}
	})
}

// lateObject and lateBolt hold a run's goroutine up before it registers the run.
type lateObject struct{ *objectStore }

func (s *lateObject) beginExecution(f fenceable) bool {
	time.Sleep(100 * time.Millisecond)
	return s.objectStore.beginExecution(f)
}

type lateBolt struct{ *boltStore }

func (s *lateBolt) beginExecution(fenceable) bool {
	time.Sleep(100 * time.Millisecond)
	return true
}

func (s *lateBolt) endExecution(fenceable) {}

// TestStartDoesNotWaitForItsRun verifies Start answers while its run still waits, whatever it waits for. Only
// one that waits for nothing has Start wait until it is registered.
func TestStartDoesNotWaitForItsRun(t *testing.T) {
	for name, opts := range map[string]func(blocker ulid.ULID) StartOptionsFn{
		"behind a full queue": func(ulid.ULID) StartOptionsFn { return WithQueue("jobs") },
		"delayed":             func(ulid.ULID) StartOptionsFn { return WithDelayedStart(time.Now().Add(time.Hour)) },
		"after another run":   func(blocker ulid.ULID) StartOptionsFn { return WithRunAfter(blocker) },
	} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				m, stop := b.newManager(map[string]int{"jobs": 1})
				t.Cleanup(stop)
				release := make(chan struct{})
				t.Cleanup(func() { close(release) }) // first, so that the blocker returns
				start, _, err := m.Register[orderReq, orderResp]("waits").
					Start("work", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
						<-release
						return nil, nil
					}).End("done").Build(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				blocker, err := start(context.Background(), "blocker", NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs"))
				if err != nil {
					t.Fatal(err)
				}
				eventually(t, 5*time.Second, func() bool { _, ok := m.executing(blocker); return ok }, "the blocker")

				version := startWithin(t, start, "target", opts(blocker))
				if _, ok := m.executing(version); ok {
					t.Error("the run did not wait")
				}
			})
		})
	}
}

// TestStartAnswersThoughItsRunIsLost verifies Start answers when the run it would dispatch at once is never
// registered here, the node having lost its lease meanwhile.
func TestStartAnswersThoughItsRunIsLost(t *testing.T) {
	m, stop := newObjectBackendWith(t, quietLeases).newManager(nil)
	t.Cleanup(stop)
	store := m.store.(*objectStore)
	m.store = &namedEarly{objectStore: store, committed: func(ulid.ULID) { loseRegistration(store) }}
	start, _, err := m.Register[orderReq, orderResp]("lost").
		Start("work", noOp[orderReq, orderResp]).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	startWithin(t, start, "order-1")
}

// TestStalledReadOfTheCancelIsSentAgain verifies a run nobody canceled goes on though the read that asks is
// never answered.
func TestStalledReadOfTheCancelIsSentAgain(t *testing.T) {
	b, wire := wiredBackend(t)
	m, stop := b.newManager(nil)
	t.Cleanup(stop)
	start, _, err := m.Register[orderReq, orderResp]("stalled").
		Start("work", noOp[orderReq, orderResp]).End("done").Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithDelayedStart(time.Now().Add(500*time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	neverAnswer(wire(), "GET "+m.store.(*objectStore).cancelKey(version), 1)
	if err := waitFor(m, version); err != nil {
		t.Errorf("Wait = %v", err)
	}
}

// neverAnswer leaves the first sends of a request unanswered.
func neverAnswer(wire *formatWire, name string, sends int) {
	for n := range sends {
		wire.on(name, n+1, func(req *http.Request, _ sender) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
	}
}

// namedEarly is a store that has something happen between the commit of a run's START and the answer to it,
// when other nodes can already learn the run's version.
type namedEarly struct {
	*objectStore
	committed func(ulid.ULID)
}

func (s *namedEarly) Start(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord) (ulid.ULID, error) {
	version, err := s.objectStore.Start(ctx, run, event, start)
	if err == nil {
		s.committed(run.StartVersion)
	}
	return version, err
}

// TestFirstReasonStands verifies the first cancel's reason is the only one used, wherever a second cancel for
// another reason meets the run.
func TestFirstReasonStands(t *testing.T) {
	t.Run("executing where the second arrives", func(t *testing.T) {
		runBackends(t, func(t *testing.T, b *backend) {
			first := func(m *Manager, version ulid.ULID) error { return m.Cancel(context.Background(), version, "original") }
			if b.name == "object" {
				b = newObjectBackendWith(t, quietLeases)
				// From another node, so that the executing one has not heard of it.
				first = func(_ *Manager, version ulid.ULID) error {
					peer, stop := b.newManager(nil)
					t.Cleanup(stop)
					return peer.Cancel(context.Background(), version, "original")
				}
			}
			m, stop := b.newManager(nil)
			t.Cleanup(stop)
			second, finalized := make(chan struct{}, 1), make(chan RunErr, 1)
			start, _ := startedFSM(t, m, "twice", make(chan struct{}, 1), second, finalized)
			version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatal(err)
			}
			within(t, second, 5*time.Second, "the second transition")
			if err := first(m, version); err != nil {
				t.Fatal(err)
			}
			if err := m.Cancel(context.Background(), version, "second"); err != nil && !errors.Is(err, ErrFsmNotFound) {
				t.Fatalf("Cancel = %v", err)
			}
			mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizers").Err, "original", "the finalizers")
			mustCancelError(t, waitFor(m, version), "original", "Wait")
		})
	})

	// recorded is an unowned run whose cancel "original" is recorded by a node that cannot settle it.
	recorded := func(t *testing.T, b *backend) ulid.ULID {
		m, stop := b.newManager(nil)
		t.Cleanup(stop)
		start, _ := startedFSM(t, m, "twice", make(chan struct{}, 1), make(chan struct{}, 1), make(chan RunErr, 1))
		version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("jobs"))
		if err != nil {
			t.Fatal(err)
		}
		loseRegistration(m.store.(*objectStore))
		if err := m.Cancel(context.Background(), version, "original"); err != nil {
			t.Fatal(err)
		}
		return version
	}

	t.Run("settled by the second", func(t *testing.T) {
		b, wire := wiredBackend(t)
		version := recorded(t, b)
		first := wire()
		m, stop := b.newManager(nil)
		t.Cleanup(stop)
		if err := m.Cancel(context.Background(), version, "second"); err != nil {
			t.Fatalf("Cancel = %v", err)
		}
		read := "GET " + m.store.(*objectStore).cancelKey(version)
		if a, b := count(first.requests(), read), count(wire().requests(), read); a != 0 || b != 1 {
			t.Errorf("the first cancel read the reason %d times and the second %d, want 0 and 1", a, b)
		}
		mustCancelError(t, waitFor(m, version), "original", "Wait")
	})

	t.Run("broadcast by the second", func(t *testing.T) {
		bus := fake.NewBus()
		b := newObjectBackendWithBus(t, bus, quietLeases)
		version := recorded(t, b)
		told := make(chan string, 4)
		unsubscribe, err := bus.Subscribe(subjectCancel, func(event *fsmv1.RunEvent) { told <- event.GetError() })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(unsubscribe)
		m, stop := b.newManager(nil)
		t.Cleanup(stop)
		if err := m.Cancel(context.Background(), version, "second"); err != nil {
			t.Fatalf("Cancel = %v", err)
		}
		if got := within(t, told, 5*time.Second, "the broadcast"); got != "original" {
			t.Errorf("broadcast %q, want the reason that stands", got)
		}
	})

	t.Run("a stalled read of it is sent again", func(t *testing.T) {
		b, wire := wiredBackend(t)
		version := recorded(t, b)
		m, stop := b.newManager(nil)
		t.Cleanup(stop)
		neverAnswer(wire(), "GET "+m.store.(*objectStore).cancelKey(version), 1)
		if err := m.Cancel(context.Background(), version, "second"); err != nil {
			t.Fatalf("Cancel = %v", err)
		}
		mustCancelError(t, waitFor(m, version), "original", "Wait")
	})
	t.Run("the run finishes canceled before it is read", func(t *testing.T) {
		b, wire := wiredBackend(t)
		version := recorded(t, b)
		settler, stopSettler := b.newManager(nil)
		t.Cleanup(stopSettler)
		m, stop := b.newManager(nil)
		t.Cleanup(stop)
		wire().on("GET "+m.store.(*objectStore).cancelKey(version), 1, func(req *http.Request, send sender) (*http.Response, error) {
			if err := settler.Cancel(context.Background(), version, "third"); err != nil {
				t.Errorf("the settling Cancel = %v", err)
			}
			return send(req)
		})
		if err := m.Cancel(context.Background(), version, "second"); err != nil {
			t.Errorf("Cancel = %v, want nil: the run was canceled as it asked", err)
		}
		mustCancelError(t, waitFor(m, version), "original", "Wait")
	})
	t.Run("never read, no other reason is used", func(t *testing.T) {
		b, wire := wiredBackend(t)
		version := recorded(t, b)
		m, stop := b.newManager(nil)
		t.Cleanup(stop)
		neverAnswer(wire(), "GET "+m.store.(*objectStore).cancelKey(version), 100)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		err := m.Cancel(ctx, version, "second")
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errCanceledBefore) {
			t.Errorf("Cancel = %v, want its deadline, and that the run was canceled before", err)
		}
		if status := mustManifest(t, m.store.(*objectStore), version).GetStatus(); status != fsmv1.RunState_RUN_STATE_PENDING {
			t.Errorf("the run is %s, want it left to the cancel that stands", status)
		}
	})
}
