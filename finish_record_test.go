package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// TestResponseSurvivesResumeIntoFinisher verifies a run resumed after its last transition
// completed, straight into its finisher, records that transition's response in its FINISH: the
// response is History's, and RunResult's once the run is archived.
func TestResponseSurvivesResumeIntoFinisher(t *testing.T) {
	runBackends(t, testResponseSurvivesResumeIntoFinisher)
}

func testResponseSurvivesResumeIntoFinisher(t *testing.T, b *backend) {
	ctx := context.Background()

	// The first manager's finisher never gets to its FINISH: its finalizer panics until the
	// manager shuts down, which is a run interrupted between its last COMPLETE and its FINISH.
	var (
		resumed atomic.Bool
		reran   atomic.Int32
		entered = make(chan struct{}, 1)
	)
	register := func(m *Manager) (Start[orderReq, orderResp], Resume, error) {
		return m.Register[orderReq, orderResp]("respond").
			Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				if resumed.Load() {
					reran.Add(1)
				}
				return NewResponse(&orderResp{Status: "ok"}), nil
			}).
			End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
				if resumed.Load() {
					return
				}
				select {
				case entered <- struct{}{}:
				default:
				}
				panic("interrupted before FINISH")
			})).
			Build(ctx)
	}

	m1, stop1 := b.newManager(nil)
	start, _, err := register(m1)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "respond-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered
	stop1()
	resumed.Store(true)

	m2, _ := b.newManager(nil)
	_, resume, err := register(m2)
	if err != nil {
		t.Fatalf("failed to rebuild FSM: %v", err)
	}
	if err := resume(ctx); err != nil {
		t.Fatalf("failed to resume: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, version); err != nil {
		t.Fatalf("resumed run completed with error: %v", err)
	}
	if got := reran.Load(); got != 0 {
		t.Fatalf("the completed transition ran %d more times on resume", got)
	}

	const want = `{"Status":"ok"}`
	result, err := m2.RunResult(ctx, version)
	if err != nil || string(result) != want {
		t.Fatalf("RunResult = %q, %v; want %q", result, err, want)
	}
	he, err := m2.store.History(ctx, version)
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if got := he.GetLastEvent().GetResponse(); string(got) != want {
		t.Fatalf("History's FINISH response = %q, want %q", got, want)
	}
	// What RunResult answers from once the run is archived, on both backends.
	if archived, err := responseFromHistory(he, nil); err != nil || !bytes.Equal(archived, result) {
		t.Fatalf("the archived result = %q, %v; want %q", archived, err, result)
	}
}

// TestHaltMessageNotUTF8 verifies a run halted by an error whose message is not valid UTF-8
// still records its halt and finishes: an event is a protobuf message, and a string field that
// is not valid UTF-8 does not marshal.
func TestHaltMessageNotUTF8(t *testing.T) { runBackends(t, testHaltMessageNotUTF8) }

func testHaltMessageNotUTF8(t *testing.T, b *backend) {
	ctx := context.Background()
	m, _ := b.newManager(nil)

	var (
		cause     = errors.New("bad \xff bytes")
		finalized atomic.Int32
	)
	start, _, err := m.Register[orderReq, orderResp]("garbled").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return nil, Abort(cause)
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			finalized.Add(1)
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "garbled-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := m.Wait(waitCtx, version); !errors.Is(err, cause) {
		t.Fatalf("Wait = %v, want the transition's own error", err)
	}
	if got := finalized.Load(); got != 1 {
		t.Fatalf("finalizers ran %d times, want once", got)
	}

	he, err := m.store.History(ctx, version)
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	last := he.GetLastEvent()
	if last.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
		t.Fatalf("History's last event is %v, want FINISH", last.GetType())
	}
	if got, want := last.GetError(), "bad \uFFFD bytes"; got != want {
		t.Fatalf("recorded error = %q, want %q", got, want)
	}
	if !isA[*AbortError](recordedRunErr(last).Err) {
		t.Fatalf("recorded halt rebuilds as %T, want an abort", recordedRunErr(last).Err)
	}
}

// TestRetryErrorNotUTF8 verifies a failed attempt whose error is not valid UTF-8 is still
// recorded: the ERROR event carries the retry count a resumed run starts from.
func TestRetryErrorNotUTF8(t *testing.T) { runBackends(t, testRetryErrorNotUTF8) }

func testRetryErrorNotUTF8(t *testing.T, b *backend) {
	ctx := context.Background()

	// Attempt 0 fails readably, attempt 1 with a message that is not UTF-8, and attempt 2 holds
	// the run until its manager shuts down. Each new error is one ERROR event, so the second is
	// the one that records a retry count of 1.
	var (
		attempts = make(chan struct{}, 1)
		attempt  atomic.Int32
		resumed  atomic.Bool
		retries  atomic.Uint64
	)
	register := func(m *Manager) (Start[orderReq, orderResp], Resume, error) {
		return m.Register[orderReq, orderResp]("garbled-retry").
			Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				if resumed.Load() {
					retries.Store(RetryFromContext(ctx))
					return nil, nil
				}
				switch attempt.Add(1) {
				case 1:
					return nil, errors.New("readable")
				case 2:
					return nil, errors.New("bad \xff bytes")
				}
				select {
				case attempts <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}).
			End("done").
			Build(ctx)
	}

	m1, stop1 := b.newManager(nil)
	start, _, err := register(m1)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "garbled-retry-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-attempts
	stop1()
	resumed.Store(true)

	m2, _ := b.newManager(nil)
	_, resume, err := register(m2)
	if err != nil {
		t.Fatalf("failed to rebuild FSM: %v", err)
	}
	if err := resume(ctx); err != nil {
		t.Fatalf("failed to resume: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, version); err != nil {
		t.Fatalf("resumed run completed with error: %v", err)
	}
	if got := retries.Load(); got != 1 {
		t.Fatalf("the resumed run started from retry %d, want 1: the second ERROR event was not recorded", got)
	}
}

// TestResponsePresence verifies the response a run finishes with is the last one a transition
// supplied, whether or not it is empty: a response that marshals to no bytes replaces an
// earlier one, and a transition that supplies none leaves the earlier one standing. It holds
// for a run that finishes where it started and for one resumed straight into its finisher,
// where the response comes off the run's record.
func TestResponsePresence(t *testing.T) { runBackends(t, testResponsePresence) }

func testResponsePresence(t *testing.T, b *backend) {
	// The response type is a protobuf message, whose zero value marshals to no bytes at all.
	type W = fsmv1.StateEvent
	full := func() *Response[W] { return NewResponse(&W{State: "first"}) }
	empty := func() *Response[W] { return NewResponse(&W{}) }
	none := func() *Response[W] { return nil }
	fullBytes, err := (&protoBinaryCodec{}).Marshal(&W{State: "first"})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name          string
		first, second func() *Response[W]
		want          []byte
		wantState     string
	}{
		{name: "a response then an empty one", first: full, second: empty, want: nil},
		{name: "a response then none", first: full, second: none, want: fullBytes, wantState: "first"},
		{name: "an empty response alone", first: none, second: empty, want: nil},
	} {
		for _, interrupted := range []bool{false, true} {
			name := tc.name + ", finished where it started"
			if interrupted {
				name = tc.name + ", resumed into the finisher"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				action := fmt.Sprintf("presence-%d", presenceRuns.Add(1))

				// When interrupted, the first manager's finalizer panics until the manager
				// shuts down, so the run stops between its last COMPLETE and its FINISH.
				var (
					resumed atomic.Bool
					entered = make(chan struct{}, 1)
					sawW    = make(chan string, 1)
				)
				resumed.Store(!interrupted)
				register := func(m *Manager) (Start[W, W], Resume, error) {
					return m.Register[W, W](action).
						Start("first", func(ctx context.Context, req *Request[W, W]) (*Response[W], error) {
							return tc.first(), nil
						}).
						To("second", func(ctx context.Context, req *Request[W, W]) (*Response[W], error) {
							return tc.second(), nil
						}).
						End("done", WithFinalizers(func(ctx context.Context, req *Request[W, W], _ RunErr) {
							if resumed.Load() {
								sawW <- req.W.Msg.GetState()
								return
							}
							select {
							case entered <- struct{}{}:
							default:
							}
							panic("interrupted before FINISH")
						})).
						Build(ctx)
				}

				// Every subtest shares the backend, and BoltDB admits one manager at a time.
				m, stop := b.newManager(nil)
				defer func() { stop() }()
				start, _, err := register(m)
				if err != nil {
					t.Fatalf("failed to build FSM: %v", err)
				}
				version, err := start(ctx, "presence-1", NewRequest(&W{}, &W{}))
				if err != nil {
					t.Fatalf("failed to start FSM: %v", err)
				}
				if interrupted {
					<-entered
					stop()
					resumed.Store(true)
					var resume Resume
					m, stop = b.newManager(nil)
					if _, resume, err = register(m); err != nil {
						t.Fatalf("failed to rebuild FSM: %v", err)
					}
					if err := resume(ctx); err != nil {
						t.Fatalf("failed to resume: %v", err)
					}
				}
				waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				defer cancel()
				if err := m.Wait(waitCtx, version); err != nil {
					t.Fatalf("run completed with error: %v", err)
				}

				// The response the finalizer is handed is the one the run finishes with.
				if got := <-sawW; got != tc.wantState {
					t.Errorf("the finalizer saw the response %q, want %q", got, tc.wantState)
				}
				result, err := m.RunResult(ctx, version)
				if err != nil || !bytes.Equal(result, tc.want) {
					t.Errorf("RunResult = %q, %v; want %q", result, err, tc.want)
				}
				he, err := m.store.History(ctx, version)
				if err != nil {
					t.Fatalf("History: %v", err)
				}
				if got := he.GetLastEvent().GetResponse(); !bytes.Equal(got, tc.want) {
					t.Errorf("History's FINISH response = %q, want %q", got, tc.want)
				}
			})
		}
	}
}

// presenceRuns numbers testResponsePresence's FSMs, so each subtest registers its own.
var presenceRuns atomic.Int32
