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

// bareResp is a response that is its own Codec, and one whose empty value encodes to no bytes the
// way a codec may: as a nil slice.
type bareResp struct{ State string }

func (*bareResp) Marshal(message any) ([]byte, error) {
	resp := message.(*bareResp)
	if resp == nil || resp.State == "" {
		return nil, nil
	}
	return []byte(resp.State), nil
}

func (*bareResp) Unmarshal(data []byte, message any) error {
	message.(*bareResp).State = string(data)
	return nil
}

// TestResponsePresence verifies the response a run finishes with is the last one a transition
// supplied, whether or not it is empty: a response that marshals to no bytes replaces an
// earlier one, and a transition that supplies none leaves the earlier one standing. Read back
// from storage, an empty response is non-nil and no response is nil. It holds for a run that
// finishes where it started and for one resumed straight into its finisher, where the response
// comes off the run's record.
func TestResponsePresence(t *testing.T) { runBackends(t, testResponsePresence) }

func testResponsePresence(t *testing.T, b *backend) {
	t.Run("protobuf", func(t *testing.T) {
		full := &fsmv1.StateEvent{State: "first"}
		encoded, err := (&protoBinaryCodec{}).Marshal(full)
		if err != nil {
			t.Fatal(err)
		}
		testResponsePresenceOf(t, b, "protobuf", full, encoded, (*fsmv1.StateEvent).GetState)
	})
	t.Run("codec encoding empty as nil", func(t *testing.T) {
		testResponsePresenceOf(t, b, "codec", &bareResp{State: "first"}, []byte("first"), func(r *bareResp) string {
			if r == nil {
				return ""
			}
			return r.State
		})
	})
}

func testResponsePresenceOf[W any](t *testing.T, b *backend, prefix string, first *W, encoded []byte, state func(*W) string) {
	full := func() *Response[W] { return NewResponse(first) }
	empty := func() *Response[W] { return NewResponse(new(W)) }
	noMessage := func() *Response[W] { return NewResponse[W](nil) }
	none := func() *Response[W] { return nil }

	for i, tc := range []struct {
		name          string
		first, second func() *Response[W]
		want          []byte
		wantState     string
	}{
		{name: "a response then an empty one", first: full, second: empty, want: []byte{}},
		{name: "a response then one with no message", first: full, second: noMessage, want: []byte{}},
		{name: "a response then none", first: full, second: none, want: encoded, wantState: "first"},
		{name: "an empty response alone", first: none, second: empty, want: []byte{}},
		{name: "an empty response then none", first: empty, second: none, want: []byte{}},
		{name: "no response", first: none, second: none, want: nil},
	} {
		for _, interrupted := range []bool{false, true} {
			name := tc.name + ", finished where it started"
			if interrupted {
				name = tc.name + ", resumed into the finisher"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				action := fmt.Sprintf("presence-%s-%d-%t", prefix, i, interrupted)

				// When interrupted, the first manager's finalizer panics until the manager
				// shuts down, so the run stops between its last COMPLETE and its FINISH.
				var (
					resumed atomic.Bool
					entered = make(chan struct{}, 1)
					sawW    = make(chan string, 1)
				)
				resumed.Store(!interrupted)
				register := func(m *Manager) (Start[orderReq, W], Resume, error) {
					return m.Register[orderReq, W](action).
						Start("first", func(ctx context.Context, req *Request[orderReq, W]) (*Response[W], error) {
							return tc.first(), nil
						}).
						To("second", func(ctx context.Context, req *Request[orderReq, W]) (*Response[W], error) {
							return tc.second(), nil
						}).
						End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, W], _ RunErr) {
							if resumed.Load() {
								sawW <- state(req.W.Msg)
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
				version, err := start(ctx, "presence-1", NewRequest(&orderReq{}, new(W)))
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

				// A manager that never ran it reads the run from storage alone.
				stop()
				m, stop = b.newManager(nil)
				result, err := m.RunResult(ctx, version)
				if err != nil || !sameResponse(result, tc.want) {
					t.Errorf("RunResult = %#v, %v; want %#v", result, err, tc.want)
				}
				he, err := m.store.History(ctx, version)
				if err != nil {
					t.Fatalf("History: %v", err)
				}
				if got := he.GetLastEvent().GetResponse(); !sameResponse(got, tc.want) {
					t.Errorf("History's FINISH response = %#v, want %#v", got, tc.want)
				}
				s, ok := m.store.(*objectStore)
				if !ok {
					return
				}
				if got := mustManifest(t, s, version).GetLatestResponse(); !sameResponse(got, tc.want) {
					t.Errorf("the manifest's response = %#v, want %#v", got, tc.want)
				}
			})
		}
	}
}

// sameResponse reports whether two recorded responses are the same, telling an empty response from
// none, which bytes.Equal does not.
func sameResponse(got, want []byte) bool {
	return (got == nil) == (want == nil) && bytes.Equal(got, want)
}
