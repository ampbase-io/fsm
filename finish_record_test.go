package fsm

import (
	"bytes"
	"context"
	"errors"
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
