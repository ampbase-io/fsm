package fsm

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/benbjohnson/immutable"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"
)

func TestTerminalDispatch(t *testing.T) {
	h := newLeaseHarness(t)
	// Hold the cancellation response after S3 commits, while the local lease is still held.
	committed, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	transport := smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			return resp, err
		}
		if req.Method != http.MethodPut || req.Header.Get("If-Match") == "" || !strings.Contains(req.URL.Path, "/runs/") {
			return resp, nil
		}
		select {
		case <-committed:
		default:
			close(committed)
			<-resume
		}
		return resp, nil
	})
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = transport
	})
	s := h.storeWith("worker", time.Minute, client)
	r := startRun(t, s, "terminal")
	cause := &CancelError{Reason: "before dispatch"}
	settled := make(chan error, 1)
	go func() {
		settled <- s.cancelOwnedRun(t.Context(), r.token, cause)
	}()
	within(t, committed, 5*time.Second, "committed cancellation")
	before := mustManifest(t, s, r.StartVersion)
	// Each finds the run finished and ends the lease, so each is given it held again.
	refused := func(what string) {
		t.Helper()
		token := acquisitionOf(r.token)
		if owns(s, r.StartVersion) {
			t.Errorf("%s kept the lease of a finished run", what)
		}
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		s.leases[r.StartVersion] = lease{state: leaseHeld, token: token}
	}
	if err := s.SetRunning(t.Context(), r); !errors.Is(err, errRunSettled) {
		t.Errorf("SetRunning returned %v", err)
	}
	refused("SetRunning")
	checkRefusedDispatch(t, s, r)
	refused("the dispatch")
	if err := appendComplete(s, r); !errors.Is(err, errRunSettled) {
		t.Errorf("COMPLETE returned %v", err)
	}
	refused("COMPLETE")
	if err := appendFinished(s, r); !errors.Is(err, errRunSettled) {
		t.Errorf("competing FINISH returned %v", err)
	}
	// The loser shares the winner's acquisition, so it ended the lease the winner's confirmation
	// has yet to end; the winner is known by its event key and completes without the slot.
	if owns(s, r.StartVersion) {
		t.Error("losing FINISH kept the lease")
	}
	if _, state := s.localFinish(r.StartVersion); state != finishInFlight {
		t.Error("losing FINISH removed the winner's in-flight registration")
	}
	if !proto.Equal(before, mustManifest(t, s, r.StartVersion)) {
		t.Error("terminal manifest changed")
	}
	// A waiter that meets the terminal manifest while the winner is still confirming its commit
	// waits for the winner's verdict: it gets the original cause, not one rebuilt from the
	// manifest.
	early := make(chan error, 1)
	go func() {
		waitCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		early <- s.WaitRun(waitCtx, r.StartVersion)
	}()
	select {
	case err := <-early:
		t.Errorf("a waiter was answered while the winner was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	if err := <-settled; err != nil {
		t.Fatal(err)
	}
	if err := within(t, early, 5*time.Second, "the early waiter"); !errors.Is(err, cause) {
		t.Errorf("the early waiter got %v, want the winner's original cancellation", err)
	}

	// A late attempt has lost the lease and must leave the exact local cause intact.
	if err := appendFinished(s, r); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("late FINISH returned %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.WaitRun(ctx, r.StartVersion); !errors.Is(err, cause) {
		t.Errorf("WaitRun lost the winner's original cancellation: %v", err)
	}
}

type dispatchSpan struct {
	noop.Span
	ended int
}

func (s *dispatchSpan) End(...trace.SpanEndOption) { s.ended++ }

type dispatchTracer struct {
	noop.Tracer
	span *dispatchSpan
}

func (t dispatchTracer) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	return trace.ContextWithSpan(ctx, t.span), t.span
}

func checkRefusedDispatch(t *testing.T, s Store, r Run) {
	t.Helper()
	span := new(dispatchSpan)
	m := &Manager{
		store:       s,
		logger:      slog.Default(),
		tracer:      dispatchTracer{span: span},
		instruments: testInstruments(t),
		running:     make(map[ulid.ULID]runHandle),
	}
	req := NewRequest(&orderReq{}, &orderResp{})
	req.run = r
	body := func(context.Context, AnyRequest) (AnyResponse, error) {
		t.Error("transition or finalizer ran")
		return nil, nil
	}
	ri := &runInstance{
		signals: map[string]AnySignal{"pause": testPause},
		initializers: []InitializerFunc{func(ctx context.Context, _ AnyRequest) context.Context {
			t.Error("initializer ran")
			return ctx
		}},
		transitions: immutable.NewList[*transition](
			&transition{name: "body", impl: body},
			&transition{name: "finish", impl: body, finishes: true},
		),
	}
	run(t.Context(), req, m, defaultRunner(), ri)
	m.wg.Wait()
	if len(m.running) != 0 || span.ended != 1 {
		t.Errorf("running=%d, span ended %d times", len(m.running), span.ended)
	}
	select {
	case <-req.signals.done:
	default:
		t.Error("mailbox left open")
	}
}

func TestRunningResumeSkipsWrite(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("worker", time.Minute)
	r := startRun(t, s, "resume")
	if err := s.SetRunning(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	puts := h.s3.Puts()
	if err := s.SetRunning(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	if h.s3.Puts() != puts {
		t.Fatal("resume rewrote a running manifest")
	}
}

func TestLostFinishResponse(t *testing.T) {
	h := newLeaseHarness(t)
	bus := fake.NewBus()
	s := h.busStore("worker", bus)
	r := startRun(t, s, "finish")
	cause := &CancelError{Reason: "before dispatch"}
	// The event, the resource entry, the marker and the manifest CAS all land but lose their
	// responses.
	h.s3.LostPuts = 4
	if err := s.cancelOwnedRun(t.Context(), r.token, cause); err != nil {
		t.Fatal(err)
	}
	m := mustManifest(t, s, r.StartVersion)
	if !manifestTerminal(m) || m.EventCount != 2 || m.Error != cause.Error() {
		t.Fatalf("unexpected manifest: %v", m)
	}
	if outcome, state := s.localFinish(r.StartVersion); state != finishDone || !errors.Is(outcome.Err, cause) {
		t.Errorf("missing typed outcome: %v, state %v", outcome.Err, state)
	}
	if !published(bus, doneSubject(r.StartVersion)) || owns(s, r.StartVersion) {
		t.Error("finish did not publish done and retire its lease")
	}
	if _, err := s.readHistory(t.Context(), r.StartVersion); err != nil {
		t.Errorf("history: %v", err)
	}
	if _, _, err := s.getObject(t.Context(), s.lockKey(r)); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("lock after finish: %v", err)
	}
}

func TestLostTransitionResponse(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("worker", time.Minute)
	r := startRun(t, s, "transition")
	h.s3.LostPuts = 2
	if _, err := s.Append(t.Context(), r, &fsmv1.StateEvent{
		Type:            fsmv1.EventType_EVENT_TYPE_COMPLETE,
		Id:              r.ID,
		Action:          r.Action,
		ResourceType:    r.TypeName,
		State:           "created",
		ConsumedSignals: []string{"one"},
	}); err != nil {
		t.Fatal(err)
	}
	m := mustManifest(t, s, r.StartVersion)
	if m.EventCount != 2 || len(m.ConsumedSignals) != 1 {
		t.Fatalf("event count=%d consumed=%v", m.EventCount, m.ConsumedSignals)
	}
}
