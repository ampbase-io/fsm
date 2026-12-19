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

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/benbjohnson/immutable"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

type testSpan struct {
	noop.Span
	ended int
}

func (s *testSpan) End(...trace.SpanEndOption) { s.ended++ }

type testTracer struct {
	noop.Tracer
	span *testSpan
}

func (t testTracer) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	return trace.ContextWithSpan(ctx, t.span), t.span
}

type afterManifest func(*http.Request) (*http.Response, error)

func (f afterManifest) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPartialClaimPass(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("worker", time.Minute)
	r := startRun(t, s, "partial")
	s.releaseLeases(t.Context())
	h.s3.SetFailList(s.lockPrefix("zzz"))
	claims, err := s.claimRuns(t.Context(), []fsmKey{deployKey, {typeName: "zzz"}})
	if _, partial := errors.AsType[*partialClaimError](err); !partial {
		t.Fatalf("expected partial claim error, got %v", err)
	}
	if len(claims) != 1 || claims[0].resource.version != r.StartVersion {
		t.Fatalf("claims=%v", claims)
	}
	if errors.Unwrap(err) == nil {
		t.Fatal("partial claim error lost the scan failure")
	}
	s.releaseLeases(t.Context())
	_, err = s.claimRuns(t.Context(), []fsmKey{{typeName: "zzz"}})
	if _, partial := errors.AsType[*partialClaimError](err); err == nil || partial {
		t.Fatalf("first scan failure should be an ordinary error, got %v", err)
	}
	var dispatched ulid.ULID
	m := &Manager{logger: slog.Default(), fsms: map[fsmKey]*fsm{
		deployKey: {resumeOne: func(_ context.Context, r *activeResource) error {
			dispatched = r.version
			return nil
		}},
		{typeName: "zzz"}: {},
	}}
	m.claimPass(t.Context(), s)
	if dispatched != r.StartVersion {
		t.Fatal("claim pass discarded its partial result")
	}
}

// Reproduce the interval after a pending cancellation commits but before it drops its lease.
func TestTerminalDispatch(t *testing.T) {
	h := newLeaseHarness(t)
	committed, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	pause := sync.OnceFunc(func() {
		close(committed)
		<-resume
	})
	transport := afterManifest(func(req *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			return resp, err
		}
		if req.Method == http.MethodPut && req.Header.Get("If-Match") != "" && strings.Contains(req.URL.Path, "/runs/") {
			pause()
		}
		return resp, nil
	})
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = &http.Client{Transport: transport}
	})
	s := h.storeWith("worker", time.Minute, client)
	r := startRun(t, s, "terminal")
	settled := make(chan error, 1)
	go func() {
		settled <- s.cancelOwnedRun(t.Context(), r.StartVersion, &CancelError{Reason: "before dispatch"})
	}()
	within(t, committed, 5*time.Second, "terminal CAS")
	if err := s.SetRunning(t.Context(), r); !errors.Is(err, errRunSettled) {
		t.Errorf("dispatch: %v", err)
	}
	for _, appendEvent := range []func(*objectStore, Run) error{appendComplete, appendFinished} {
		if err := appendEvent(s, r); !errors.Is(err, errRunSettled) {
			t.Errorf("terminal append: %v", err)
		}
	}
	rec := new(testSpan)
	m := &Manager{store: s, logger: slog.Default(),
		tracer:  testTracer{span: rec},
		running: map[ulid.ULID]runHandle{}, instruments: testInstruments(t),
	}
	req := NewRequest(&orderReq{}, &orderResp{})
	req.run = r
	body := func(context.Context, AnyRequest) (AnyResponse, error) {
		t.Error("application code ran")
		return nil, nil
	}
	ri := &runInstance{signals: map[string]AnySignal{"pause": testPause},
		initializers: []InitializerFunc{func(ctx context.Context, _ AnyRequest) context.Context {
			t.Error("initializer ran")
			return ctx
		}},
		transitions: immutable.NewList[*transition]().Append(&transition{name: "body", impl: body}).Append(&transition{name: "finish", impl: body}),
	}
	run(t.Context(), req, m, defaultRunner(), ri)
	m.wg.Wait()
	if len(m.running) != 0 || rec.ended != 1 {
		t.Fatal("registration or span leaked")
	}
	select {
	case <-req.signals.done:
	default:
		t.Error("mailbox leaked")
	}
	unblock()
	if err := <-settled; err != nil {
		t.Fatal(err)
	}
}

func TestSlotLifetime(t *testing.T) {
	s := newLeaseHarness(t).store("worker", time.Hour)
	r := startRun(t, s, "slot")
	v := r.StartVersion
	// A wrapper exposing the lease capability must enforce the same fences.
	type wrappedStore struct {
		Store
		executionLeaser
	}
	m := &Manager{store: wrappedStore{s, s}, running: map[ulid.ULID]runHandle{}}
	old := r
	s.releaseLease(t.Context(), v, r.token)
	claim, err := s.claimManifest(t.Context(), v)
	if err != nil {
		t.Fatal(err)
	}
	r.token = manifestToken(claim)
	x := &execution{v}
	if m.dispatch(runHandle{execution: x, token: old.token}) || len(m.running) != 0 {
		t.Fatal("stale dispatch")
	}
	s.releaseLease(t.Context(), v, old.token)
	s.noteDeletedSignals(v, old.token, []string{"old"})
	if len(s.deletedSignals(v, r.token)) != 0 {
		t.Error("stale signal cleanup")
	}
	if !m.dispatch(runHandle{execution: x, token: r.token}) {
		t.Fatal("dispatch")
	}
	if s.snapshotOwned()[v] != r.token {
		t.Fatal("execution invisible to heartbeat")
	}
	s.releaseLease(t.Context(), v, r.token)
	m.endExecution(&execution{v})
	if s.reserveClaim(v) != nil || len(m.running) != 1 || owns(s, v) {
		t.Fatal("unwinding lost its pin or retained authority")
	}
	m.endExecution(x)
	op := s.reserveClaim(v)
	if op == nil {
		t.Fatal("slot stranded")
	}
	s.abandon(v, op)
	next := s.reserveClaim(v)
	s.abandon(v, op)
	if _, err := s.install(v, op, 9, ""); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("stale installation")
	}
	s.abandon(v, next)
	claim, err = s.claimManifest(t.Context(), v)
	if err != nil {
		t.Fatal(err)
	}
	r.token = manifestToken(claim)
	x = &execution{v}
	if !m.dispatch(runHandle{execution: x, token: r.token}) {
		t.Fatal("redispatch")
	}
	m.endExecution(x)
	s.extendLeases(t.Context())
	if owns(s, v) || mustManifest(t, s, v).OwnerNode != "" {
		t.Fatal("orphan lease after execution exit")
	}
}

func TestOverlappingFinishes(t *testing.T) {
	s := newLeaseHarness(t).store("worker", time.Hour)
	v := ulid.Make()
	winner := s.beginFinish(v)
	loser := s.beginFinish(v)
	s.settleFinish(loser)
	s.settleFinish(loser)
	if _, state := s.localFinish(v); state != finishInFlight {
		t.Fatal("loser retired winner")
	}
	s.completeFinish(v, RunErr{Err: errRunSettled})
	s.settleFinish(winner)
	s.settleFinish(s.beginFinish(v))
	if e, state := s.localFinish(v); state != finishDone || e.Err != errRunSettled {
		t.Fatal("winner lost")
	}
}

type ownershipCheck func(ulid.ULID) (int64, bool)

func (f ownershipCheck) ownedEpoch(v ulid.ULID) (int64, bool) { return f(v) }

func TestLossSweepKeepsCapturedExecution(t *testing.T) {
	v := ulid.Make()
	old, stop := context.WithCancelCause(t.Context())
	next, successor := context.WithCancelCause(t.Context())
	defer stop(nil)
	defer successor(nil)
	m := &Manager{logger: slog.Default(), running: map[ulid.ULID]runHandle{v: {stop: stop}}}
	m.cancelUnleased(ownershipCheck(func(version ulid.ULID) (int64, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.running[version] = runHandle{stop: successor}
		return 0, false
	}))
	if !errors.Is(context.Cause(old), ErrLeaseLost) || next.Err() != nil {
		t.Fatal("lease-loss sweep stopped the wrong execution")
	}
}

func TestShutdownWaitsForStart(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("worker", time.Minute)
	r := Run{ID: "closing", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	h.s3.SetPrePut(func(k string) {
		if k != s.manifestKey(r.StartVersion) {
			return
		}
		h.s3.SetPrePut(nil)
		close(entered)
		<-resume
	})
	started := make(chan error, 1)
	go func() { started <- appendStarted(s, r) }()
	within(t, entered, 5*time.Second, "in-flight start")
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	within(t, s.waitContext().Done(), 5*time.Second, "admission shutdown")
	if live, err := s.readNode(t.Context(), s.node); err != nil || live.live.Fenced {
		t.Fatal("fenced before start completed", err)
	}
	unblock()
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if got := mustManifest(t, s, r.StartVersion); got.OwnerNode != "" {
		t.Fatal("shutdown stranded legacy ownership")
	}
	if live, err := s.readNode(t.Context(), s.node); err != nil || !live.live.Fenced {
		t.Fatal("shutdown did not fence", err)
	}
}
