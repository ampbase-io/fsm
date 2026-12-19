package fsm

import (
	"context"
	"errors"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/benbjohnson/immutable"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"log/slog"
	"testing"
	"time"
)

func TestPartialClaimPass(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("worker", time.Minute)
	r := startRun(t, s, "partial")
	s.releaseLeases(t.Context())
	h.s3.SetFailList(s.lockPrefix("zzz"))
	claims, err := s.claimRuns(t.Context(), []fsmKey{deployKey, {typeName: "zzz"}})
	if err == nil || len(claims) != 1 || claims[0].resource.version != r.StartVersion {
		t.Fatalf("claims=%v error=%v", claims, err)
	}
}

// Reproduce the interval after a pending cancellation commits but before it drops its lease.
func TestTerminalDispatch(t *testing.T) {
	s := newLeaseHarness(t).store("worker", time.Minute)
	r := startRun(t, s, "terminal")
	_, err := s.casManifest(t.Context(), r.StartVersion, func(m *fsmv1.RunManifest) error { m.Status = fsmv1.RunState_RUN_STATE_COMPLETE; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetRunning(t.Context(), r); !errors.Is(err, errRunSettled) {
		t.Errorf("dispatch: %v", err)
	}
	rec := tracetest.NewSpanRecorder()
	m := &Manager{store: s, logger: slog.Default(), tracer: trace.NewTracerProvider(trace.WithSpanProcessor(rec)).Tracer("test"), running: map[ulid.ULID]runHandle{}, instruments: testInstruments(t)}
	req := NewRequest(&orderReq{}, &orderResp{})
	req.run = r
	body := func(context.Context, AnyRequest) (AnyResponse, error) {
		t.Error("application code ran")
		return nil, nil
	}
	ri := &runInstance{signals: map[string]AnySignal{"pause": testPause}, initializers: []InitializerFunc{func(ctx context.Context, _ AnyRequest) context.Context { t.Error("initializer ran"); return ctx }}, transitions: immutable.NewList[*transition]().Append(&transition{name: "body", impl: body}).Append(&transition{name: "finish", impl: body})}
	run(t.Context(), req, m, defaultRunner(), ri)
	m.wg.Wait()
	if len(m.running) != 0 || len(rec.Ended()) != 1 {
		t.Fatal("registration or span leaked")
	}
	select {
	case <-req.signals.done:
	default:
		t.Error("mailbox leaked")
	}
	for _, appendEvent := range []func(*objectStore, Run) error{appendComplete, appendFinished} {
		if err := appendEvent(s, r); !errors.Is(err, errRunSettled) && !errors.Is(err, ErrLeaseLost) {
			t.Errorf("terminal append: %v", err)
		}
	}
}

func TestSlotLifetime(t *testing.T) {
	s := newLeaseHarness(t).store("worker", time.Hour)
	r := startRun(t, s, "slot")
	v := r.StartVersion
	m := &Manager{store: s, running: map[ulid.ULID]runHandle{}}
	old := r
	s.releaseLease(t.Context(), v, r.token)
	claim, err := s.claimManifest(t.Context(), v)
	if err != nil {
		t.Fatal(err)
	}
	r.token = manifestToken(claim)
	x := &execution{v}
	if m.dispatch(old, x, runHandle{execution: x}) || len(m.running) != 0 {
		t.Fatal("stale dispatch")
	}
	s.releaseLease(t.Context(), v, old.token)
	s.noteDeletedSignals(v, old.token, []string{"old"})
	if len(s.deletedSignals(v, r.token)) != 0 {
		t.Error("stale signal cleanup")
	}
	if !m.dispatch(r, x, runHandle{execution: x, token: r.token}) {
		t.Fatal("dispatch")
	}
	if s.snapshotOwned()[v] != r.token {
		t.Fatal("execution invisible to heartbeat")
	}
	s.retire(v, r.token, false)
	m.endExecution(old, &execution{v})
	if s.reserveClaim(v) != nil || len(m.running) != 1 || owns(s, v) {
		t.Fatal("unwinding lost its pin or retained authority")
	}
	m.endExecution(r, x)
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
	if !m.dispatch(r, x, runHandle{execution: x, token: r.token}) {
		t.Fatal("redispatch")
	}
	m.endExecution(r, x)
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
	s.settleFinish(v, loser)
	s.settleFinish(v, loser)
	if _, state := s.localFinish(v); state != finishInFlight {
		t.Fatal("loser retired winner")
	}
	s.completeFinish(v, RunErr{Err: errRunSettled})
	s.settleFinish(v, winner)
	s.settleFinish(v, s.beginFinish(v))
	if e, state := s.localFinish(v); state != finishDone || e.Err != errRunSettled {
		t.Fatal("winner lost")
	}
}
