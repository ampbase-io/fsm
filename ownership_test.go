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
