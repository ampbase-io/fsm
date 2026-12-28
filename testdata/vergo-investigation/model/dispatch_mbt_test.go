package fsm

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/nickethier/vergo/pkg/mbt"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace/noop"
)

type dispatchState struct {
	Ends     int
	Accepted bool
}

type dispatchDriver struct {
	mbt.Dispatcher
	dir      string
	s        *boltStore
	run      Run
	held     Run
	accepted bool
}

func (d *dispatchDriver) Reset(ctx context.Context) (err error) {
	if d.dir, err = os.MkdirTemp("", "mbt"); err != nil {
		return err
	}
	if d.s, err = newStore(slog.New(slog.DiscardHandler), noop.NewTracerProvider().Tracer(""), d.dir); err != nil {
		return err
	}
	d.accepted = false
	d.run = Run{ID: "a", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	if _, err = d.s.Start(ctx, d.run, d.event(fsmv1.EventType_EVENT_TYPE_START, "s0"), &startRecord{Resource: []byte("{}"), Transitions: []string{"s0", "s1", "s2", "s3"}}); err != nil {
		return err
	}
	d.Dispatcher = mbt.Actions(
		mbt.Bind("dispatch", func(ctx context.Context, _ struct{}) error {
			ends, err := d.s.endsRecorded(ctx, d.run)
			d.held = d.run
			d.held.ends = ends
			return err
		}),
		mbt.Bind("complete", func(ctx context.Context, _ struct{}) error {
			ends, err := d.s.endsRecorded(ctx, d.run)
			if err != nil {
				return err
			}
			run := d.run
			run.CurrentState = fmt.Sprintf("s%d", ends)
			_, err = d.s.Append(ctx, run, d.event(fsmv1.EventType_EVENT_TYPE_COMPLETE, run.CurrentState))
			return err
		}),
		mbt.Bind("begin", func(ctx context.Context, _ struct{}) error {
			d.accepted = d.s.SetRunning(ctx, d.held) == nil
			return nil
		}),
	)
	return nil
}

func (d *dispatchDriver) event(kind fsmv1.EventType, state string) *fsmv1.StateEvent {
	return &fsmv1.StateEvent{Type: kind, Id: d.run.ID, ResourceType: d.run.TypeName, Action: d.run.Action, State: state}
}

func (d *dispatchDriver) Snapshot(ctx context.Context) (dispatchState, error) {
	ends, err := d.s.endsRecorded(ctx, d.run)
	return dispatchState{ends, d.accepted}, err
}

func (d *dispatchDriver) Close() error {
	if d.s == nil {
		return nil
	}
	err := d.s.Close()
	d.s = nil
	os.RemoveAll(d.dir)
	return err
}

func TestDispatchMBT(t *testing.T) {
	mbt.Run(t, mbt.Config[dispatchState]{
		Spec: "dispatch.qnt", Module: "dispatch", Invariant: "safe",
		Traces: 50, MaxSteps: 12, Seed: "1", Observe: []string{"ends", "accepted"},
		DisableSynctest: os.Getenv("NOSYNC") != "",
		NewDriver:       func() mbt.Driver[dispatchState] { return &dispatchDriver{} },
		Require:         map[string]mbt.CoverageGate{"begin": mbt.Action("begin").AtLeast(1), "complete": mbt.Action("complete").AtLeast(1)},
	})
}
