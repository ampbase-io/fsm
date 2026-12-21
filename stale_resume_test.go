package fsm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
)

// execution is one entry into the test FSM's transition, which returns when release is closed.
type execution struct {
	version ulid.ULID
	release chan struct{}
}

// began is one SetRunning call the run loop made, and what the store answered.
type began struct {
	version ulid.ULID
	err     error
}

// delayedResumeStore holds a Resume between its scan and its dispatch: Active returns what the
// store read, then waits for proceed. It also reports every SetRunning answer, so a test sees a
// dispatch settled either way without waiting on a run that never executes.
type delayedResumeStore struct {
	Store

	scanned chan struct{}
	proceed chan struct{}
	began   chan began
}

func (s *delayedResumeStore) Active(ctx context.Context, key fsmKey) ([]*activeResource, error) {
	resources, err := s.Store.Active(ctx, key)
	s.scanned <- struct{}{}
	<-s.proceed
	return resources, err
}

func (s *delayedResumeStore) SetRunning(ctx context.Context, run Run) error {
	err := s.Store.SetRunning(ctx, run)
	s.began <- began{version: run.StartVersion, err: err}
	return err
}

// TestDelayedResumeDoesNotRerunFinishedRun verifies a Resume that read a run as active, and was
// then delayed past the run's finish and a later start of the same id, does not execute the
// finished run again, and leaves the later run's record in place.
func TestDelayedResumeDoesNotRerunFinishedRun(t *testing.T) {
	ctx := context.Background()
	m, _ := newBoltBackend(t).newManager(nil)
	gate := &delayedResumeStore{
		Store:   m.store,
		scanned: make(chan struct{}, 1),
		proceed: make(chan struct{}),
		began:   make(chan began, 8),
	}
	m.store = gate

	entered := make(chan execution, 8)
	start, resume, err := m.Register[orderReq, orderResp]("stale-resume").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			e := execution{version: req.Run().StartVersion, release: make(chan struct{})}
			entered <- e
			select {
			case <-e.release:
				return NewResponse(&orderResp{Status: "ok"}), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	const id = "stale-resume-1"
	first, err := start(ctx, id, NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start first: %v", err)
	}
	if b := within(t, gate.began, 10*time.Second, "the first run's start"); b.version != first || b.err != nil {
		t.Fatalf("first run's start: %+v", b)
	}
	firstExec := within(t, entered, 10*time.Second, "the first run's transition")
	if firstExec.version != first {
		t.Fatalf("expected %s in its transition, got %s", first, firstExec.version)
	}

	// The Resume reads the first run as active, and is held there.
	resumed := make(chan error, 1)
	go func() { resumed <- resume(ctx) }()
	within(t, gate.scanned, 10*time.Second, "the resume's scan")

	// The first run finishes, and a second run of the same id starts.
	close(firstExec.release)
	if err := m.Wait(ctx, first); err != nil {
		t.Fatalf("wait first: %v", err)
	}
	second, err := start(ctx, id, NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start second: %v", err)
	}
	if b := within(t, gate.began, 10*time.Second, "the second run's start"); b.version != second || b.err != nil {
		t.Fatalf("second run's start: %+v", b)
	}
	if e := within(t, entered, 10*time.Second, "the second run's transition"); e.version != second {
		t.Fatalf("expected %s in its transition, got %s", second, e.version)
	}

	// The Resume dispatches what it read.
	close(gate.proceed)
	if err := within(t, resumed, 10*time.Second, "the resume"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	b := within(t, gate.began, 10*time.Second, "the resumed dispatch reaching SetRunning")
	if b.version != first {
		t.Fatalf("expected the resumed dispatch to be %s, got %s", first, b.version)
	}
	if !errors.Is(b.err, errRunSettled) {
		t.Errorf("SetRunning accepted a finished run for execution: got %v, want errRunSettled", b.err)

		// Follow the accepted dispatch to its end, to see what its FINISH does.
		again := within(t, entered, 10*time.Second, "the finished run's second execution")
		if again.version != first {
			t.Fatalf("expected %s executing again, got %s", first, again.version)
		}
		t.Errorf("finished run %s executed its transition a second time", first)
		close(again.release)
		if err := m.Wait(ctx, first); err != nil {
			t.Fatalf("wait for the second execution: %v", err)
		}
	}

	// The second run is still executing, so it still holds the id.
	_, err = start(ctx, id, NewRequest(&orderReq{}, &orderResp{}))
	mustAlreadyRunning(t, err, second, "a third start while the second run executes")
}
