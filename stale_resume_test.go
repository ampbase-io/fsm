package fsm

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

// execution is one entry into heldFSM's transition, which returns when release is closed. run is
// the Run the loop executed it with, as a later stale dispatch or FINISH would carry it.
type execution struct {
	run     Run
	release chan struct{}
}

// heldFSM registers a one-transition FSM whose every execution reports itself on entered and
// holds there until released.
func heldFSM(t *testing.T, m *Manager, action string) (Start[orderReq, orderResp], Resume, <-chan execution) {
	t.Helper()

	entered := make(chan execution, 8)
	start, resume, err := m.Register[orderReq, orderResp](action).
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			e := execution{run: req.Run(), release: make(chan struct{})}
			entered <- e
			select {
			case <-e.release:
				return NewResponse(&orderResp{Status: "ok"}), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}).
		End("done").
		Build(context.Background())
	if err != nil {
		t.Fatalf("failed to build %s FSM: %v", action, err)
	}
	return start, resume, entered
}

// hold starts a run of id and returns it held in its transition.
func hold(t *testing.T, start Start[orderReq, orderResp], entered <-chan execution, id string, opts ...StartOptionsFn) execution {
	t.Helper()
	version, err := start(context.Background(), id, NewRequest(&orderReq{}, &orderResp{}), opts...)
	if err != nil {
		t.Fatalf("start %s: %v", id, err)
	}
	e := within(t, entered, 10*time.Second, "the run's transition")
	if e.run.StartVersion != version {
		t.Fatalf("expected %s in its transition, got %s", version, e.run.StartVersion)
	}
	return e
}

// finishedAndSucceeded finishes a held run, starts another run of the same id and holds it, and
// returns the successor with the first run's history as its own FINISH recorded it.
func finishedAndSucceeded(t *testing.T, m *Manager, start Start[orderReq, orderResp], entered <-chan execution, first execution, opts ...StartOptionsFn) (execution, *fsmv1.HistoryEvent) {
	t.Helper()
	ctx := context.Background()

	close(first.release)
	if err := m.Wait(ctx, first.run.StartVersion); err != nil {
		t.Fatalf("wait for the first run: %v", err)
	}
	history, err := m.History(ctx, first.run.StartVersion)
	if err != nil {
		t.Fatalf("history of the first run: %v", err)
	}
	return hold(t, start, entered, first.run.ID, opts...), history
}

// checkSuccessorUntouched verifies what a stale dispatch or FINISH of first must leave alone: the
// first run's history, and the successor's hold on the id while it executes.
func checkSuccessorUntouched(t *testing.T, m *Manager, start Start[orderReq, orderResp], first, second execution, history *fsmv1.HistoryEvent) {
	t.Helper()
	ctx := context.Background()

	got, err := m.History(ctx, first.run.StartVersion)
	if err != nil {
		t.Fatalf("history of the first run: %v", err)
	}
	if !proto.Equal(got, history) {
		t.Errorf("the first run's history changed:\n got %v\nwant %v", got, history)
	}

	active, err := m.Active(ctx, second.run.ID)
	if err != nil {
		t.Fatalf("active runs: %v", err)
	}
	if _, ok := active[ActiveKey{Action: second.run.Action, Version: second.run.StartVersion}]; !ok {
		t.Errorf("the second run is no longer listed active: %v", active)
	}

	if second.run.stacks() {
		return
	}
	_, err = start(ctx, second.run.ID, NewRequest(&orderReq{}, &orderResp{}))
	mustAlreadyRunning(t, err, second.run.StartVersion, "a third start while the second run executes")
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
// finished run again, and leaves the later run's record in place. BoltDB only: its Resume hands
// out every incomplete run, where the object backend's hands out only a run it could lease.
func TestDelayedResumeDoesNotRerunFinishedRun(t *testing.T) {
	t.Run("holding the id", func(t *testing.T) { testDelayedResume(t) })
	// A queued run stacks behind the id's other runs under a key of its own.
	t.Run("stacking", func(t *testing.T) { testDelayedResume(t, WithQueue("shared")) })
}

func testDelayedResume(t *testing.T, opts ...StartOptionsFn) {
	ctx := context.Background()
	// Room for the second run and the resumed dispatch of the first at once.
	m, _ := newBoltBackend(t).newManager(map[string]int{"shared": 2})
	gate := &delayedResumeStore{
		Store:   m.store,
		scanned: make(chan struct{}, 1),
		proceed: make(chan struct{}),
		began:   make(chan began, 8),
	}
	m.store = gate
	started := func(e execution) {
		t.Helper()
		if b := within(t, gate.began, 10*time.Second, "the run's start"); b.version != e.run.StartVersion || b.err != nil {
			t.Fatalf("expected %s started, got %+v", e.run.StartVersion, b)
		}
	}

	start, resume, entered := heldFSM(t, m, "stale-resume")
	first := hold(t, start, entered, "stale-resume-1", opts...)
	started(first)

	// The Resume reads the first run as active, and is held there.
	resumed := make(chan error, 1)
	go func() { resumed <- resume(ctx) }()
	within(t, gate.scanned, 10*time.Second, "the resume's scan")

	second, history := finishedAndSucceeded(t, m, start, entered, first, opts...)
	started(second)

	// The first run is finished before its goroutine has returned, and until then the Manager refuses
	// the dispatch itself, which never reaches SetRunning.
	eventually(t, 10*time.Second, func() bool {
		m.mu.RLock()
		defer m.mu.RUnlock()
		_, running := m.running[first.run.StartVersion]
		return !running
	}, "the first run's goroutine never returned")

	// The Resume dispatches what it read.
	close(gate.proceed)
	if err := within(t, resumed, 10*time.Second, "the resume"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	b := within(t, gate.began, 10*time.Second, "the resumed dispatch reaching SetRunning")
	if b.version != first.run.StartVersion {
		t.Fatalf("expected the resumed dispatch to be %s, got %s", first.run.StartVersion, b.version)
	}
	if !errors.Is(b.err, errRunSettled) {
		t.Errorf("SetRunning accepted a finished run for execution: got %v, want errRunSettled", b.err)

		// Follow the accepted dispatch to its end, to see what its FINISH does.
		again := within(t, entered, 10*time.Second, "the finished run's second execution")
		if again.run.StartVersion != first.run.StartVersion {
			t.Fatalf("expected %s executing again, got %s", first.run.StartVersion, again.run.StartVersion)
		}
		t.Errorf("finished run %s executed its transition a second time", first.run.StartVersion)
		close(again.release)
		if err := m.Wait(ctx, first.run.StartVersion); err != nil {
			t.Fatalf("wait for the second execution: %v", err)
		}
	}

	checkSuccessorUntouched(t, m, start, first, second, history)
}

// TestFinishedRunIsRefusedExecution verifies the rule a stale dispatch meets, on each backend: a
// run that finished, and whose id a later run has since taken, is refused before its first side
// effect.
func TestFinishedRunIsRefusedExecution(t *testing.T) {
	runBackends(t, testFinishedRunIsRefusedExecution)
}

func testFinishedRunIsRefusedExecution(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	start, _, entered := heldFSM(t, m, "stale-dispatch")
	first := hold(t, start, entered, "stale-dispatch-1")
	second, history := finishedAndSucceeded(t, m, start, entered, first)

	err := m.store.SetRunning(context.Background(), first.run)
	if !errors.Is(err, errRunSettled) && !errors.Is(err, ErrLeaseLost) {
		t.Errorf("SetRunning accepted a finished run for execution: got %v, want a refusal", err)
	}
	t.Logf("%s refused the finished run with: %v", b.name, err)

	checkSuccessorUntouched(t, m, start, first, second, history)
}

// TestStaleFinishLeavesSuccessor verifies a FINISH from an execution of a run that already
// finished changes nothing durable: not the later run holding the id, and not the first run's
// own history.
func TestStaleFinishLeavesSuccessor(t *testing.T) { runBackends(t, testStaleFinishLeavesSuccessor) }

func testStaleFinishLeavesSuccessor(t *testing.T, b *backend) {
	ctx := context.Background()
	m, _ := b.newManager(nil)
	start, _, entered := heldFSM(t, m, "stale-finish")
	first := hold(t, start, entered, "stale-finish-1")
	second, history := finishedAndSucceeded(t, m, start, entered, first)

	_, err := m.store.Append(ctx, first.run, finishEvent(first.run, "done"))
	t.Logf("%s answered the stale FINISH with: %v", b.name, err)

	checkSuccessorUntouched(t, m, start, first, second, history)
	if err := m.Wait(ctx, first.run.StartVersion); err != nil {
		t.Errorf("wait for the first run after its stale FINISH: %v", err)
	}
}

// TestStaleFinishReleasesItsWaiters verifies what a stale FINISH does on BoltDB with the row its
// dispatch left behind: it records nothing and reports the run settled, which a finisher does not
// retry, and the row goes, so a waiter parked on it gets the outcome the run's own FINISH archived.
func TestStaleFinishReleasesItsWaiters(t *testing.T) {
	t.Run("holding the id", func(t *testing.T) { testStaleFinishReleasesItsWaiters(t) })
	// A stacking run's FINISH deleted a key of its own, so its stale FINISH finds none.
	t.Run("stacking", func(t *testing.T) { testStaleFinishReleasesItsWaiters(t, WithQueue("shared")) })
}

func testStaleFinishReleasesItsWaiters(t *testing.T, opts ...StartOptionsFn) {
	ctx := context.Background()
	m, _ := newBoltBackend(t).newManager(map[string]int{"shared": 2})
	s, ok := m.store.(*boltStore)
	if !ok {
		t.Fatalf("expected boltStore, got %T", m.store)
	}
	start, _, entered := heldFSM(t, m, "stale-waiter")
	first := hold(t, start, entered, "stale-waiter-1", opts...)
	second, history := finishedAndSucceeded(t, m, start, entered, first, opts...)

	// The row a stale dispatch leaves, as one accepted before this run's id was taken would.
	txn := s.memDB.Txn(true)
	if err := txn.Insert(fsmTable, runSnapshot{Run: first.run, State: fsmv1.RunState_RUN_STATE_RUNNING}); err != nil {
		t.Fatalf("plant row: %v", err)
	}
	txn.Commit()

	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	waited := make(chan error, 1)
	go func() { waited <- m.Wait(waitCtx, first.run.StartVersion) }()

	if _, err := s.Append(ctx, first.run, finishEvent(first.run, "done")); !errors.Is(err, errRunSettled) {
		t.Errorf("stale FINISH: got %v, want errRunSettled", err)
	}
	if err := within(t, waited, 10*time.Second, "the waiter on the stale row"); err != nil {
		t.Errorf("waiter on the stale row: %v", err)
	}

	checkSuccessorUntouched(t, m, start, first, second, history)
}

// undecodable is a request codec whose every decode fails, as a resume's does once a run's
// recorded resource no longer fits its type.
type undecodable struct{ Codec }

func (undecodable) Unmarshal([]byte, any) error { return errors.New("undecodable resource") }

// TestFailedResumeLeavesStartToItsDispatch verifies a Resume that could not decode a run, and so
// forgot it, does not take the run from the dispatch its start already made: that dispatch still
// executes it. Refusing it would strand the run, its record holding the id against any new start.
func TestFailedResumeLeavesStartToItsDispatch(t *testing.T) {
	runBackends(t, testFailedResumeLeavesStartToItsDispatch)
}

func testFailedResumeLeavesStartToItsDispatch(t *testing.T, b *backend) {
	ctx := context.Background()
	m, _ := b.newManager(nil)

	// The run under test waits on this one, which holds its dispatch short of SetRunning.
	startHolder, _, holderEntered := heldFSM(t, m, "resume-holder")
	holder := hold(t, startHolder, holderEntered, "resume-holder-1")

	start, resume, entered := heldFSM(t, m, "forgotten")
	version, err := start(ctx, "forgotten-1", NewRequest(&orderReq{}, &orderResp{}), WithRunAfter(holder.run.StartVersion))
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	f, ok := m.registeredFSM(fsmKey{typeName: holder.run.TypeName, action: "forgotten"})
	if !ok {
		t.Fatal("FSM not registered")
	}
	decodes := f.rCodec
	f.rCodec = undecodable{decodes}
	t.Logf("%s resume answered: %v", b.name, resume(ctx))
	f.rCodec = decodes

	close(holder.release)
	e := within(t, entered, 10*time.Second, "the started run's transition")
	if e.run.StartVersion != version {
		t.Fatalf("expected %s in its transition, got %s", version, e.run.StartVersion)
	}
	close(e.release)
	if err := m.Wait(ctx, version); err != nil {
		t.Errorf("wait: %v", err)
	}
}

var errStaleFinishOutcome = errors.New("the run's own outcome")

// TestDuplicateFinishKeepsRecordedOutcome verifies a second FINISH for a run that already
// finished, arriving while the run's row still holds its outcome, leaves that outcome as it was:
// a waiter after it gets the same error a waiter before it did.
func TestDuplicateFinishKeepsRecordedOutcome(t *testing.T) {
	runBackends(t, testDuplicateFinishKeepsRecordedOutcome)
}

func testDuplicateFinishKeepsRecordedOutcome(t *testing.T, b *backend) {
	ctx := context.Background()
	m, _ := b.newManager(nil)

	ran := make(chan Run, 1)
	start, _, err := m.Register[orderReq, orderResp]("duplicate-finish").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran <- req.Run()
			return nil, Abort(errStaleFinishOutcome)
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	version, err := start(ctx, "duplicate-finish-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	run := within(t, ran, 10*time.Second, "the run's transition")

	before := m.Wait(ctx, version)
	if before == nil {
		t.Fatal("expected the aborted run's wait to report its error")
	}
	_, err = m.store.Append(ctx, run, finishEvent(run, "done"))
	t.Logf("%s answered the duplicate FINISH with: %v", b.name, err)

	after := m.Wait(ctx, version)
	if after == nil || after.Error() != before.Error() {
		t.Errorf("wait after the duplicate FINISH: got %v, want %v", after, before)
	}
	if was, is := errors.Is(before, errStaleFinishOutcome), errors.Is(after, errStaleFinishOutcome); was != is {
		t.Errorf("errors.Is(wait, the run's error) was %t before the duplicate FINISH and %t after", was, is)
	}
	t.Logf("%s wait matches the run's error: %t", b.name, errors.Is(after, errStaleFinishOutcome))
}

// TestUnreadableActiveEntryRefusesDispatch verifies a dispatch is refused, not run, when the
// entry that would say whether its run is still the active one cannot be read: a finished run
// whose successor's entry is unreadable must not execute again on the strength of that.
func TestUnreadableActiveEntryRefusesDispatch(t *testing.T) {
	unreadable := map[string]func(t *testing.T, entry []byte) []byte{
		"entry": func(*testing.T, []byte) []byte { return []byte{0xff} },
		"start version": func(t *testing.T, entry []byte) []byte {
			var ae fsmv1.ActiveEvent
			if err := proto.Unmarshal(entry, &ae); err != nil {
				t.Fatalf("unmarshal entry: %v", err)
			}
			ae.StartVersion = []byte("not a version")
			b, err := proto.Marshal(&ae)
			if err != nil {
				t.Fatalf("marshal entry: %v", err)
			}
			return b
		},
	}
	for name, corrupt := range unreadable {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			m, _ := newBoltBackend(t).newManager(nil)
			s, ok := m.store.(*boltStore)
			if !ok {
				t.Fatalf("expected boltStore, got %T", m.store)
			}
			start, _, entered := heldFSM(t, m, "unreadable")
			first := hold(t, start, entered, "unreadable-1")
			second, _ := finishedAndSucceeded(t, m, start, entered, first)

			// The two runs share the id's ACTIVE key, which now holds the second's entry.
			key, err := activeKey(second.run)
			if err != nil {
				t.Fatalf("active key: %v", err)
			}
			var entry []byte
			rewrite := func(to func([]byte) []byte) {
				t.Helper()
				if err := s.db.Update(func(tx *bbolt.Tx) error {
					b := tx.Bucket(activeBucket)
					entry = bytes.Clone(b.Get(key))
					return b.Put(key, to(entry))
				}); err != nil {
					t.Fatalf("rewrite entry: %v", err)
				}
			}
			rewrite(func(entry []byte) []byte { return corrupt(t, entry) })
			readable := entry
			// Put back, so the second run can finish at shutdown.
			defer rewrite(func([]byte) []byte { return readable })

			err = s.SetRunning(ctx, first.run)
			if !errors.Is(err, errRunUnverified) {
				t.Errorf("SetRunning with an unreadable entry: got %v, want errRunUnverified", err)
			}
			if errors.Is(err, errRunSettled) {
				t.Errorf("an unreadable entry was reported as a settled run: %v", err)
			}
			checkRefusedDispatch(t, s, first.run)
		})
	}
}
