package fsm

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
)

// TestClockSetBackAcrossRestarts verifies a BoltDB run goes on from what it has recorded though each process that
// executes it has another clock: nothing it has completed runs again, a halted run stays halted, and its retries
// are those of its last failed attempt. The clock of the second process is behind the first one's, so that its
// events would sort among the first one's or before the START.
func TestClockSetBackAcrossRestarts(t *testing.T) {
	const day = 24 * time.Hour
	clocks := map[string][3]time.Duration{
		"by milliseconds":           {0, -5 * time.Millisecond, -5 * time.Millisecond},
		"by less than the run took": {0, -150 * time.Millisecond, -150 * time.Millisecond},
		"by hours":                  {0, -3 * time.Hour, -3 * time.Hour},
		"forward, and back":         {day, 0, 0},
		"back, and forward":         {0, -3 * time.Hour, day},
		"further back every time":   {0, -time.Hour, -2 * time.Hour},
		"it is not (the baseline)":  {},
	}
	for name, tc := range map[string]struct {
		crashes [2]string // the attempt that each of the first two processes ends in
		fails   uint64    // the first attempts at a that fail
		aborts  bool      // a halts the run, in the second process
		last    []string  // what the third process runs
	}{
		"a COMPLETE":           {crashes: [2]string{"a 3", "b 0"}, fails: 3, last: []string{"b 0", "c 0", "finalizer 0"}},
		"one after another":    {crashes: [2]string{"b 0", "c 0"}, last: []string{"c 0", "finalizer 0"}},
		"one after a slow one": {crashes: [2]string{"b 0", "c 0"}, fails: 3, last: []string{"c 0", "finalizer 0"}},
		"a CANCEL":             {crashes: [2]string{"a 0", "finalizer 0"}, aborts: true, last: []string{"finalizer 0"}},
		"failed attempts":      {crashes: [2]string{"a 2", "a 5"}, fails: 5, last: []string{"a 5", "b 0", "c 0", "finalizer 0"}},
	} {
		for how, offsets := range clocks {
			t.Run(name+", "+how, func(t *testing.T) {
				b := newBoltBackend(t)
				var (
					mu      sync.Mutex
					ran     []string
					version ulid.ULID
				)
				for life, offset := range offsets {
					m, stop := b.newManager(nil)
					m.store.(*boltStore).versions.setClock(func() uint64 { return ulid.Timestamp(time.Now().Add(offset)) })
					if life < 2 {
						faultAppends(m).set(named("FINISH done", errStorageDown), nil) // the crash comes first
					}
					crashing := make(chan struct{})
					crash := sync.OnceFunc(func() { close(crashing) })
					step := func(ctx context.Context, name string) error {
						n := RetryFromContext(ctx)
						attempt := fmt.Sprintf("%s %d", name, n)
						if life == 2 {
							mu.Lock()
							defer mu.Unlock()
							ran = append(ran, attempt)
							return nil
						}
						switch {
						case attempt == tc.crashes[life]:
							crash()
							<-ctx.Done()
							return ctx.Err()
						case name == "a" && tc.aborts:
							return Abort(errors.New("no more"))
						case name == "a" && n < tc.fails:
							return fmt.Errorf("attempt %d", n)
						}
						return nil
					}
					body := func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
						return nil, step(ctx, req.Run().CurrentState)
					}
					start, resume, err := m.Register[orderReq, orderResp]("clocks").Start("a", body).To("b", body).To("c", body).
						End("done", WithFinalizers(func(ctx context.Context, _ *Request[orderReq, orderResp], _ RunErr) { step(ctx, "finalizer") })).
						Build(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					if life == 0 {
						version = startStaged(t, start)
					} else if err := resume(context.Background()); err != nil {
						t.Fatalf("Resume in process %d = %v", life+1, err)
					}
					if life < 2 {
						within(t, crashing, 10*time.Second, tc.crashes[life])
						stop()
						continue
					}
					if err := waitFor(m, version); (err != nil) != tc.aborts {
						t.Errorf("Wait = %v", err)
					}
				}
				mu.Lock()
				defer mu.Unlock()
				if !slices.Equal(ran, tc.last) {
					t.Errorf("the third process ran %q, want %q", ran, tc.last)
				}
			})
		}
	}
}

// TestSignalWithTheClockSetBack verifies a signal that a process with its clock behind records does not sort among
// the run's earlier events, where it would make the run's record corrupt.
func TestSignalWithTheClockSetBack(t *testing.T) {
	s := boltStoreOf(t)
	s.versions = newOrderedIDs(func() uint64 { return 10_000 })
	run := startBoltRun(t, s, "signaled")
	s.versions = newOrderedIDs(func() uint64 { return 5_000 })
	recordBoltSignal(t, s, run, "nudge")
	if got, _ := eventsInKeyOrder(t, s, run); !slices.Equal(got, []fsmv1.EventType{fsmv1.EventType_EVENT_TYPE_START, fsmv1.EventType_EVENT_TYPE_SIGNAL}) {
		t.Errorf("events in key order are %v", got)
	}
	if active, err := s.Active(context.Background(), fsmKey{typeName: run.TypeName, action: run.Action}); err != nil || len(active) != 1 {
		t.Errorf("Active = %d runs, %v", len(active), err)
	}
}

// TestCorruptRunKeepsItsCancel verifies a run that was canceled before its record was found to be corrupt
// ends with that cancel once it is resumed, without another, and by the next Resume if its FINISH was refused.
func TestCorruptRunKeepsItsCancel(t *testing.T) {
	ctx := context.Background()
	b := newBoltBackend(t)
	before, stop := b.newManager(nil)
	second := make(chan struct{}, 1)
	start, _ := startedFSM(t, before, "canceled", make(chan struct{}, 1), second, make(chan RunErr, 1))
	version := startStaged(t, start)
	within(t, second, 5*time.Second, "the second transition")
	s := before.store.(*boltStore)
	if _, err := s.requestCancel(ctx, version, &CancelError{Reason: "operator"}); err != nil {
		t.Fatal(err)
	}
	stop()

	after, _ := b.newManager(nil)
	if err := after.store.(*boltStore).db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(eventsBucket).Put(append(eventPrefix("order-1", "canceled", versionBytes(version)), ulid.Make().String()...), []byte{0xff})
	}); err != nil {
		t.Fatal(err)
	}
	_, resume := startedFSM(t, after, "canceled", nil, nil, nil)
	allow := refuseFinish(t, after.store.(*boltStore), version)
	if err := resume(ctx); !errors.Is(err, ErrRunRecordCorrupt) || !errors.Is(err, bbolt.ErrIncompatibleValue) {
		t.Errorf("Resume = %v, want the run and why it was not settled", err)
	}
	allow()
	if err := resume(ctx); !errors.Is(err, ErrRunRecordCorrupt) {
		t.Errorf("Resume = %v", err)
	}
	mustCancelError(t, waitFor(after, version), "operator", "Wait")
	if _, err := after.History(ctx, version); err != nil {
		t.Errorf("History = %v, want the run finished", err)
	}
	if err := after.Cancel(ctx, version, "another"); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("Cancel of the finished run = %v", err)
	}
}

// TestSlowClockOnTheObjectBackend verifies the object backend does not go by the order of a run's event keys, which
// nodes with their own clocks do not keep: the manifest has the order, for a node that claims the run as for what
// is told of it once it finished, archived or not, its FINISH event lost included.
func TestSlowClockOnTheObjectBackend(t *testing.T) {
	for _, lost := range []bool{false, true} {
		h, ctx := newLeaseHarness(t), context.Background()
		owner, claimer := h.store("node-a", time.Minute), h.store("node-b", time.Minute)
		run := startRun(t, owner, "order-1")
		hours := uint64(0)
		// Each event sorts before the START, and before the event recorded ahead of it.
		record := func(s *objectStore, kind fsmv1.EventType, state, response string) {
			t.Helper()
			hours++
			slow := run
			slow.pending = &pendingAppend{version: ulid.MustNew(run.StartVersion.Time()-hours*3_600_000, rand.Reader)}
			if _, err := s.Append(ctx, slow, &fsmv1.StateEvent{
				Type: kind, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, State: state, Response: []byte(response),
			}); err != nil {
				t.Fatal(err)
			}
		}
		record(owner, fsmv1.EventType_EVENT_TYPE_COMPLETE, "a", "first")
		record(owner, fsmv1.EventType_EVENT_TYPE_COMPLETE, "b", "second")
		record(owner, fsmv1.EventType_EVENT_TYPE_ERROR, "c", "")
		if err := owner.ForgetRun(run); err != nil {
			t.Fatal(err)
		}
		claimed, err := claimVersion(ctx, claimer, run.StartVersion, verdicts{})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := claimed.completedTransitions, []string{"a", "b"}; !slices.Equal(got, want) || string(claimed.response) != "second" || claimed.retried != "c" || claimed.retryCount != 1 {
			t.Errorf("claimed with %q done, response %q and %d retries of %q", got, claimed.response, claimed.retryCount, claimed.retried)
		}
		run.token = claimed.token
		record(claimer, fsmv1.EventType_EVENT_TYPE_FINISH, "done", "second")
		if lost {
			if err := claimer.deleteObject(ctx, string(mustManifest(t, claimer, run.StartVersion).GetEndEventKey())); err != nil {
				t.Fatal(err)
			}
		}
		ageRun(t, claimer, run.StartVersion, pastRetention)
		claimer.runArchive(ctx)
		if result, err := claimer.RunResult(ctx, run.StartVersion); err != nil || string(result) != "second" {
			t.Errorf("FINISH lost %v: RunResult = %q, %v", lost, result, err)
		}
		if history, err := claimer.History(ctx, run.StartVersion); err != nil || history.GetLastEvent().GetState() != "done" {
			t.Errorf("FINISH lost %v: History ends with %v, %v", lost, history.GetLastEvent(), err)
		}
		if left := listed(t, claimer, claimer.eventPrefix(run.ID, run.Action, run.StartVersion)); len(left) != 0 {
			t.Errorf("FINISH lost %v: the archive left %q", lost, left)
		}
	}
}

// TestCorruptRecordIsNotExecuted verifies what a BoltDB file reads as that an earlier version wrote with its
// clock set back. A run whose events do not tell where it is is reported by Resume and not executed, since what
// they hide may be a transition that has completed, and the other runs are resumed. It stays known: Wait and a run
// that starts after it wait, its resource is held, and a cancel ends it. One that they do tell goes on.
func TestCorruptRecordIsNotExecuted(t *testing.T) {
	const (
		failed   = fsmv1.EventType_EVENT_TYPE_ERROR
		complete = fsmv1.EventType_EVENT_TYPE_COMPLETE
		canceled = fsmv1.EventType_EVENT_TYPE_CANCEL
		signal   = fsmv1.EventType_EVENT_TYPE_SIGNAL
	)
	type event struct {
		kind       fsmv1.EventType
		state      string
		iterations uint32
		early      bool // sorts before the START
		garbled    bool // does not decode
	}
	for name, tc := range map[string]struct {
		events []event // in the order that they sort in
		next   string  // where the run goes on, empty if it does not
	}{
		"a COMPLETE before the START":              {events: []event{{kind: complete, state: "a", early: true}}},
		"a CANCEL before the START":                {events: []event{{kind: canceled, state: "a", early: true}}},
		"an ERROR before the START":                {events: []event{{kind: failed, state: "a", early: true}}},
		"a signal before the START":                {events: []event{{kind: signal, early: true}, {kind: complete, state: "a"}}, next: "b"},
		"two COMPLETEs the wrong way round":        {events: []event{{kind: complete, state: "b"}, {kind: complete, state: "a"}}},
		"a CANCEL before an earlier COMPLETE":      {events: []event{{kind: canceled, state: "b"}, {kind: complete, state: "a"}}},
		"an ERROR of an earlier step, all through": {events: []event{{kind: complete, state: "a"}, {kind: complete, state: "b"}, {kind: failed, state: "a"}}, next: "done"},
		"two iterations the wrong way round":       {events: []event{{kind: complete, state: "a"}, {kind: complete, state: "b", iterations: 2}, {kind: complete, state: "b", iterations: 1}}},
		"an iteration after the last one":          {events: []event{{kind: complete, state: "a"}, {kind: complete, state: "b"}, {kind: complete, state: "b", iterations: 1}}},
		"a COMPLETE of the step that was canceled": {events: []event{{kind: canceled, state: "a"}, {kind: complete, state: "a"}}, next: "done"},
		"a CANCEL twice":                           {events: []event{{kind: canceled, state: "a"}, {kind: canceled, state: "a"}}, next: "done"},
		"a CANCEL of the step that completed":      {events: []event{{kind: complete, state: "a"}, {kind: canceled, state: "a"}}, next: "done"},
		"a COMPLETE that does not decode":          {events: []event{{kind: complete, state: "a", garbled: true}}},
		"in order":                                 {events: []event{{kind: signal}, {kind: failed, state: "a"}, {kind: complete, state: "a"}, {kind: failed, state: "b"}}, next: "b"},
		"iterations in order":                      {events: []event{{kind: complete, state: "a"}, {kind: complete, state: "b", iterations: 1}, {kind: complete, state: "b", iterations: 2}}, next: "b"},
		"a COMPLETE twice":                         {events: []event{{kind: complete, state: "a"}, {kind: complete, state: "a"}}, next: "b"},
		"an ERROR after the COMPLETE it was for":   {events: []event{{kind: complete, state: "a"}, {kind: failed, state: "a"}}, next: "b"},
		"failed finishes after a CANCEL":           {events: []event{{kind: canceled, state: "a"}, {kind: failed, state: "done"}}, next: "done"},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBoltBackend(t)
			before, stop := b.newManager(map[string]int{"never": 0})
			build := func(m *Manager, ran *steps) (Start[orderReq, orderResp], Resume) {
				body := func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					ran.add(req.Run().ID + " " + req.Run().CurrentState)
					return nil, nil
				}
				start, resume, err := m.Register[orderReq, orderResp]("followed").Start("a", body).To("b", body).
					End("done", WithFinalizers(func(_ context.Context, req *Request[orderReq, orderResp], _ RunErr) { ran.add(req.Run().ID + " done") })).
					Build(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				return start, resume
			}
			start, _ := build(before, &steps{})
			waiting := func(id string, opt StartOptionsFn) ulid.ULID {
				version, err := start(context.Background(), id, NewRequest(&orderReq{}, &orderResp{}), opt)
				if err != nil {
					t.Fatal(err)
				}
				return version
			}
			version, sound := waiting("order-1", WithExclusiveQueue("never")), waiting("order-2", WithQueue("never"))
			follower := waiting("order-3", WithRunAfter(version))
			db := before.store.(*boltStore).db
			if err := db.Update(func(tx *bbolt.Tx) error {
				prefix := eventPrefix("order-1", "followed", versionBytes(version))
				for i, e := range tc.events {
					at := ulid.Now() + 1000 + uint64(i)
					if e.early {
						at = 1000 + uint64(i)
					}
					recorded := &fsmv1.StateEvent{
						Type: e.kind, Id: "order-1", Action: "followed", State: e.state, IterationsCompleted: e.iterations, RunVersion: versionBytes(version),
					}
					if e.kind == canceled {
						recorded.HaltKind, recorded.Error, recorded.ErrorState = fsmv1.HaltKind_HALT_KIND_ABORT, "no more", e.state
					}
					key := append(bytes.Clone(prefix), ulid.MustNew(at, rand.Reader).String()...)
					if e.garbled {
						if err := tx.Bucket(eventsBucket).Put(key, []byte{0xff}); err != nil {
							return err
						}
						continue
					}
					if err := putProto(tx.Bucket(eventsBucket), key, recorded); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			stop()

			after, _ := b.newManager(map[string]int{"never": 1})
			ran := &steps{}
			start, resume := build(after, ran)
			if err := resume(context.Background()); errors.Is(err, ErrRunRecordCorrupt) != (tc.next == "") || (err != nil) != (tc.next == "") {
				t.Errorf("Resume = %v", err)
			}
			if err := waitFor(after, sound); err != nil {
				t.Errorf("the other run: %v", err)
			}
			first := func(id string) string { // the step a run went on at
				for _, step := range ran.all() {
					if state, ours := strings.CutPrefix(step, id+" "); ours {
						return state
					}
				}
				return ""
			}
			if tc.next != "" {
				waitFor(after, version)
				if got := first("order-1"); got != tc.next {
					t.Errorf("the run went on at %q, want %q", got, tc.next)
				}
				return
			}

			time.Sleep(100 * time.Millisecond) // for what must not execute
			if got := first("order-1"); got != "" {
				t.Errorf("the run went on at %q, want %q", got, "")
			}
			if first("order-3") != "" {
				t.Error("the run that starts after it did not wait for it")
			}
			if _, err := startExclusive(start, "order-1", "never"); err == nil {
				t.Error("another run of its resource started")
			}
			run := Run{ID: "order-1", Action: "followed", TypeName: "orderReq", Queue: "never", Exclusive: true, StartVersion: version}
			if err := after.store.SetRunning(context.Background(), run); !errors.Is(err, errRunUnverified) {
				t.Errorf("SetRunning = %v, want %v", err, errRunUnverified)
			}
			if err := after.Cancel(context.Background(), version, "operator"); err != nil {
				t.Errorf("Cancel = %v", err)
			}
			mustCancelError(t, waitFor(after, version), "operator", "Wait")
			if err := waitFor(after, follower); err != nil {
				t.Errorf("the run that starts after it: %v", err)
			}
			if _, err := startExclusive(start, "order-1", "never"); err != nil {
				t.Errorf("a start after the cancel: %v", err)
			}
		})
	}
}
