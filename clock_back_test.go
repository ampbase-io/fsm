package fsm

import (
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
// the run's earlier events.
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

// TestTwoProcessesInOneMillisecond verifies the events of a run that one process after another records, all in the
// same millisecond, are read in the order that they were recorded in. Each has its own entropy, which alone would
// order them by chance.
func TestTwoProcessesInOneMillisecond(t *testing.T) {
	s := boltStoreOf(t)
	oneMillisecond := func() uint64 { return 10_000 }
	s.versions = newOrderedIDs(oneMillisecond)
	run := startBoltRun(t, s, "handed on")
	var recorded []string
	for i := range 20 {
		s.versions = newOrderedIDs(oneMillisecond)
		step := fmt.Sprintf("step %d", i)
		if _, err := s.Append(context.Background(), run, &fsmv1.StateEvent{
			Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, State: step,
		}); err != nil {
			t.Fatal(err)
		}
		recorded = append(recorded, step)
	}
	active, err := s.Active(context.Background(), fsmKey{typeName: run.TypeName, action: run.Action})
	if err != nil || len(active) != 1 {
		t.Fatalf("Active = %d runs, %v", len(active), err)
	}
	if got := active[0].completedTransitions; !slices.Equal(got, recorded) {
		t.Errorf("the run is read out of order: %q, want %q", got, recorded)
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

// TestResumeReadsWhatSortsBeforeTheStart verifies a resume goes on from every event of a run that a BoltDB file has,
// one that an earlier version recorded with its clock behind the START's included: what completed does not run
// again, and a halted run stays halted.
func TestResumeReadsWhatSortsBeforeTheStart(t *testing.T) {
	for _, tc := range []struct {
		event *fsmv1.StateEvent
		ran   []string
	}{
		{&fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, State: "first"}, []string{"second", "end done"}},
		{&fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_CANCEL, State: "first", ErrorState: "first", Error: "no more", HaltKind: fsmv1.HaltKind_HALT_KIND_ABORT}, []string{"end done"}},
	} {
		t.Run(tc.event.GetType().String(), func(t *testing.T) {
			b := newBoltBackend(t)
			before, stop := b.newManager(nil)
			same := definition{steps: []string{"first", "second"}, end: "done"}
			built := same.build(t, before, &steps{}, "first")
			version := startStaged(t, built.start)
			within(t, built.entered, 5*time.Second, "the first step")
			stop()

			after, _ := b.newManager(nil)
			early := ulid.MustNew(1000, rand.Reader).String()
			if err := after.store.(*boltStore).db.Update(func(tx *bbolt.Tx) error {
				return putProto(tx.Bucket(eventsBucket), append(eventPrefix("order-1", "reshaped", versionBytes(version)), early...), tc.event)
			}); err != nil {
				t.Fatal(err)
			}
			ran := &steps{}
			if err := same.build(t, after, ran, "").resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			waitFor(after, version)
			if got := ran.all(); !slices.Equal(got, tc.ran) {
				t.Errorf("ran %q, want %q", got, tc.ran)
			}
		})
	}
}

// TestResumeAtIsAPosition verifies resumeAt answers a position in the run's transitions or the one past them,
// whatever the record says, since its callers index by it.
func TestResumeAtIsAPosition(t *testing.T) {
	transitions := []string{"a", "r", "done"}
	for completed, want := range map[string]int{"": 0, "a": 1, "r": 1, "done": 3, "x": 0, "xs": 0} {
		if got := resumeAt(transitions, strings.Fields(completed), map[string]uint32{"r": 1, "xs": 1}); got != want {
			t.Errorf("with %q completed resumeAt = %d, want %d", completed, got, want)
		}
	}
	if got := resumeAt(nil, []string{"a"}, nil); got != 0 {
		t.Errorf("of a run with no transitions resumeAt = %d, want 0", got)
	}
}

// TestResumeOfAStepItDoesNotHave verifies a record whose last completed transition is none of the run's breaks no
// caller of resumeAt: the listing answers, and the run begins again.
func TestResumeOfAStepItDoesNotHave(t *testing.T) {
	for name, iterations := range map[string]uint32{"a transition": 0, "an iteration": 1} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				ctx := context.Background()
				before, stop := b.newManager(nil)
				run := Run{ID: "order-1", Action: "reshaped", TypeName: "orderReq", StartVersion: ulid.Make()}
				event := func(kind fsmv1.EventType) *fsmv1.StateEvent {
					return &fsmv1.StateEvent{Type: kind, Id: run.ID, ResourceType: run.TypeName, Action: run.Action}
				}
				started := &startRecord{Resource: []byte("{}"), Transitions: []string{"first", "done"}}
				if _, err := before.store.Start(ctx, run, event(fsmv1.EventType_EVENT_TYPE_START), started); err != nil {
					t.Fatal(err)
				}
				run.token = started.token
				unknown := event(fsmv1.EventType_EVENT_TYPE_COMPLETE)
				unknown.State, unknown.IterationsCompleted = "x", iterations
				if _, err := before.store.Append(ctx, run, unknown); err != nil {
					t.Fatal(err)
				}
				if listed, err := before.store.ListActive(ctx); err != nil || len(listed) != 1 || listed[0].CurrentState != "first" {
					t.Errorf("ListActive = %+v, %v, want the run in its first transition", listed, err)
				}
				stop()

				after, _ := b.newManager(nil)
				ran := &steps{}
				if err := (definition{steps: []string{"first"}, end: "done"}).build(t, after, ran, "").resume(ctx); err != nil {
					t.Fatal(err)
				}
				waitRun(t, after, run.StartVersion)
				if got, want := ran.all(), []string{"first", "end done"}; !slices.Equal(got, want) {
					t.Errorf("ran %q, want %q", got, want)
				}
			})
		})
	}
}
