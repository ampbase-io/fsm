package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// definition is an FSM as one build registers it: its steps in order, those of them that repeat, twice each, and
// its end.
type definition struct {
	steps, repeat []string
	end           string
}

// build registers d. Each step notes that it ran and answers with its name; the finalizers note the end they are
// of and pass on what halted the run. blocked is a step that waits to be stopped instead, once it is entered.
func (d definition) build(t *testing.T, m *Manager, ran *steps, blocked string, inits ...Initializer[orderReq, orderResp]) (built buildResult) {
	t.Helper()
	built.entered, built.finalized = make(chan struct{}, 1), make(chan RunErr, 8)
	body := func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		name := req.Run().CurrentState
		if name == blocked && !(slices.Contains(d.repeat, name) && req.Run().Iteration == 0) {
			built.entered <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		ran.add(name)
		return NewResponse(&orderResp{Status: name}), nil
	}
	options := func(name string) []Option[orderReq, orderResp] {
		if slices.Contains(d.repeat, name) {
			return []Option[orderReq, orderResp]{RepeatWhile(fewerThan(2))}
		}
		return nil
	}
	b := m.Register[orderReq, orderResp]("reshaped").Start(d.steps[0], body, WithInitializers(inits...))
	for _, name := range d.steps[1:] {
		b = b.To(name, body, options(name)...)
	}
	start, resume, err := b.End(d.end, WithFinalizers(func(_ context.Context, _ *Request[orderReq, orderResp], halt RunErr) {
		ran.add("end " + d.end)
		built.finalized <- halt
	})).Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	built.start, built.resume = start, resume
	return built
}

type buildResult struct {
	start     Start[orderReq, orderResp]
	resume    Resume
	entered   chan struct{} // the blocked step was entered
	finalized chan RunErr
}

// reshapes is every way a definition can change under a run, by where the run was. A run goes on through the steps
// its START recorded, whatever the definition's are now, and ends in the End the definition has now.
var reshapes = map[string]struct {
	before, after definition
	at            string   // the step the run is in as the older build stops, or its end
	ran           []string // under the newer build
	recorded      []string // by the newer build
	response      string
}{
	"nothing changed": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "second"}, end: "done"},
		ran:      []string{"second", "end done"},
		recorded: []string{"COMPLETE second", "FINISH done"}, response: "second",
	},
	"end renamed": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "second"}, end: "closed"},
		ran:      []string{"second", "end closed"},
		recorded: []string{"COMPLETE second", "FINISH closed"}, response: "second",
	},
	"end renamed, only it was left": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "done",
		after:    definition{steps: []string{"first", "second"}, end: "closed"},
		ran:      []string{"end closed"},
		recorded: []string{"FINISH closed"}, response: "second",
	},
	"end renamed, last step removed": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first"}, end: "closed"},
		ran:      []string{"end closed"},
		recorded: []string{"COMPLETE second", "FINISH closed"}, response: "first",
	},
	"end renamed, its old name is a step": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "second", "done"}, end: "closed"},
		ran:      []string{"second", "end closed"},
		recorded: []string{"COMPLETE second", "FINISH closed"}, response: "second",
	},
	"end renamed, its old name is a step, only it was left": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "done",
		after:    definition{steps: []string{"first", "second", "done"}, end: "closed"},
		ran:      []string{"end closed"},
		recorded: []string{"FINISH closed"}, response: "second",
	},
	"a step's old name is the end": {
		before: definition{steps: []string{"first", "second", "third"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "third"}, end: "second"},
		ran:      []string{"third", "end second"},
		recorded: []string{"COMPLETE second", "COMPLETE third", "FINISH second"}, response: "third",
	},
	"a step and the end swapped names": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "done"}, end: "second"},
		ran:      []string{"end second"},
		recorded: []string{"COMPLETE second", "FINISH second"}, response: "first",
	},
	"steps added before the end": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "second", "third"}, end: "done"},
		ran:      []string{"second", "end done"},
		recorded: []string{"COMPLETE second", "FINISH done"}, response: "second",
	},
	"steps reordered": {
		before: definition{steps: []string{"first", "second", "third"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"third", "first", "second"}, end: "done"},
		ran:      []string{"second", "third", "end done"},
		recorded: []string{"COMPLETE second", "COMPLETE third", "FINISH done"}, response: "third",
	},
	"a repeated step removed": {
		before: definition{steps: []string{"first", "second", "third"}, repeat: []string{"second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "third"}, end: "done"},
		ran:      []string{"third", "end done"},
		recorded: []string{"COMPLETE second", "COMPLETE third", "FINISH done"}, response: "third",
	},
	"a repeated step removed and the end renamed": {
		before: definition{steps: []string{"first", "second"}, repeat: []string{"second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first"}, end: "closed"},
		ran:      []string{"end closed"},
		recorded: []string{"COMPLETE second", "FINISH closed"}, response: "second",
	},
	"a repeated step no longer repeats": {
		before: definition{steps: []string{"first", "second"}, repeat: []string{"second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "second"}, end: "done"},
		ran:      []string{"second", "end done"},
		recorded: []string{"COMPLETE second", "FINISH done"}, response: "second",
	},
	"a repeated step's name is the end": {
		before: definition{steps: []string{"first", "second", "third"}, repeat: []string{"second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "third"}, end: "second"},
		ran:      []string{"third", "end second"},
		recorded: []string{"COMPLETE second", "COMPLETE third", "FINISH second"}, response: "third",
	},
	"a step repeats now": {
		before: definition{steps: []string{"first", "second"}, end: "done"}, at: "second",
		after:    definition{steps: []string{"first", "second"}, repeat: []string{"second"}, end: "done"},
		ran:      []string{"second", "second", "end done"},
		recorded: []string{"COMPLETE second 1", "COMPLETE second 2", "COMPLETE second", "FINISH done"}, response: "second",
	},
}

// TestResumeUnderAnotherDefinition verifies that a run resumed by a build whose definition is another than the one
// it was started with ends all the same: once, after its last recorded step, with the finalizers the definition
// has now, and with its response.
func TestResumeUnderAnotherDefinition(t *testing.T) {
	for name, tc := range reshapes {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				older, stop := b.newManager(nil)
				faults := faultAppends(older)
				before := tc.before.build(t, older, &steps{}, tc.at)
				reached := before.entered
				if tc.at == tc.before.end {
					faults.set(func(event *fsmv1.StateEvent) error {
						if event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
							return nil
						}
						signal(before.entered)
						return errStorageDown
					}, nil)
				}
				version := startStaged(t, before.start)
				within(t, reached, 5*time.Second, "the run to get to "+tc.at)
				stop()

				newer, _ := b.newManager(nil)
				faultAppends(newer)
				run := Run{ID: "order-1", Action: "reshaped", TypeName: "orderReq", StartVersion: version}
				already := eventsOf(t, newer, run)
				ran := &steps{}
				after := tc.after.build(t, newer, ran, "")
				if err := after.resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				mustFinish(t, newer, version, nil)
				if got := ran.all(); !slices.Equal(got, tc.ran) {
					t.Errorf("ran %q, want %q", got, tc.ran)
				}
				if got := eventsOf(t, newer, run)[len(already):]; !slices.Equal(got, tc.recorded) {
					t.Errorf("recorded %q, want %q", got, tc.recorded)
				}
				if got, err := newer.RunResult(context.Background(), version); err != nil || string(got) != `{"Status":"`+tc.response+`"}` {
					t.Errorf("RunResult = %q, %v, want that of %q", got, err, tc.response)
				}
			})
		})
	}
}

// mustFinish waits for the run and verifies that it has an outcome, the given halt if any, in a FINISH that
// History has, and that nothing holds on to it.
func mustFinish(t *testing.T, m *Manager, version ulid.ULID, halt *CancelError) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	switch err := m.Wait(ctx, version); {
	case errors.Is(err, context.DeadlineExceeded):
		eventually(t, 5*time.Second, func() bool { return !executing(m, version) }, "the run is still executing")
		t.Fatal("the run ended with no outcome: Wait timed out and it is not executing")
	case halt != nil:
		mustCancelError(t, err, halt.Reason, "Wait")
	case err != nil:
		t.Errorf("Wait = %v", err)
	}
	history, err := m.History(context.Background(), version)
	if err != nil || history.GetLastEvent().GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
		t.Errorf("History = %v, %v, want one that ends in a FINISH", history.GetLastEvent(), err)
	}
	eventually(t, 5*time.Second, func() bool { return !executing(m, version) }, "the run is still executing")
	if active, err := m.Active(context.Background(), "order-1"); err != nil || len(active) != 0 {
		t.Errorf("Active = %v, %v, want none", active, err)
	}
	if s, ok := m.store.(*faultyObject); ok && owns(s.objectStore, version) {
		t.Error("the node still holds the finished run's lease")
	}
}

// TestCancelUnderARenamedEnd verifies what a cancel does to a run whose next step the definition no longer has and
// whose end it has renamed. One that comes before the step's stand-in is through is the run's outcome, with the
// operator's reason, and a later one is too late, as for any run with no step left.
func TestCancelUnderARenamedEnd(t *testing.T) {
	for name, tc := range map[string]struct {
		at       string // where the run was as the older build stopped
		before   bool   // it was canceled there, and that build recorded only the request
		began    bool   // canceled as it begins under the newer build
		recorded string // canceled once this is recorded there
		halt     *CancelError
	}{
		"never":                                {at: "removed"},
		"before the resume":                    {at: "removed", before: true, halt: &CancelError{Reason: "operator"}},
		"as the run begins":                    {at: "removed", began: true, halt: &CancelError{Reason: "operator"}},
		"after the stand-in":                   {at: "removed", recorded: "COMPLETE removed"},
		"before the resume, only the end left": {at: "renamed", before: true},
		"as the run begins, only the end left": {at: "renamed", began: true},
	} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				older, stop := b.newManager(nil)
				faults := faultAppends(older)
				before := definition{steps: []string{"first", "removed"}, end: "renamed"}.build(t, older, &steps{}, tc.at)
				reached := make(chan struct{}, 1)
				faults.set(func(event *fsmv1.StateEvent) error {
					if event.GetState() != tc.at || event.GetType() == fsmv1.EventType_EVENT_TYPE_START {
						return nil
					}
					signal(reached)
					return errStorageDown
				}, nil)
				version := startStaged(t, before.start)
				if tc.at == "removed" {
					within(t, before.entered, 5*time.Second, "the step to be removed")
				} else {
					within(t, reached, 5*time.Second, "the end")
				}
				if tc.before {
					if err := older.Cancel(context.Background(), version, "operator"); err != nil {
						t.Fatal(err)
					}
				}
				stop()

				newer, _ := b.newManager(nil)
				cancel := func() {
					if err := newer.Cancel(context.Background(), version, "operator"); err != nil {
						t.Errorf("Cancel = %v", err)
					}
				}
				faultAppends(newer).set(nil, func(event *fsmv1.StateEvent) error {
					if eventName(event) == tc.recorded {
						cancel()
					}
					return nil
				})
				ran := &steps{}
				after := definition{steps: []string{"first"}, end: "done"}.build(t, newer, ran, "",
					func(ctx context.Context, _ *Request[orderReq, orderResp]) context.Context {
						if tc.began {
							cancel()
						}
						return ctx
					})
				if err := after.resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				mustFinish(t, newer, version, tc.halt)
				if got, want := ran.all(), []string{"end done"}; !slices.Equal(got, want) {
					t.Errorf("ran %q, want %q", got, want)
				}
				switch got := within(t, after.finalized, time.Second, "the finalizers"); {
				case tc.halt != nil:
					mustCancelError(t, got.Err, tc.halt.Reason, "the finalizers")
				case got.Err != nil:
					t.Errorf("the finalizers were given %v", got.Err)
				}
			})
		})
	}
}

// TestResumeOfARecord verifies that a run ends whatever its record says of its steps, in what an older version of
// the library left of runs it did not finish: those whose end it executed as a step, or stood in for, are past the
// name of their end. Build refuses a definition with a name twice.
func TestResumeOfARecord(t *testing.T) {
	complete, canceled := fsmv1.EventType_EVENT_TYPE_COMPLETE, fsmv1.EventType_EVENT_TYPE_CANCEL
	for name, tc := range map[string]struct {
		transitions []string
		recorded    []*fsmv1.StateEvent
		ran         []string
		halt        *CancelError
	}{
		"its end is recorded complete": {
			transitions: []string{"first", "renamed"},
			recorded:    []*fsmv1.StateEvent{{Type: complete, State: "first"}, {Type: complete, State: "renamed"}},
			ran:         []string{"end done"},
		},
		"its end is recorded as an iteration": {
			transitions: []string{"first", "renamed"},
			recorded:    []*fsmv1.StateEvent{{Type: complete, State: "first"}, {Type: complete, State: "renamed", IterationsCompleted: 1}},
			ran:         []string{"end done"},
		},
		"its end is recorded canceled": {
			transitions: []string{"first", "renamed"},
			recorded: []*fsmv1.StateEvent{{Type: complete, State: "first"},
				{Type: canceled, State: "renamed", ErrorState: "renamed", Error: "operator", HaltKind: fsmv1.HaltKind_HALT_KIND_CANCELED}},
			ran:  []string{"end done"},
			halt: &CancelError{Reason: "operator"},
		},
		"it halted in a step": {
			transitions: []string{"first", "second", "renamed"},
			recorded:    []*fsmv1.StateEvent{{Type: canceled, State: "first", ErrorState: "first", Error: "operator", HaltKind: fsmv1.HaltKind_HALT_KIND_CANCELED}},
			ran:         []string{"end done"},
			halt:        &CancelError{Reason: "operator"},
		},
		"nothing but an end": {transitions: []string{"done"}, ran: []string{"end done"}},
		"no transitions":     {ran: []string{"end done"}},
		"a step twice": {
			transitions: []string{"first", "second", "first", "done"},
			recorded:    []*fsmv1.StateEvent{{Type: complete, State: "first"}},
			ran:         []string{"second", "first", "end done"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) {
				older, stop := b.newManager(nil)
				run := Run{ID: "order-1", Action: "reshaped", TypeName: "orderReq", StartVersion: ulid.Make()}
				event := func(e *fsmv1.StateEvent) *fsmv1.StateEvent {
					e.Id, e.ResourceType, e.Action = run.ID, run.TypeName, run.Action
					return e
				}
				started := &startRecord{Resource: []byte("{}"), Transitions: tc.transitions}
				if _, err := older.store.Start(context.Background(), run, event(&fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_START}), started); err != nil {
					t.Fatal(err)
				}
				run.token = started.token
				if err := older.store.SetRunning(context.Background(), run); err != nil {
					t.Fatal(err)
				}
				for _, e := range tc.recorded {
					if _, err := older.store.Append(context.Background(), run, event(proto.Clone(e).(*fsmv1.StateEvent))); err != nil {
						t.Fatal(err)
					}
				}
				stop()

				newer, _ := b.newManager(nil)
				faultAppends(newer)
				ran := &steps{}
				after := definition{steps: []string{"first", "second"}, end: "done"}.build(t, newer, ran, "")
				if err := after.resume(context.Background()); err != nil {
					t.Fatal(err)
				}
				mustFinish(t, newer, run.StartVersion, tc.halt)
				if got := ran.all(); !slices.Equal(got, tc.ran) {
					t.Errorf("ran %q, want %q", got, tc.ran)
				}
			})
		})
	}
}

// TestRenamedEndGivesTheQueueBack verifies that a run whose end was renamed frees its queue's only slot as it
// ends, for the run behind it, and that a node of the newer build leaves the run to one of the older for as long
// as that has it.
func TestRenamedEndGivesTheQueueBack(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		queues := map[string]int{"deploys": 1}
		older, stop := b.newManager(queues)
		before := definition{steps: []string{"first", "second"}, end: "done"}.build(t, older, &steps{}, "second")
		version, err := before.start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("deploys"))
		if err != nil {
			t.Fatal(err)
		}
		within(t, before.entered, 5*time.Second, "the older build's step")
		if b.name == "bolt" {
			stop() // a BoltDB file has one process at a time
		}

		newer, _ := b.newManager(queues)
		faultAppends(newer)
		ran := &steps{}
		after := definition{steps: []string{"first", "second"}, end: "closed"}.build(t, newer, ran, "")
		if err := after.resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if b.name == "object" {
			if owns(newer.store.(*faultyObject).objectStore, version) || len(ran.all()) != 0 {
				t.Errorf("the newer build took a run of the older's, and ran %q", ran.all())
			}
			stop()
			if err := after.resume(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		mustFinish(t, newer, version, nil)
		if got, want := ran.all(), []string{"second", "end closed"}; !slices.Equal(got, want) {
			t.Errorf("ran %q, want %q", got, want)
		}
		next, err := after.start(context.Background(), "order-2", NewRequest(&orderReq{}, &orderResp{}), WithQueue("deploys"))
		if err != nil {
			t.Fatal(err)
		}
		if err := waitFor(newer, next); err != nil {
			t.Errorf("the run behind it: %v", err)
		}
	})
}

// TestUnregisteredActionKeepsItsRuns verifies that a build without the run's FSM leaves the run as it is, not
// finished and not lost, and a later one with it goes on.
func TestUnregisteredActionKeepsItsRuns(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		older, stop := b.newManager(nil)
		same := definition{steps: []string{"first", "second"}, end: "done"}
		before := same.build(t, older, &steps{}, "second")
		version := startStaged(t, before.start)
		within(t, before.entered, 5*time.Second, "the step")
		stop()

		without, stop := b.newManager(nil)
		_, resume, err := without.Register[orderReq, orderResp]("another").
			Start("first", noOp[orderReq, orderResp]).End("done").Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		if executing(without, version) {
			t.Error("a build without the FSM runs it")
		}
		if s, ok := without.store.(*objectStore); ok && owns(s, version) {
			t.Error("a build without the FSM holds the run's lease")
		}
		stop()

		later, _ := b.newManager(nil)
		faultAppends(later)
		ran := &steps{}
		after := same.build(t, later, ran, "")
		if err := after.resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		mustFinish(t, later, version, nil)
		if got, want := ran.all(), []string{"second", "end done"}; !slices.Equal(got, want) {
			t.Errorf("ran %q, want %q", got, want)
		}
	})
}

// TestFinisherThatFailsForGoodGivesTheRunUp verifies that a run whose finisher ends with an error, and so with no
// FINISH, is not taken for finished: it is given up, holding no lease, and a later resume ends it.
func TestFinisherThatFailsForGoodGivesTheRunUp(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		reader := metricsReader(b)
		m, stop := b.newManager(nil)
		b.configureManager = nil
		// An order to backoff in what a store answers ends the finisher's retries.
		faults := faultAppends(m)
		faults.set(named("FINISH done", fmt.Errorf("put object: %w", backoff.Permanent(errStorageDown))), nil)
		same := definition{steps: []string{"first"}, end: "done"}
		before := same.build(t, m, &steps{}, "")
		version := startStaged(t, before.start)
		eventually(t, 5*time.Second, func() bool { return faults.times("FINISH done") > 0 && !executing(m, version) }, "the finisher did not end")
		if n := runsObserved(t, collect(t, reader)); n != 0 {
			t.Errorf("%d runs counted as completed, and there is no FINISH", n)
		}
		if s, ok := m.store.(*faultyObject); ok {
			eventually(t, 5*time.Second, func() bool {
				return !owns(s.objectStore, version) && mustManifest(t, s.objectStore, version).GetOwnerNode() == ""
			}, "a live node owns the run and does not run it")
		}
		stop()

		later, _ := b.newManager(nil)
		faultAppends(later)
		after := same.build(t, later, &steps{}, "")
		if err := after.resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		mustFinish(t, later, version, nil)
	})
}

// TestRenamedEndIsLogged verifies that an operator is told of a run that ends in another end than it was started
// with, and which, and is told nothing of one that does not.
func TestRenamedEndIsLogged(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		for end, want := range map[string]int{"closed": 1, "done": 0} {
			older, stop := b.newManager(nil)
			before := definition{steps: []string{"first"}, end: "done"}.build(t, older, &steps{}, "first")
			version := startStaged(t, before.start)
			within(t, before.entered, 5*time.Second, "the step")
			stop()

			logged := &logCapture{}
			b.configureManager = func(cfg *Config) { cfg.Logger = slog.New(slog.NewTextHandler(logged, nil)) }
			newer, stop := b.newManager(nil)
			b.configureManager = nil
			faultAppends(newer)
			after := definition{steps: []string{"first"}, end: end}.build(t, newer, &steps{}, "")
			if err := after.resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			mustFinish(t, newer, version, nil)
			stop()
			lines := linesWithMessage(logged.lines(), "definition has another end than the run was started with, finishing it with this one")
			if len(lines) != want {
				t.Errorf("an end named %q is reported %d times, want %d", end, len(lines), want)
			}
			for _, line := range lines {
				if attrs := "recorded=[done] fsm.version=" + version.String() + " fsm.state=closed"; !strings.Contains(line, "level=WARN") || !strings.HasSuffix(line, attrs) {
					t.Errorf("reported %q, want a warning with %q", line, attrs)
				}
			}
		}
	})
}

// TestRemovedStepAndRenamedEndKeepTheCancel verifies that a run canceled as it is resumed by a build that has
// removed its next step and renamed its end finishes, with the operator's reason.
func TestRemovedStepAndRenamedEndKeepTheCancel(t *testing.T) {
	runBackends(t, func(t *testing.T, b *backend) {
		entered, finalized := make(chan struct{}, 1), make(chan RunErr, 1)
		wait := func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		finalizer := WithFinalizers(func(_ context.Context, _ *Request[orderReq, orderResp], err RunErr) { finalized <- err })

		before, stop := b.newManager(nil)
		t.Cleanup(stop)
		start, _, err := before.Register[orderReq, orderResp]("reshaped").
			Start("first", noOp[orderReq, orderResp]).To("removed", wait).End("renamed", finalizer).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		version := startStaged(t, start)
		within(t, entered, 5*time.Second, "the transition to be removed")
		stop()

		after, stop := b.newManager(nil)
		t.Cleanup(stop)
		cancel := func(ctx context.Context, req *Request[orderReq, orderResp]) context.Context {
			if err := after.Cancel(context.Background(), req.Run().StartVersion, "operator"); err != nil {
				t.Errorf("Cancel = %v", err)
			}
			return ctx
		}
		_, resume, err := after.Register[orderReq, orderResp]("reshaped").
			Start("first", noOp[orderReq, orderResp], WithInitializers(cancel)).End("done", finalizer).Build(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := resume(context.Background()); err != nil {
			t.Fatal(err)
		}
		ctx, end := context.WithTimeout(context.Background(), 2*time.Second)
		defer end()
		if err := after.Wait(ctx, version); err == context.DeadlineExceeded {
			_, running := after.executing(version)
			_, historyErr := after.History(context.Background(), version)
			t.Fatalf("Wait timed out, running=%v, finalizers=%d, History=%v", running, len(finalized), historyErr)
		}
		mustCancelError(t, waitFor(after, version), "operator", "Wait")
	})
}
