package fsm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
)

// orderOf is the recorded transitions of the runs below: r repeats, and end is the finisher.
var orderOf = []string{"a", "r", "b", "end"}

// eventIn reads an event as the tables below write it: "ERROR b 2" of the attempt at retry 2, "COMPLETE r 1" of an
// iteration, "COMPLETE a", "CANCEL a".
func eventIn(t *testing.T, s string) *fsmv1.StateEvent {
	t.Helper()
	parts := strings.Fields(s)
	n := uint64(0)
	if len(parts) > 2 {
		fmt.Sscan(parts[2], &n)
	}
	event := &fsmv1.StateEvent{Type: fsmv1.EventType(fsmv1.EventType_value["EVENT_TYPE_"+parts[0]])}
	if len(parts) > 1 {
		event.State = parts[1]
	}
	switch parts[0] {
	case "ERROR":
		event.RetryCount = n
	case "COMPLETE":
		event.IterationsCompleted = uint32(n)
	case "CANCEL":
		event.HaltKind, event.Error, event.ErrorState = fsmv1.HaltKind_HALT_KIND_ABORT, "no more", parts[1]
	}
	return event
}

// putEvents writes events to a run's record in the order that they sort in, after its START.
func putEvents(t *testing.T, s *boltStore, run Run, events ...string) {
	t.Helper()
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		for _, e := range events {
			event := eventIn(t, e)
			event.Id, event.Action, event.RunVersion = run.ID, run.Action, versionBytes(run.StartVersion)
			prefix := eventPrefix(run.ID, run.Action, versionBytes(run.StartVersion))
			version, err := s.mintEvent(tx.Bucket(eventsBucket), prefix)
			if err != nil {
				return err
			}
			if err := putProto(tx.Bucket(eventsBucket), append(prefix, version.String()...), event); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestWhatARecordTells verifies which events may follow which in a run's record on BoltDB, each kind for each state
// at each position, and where the run goes on by them: the step, and the retries of it. A record that no run can
// have made tells nothing, and is refused.
func TestWhatARecordTells(t *testing.T) {
	const corrupt = "corrupt"
	for name, tc := range map[string]struct {
		before, event string // what the record has, comma separated, and the event that comes next in it
		canceled      bool   // a cancel was accepted of the run
		want          string // the step it goes on at, and the retries it finds there
	}{
		// An ERROR, of a step before the run's position, at it, or after it.
		"ERROR, a step before the last ended":         {before: "COMPLETE a,COMPLETE r", event: "ERROR a 1", want: corrupt},
		"ERROR, the step last ended":                  {before: "COMPLETE a", event: "ERROR a 1", want: "r 0"},
		"ERROR, the step last ended, the next failed": {before: "COMPLETE a,ERROR r 2", event: "ERROR a 1", want: "r 3"},
		"ERROR, the step it is in":                    {before: "COMPLETE a", event: "ERROR r 1", want: "r 2"},
		"ERROR, the step it is in, an earlier one":    {before: "COMPLETE a,ERROR r 2", event: "ERROR r 1", want: "r 3"},
		"ERROR, an iteration of the step it is in":    {before: "COMPLETE a,COMPLETE r 1", event: "ERROR r 1", want: "r 2"},
		"ERROR, a step after":                         {before: "COMPLETE a", event: "ERROR b 1", want: corrupt},
		"ERROR, the finisher":                         {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "ERROR end 1", want: "end 2"},
		"ERROR, the finisher, steps left":             {before: "COMPLETE a", event: "ERROR end 1", want: corrupt},
		"ERROR, the finisher, canceled":               {before: "COMPLETE a", event: "ERROR end 1", canceled: true, want: "r 0"},
		"ERROR, the finisher, halted":                 {before: "CANCEL a", event: "ERROR end 1", want: "end 2"},
		"ERROR, a renamed end":                        {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "ERROR closed 1", want: "end 0 closed 2"},
		"ERROR, a renamed end, halted":                {before: "CANCEL a", event: "ERROR closed 1", want: "end 0 closed 2"},
		"ERROR, a renamed end, canceled":              {before: "COMPLETE a", event: "ERROR closed 1", canceled: true, want: "r 0"},
		"ERROR, an end with a step's old name":        {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "ERROR a 1", want: "end 0 a 2"},
		"ERROR, an end with the last step's name":     {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "ERROR b 1", want: "end 0 b 2"},
		"ERROR, a step after, canceled":               {before: "COMPLETE a", event: "ERROR b 1", canceled: true, want: "r 0"},
		"ERROR, a step after, iterating":              {before: "COMPLETE a,COMPLETE r 1", event: "ERROR b 1", want: corrupt},
		"ERROR, unknown, steps left":                  {before: "COMPLETE a", event: "ERROR closed 1", want: corrupt},

		// A COMPLETE of a transition, a repeated one's last included.
		"COMPLETE, a step before the last ended":         {before: "COMPLETE a,COMPLETE r", event: "COMPLETE a", want: corrupt},
		"COMPLETE, the step last ended":                  {before: "COMPLETE a", event: "COMPLETE a", want: "r 0"},
		"COMPLETE, the step last ended, the next failed": {before: "COMPLETE a,ERROR r 2", event: "COMPLETE a", want: "r 3"},
		"COMPLETE, the step last ended, a later failed":  {before: "COMPLETE a,COMPLETE r,ERROR b 2", event: "COMPLETE r", want: "b 3"},
		"COMPLETE, the step it is in":                    {before: "COMPLETE a,ERROR r 2", event: "COMPLETE r", want: "b 0"},
		"COMPLETE, a step after":                         {before: "COMPLETE a", event: "COMPLETE b", want: "end 0"},
		"COMPLETE, before one that failed":               {before: "ERROR b 2", event: "COMPLETE a", want: corrupt},
		"COMPLETE, before one that failed next":          {before: "ERROR r 2", event: "COMPLETE a", want: corrupt},
		"COMPLETE, after the finisher failed":            {before: "COMPLETE a,COMPLETE r,ERROR end 2", event: "COMPLETE b", want: corrupt},
		"COMPLETE, after a renamed end failed":           {before: "COMPLETE a,ERROR closed 2", event: "COMPLETE r", canceled: true, want: corrupt},
		"COMPLETE, a canceled run's step, it failed":     {before: "ERROR a 2", event: "COMPLETE a", canceled: true, want: "r 0"},
		"COMPLETE, the end as a step":                    {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "COMPLETE end", want: "through"},
		"COMPLETE, the step that was canceled":           {before: "CANCEL a,ERROR end 2", event: "COMPLETE a", want: "end 3"},
		"COMPLETE, another than was canceled":            {before: "CANCEL b", event: "COMPLETE a", want: corrupt},
		"COMPLETE, unknown":                              {event: "COMPLETE x", want: corrupt},
		"COMPLETE, unknown, steps through":               {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "COMPLETE x", want: corrupt},

		// A COMPLETE of an iteration.
		"iteration, a step before":             {before: "COMPLETE a,COMPLETE r", event: "COMPLETE a 1", want: corrupt},
		"iteration, of the step last ended":    {before: "COMPLETE a,COMPLETE r", event: "COMPLETE r 1", want: corrupt},
		"iteration, the next":                  {before: "COMPLETE a,COMPLETE r 1,ERROR r 2", event: "COMPLETE r 2", want: "r 0"},
		"iteration, the last again":            {before: "COMPLETE a,COMPLETE r 1", event: "COMPLETE r 1", want: "r 0"},
		"iteration, the last again, it failed": {before: "COMPLETE a,COMPLETE r 1,ERROR r 2", event: "COMPLETE r 1", want: "r 3"},
		"iteration, an earlier one":            {before: "COMPLETE a,COMPLETE r 2", event: "COMPLETE r 1", want: corrupt},
		"iteration, a step after":              {event: "COMPLETE r 1", want: "r 0"},
		"iteration, the end as a step":         {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "COMPLETE end 1", want: "end 0"},
		"iteration, unknown":                   {event: "COMPLETE x 1", want: corrupt},

		// A CANCEL, of a halted transition.
		"CANCEL, a step before the last ended": {before: "COMPLETE a,COMPLETE r", event: "CANCEL a", want: corrupt},
		"CANCEL, the step last ended":          {before: "COMPLETE a", event: "CANCEL a", want: "end 0"},
		"CANCEL, the step it is in":            {before: "COMPLETE a,ERROR r 2", event: "CANCEL r", want: "end 0"},
		"CANCEL, a step after":                 {event: "CANCEL b", want: "end 0"},
		"CANCEL, before one that failed":       {before: "ERROR b 2", event: "CANCEL a", want: corrupt},
		"CANCEL, again":                        {before: "CANCEL a,ERROR end 2", event: "CANCEL a", want: "end 3"},
		"CANCEL, the end as a step":            {before: "COMPLETE a,COMPLETE r,COMPLETE b", event: "CANCEL end", want: "end 0"},
		"CANCEL, unknown":                      {event: "CANCEL x", want: corrupt},

		// What has no place among a run's steps.
		"a second START":      {event: "START", want: corrupt},
		"a FINISH":            {event: "FINISH end", want: corrupt},
		"an event of no kind": {event: "NONE", want: corrupt},
		"a signal":            {before: "COMPLETE a,ERROR r 2", event: "SIGNAL", want: "r 3"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, s := context.Background(), boltStoreOf(t)
			run := Run{ID: "order-1", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			if _, err := s.Start(ctx, run, &fsmv1.StateEvent{
				Type: fsmv1.EventType_EVENT_TYPE_START, Id: run.ID, ResourceType: run.TypeName, Action: run.Action,
			}, &startRecord{Resource: []byte("{}"), Transitions: orderOf}); err != nil {
				t.Fatal(err)
			}
			if tc.before != "" {
				putEvents(t, s, run, strings.Split(tc.before, ",")...)
			}
			putEvents(t, s, run, tc.event)

			var r activeResource
			err := s.db.View(func(tx *bbolt.Tx) error {
				ae, err := activeEntry(tx, run)
				if err != nil {
					return err
				}
				if tc.canceled {
					ae.RequestedHalt = fsmv1.HaltKind_HALT_KIND_CANCELED
				}
				r, err = s.foldEvents(tx.Bucket(eventsBucket), ae)
				return err
			})
			if got := errors.Is(err, ErrRunRecordCorrupt); got != (tc.want == corrupt) || (err != nil) != got {
				t.Fatalf("read as %+v, %v, want %s", r, err, tc.want)
			}
			if err != nil {
				return
			}
			next := nextState(orderOf, r.completedTransitions, r.iterations)
			if r.fsmError.Err != nil {
				next = "end" // a halted run goes straight to it
			}
			got := "through"
			if next != "" {
				retries := uint64(0)
				if r.retried == next {
					retries = r.retryCount
				}
				got = fmt.Sprintf("%s %d", next, retries)
				if next == "end" && r.retried != next && r.retried != "" {
					got += fmt.Sprintf(" %s %d", r.retried, r.retryCount)
				}
			}
			if got != tc.want {
				t.Errorf("goes on at %q, want %q", got, tc.want)
			}
		})
	}
}

// TestResumeAt verifies the position that a record resumes at is one of the run's, or that of its end, whatever
// the record says, since its callers index by it.
func TestResumeAt(t *testing.T) {
	for name, tc := range map[string]struct {
		transitions, completed []string
		iterations             map[string]uint32
		want                   int
		corrupt                bool
	}{
		"nothing completed":             {transitions: orderOf},
		"no transitions":                {},
		"a step":                        {transitions: orderOf, completed: []string{"a"}, want: 1},
		"an iteration":                  {transitions: orderOf, completed: []string{"a", "r"}, iterations: map[string]uint32{"r": 1}, want: 1},
		"all of them":                   {transitions: orderOf, completed: orderOf, want: 4},
		"the end as an iteration":       {transitions: orderOf, completed: orderOf, iterations: map[string]uint32{"end": 1}, want: 3},
		"no step":                       {transitions: orderOf, completed: []string{"a", "x"}, corrupt: true},
		"an iteration of no step":       {transitions: orderOf, completed: []string{"x"}, iterations: map[string]uint32{"x": 1}, corrupt: true},
		"a step of a run that has none": {completed: []string{"a"}, corrupt: true},
		"no step, and then one it has":  {transitions: orderOf, completed: []string{"x", "a"}, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := resumeAt(tc.transitions, tc.completed, tc.iterations)
			if got != tc.want || errors.Is(err, ErrRunRecordCorrupt) != tc.corrupt {
				t.Fatalf("resumeAt = %d, %v, want %d, corrupt: %v", got, err, tc.want, tc.corrupt)
			}
			want := "" // for a caller that only lists the run
			if !tc.corrupt && tc.want < len(tc.transitions) {
				want = tc.transitions[tc.want]
			}
			if next := nextState(tc.transitions, tc.completed, tc.iterations); next != want {
				t.Errorf("nextState = %q, want %q", next, want)
			}
		})
	}
}

// TestCompleteOfNoStepIsNotResumed verifies a run whose record has a COMPLETE of a transition it was not started
// with does not execute, neither from its beginning nor at all, and breaks nothing else: other runs are resumed,
// listings answer, and a cancel ends it.
func TestCompleteOfNoStepIsNotResumed(t *testing.T) {
	for _, event := range []string{"COMPLETE x", "COMPLETE x 1"} {
		t.Run(event, func(t *testing.T) {
			ctx := context.Background()
			b := newBoltBackend(t)
			before, stop := b.newManager(map[string]int{"never": 0})
			faultAppends(before)
			start, _, _ := stagedFSM(t, before, &steps{})
			waiting := func(id string) ulid.ULID {
				version, err := start(ctx, id, NewRequest(&orderReq{}, &orderResp{}), WithQueue("never"))
				if err != nil {
					t.Fatal(err)
				}
				return version
			}
			version := waiting("order-1")
			run := pendingRun(t, before, version)
			putEvents(t, before.store.(*faultyBolt).boltStore, run, "COMPLETE first", event)
			stop()

			after, _ := b.newManager(map[string]int{"never": 1})
			faultAppends(after)
			ran := &steps{}
			start, resume, _ := stagedFSM(t, after, ran)
			if err := resume(ctx); !errors.Is(err, ErrRunRecordCorrupt) {
				t.Errorf("Resume = %v, want %v", err, ErrRunRecordCorrupt)
			}
			if _, err := after.store.ListActive(ctx); err != nil {
				t.Errorf("ListActive = %v", err)
			}
			time.Sleep(50 * time.Millisecond)
			if got := ran.all(); len(got) != 0 {
				t.Errorf("ran %q", got)
			}
			if err := after.Cancel(ctx, version, "operator"); err != nil {
				t.Errorf("Cancel = %v", err)
			}
			mustCancelError(t, waitFor(after, version), "operator", "Wait")
			sound, err := start(ctx, "order-2", NewRequest(&orderReq{}, &orderResp{}), WithQueue("never"))
			if err != nil {
				t.Fatal(err)
			}
			waitRun(t, after, sound)
		})
	}
}

// TestManifestOfNoStepIsNotResumed verifies the object backend neither executes a run whose manifest says that it
// completed a transition the run does not have, nor breaks on it: Resume reports the run and gives it back, and
// the listing answers for it and the others.
func TestManifestOfNoStepIsNotResumed(t *testing.T) {
	for name, damage := range map[string]func(*fsmv1.RunManifest){
		"a COMPLETE":     func(m *fsmv1.RunManifest) {},
		"an iteration":   func(m *fsmv1.RunManifest) { m.Iterations = map[string]uint32{"x": 1} },
		"no transitions": func(m *fsmv1.RunManifest) { m.Transitions = nil },
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			b := newObjectBackendWith(t, quietLeases)
			before, stop := b.newManager(map[string]int{"never": 0})
			faultAppends(before)
			start, _, _ := stagedFSM(t, before, &steps{})
			waiting := func(id string) ulid.ULID {
				version, err := start(ctx, id, NewRequest(&orderReq{}, &orderResp{}), WithQueue("never"))
				if err != nil {
					t.Fatal(err)
				}
				return version
			}
			damaged, sound := waiting("order-1"), waiting("order-2")
			s := before.store.(*faultyObject).objectStore
			if _, err := s.casManifest(ctx, damaged, func(m *fsmv1.RunManifest) error {
				m.Status, m.CompletedStates = fsmv1.RunState_RUN_STATE_RUNNING, []string{"first", "x"}
				damage(m)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			stop()

			after, _ := b.newManager(map[string]int{"never": 2})
			faultAppends(after)
			listed, err := after.store.ListActive(ctx)
			if err != nil || len(listed) != 2 {
				t.Fatalf("ListActive = %d runs, %v, want both", len(listed), err)
			}
			for _, run := range listed {
				if want := map[ulid.ULID]string{damaged: "", sound: "first"}[run.StartVersion]; run.CurrentState != want {
					t.Errorf("run %s is listed in %q, want %q", run.ID, run.CurrentState, want)
				}
			}
			ran := &steps{}
			_, resume, _ := stagedFSM(t, after, ran)
			if err := resume(ctx); !errors.Is(err, ErrRunRecordCorrupt) {
				t.Errorf("Resume = %v, want %v", err, ErrRunRecordCorrupt)
			}
			waitRun(t, after, sound)
			if _, running := after.executing(damaged); running {
				t.Error("the run executes")
			}
			taken := after.store.(*faultyObject).objectStore
			eventually(t, 5*time.Second, func() bool {
				return !owns(taken, damaged) && mustManifest(t, taken, damaged).GetOwnerNode() == ""
			}, "the node keeps a run that it does not execute")
			if got := ran.all(); len(got) > 0 && got[0] != "first" || strings.Count(strings.Join(got, ","), "first") != 1 {
				t.Errorf("ran %q, want the other run once", got)
			}

			// Whatever it did, a canceled run has only its end left. Another node takes it, since this one failed to.
			if err := after.Cancel(ctx, damaged, "operator"); err != nil {
				t.Errorf("Cancel = %v", err)
			}
			another, _ := b.newManager(map[string]int{"never": 2})
			faultAppends(another)
			ended := &steps{}
			_, resume, _ = stagedFSM(t, another, ended)
			if err := resume(ctx); err != nil {
				t.Errorf("Resume of the canceled run = %v", err)
			}
			mustCancelError(t, waitFor(another, damaged), "operator", "Wait")
			if got := ended.all(); len(got) != 1 || got[0] != "finalizer" {
				t.Errorf("ran %q of the canceled run, want its finalizers", got)
			}
		})
	}
}
