package fsm

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/trace/noop"
)

var (
	sequenceSeed  = flag.Uint64("sequence.seed", 0, "run the one sequence of calls that this seed gives")
	sequenceFresh = flag.Int("sequence.fresh", 20, "how many sequences to run with seeds of their own, besides the fixed ones")
)

const (
	sequenceSeeds = 400
	sequenceCalls = 80
	sequenceSteps = 2 // the transitions of a run, before its end
)

// call is one step of a sequence. pick says of what: of the runs, dispatches or values it could be of. One that
// could be of nothing is passed over, so a sequence with calls taken out is still one.
type call struct {
	op   string
	pick int
}

// sequenceOps are the calls that a sequence is drawn from, some more often than others.
var sequenceOps = []string{
	"start", "resume", "resume", "dispatch", "dispatch", "dispatch", "complete", "fail", "give up", "finish",
	"cancel", "cancel fails", "signal", "restart",
}

// resumesAt says where a run goes on. Which step the failed attempts are of matters only if there are some.
func resumesAt(version ulid.ULID, ended []string, retry uint64, of string) string {
	if retry == 0 {
		return fmt.Sprintf("%d: ended %v", version.Time(), ended)
	}
	return fmt.Sprintf("%d: ended %v, %s at retry %d", version.Time(), ended, of, retry)
}

func drawSequence(seed uint64) []call {
	rnd := rand.New(rand.NewPCG(seed, 0))
	calls := make([]call, sequenceCalls)
	for i := range calls {
		calls[i] = call{op: sequenceOps[rnd.IntN(len(sequenceOps))], pick: rnd.IntN(12)}
	}
	return calls
}

// expected is what has to be known of a run. It is the model: written from what is promised of a run, with nothing of
// how the store keeps it.
type expected struct {
	run      Run
	live     bool   // started, and not finished
	ends     int    // transitions recorded as ended
	retry    uint64 // the attempts of the transition it is in that failed
	moves    int    // what was recorded since its start: ends and failed attempts
	signals  []string
	canceled bool // a cancel was accepted, or is the outcome

	// In this process.
	known     int  // the dispatches that hold the run: with none, Cancel does not know it
	started   bool // it has executed, or its record says so
	settling  bool // a cancel took it before it started, and its FINISH is not recorded
	executing *sequenceDispatch
}

// sequenceDispatch waits for its turn with what the record said when it was made.
type sequenceDispatch struct {
	of     *expected
	run    Run
	moves  int
	waited bool // it came by a Resume, so the run is asked for a cancel
	halted bool
}

// sequence runs calls on a BoltDB store and on the model at once.
type sequence struct {
	t     *testing.T
	s     *boltStore
	dir   string
	clock int
	runs  []*expected
	queue []*sequenceDispatch
	done  []string
	wrong func(*sequence, call) // a mistake put into the model, for the test of the test
}

func (q *sequence) open() {
	q.t.Helper()
	s, err := newStore(slog.New(slog.DiscardHandler), noop.NewTracerProvider().Tracer(""), q.dir)
	if err != nil {
		q.t.Fatal(err)
	}
	s.versions.setClock(func() uint64 { return uint64(q.clock) })
	q.s = s
}

func pickOf[T any](of []T, pick int) (one T, ok bool) {
	if len(of) == 0 {
		return one, false
	}
	return of[pick%len(of)], true
}

// pickRun picks a run that may be the call's.
func (q *sequence) pickRun(pick int, may func(*expected) bool) *expected {
	var of []*expected
	for _, e := range q.runs {
		if may(e) {
			of = append(of, e)
		}
	}
	e, _ := pickOf(of, pick)
	return e
}

func (q *sequence) event(e *expected, kind fsmv1.EventType) *fsmv1.StateEvent {
	return &fsmv1.StateEvent{
		Type: kind, Id: e.run.ID, ResourceType: e.run.TypeName, Action: e.run.Action, State: sequenceStates[e.ends],
	}
}

var sequenceStates = []string{"first", "second", "done"}

// answer names what the store said.
func answer(err error) string {
	switch {
	case err == nil:
		return "ok"
	case isA[*AlreadyRunningError](err):
		return "already running"
	case errors.Is(err, errRunSettled):
		return "settled"
	case errors.Is(err, errDispatchStale):
		return "stale"
	case errors.Is(err, ErrFsmNotFound):
		return "not found"
	}
	return err.Error()
}

// do runs one call, and returns how the store's answer differs from the model's, or "".
func (q *sequence) do(c call) (diff string) {
	ctx := context.Background()
	q.clock++
	did := func(e *expected, format string, args ...any) {
		name := c.op
		if e != nil {
			name += fmt.Sprintf(" run %d", slices.Index(q.runs, e)+1)
		}
		q.done = append(q.done, name+fmt.Sprintf(format, args...))
	}
	got, want := "ok", "ok"
	switch c.op {
	case "start":
		if len(q.runs) == 4 {
			return ""
		}
		id, action := []string{"a", "a#deploy", "b"}[c.pick%3], []string{"deploy", "deploy", "deploy", "undo"}[c.pick/3]
		e := &expected{live: true, known: 1, run: Run{
			ID: id, Action: action, TypeName: "orderReq", StartVersion: ulid.MustNew(uint64(len(q.runs)+1), nil),
		}}
		if q.pickRun(0, func(o *expected) bool { return o.live && o.run.ID == id && o.run.Action == action }) != nil {
			want = "already running"
		}
		_, err := q.s.Start(ctx, e.run, q.event(e, fsmv1.EventType_EVENT_TYPE_START), &startRecord{
			Resource: []byte("{}"), Transitions: sequenceStates,
		})
		got = answer(err)
		if want == "ok" {
			q.runs = append(q.runs, e)
			q.queue = append(q.queue, &sequenceDispatch{of: e, run: e.run})
			did(e, " (%s, %s)", id, action)
		} else {
			did(nil, " (%s, %s)", id, action)
		}

	case "resume": // of every live run of one action. The first may be one it cannot decode
		action, forget := []string{"deploy", "undo"}[c.pick%2], c.pick%4 == 3
		did(nil, " %s, forgetting the first: %t", action, forget)
		found, err := q.s.Active(ctx, fsmKey{typeName: "orderReq", action: action})
		if err != nil {
			return err.Error()
		}
		slices.SortFunc(found, func(a, b *activeResource) int { return a.version.Compare(b.version) })
		var has, wants []string
		read := map[ulid.ULID]int{}
		for _, r := range found {
			read[r.version] = r.progress
			has = append(has, resumesAt(r.version, r.completedTransitions, r.retryCount, r.retried))
		}
		for _, e := range q.runs {
			if !e.live || e.run.Action != action {
				continue
			}
			if e.known == 0 {
				e.started = e.moves > 0 || e.canceled
			}
			e.known++
			if len(wants) == 0 && forget {
				if err := q.s.ForgetRun(e.run); err != nil {
					return err.Error()
				}
				if !e.settling {
					e.known--
				}
			} else {
				run := e.run
				run.progress = read[run.StartVersion] // as resumeOne takes it over
				q.queue = append(q.queue, &sequenceDispatch{of: e, run: run, moves: e.moves, waited: true})
			}
			wants = append(wants, resumesAt(e.run.StartVersion, sequenceStates[:e.ends], e.retry, sequenceStates[e.ends]))
		}
		got, want = strings.Join(has, "; "), strings.Join(wants, "; ")

	case "dispatch": // the turn of one that waits has come
		d, ok := pickOf(q.queue, c.pick)
		if !ok {
			return ""
		}
		q.queue = slices.DeleteFunc(q.queue, func(o *sequenceDispatch) bool { return o == d })
		e := d.of
		if e.executing != nil {
			did(e, ", which executes already")
			return "" // register refuses it, and the store is not asked
		}
		did(e, " made after %d recorded events", d.moves)
		switch {
		case !e.live || e.settling:
			want = "settled"
		case d.moves != e.moves:
			want = "stale"
		}
		if got = answer(q.s.SetRunning(ctx, d.run)); got != "ok" || want != "ok" {
			break
		}
		e.executing, e.started, e.known = d, true, max(e.known, 1)
		if !d.waited || e.ends == sequenceSteps {
			break
		}
		if d.halted = e.canceled; d.halted {
			want = "canceled"
		}
		cancel, err := q.s.recordedCancel(ctx, d.run)
		if got = answer(err); cancel != nil {
			got = "canceled"
		}

	case "complete", "fail":
		e := q.pickRun(c.pick, func(e *expected) bool {
			return e.executing != nil && !e.executing.halted && e.ends < sequenceSteps
		})
		if e == nil {
			return ""
		}
		did(e, "")
		event := q.event(e, fsmv1.EventType_EVENT_TYPE_COMPLETE)
		if c.op == "fail" {
			event = q.event(e, fsmv1.EventType_EVENT_TYPE_ERROR)
			event.RetryCount = e.retry
			e.retry++
		} else {
			e.ends, e.retry = e.ends+1, 0
			if len(e.signals) > 0 { // the transition received one
				event.ConsumedSignals, e.signals = e.signals[:1], e.signals[1:]
			}
		}
		e.moves++
		_, err := q.s.Append(ctx, e.run, event)
		got = answer(err)

	case "give up": // storage refused what the execution recorded
		e := q.pickRun(c.pick, func(e *expected) bool { return e.executing != nil })
		if e == nil {
			return ""
		}
		did(e, "")
		e.executing = nil

	case "finish":
		e := q.pickRun(c.pick, func(e *expected) bool {
			return e.executing != nil && (e.executing.halted || e.ends == sequenceSteps)
		})
		if e == nil {
			return ""
		}
		did(e, "")
		run := e.run
		if e.executing.halted {
			run.fsmErr = RunErr{Err: halt(&CancelError{Reason: "operator"}), State: sequenceStates[e.ends]}
		}
		e.live, e.canceled, e.executing, e.signals = false, e.executing.halted, nil, nil
		_, err := q.s.Append(ctx, run, finishEvent(run, "done"))
		got = answer(err)

	case "cancel", "cancel fails": // where it fails, the run is taken and its FINISH is not recorded
		e, ok := pickOf(q.runs, c.pick)
		if !ok || c.op == "cancel fails" && (!e.live || e.known == 0 || e.started || e.settling) {
			return ""
		}
		did(e, "")
		cause := &CancelError{Reason: "operator"}
		if c.op == "cancel fails" {
			_, err := q.s.takePending(e.run.StartVersion, RunErr{Err: halt(cause), State: cancelBeforeExecState})
			got, e.settling = answer(err), true
			break
		}
		switch {
		case !e.live || e.known == 0:
			want = "not found"
		case e.settling || !e.started:
			e.live, e.canceled, e.settling, e.signals = false, true, false, nil
		default:
			e.canceled = true
			if e.executing != nil && e.ends < sequenceSteps {
				e.executing.halted = true // its context has ended
			}
		}
		_, err := q.s.requestCancel(ctx, e.run.StartVersion, cause)
		got = answer(err)

	case "signal":
		e, ok := pickOf(q.runs, c.pick)
		if !ok {
			return ""
		}
		id := fmt.Sprintf("signal-%02d", len(q.done))
		did(e, "")
		if !e.live {
			want = "not found"
		} else {
			e.signals = append(e.signals, id)
		}
		got = answer(q.s.recordSignal(ctx, e.run, &fsmv1.Signal{Id: id, Name: "go"}))

	case "restart": // and the clock may have been set in between
		by := []int{-1000, 0, 1000}[c.pick%3]
		did(nil, ", the clock set by %d ms", by)
		if err := q.s.Close(); err != nil {
			q.t.Fatal(err)
		}
		q.clock += by
		q.queue = nil
		for _, e := range q.runs {
			e.known, e.started, e.settling, e.executing = 0, false, false, nil
		}
		q.open()
	}
	if q.wrong != nil {
		q.wrong(q, c)
	}
	if got != want {
		return fmt.Sprintf("answered %q, want %q", got, want)
	}
	return q.compare(ctx)
}

// compare holds the record of every run to the model.
func (q *sequence) compare(ctx context.Context) string {
	for i, e := range q.runs {
		live, err := q.s.active(e.run)
		if err != nil {
			return err.Error()
		}
		signals, err := q.s.pendingSignalIDs(ctx, e.run.StartVersion)
		if err != nil {
			return err.Error()
		}
		if live != e.live || !slices.Equal(signals, e.signals) {
			return fmt.Sprintf("run %d: unfinished %t with signals %q, want %t with %q", i+1, live, signals, e.live, e.signals)
		}
		if live {
			continue
		}
		outcome, err := q.s.recordedOutcome(ctx, e.run.StartVersion)
		if err != nil {
			return err.Error()
		}
		if canceled := isA[*CancelError](outcome.Err); canceled != e.canceled {
			return fmt.Sprintf("run %d: ended with %v, want canceled %t", i+1, outcome.Err, e.canceled)
		}
	}
	return ""
}

// runSequence returns the calls up to the first difference, and that, or "".
func runSequence(t *testing.T, calls []call, wrong func(*sequence, call)) (done []string, diff string) {
	t.Helper()
	q := &sequence{t: t, dir: t.TempDir(), clock: 1_000_000, wrong: wrong}
	q.open()
	defer func() { q.s.Close() }()
	for _, c := range calls {
		if diff := q.do(c); diff != "" {
			return q.done, diff
		}
	}
	return q.done, ""
}

// shrink takes out calls, and lowers what they pick, for as long as the sequence still differs.
func shrink(t *testing.T, calls []call, wrong func(*sequence, call)) []call {
	t.Helper()
	differs := func(calls []call) bool {
		_, diff := runSequence(t, calls, wrong)
		return diff != ""
	}
	for smaller := true; smaller; {
		smaller = false
		for i := len(calls) - 1; i >= 0; i-- {
			if without := slices.Delete(slices.Clone(calls), i, i+1); differs(without) {
				calls, smaller = without, true
				continue
			}
			for pick := range calls[i].pick {
				lower := slices.Clone(calls)
				if lower[i].pick = pick; differs(lower) {
					calls, smaller = lower, true
					break
				}
			}
		}
	}
	return calls
}

// firstDifference runs the sequences of the seeds, and reports the first that differs, as short as it gets.
func firstDifference(t *testing.T, seeds []uint64, wrong func(*sequence, call)) (seed uint64, report string) {
	t.Helper()
	for _, seed := range seeds {
		calls := drawSequence(seed)
		if _, diff := runSequence(t, calls, wrong); diff == "" {
			continue
		}
		done, diff := runSequence(t, shrink(t, calls, wrong), wrong)
		return seed, fmt.Sprintf("seed %d:\n  %s\n%s", seed, strings.Join(done, "\n  "), diff)
	}
	return 0, ""
}

func fixedSeeds(n int) []uint64 {
	seeds := make([]uint64, n)
	for i := range seeds {
		seeds[i] = uint64(i + 1)
	}
	return seeds
}

// TestBoltSequences runs drawn sequences of calls on a BoltDB store, and holds each answer, and the record of every
// run after it, to a model of what is promised. The seeds are fixed but for the last few, which are new each time.
//
// It is of BoltDB alone. A node of the object backend goes by leases, and what goes wrong there does between the
// requests of two calls and not between calls.
func TestBoltSequences(t *testing.T) {
	try := func(seeds []uint64) func(*testing.T) {
		return func(t *testing.T) {
			t.Parallel()
			if seed, report := firstDifference(t, seeds, nil); report != "" {
				t.Errorf("%s\nrun it again: go test -run '^TestBoltSequences$' -sequence.seed %d .", report, seed)
			}
		}
	}
	if *sequenceSeed != 0 {
		t.Run("seed", try([]uint64{*sequenceSeed}))
		return
	}
	for chunk := range slices.Chunk(fixedSeeds(sequenceSeeds), 100) {
		t.Run(fmt.Sprintf("seeds from %d", chunk[0]), try(chunk))
	}
	fresh := make([]uint64, *sequenceFresh)
	for i := range fresh {
		fresh[i] = rand.Uint64()
	}
	t.Run("new seeds", try(fresh))
}

// TestBoltSequencesFindAWrongModel verifies a mistake in the model does not agree with the store: each has to be
// reported.
func TestBoltSequencesFindAWrongModel(t *testing.T) {
	last := func(q *sequence) *expected { return q.runs[len(q.runs)-1] }
	for name, wrong := range map[string]func(*sequence, call){
		"an end is counted twice": func(q *sequence, c call) {
			if c.op == "complete" && len(q.runs) > 0 && last(q).ends == 1 {
				last(q).ends++
			}
		},
		"a signal is kept past the finish": func(q *sequence, c call) {
			if c.op == "finish" && len(q.runs) > 0 && !last(q).live {
				last(q).signals = []string{"kept"}
			}
		},
		"a restart forgets a cancel": func(q *sequence, c call) {
			for _, e := range q.runs {
				e.canceled = e.canceled && (c.op != "restart" || !e.live)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, report := firstDifference(t, fixedSeeds(sequenceSeeds), wrong); report == "" {
				t.Errorf("no sequence shows it in %d", sequenceSeeds)
			}
		})
	}
}
