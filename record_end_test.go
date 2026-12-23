package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	"github.com/aws/smithy-go"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/protobuf/proto"
)

var errStorageDown = errors.New("storage did not answer")

// appendFaults stands between a Manager and its store's Append. refuse is asked before the event is
// passed on, lose once it is recorded: what they return is the answer.
type appendFaults struct {
	mu           sync.Mutex
	refuse, lose func(*fsmv1.StateEvent) error
	asked        []string
}

func (f *appendFaults) set(refuse, lose func(*fsmv1.StateEvent) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refuse, f.lose = refuse, lose
}

func (f *appendFaults) through(store appender, ctx context.Context, run Run, event *fsmv1.StateEvent) (ulid.ULID, error) {
	f.mu.Lock()
	f.asked = append(f.asked, eventName(event))
	refuse, lose := f.refuse, f.lose
	f.mu.Unlock()

	if refuse != nil {
		if err := refuse(event); err != nil {
			return ulid.ULID{}, err
		}
	}
	version, err := store.Append(ctx, run, event)
	if err == nil && lose != nil {
		err = lose(event)
	}
	return version, err
}

// times counts the appends asked for the named event.
func (f *appendFaults) times(name string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, asked := range f.asked {
		if asked == name {
			n++
		}
	}
	return n
}

// eventName names an event by type, state and iterations: "COMPLETE stage 2".
func eventName(event *fsmv1.StateEvent) string {
	name := strings.TrimPrefix(event.GetType().String(), "EVENT_TYPE_") + " " + event.GetState()
	if n := event.GetIterationsCompleted(); n > 0 {
		name += fmt.Sprintf(" %d", n)
	}
	return name
}

type faultyBolt struct {
	*boltStore
	faults *appendFaults
}

func (s *faultyBolt) Append(ctx context.Context, run Run, event *fsmv1.StateEvent) (ulid.ULID, error) {
	return s.faults.through(s.boltStore, ctx, run, event)
}

type faultyObject struct {
	*objectStore
	faults *appendFaults
}

func (s *faultyObject) Append(ctx context.Context, run Run, event *fsmv1.StateEvent) (ulid.ULID, error) {
	return s.faults.through(s.objectStore, ctx, run, event)
}

// faultAppends puts faults in front of the manager's store. Call it before an FSM is built.
func faultAppends(m *Manager) *appendFaults {
	faults := &appendFaults{}
	switch s := m.store.(type) {
	case *boltStore:
		m.store = &faultyBolt{boltStore: s, faults: faults}
	case *objectStore:
		m.store = &faultyObject{objectStore: s, faults: faults}
	}
	return faults
}

// named answers err for the named event for as long as it is asked.
func named(name string, err error) func(*fsmv1.StateEvent) error {
	return func(event *fsmv1.StateEvent) error {
		if eventName(event) != name {
			return nil
		}
		return err
	}
}

// eventsOf is what the store recorded of the run, in order.
func eventsOf(t *testing.T, m *Manager, run Run) []string {
	t.Helper()
	var names []string
	switch s := m.store.(type) {
	case *faultyObject:
		events, err := s.listRunEvents(context.Background(), run.ID, run.Action, run.StartVersion)
		if err != nil {
			t.Errorf("list the run's events: %v", err)
		}
		for _, event := range events {
			names = append(names, eventName(event))
		}
		names = withoutSignals(names)
		if got := mustManifest(t, s.objectStore, run.StartVersion).GetEventCount(); int(got) != len(names) {
			t.Errorf("the manifest counts %d events, %d are recorded: %q", got, len(names), names)
		}
	case *faultyBolt:
		prefix := strings.Join([]string{run.ID, run.Action, run.StartVersion.String()}, string(keySeparator)) + string(keySeparator)
		err := s.db.View(func(tx *bbolt.Tx) error {
			return tx.Bucket(eventsBucket).ForEach(func(k, v []byte) error {
				if !strings.HasPrefix(string(k), prefix) {
					return nil
				}
				event := &fsmv1.StateEvent{}
				if err := proto.Unmarshal(v, event); err != nil {
					return err
				}
				names = append(names, eventName(event))
				return nil
			})
		})
		if err != nil {
			t.Errorf("read the run's events: %v", err)
		}
	default:
		t.Fatalf("no faults on %T", s)
	}
	return withoutSignals(names)
}

// withoutSignals leaves out the events of signals, which are their senders' to write: the manifest does
// not count them.
func withoutSignals(names []string) []string {
	return slices.DeleteFunc(names, func(name string) bool { return strings.HasPrefix(name, "SIGNAL") })
}

// steps is the order in which a run's bodies and finalizers ran.
type steps struct {
	mu  sync.Mutex
	ran []string
}

func (s *steps) add(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ran = append(s.ran, name)
}

func (s *steps) all() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ran)
}

// stagedFSM registers first, a stage of two iterations, last and a finalizer, each noting that it ran.
// The finalizer passes on what is recorded when it starts.
func stagedFSM(t *testing.T, m *Manager, ran *steps) (Start[orderReq, orderResp], Resume, <-chan []string) {
	t.Helper()
	recorded := make(chan []string, 4)
	body := func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		run := req.Run()
		name := run.CurrentState
		if name == "stage" {
			name = fmt.Sprintf("stage %d", run.Iteration+1)
		}
		ran.add(name)
		return NewResponse(&orderResp{Status: name}), nil
	}
	start, resume, err := m.Register[orderReq, orderResp]("record-end").
		Start("first", body).
		To("stage", body, RepeatWhile(fewerThan(2))).
		To("last", body).
		End("done", WithFinalizers(func(_ context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			ran.add("finalizer")
			recorded <- eventsOf(t, m, req.Run())
		})).
		Build(context.Background())
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	return start, resume, recorded
}

func startStaged(t *testing.T, start Start[orderReq, orderResp]) ulid.ULID {
	t.Helper()
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	return version
}

var (
	allSteps  = []string{"first", "stage 1", "stage 2", "last", "finalizer"}
	allEvents = []string{"START first", "COMPLETE first", "COMPLETE stage 1", "COMPLETE stage 2", "COMPLETE stage", "COMPLETE last"}
)

// TestNothingFollowsAnUnrecordedComplete verifies that while a transition's COMPLETE cannot be
// recorded, nothing after it starts: not the next transition, the next iteration, or the finisher.
// Once it can be, the run goes on with a whole record, and no body has run twice.
func TestNothingFollowsAnUnrecordedComplete(t *testing.T) {
	runBackends(t, testNothingFollowsAnUnrecordedComplete)
}

func testNothingFollowsAnUnrecordedComplete(t *testing.T, b *backend) {
	for _, tc := range []struct {
		lost string // the event that is not recorded
		ran  int    // how many of allSteps have run by then
	}{
		{lost: "COMPLETE first", ran: 1},
		{lost: "COMPLETE stage 1", ran: 2},
		{lost: "COMPLETE stage 2", ran: 3},
		{lost: "COMPLETE stage", ran: 3},
		{lost: "COMPLETE last", ran: 4},
	} {
		t.Run(tc.lost, func(t *testing.T) {
			each := *b
			each.t = t
			m, stop := each.newManager(nil)
			defer stop()
			faults := faultAppends(m)
			faults.set(named(tc.lost, errStorageDown), nil)
			ran := &steps{}
			start, _, recorded := stagedFSM(t, m, ran)
			version := startStaged(t, start)

			eventually(t, 10*time.Second, func() bool { return faults.times(tc.lost) >= 3 || slices.Contains(ran.all(), "finalizer") },
				"the append was not tried again")
			if got, want := ran.all(), allSteps[:tc.ran]; !slices.Equal(got, want) {
				t.Fatalf("with %q unrecorded %q ran, want %q", tc.lost, got, want)
			}

			faults.set(nil, nil)
			waitRun(t, m, version)
			if got := ran.all(); !slices.Equal(got, allSteps) {
				t.Errorf("ran %q, want %q", got, allSteps)
			}
			if got := within(t, recorded, time.Second, "the finalizer"); !slices.Equal(got, allEvents) {
				t.Errorf("recorded %q, want %q", got, allEvents)
			}
			if got, err := m.RunResult(context.Background(), version); err != nil || string(got) != `{"Status":"last"}` {
				t.Errorf("RunResult = %q, %v", got, err)
			}
		})
	}
}

// TestLostAnswerRecordsOneComplete verifies that a COMPLETE whose append was recorded and not answered,
// twice over, is in the record once, with its iteration counted once and its signal consumed once.
func TestLostAnswerRecordsOneComplete(t *testing.T) {
	runBackends(t, testLostAnswerRecordsOneComplete)
}

func testLostAnswerRecordsOneComplete(t *testing.T, b *backend) {
	ctx := context.Background()
	m, _ := b.newManager(nil)
	faults := faultAppends(m)
	answers := map[string]int{}
	faults.set(nil, func(event *fsmv1.StateEvent) error {
		if event.GetType() != fsmv1.EventType_EVENT_TYPE_COMPLETE {
			return nil
		}
		if answers[eventName(event)]++; answers[eventName(event)] <= 2 {
			return errStorageDown
		}
		return nil
	})

	ran := &steps{}
	recorded := make(chan []string, 1)
	consumed := make(chan []string, 1)
	start, _, err := m.Register[orderReq, orderResp]("record-end").
		Start("first", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran.add("first")
			select {
			case s := <-testAdvance.Receive(req):
				return nil, noteSignal(ran, s.ID)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}).
		To("stage", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran.add(fmt.Sprintf("stage %d", req.Run().Iteration+1))
			if !noSignal(testAdvance.Receive(req)) {
				t.Error("a consumed signal was offered again")
			}
			return nil, nil
		}, RepeatWhile(fewerThan(2))).
		End("done", acceptTestSignals(), WithFinalizers(func(_ context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			recorded <- eventsOf(t, m, req.Run())
			var ids []string
			if s, ok := m.store.(*faultyObject); ok {
				ids = mustManifest(t, s.objectStore, req.Run().StartVersion).GetConsumedSignals()
			}
			consumed <- ids
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version := startStaged(t, start)
	id, err := testAdvance.Send(ctx, m, version, &command{})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	waitRun(t, m, version)

	want := []string{"START first", "COMPLETE first", "COMPLETE stage 1", "COMPLETE stage 2", "COMPLETE stage"}
	if got := within(t, recorded, time.Second, "the finalizer"); !slices.Equal(got, want) {
		t.Errorf("recorded %q, want %q", got, want)
	}
	if got, want := ran.all(), []string{"first", "signal " + id.String(), "stage 1", "stage 2"}; !slices.Equal(got, want) {
		t.Errorf("ran %q, want %q", got, want)
	}
	if ids := within(t, consumed, time.Second, "the consumed signals"); len(ids) > 1 {
		t.Errorf("the manifest names the signal %d times: %q", len(ids), ids)
	}
	if n := faults.times("COMPLETE first"); n != 3 {
		t.Errorf("the COMPLETE was appended %d times, want 3", n)
	}
}

func noteSignal(ran *steps, id ulid.ULID) error {
	ran.add("signal " + id.String())
	return nil
}

// TestSignalStaysWithTheTransitionBeingRecorded verifies a signal is consumed by the COMPLETE that
// records its receipt and not before, so a run stopped while that is being retried receives it again.
func TestSignalStaysWithTheTransitionBeingRecorded(t *testing.T) {
	runBackends(t, testSignalStaysWithTheTransitionBeingRecorded)
}

func testSignalStaysWithTheTransitionBeingRecorded(t *testing.T, b *backend) {
	ctx := context.Background()
	received := make(chan ulid.ULID, 4)
	register := func(m *Manager) (Start[orderReq, orderResp], Resume) {
		start, resume, err := m.Register[orderReq, orderResp]("record-end").
			Start("first", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				select {
				case s := <-testAdvance.Receive(req):
					received <- s.ID
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}).
			End("done", acceptTestSignals()).
			Build(ctx)
		if err != nil {
			t.Fatalf("failed to build FSM: %v", err)
		}
		return start, resume
	}

	m1, stop := b.newManager(nil)
	faults := faultAppends(m1)
	faults.set(named("COMPLETE first", errStorageDown), nil)
	start, _ := register(m1)
	version := startStaged(t, start)
	id, err := testAdvance.Send(ctx, m1, version, &command{})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	eventually(t, 10*time.Second, func() bool { return faults.times("COMPLETE first") >= 3 }, "the append was not tried again")
	if n := len(received); n != 1 {
		t.Errorf("the signal was received %d times while its COMPLETE was retried, want once", n)
	}
	stop()

	m2, _ := b.newManager(nil)
	_, resume := register(m2)
	if err := resume(ctx); err != nil {
		t.Fatalf("resume: %v", err)
	}
	waitRun(t, m2, version)
	for range 2 {
		if got := within(t, received, time.Second, "the signal"); got != id {
			t.Errorf("received %s, want %s", got, id)
		}
	}
}

// TestShutdownWhileRecording verifies a shutdown does not wait for storage that is not answering, and
// leaves the run to a resume, which executes the one unrecorded transition again.
func TestShutdownWhileRecording(t *testing.T) { runBackends(t, testShutdownWhileRecording) }

func testShutdownWhileRecording(t *testing.T, b *backend) {
	m1, stop := b.newManager(nil)
	faults := faultAppends(m1)
	faults.set(named("COMPLETE stage 1", errStorageDown), nil)
	ran := &steps{}
	start, _, _ := stagedFSM(t, m1, ran)
	version := startStaged(t, start)
	// Late enough that the next attempt is some way off.
	eventually(t, 10*time.Second, func() bool { return faults.times("COMPLETE stage 1") >= 5 }, "the append was not tried again")

	began := time.Now()
	stop()
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("Shutdown took %s", took)
	}
	if _, busy := m1.executing(version); busy {
		t.Error("the run is still executing after Shutdown")
	}

	m2, _ := b.newManager(nil)
	faultAppends(m2)
	_, resume, recorded := stagedFSM(t, m2, ran)
	if err := resume(context.Background()); err != nil {
		t.Fatalf("resume: %v", err)
	}
	waitRun(t, m2, version)
	if got, want := ran.all(), []string{"first", "stage 1", "stage 1", "stage 2", "last", "finalizer"}; !slices.Equal(got, want) {
		t.Errorf("ran %q, want %q", got, want)
	}
	if got := within(t, recorded, time.Second, "the finalizer"); !slices.Equal(got, allEvents) {
		t.Errorf("recorded %q, want %q", got, allEvents)
	}
}

// TestCancelWhileRecording verifies an operator's cancel does not have the run forget a transition that
// did finish: its COMPLETE is recorded, then the finalizers run, and the run ends canceled.
func TestCancelWhileRecording(t *testing.T) { runBackends(t, testCancelWhileRecording) }

func testCancelWhileRecording(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	faults := faultAppends(m)
	faults.set(named("COMPLETE first", errStorageDown), nil)
	ran := &steps{}
	start, _, recorded := stagedFSM(t, m, ran)
	version := startStaged(t, start)
	eventually(t, 10*time.Second, func() bool { return faults.times("COMPLETE first") >= 2 }, "the append was not tried again")

	if err := m.Cancel(context.Background(), version, "stop"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	asked := faults.times("COMPLETE first")
	eventually(t, 10*time.Second, func() bool { return faults.times("COMPLETE first") >= asked+2 }, "the cancel ended the attempts")
	if got := ran.all(); !slices.Equal(got, []string{"first"}) {
		t.Errorf("ran %q before the COMPLETE was recorded", got)
	}
	faults.set(nil, nil)

	if err := waitFor(m, version); !isA[*CancelError](err) {
		t.Errorf("Wait = %v, want the cancel", err)
	}
	if got, want := ran.all(), []string{"first", "finalizer"}; !slices.Equal(got, want) {
		t.Errorf("ran %q, want %q", got, want)
	}
	if got, want := within(t, recorded, time.Second, "the finalizer"), allEvents[:2]; !slices.Equal(got, want) {
		t.Errorf("recorded %q, want %q", got, want)
	}
}

// TestRunIsGivenUpWhenNothingCanBeRecorded verifies a run whose transition's end cannot be recorded, nor
// a halt in its place, stops here with no outcome: nothing after the transition runs, its waiters go on
// waiting, and a resume may take the run at once.
func TestRunIsGivenUpWhenNothingCanBeRecorded(t *testing.T) {
	for name, tc := range map[string]struct {
		refusal error
		cancels int // how many CANCELs are appended in the COMPLETE's place
	}{
		"the store takes no writes": {refusal: bbolt.ErrDatabaseReadOnly},
		"the halt is refused too":   {refusal: bbolt.ErrValueTooLarge, cancels: 1},
	} {
		t.Run(name, func(t *testing.T) {
			runBackends(t, func(t *testing.T, b *backend) { testRunIsGivenUp(t, b, tc.refusal, tc.cancels) })
		})
	}
}

func testRunIsGivenUp(t *testing.T, b *backend, refusal error, cancels int) {
	m1, stop := b.newManager(nil)
	faults := faultAppends(m1)
	faults.set(func(event *fsmv1.StateEvent) error {
		if event.GetState() != "first" {
			return nil
		}
		return refusal
	}, nil)
	waited := make(chan error, 1)
	ran := &steps{}
	start, _, _ := stagedFSM(t, m1, ran)
	version := startStaged(t, start)
	eventually(t, 10*time.Second, func() bool {
		_, busy := m1.executing(version)
		return faults.times("COMPLETE first") > 0 && !busy
	}, "the run went on executing")
	if n := faults.times("COMPLETE first"); n != 1 {
		t.Errorf("the COMPLETE was appended %d times, want once", n)
	}
	if n := faults.times("CANCEL first"); n != cancels {
		t.Errorf("a CANCEL was appended %d times, want %d", n, cancels)
	}
	if got := ran.all(); !slices.Equal(got, []string{"first"}) {
		t.Errorf("ran %q", got)
	}
	if n := faults.times("FINISH done"); n != 0 {
		t.Errorf("%d FINISHes were appended", n)
	}
	// The run is unfinished, and whoever waits for it, a run that starts after it say, must not be
	// told that it is gone.
	waitCtx, cancel := context.WithCancel(context.Background())
	go func() { waited <- m1.Wait(waitCtx, version) }()
	select {
	case err := <-waited:
		t.Errorf("Wait = %v for a run that has not finished", err)
	case <-time.After(200 * time.Millisecond):
		cancel()
		<-waited
	}
	cancel()
	if s, ok := m1.store.(*faultyObject); ok {
		if owner := mustManifest(t, s.objectStore, version).GetOwnerNode(); owner != "" {
			t.Errorf("the run is still owned by %q, which is not executing it", owner)
		}
	}

	stop()
	m2, _ := b.newManager(nil)
	faultAppends(m2)
	_, resume, _ := stagedFSM(t, m2, ran)
	if err := resume(context.Background()); err != nil {
		t.Fatalf("resume: %v", err)
	}
	waitRun(t, m2, version)
	if got, want := ran.all(), append([]string{"first"}, allSteps...); !slices.Equal(got, want) {
		t.Errorf("ran %q, want %q", got, want)
	}
}

// TestRefusedResultHaltsTheRun verifies a transition whose result storage refuses for what it is ends the
// run with a typed error, on every node and after a restart: its body does not run again, its finalizers
// run, and what is recorded in the result's place claims no response, iteration or signal.
func TestRefusedResultHaltsTheRun(t *testing.T) { runBackends(t, testRefusedResultHaltsTheRun) }

func testRefusedResultHaltsTheRun(t *testing.T, b *backend) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	b.configureManager = func(cfg *Config) {
		cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	}
	m1, stop := b.newManager(nil)
	faults := faultAppends(m1)
	faults.set(func(event *fsmv1.StateEvent) error {
		if !strings.Contains(string(event.GetResponse()), "large") {
			return nil
		}
		return bbolt.ErrValueTooLarge
	}, nil)

	ran := &steps{}
	recorded := make(chan []string, 2)
	iterations := make(chan uint32, 2)
	start, _, err := m1.Register[orderReq, orderResp]("record-end").
		Start("first", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran.add("first")
			return NewResponse(&orderResp{Status: "small"}), nil
		}).
		To("stage", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran.add(fmt.Sprintf("stage %d", req.Run().Iteration+1))
			if req.Run().Iteration == 0 {
				return nil, nil
			}
			select {
			case <-testAdvance.Receive(req):
				return NewResponse(&orderResp{Status: "large"}), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}, RepeatWhile(fewerThan(2))).
		To("last", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran.add("last")
			return nil, nil
		}).
		End("done", acceptTestSignals(), WithFinalizers(func(_ context.Context, req *Request[orderReq, orderResp], runErr RunErr) {
			ran.add("finalizer")
			if !isA[*UnrecordableError](runErr.Err) || runErr.State != "stage" {
				t.Errorf("the finalizer was given %v in %q", runErr.Err, runErr.State)
			}
			recorded <- eventsOf(t, m1, req.Run())
			if s, ok := m1.store.(*faultyObject); ok {
				iterations <- mustManifest(t, s.objectStore, req.Run().StartVersion).GetIterations()["stage"]
				return
			}
			iterations <- 1
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version := startStaged(t, start)
	id, err := testAdvance.Send(ctx, m1, version, &command{})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	check := func(where string, m *Manager) {
		t.Helper()
		if err := waitFor(m, version); !isA[*UnrecordableError](err) || !strings.Contains(err.Error(), "value too large") {
			t.Errorf("%s: Wait = %T %v, want an UnrecordableError with storage's reason", where, err, err)
		}
		if got, err := m.RunResult(ctx, version); err != nil || string(got) != `{"Status":"small"}` {
			t.Errorf("%s: RunResult = %q, %v; want the last response that was recorded", where, got, err)
		}
		he, err := m.History(ctx, version)
		if err != nil {
			t.Fatalf("%s: History: %v", where, err)
		}
		last := he.GetLastEvent()
		if last.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_UNRECORDABLE || last.GetErrorState() != "stage" {
			t.Errorf("%s: finished as %v in %q", where, last.GetHaltKind(), last.GetErrorState())
		}
		if got := last.GetDiscardedSignals(); !slices.Equal(got, []string{id.String()}) {
			t.Errorf("%s: the FINISH lists %q as discarded, want the signal the handler received", where, got)
		}
	}
	check("where it ran", m1)
	eventually(t, 5*time.Second, func() bool {
		return counterValue(t, collect(t, reader), "fsm.run.completed", attrStatus, "unrecordable") == 1
	}, "the run was not counted as unrecordable")
	if got, want := ran.all(), []string{"first", "stage 1", "stage 2", "finalizer"}; !slices.Equal(got, want) {
		t.Errorf("ran %q, want %q", got, want)
	}
	if got, want := within(t, recorded, time.Second, "the finalizer"), []string{"START first", "COMPLETE first", "COMPLETE stage 1", "CANCEL stage"}; !slices.Equal(got, want) {
		t.Errorf("recorded %q, want %q", got, want)
	}
	if got := within(t, iterations, time.Second, "the iterations"); got != 1 {
		t.Errorf("%d iterations are counted, want the one that was recorded", got)
	}
	stop()

	b.configureManager = nil
	m2, _ := b.newManager(nil)
	check("after a restart", m2)
}

// TestAnotherRunsUnrecordableOutcomeHalts verifies a handler that returns the UnrecordableError of a run
// it waited for halts its own run: that outcome will not change, so there is nothing to try again for.
func TestAnotherRunsUnrecordableOutcomeHalts(t *testing.T) {
	runBackends(t, testAnotherRunsUnrecordableOutcomeHalts)
}

func testAnotherRunsUnrecordableOutcomeHalts(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	var ran atomic.Int32
	start, _, err := m.Register[orderReq, orderResp]("record-end").
		Start("first", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ran.Add(1)
			return nil, fmt.Errorf("child: %w", outcomeError(fsmv1.HaltKind_HALT_KIND_UNRECORDABLE, "refused"))
		}).
		End("done").
		Build(context.Background())
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	if err := waitFor(m, startStaged(t, start)); !isA[*UnrecordableError](err) {
		t.Errorf("Wait = %v, want the child's outcome", err)
	}
	if n := ran.Load(); n != 1 {
		t.Errorf("the handler ran %d times, want once", n)
	}
}

// TestManifestThatCannotBeWrittenEndsRecording verifies what a manifest no retry can get past does to a
// run that is holding for its COMPLETE: the run stops, and no goroutine waits on for it. Object backend
// only: BoltDB has no manifest.
func TestManifestThatCannotBeWrittenEndsRecording(t *testing.T) {
	for name, spoil := range map[string]func([]byte) []byte{
		"it does not decode": func([]byte) []byte { return []byte("not a manifest") },
		"it is of another storage generation": func(body []byte) []byte {
			manifest := &fsmv1.RunManifest{}
			if err := proto.Unmarshal(body, manifest); err != nil {
				t.Fatal(err)
			}
			manifest.Generation++
			body, err := proto.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			return body
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			m, _ := newObjectBackend(t).newManager(nil)
			faults := faultAppends(m)
			faults.set(named("COMPLETE first", errStorageDown), nil)
			ran := &steps{}
			start, _, _ := stagedFSM(t, m, ran)
			version := startStaged(t, start)
			eventually(t, 10*time.Second, func() bool { return faults.times("COMPLETE first") >= 2 }, "the append was not tried again")

			s := m.store.(*faultyObject).objectStore
			key := s.manifestKey(version)
			body, etag, err := s.getObject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.putIfMatch(ctx, key, spoil(body), etag); err != nil {
				t.Fatal(err)
			}
			faults.set(nil, nil)

			eventually(t, 10*time.Second, func() bool {
				_, busy := m.executing(version)
				return !busy
			}, "the run is still held")
			if got := ran.all(); !slices.Equal(got, []string{"first"}) {
				t.Errorf("ran %q", got)
			}
			if n := faults.times("CANCEL first"); n != 0 {
				t.Errorf("%d CANCELs were appended", n)
			}
		})
	}
}

// TestCancelEndsAnUnrecordableTransition verifies an operator can end a run whose transition's result
// can never be recorded: the cancel is recorded in its place, without the response, and the finalizers
// run.
func TestCancelEndsAnUnrecordableTransition(t *testing.T) {
	runBackends(t, testCancelEndsAnUnrecordableTransition)
}

func testCancelEndsAnUnrecordableTransition(t *testing.T, b *backend) {
	ctx := context.Background()
	m, _ := b.newManager(nil)
	faults := faultAppends(m)
	// As storage refuses an event for its size: whichever carries the response.
	faults.set(func(event *fsmv1.StateEvent) error {
		if event.GetResponse() == nil {
			return nil
		}
		return bbolt.ErrValueTooLarge
	}, nil)
	entered := make(chan struct{}, 1)
	recorded := make(chan []string, 1)
	start, _, err := m.Register[orderReq, orderResp]("record-end").
		Start("first", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			<-ctx.Done()
			return NewResponse(&orderResp{Status: "large"}), nil
		}).
		End("done", WithFinalizers(func(_ context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			recorded <- eventsOf(t, m, req.Run())
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version := startStaged(t, start)
	within(t, entered, 10*time.Second, "the transition")
	if err := m.Cancel(ctx, version, "stop"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if err := waitFor(m, version); !isA[*CancelError](err) {
		t.Fatalf("Wait = %v, want the cancel", err)
	}
	if got, want := within(t, recorded, time.Second, "the finalizer"), []string{"START first", "CANCEL first"}; !slices.Equal(got, want) {
		t.Errorf("recorded %q, want %q", got, want)
	}
	if got, err := m.RunResult(ctx, version); err != nil || got != nil {
		t.Errorf("RunResult = %q, %v; want none", got, err)
	}
}

// TestLostLeaseEndsRecording verifies a node that loses its registration while it cannot record a
// transition stops the run, without waiting for storage. Object backend only: BoltDB has no lease.
func TestLostLeaseEndsRecording(t *testing.T) {
	m, _ := newObjectBackend(t).newManager(nil)
	faults := faultAppends(m)
	faults.set(named("COMPLETE first", errStorageDown), nil)
	ran := &steps{}
	start, _, _ := stagedFSM(t, m, ran)
	version := startStaged(t, start)
	eventually(t, 10*time.Second, func() bool { return faults.times("COMPLETE first") >= 2 }, "the append was not tried again")

	loseRegistration(m.store.(*faultyObject).objectStore)
	eventually(t, 5*time.Second, func() bool {
		_, busy := m.executing(version)
		return !busy
	}, "the run went on without its lease")
	if got := ran.all(); !slices.Equal(got, []string{"first"}) {
		t.Errorf("ran %q", got)
	}
}

// TestRecordingRetriesAreReported verifies what an operator sees of a COMPLETE that was refused three
// times: one warning, one line once it is recorded, the rest at Debug, no error, and the metric.
func TestRecordingRetriesAreReported(t *testing.T) { runBackends(t, testRecordingRetriesAreReported) }

func testRecordingRetriesAreReported(t *testing.T, b *backend) {
	logs := &logCapture{}
	reader := sdkmetric.NewManualReader()
	b.configureManager = func(cfg *Config) {
		cfg.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	}
	m, stop := b.newManager(nil)
	faults := faultAppends(m)
	var refused atomic.Int32
	faults.set(func(event *fsmv1.StateEvent) error {
		if eventName(event) != "COMPLETE first" || refused.Add(1) > 3 {
			return nil
		}
		return errStorageDown
	}, nil)
	start, _, _ := stagedFSM(t, m, &steps{})
	waitRun(t, m, startStaged(t, start))
	metrics := collect(t, reader)
	stop()

	for _, want := range []struct {
		level, msg string
		n          int
	}{
		{"WARN", "failed to record the transition, holding the run until it is recorded", 1},
		{"DEBUG", "still failing to record the transition", 2},
		{"INFO", "transition recorded", 1},
	} {
		lines := linesWithMessage(logs.lines(), want.msg)
		if len(lines) != want.n {
			t.Errorf("%q was logged %d times, want %d", want.msg, len(lines), want.n)
		}
		for _, line := range lines {
			if !strings.Contains(line, "level="+want.level) || !strings.Contains(line, "order-1") {
				t.Errorf("want level %s and the run's identity: %s", want.level, line)
			}
		}
	}
	if got := counterValue(t, metrics, "fsm.transition.record.retries", attrState, "first"); got != 3 {
		t.Errorf("fsm.transition.record.retries = %d, want 3", got)
	}
}

// TestCompleteStorageRefusesHoldsTheRun is the same with the refusal storage's own: the bucket takes
// the COMPLETE's event and not the manifest write that records it. The store leaves the report to the
// caller that tries again.
func TestCompleteStorageRefusesHoldsTheRun(t *testing.T) {
	ctx := context.Background()
	bucket := fake.NewS3(t)
	logs := &logCapture{}
	cfg := &ObjectStorageConfig{Bucket: bucket.Bucket(), Client: bucket.Client(), WaitPollInterval: time.Millisecond, WaitPollMaxInterval: 10 * time.Millisecond}
	quietLeases(cfg)
	m, err := New(Config{ObjectStorage: cfg, NodeID: "node-1", Logger: slog.New(slog.NewTextHandler(logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Shutdown(5 * time.Second) })
	s := m.store.(*objectStore)

	var second atomic.Bool
	start, _, err := m.Register[orderReq, orderResp]("refused").
		Start("one", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			bucket.SetFailPut(s.manifestKey(req.Run().StartVersion))
			return NewResponse(&orderResp{Status: "first"}), nil
		}).
		To("two", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			second.Store(true)
			if got := mustManifest(t, s, req.Run().StartVersion); string(got.GetLatestResponse()) != `{"Status":"first"}` || !slices.Contains(got.GetCompletedStates(), "one") {
				t.Errorf("the second transition runs on a manifest without the first: %v", got)
			}
			return nil, nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	version := startStaged(t, start)
	const held = "failed to record the transition, holding the run until it is recorded"
	eventually(t, 20*time.Second, func() bool { return second.Load() || len(linesWithMessage(logs.lines(), held)) > 0 }, "the append did not fail")
	if second.Load() {
		t.Error("the run went on")
	}
	bucket.SetFailPut("")
	waitRun(t, m, version)

	if n := len(linesWithMessage(logs.lines(), held)); n != 1 {
		t.Errorf("the failure was logged %d times, want once", n)
	}
	if lines := linesWithMessage(logs.lines(), "failed to append event"); len(lines) != 0 {
		t.Errorf("the store reported it too: %q", lines)
	}
	events, err := s.listRunEvents(ctx, "order-1", "refused", version)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustManifest(t, s, version).GetEventCount(); int(got) != len(events) {
		t.Errorf("the manifest counts %d events, %d are recorded", got, len(events))
	}
}

func TestClassifyAppend(t *testing.T) {
	status := func(code int) error {
		return fmt.Errorf("put object: %w", &statusError{code})
	}
	_, unmarshalable := proto.Marshal(&fsmv1.StateEvent{State: "\xff"})
	if unmarshalable == nil {
		t.Fatal("an event with a string that is not UTF-8 marshaled")
	}
	for name, tc := range map[string]struct {
		err  error
		want appendEnd
	}{
		"recorded":              {nil, appendRecorded},
		"lease lost":            {fmt.Errorf("%w: %w", ErrLeaseLost, errManifestUnusable), appendFenced},
		"settled":               {errRunSettled, appendSettled},
		"does not marshal":      {unmarshalable, appendRefused},
		"invalid type":          {fmt.Errorf("x: %w", errInvalidEventType), appendRefused},
		"value too large":       {bbolt.ErrValueTooLarge, appendRefused},
		"key too large":         {bbolt.ErrKeyTooLarge, appendRefused},
		"database closed":       {bbolt.ErrDatabaseNotOpen, appendReadOnly},
		"database not mapped":   {bbolt.ErrInvalidMapping, appendReadOnly},
		"database read-only":    {bbolt.ErrDatabaseReadOnly, appendReadOnly},
		"object too large":      {&smithy.GenericAPIError{Code: "EntityTooLarge"}, appendRefused},
		"object key too long":   {&smithy.GenericAPIError{Code: "KeyTooLongError"}, appendRefused},
		"413":                   {status(http.StatusRequestEntityTooLarge), appendRefused},
		"414":                   {status(http.StatusRequestURITooLong), appendRefused},
		"400":                   {status(http.StatusBadRequest), appendUnanswered},
		"403":                   {status(http.StatusForbidden), appendUnanswered},
		"404":                   {status(http.StatusNotFound), appendUnanswered},
		"429":                   {status(http.StatusTooManyRequests), appendUnanswered},
		"503":                   {status(http.StatusServiceUnavailable), appendUnanswered},
		"contention":            {errEtagMismatch, appendUnanswered},
		"deadline":              {context.DeadlineExceeded, appendUnanswered},
		"anything not known of": {errors.New("disk I/O error"), appendUnanswered},
	} {
		if got := classifyAppend(tc.err); got != tc.want {
			t.Errorf("%s (%v): %d, want %d", name, tc.err, got, tc.want)
		}
	}
}

type statusError struct{ code int }

func (e *statusError) Error() string       { return http.StatusText(e.code) }
func (e *statusError) HTTPStatusCode() int { return e.code }

// TestCompleteRequests holds what recording a transition costs on the happy path: its event, a read of
// the manifest, and the manifest.
func TestCompleteRequests(t *testing.T) {
	t.Parallel()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run := startRun(t, s, "cost-1")
	run.pending = &pendingAppend{}
	sent := len(wire.requests())
	if err := appendComplete(s, run); err != nil {
		t.Fatalf("COMPLETE: %v", err)
	}
	if got, want := countRequests(wire.since(sent)), (requests{puts: 2, gets: 1}); got != want {
		t.Errorf("COMPLETE sent %+v, want %+v: %q", got, want, wire.since(sent))
	}
}
