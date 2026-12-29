package fsm

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// loseFinish deletes a finished run's history record and its events, the FINISH included.
func loseFinish(t *testing.T, s *objectStore, run Run) {
	t.Helper()
	deleteHistory(t, s, run.StartVersion)
	if err := s.deletePrefix(context.Background(), s.eventPrefix(run.ID, run.Action, run.StartVersion)); err != nil {
		t.Fatal(err)
	}
}

// TestReconstructedHistoryIsTheRecordLost: rebuilt from the manifest alone, a run's history is the
// record its FINISH wrote, but for being marked and for the signals the run left unread.
func TestReconstructedHistoryIsTheRecordLost(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	respond := func(response string) func(*Request[orderReq, orderResp]) (*Response[orderResp], error) {
		return func(*Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return NewResponse(&orderResp{Status: response}), nil
		}
	}
	halts := func(err error) func(*Request[orderReq, orderResp]) (*Response[orderResp], error) {
		return func(*Request[orderReq, orderResp]) (*Response[orderResp], error) { return nil, err }
	}

	check := func(t *testing.T, s *objectStore, run Run) {
		t.Helper()
		want, err := s.readHistory(ctx, run.StartVersion)
		if err != nil {
			t.Fatal(err)
		}
		loseFinish(t, s, run)
		ageRun(t, s, run.StartVersion, pastRetention)
		if result, err := visit(s, markerOf(t, s, run.StartVersion)); result != archiveCompacted || err != nil {
			t.Fatalf("the pass made %q of the marker, %v; want %q", result, err, archiveCompacted)
		}

		got, err := s.History(ctx, run.StartVersion)
		if err != nil {
			t.Fatal(err)
		}
		want.Origin = fsmv1.HistoryOrigin_HISTORY_ORIGIN_MANIFEST
		want.LastEvent.DiscardedSignals = nil
		if !proto.Equal(got, want) {
			t.Errorf("rebuilt\n%v\nwant\n%v", got, want)
		}
	}

	for name, last := range map[string]func(*Request[orderReq, orderResp]) (*Response[orderResp], error){
		"succeeded":     respond("last"),
		"aborted":       halts(Abort(errors.New("boom"))),
		"unrecoverable": halts(NewUnrecoverableUserError(errors.New("boom"))),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newObjectBackendWith(t, quietLeases)
			m, _ := b.newManager(nil)
			start, _, err := m.Register[orderReq, orderResp]("deploy").
				Start("created", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					return last(req)
				}).
				End("done").
				Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			version, err := start(ctx, "lost", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatal(err)
			}
			_ = m.Wait(ctx, version)
			s := m.store.(*objectStore)
			eventually(t, 5*time.Second, func() bool {
				_, err := s.readHistory(ctx, version)
				return err == nil && !executing(m, version)
			}, "the run was not recorded")
			check(t, s, lockedRun(version, mustManifest(t, s, version)))
		})
	}

	// Nothing keeps an FSM from naming a transition what a run canceled before it began is settled
	// under, so the names cannot tell which of the two a run was.
	for name, transitions := range map[string][]string{
		"canceled before it began":                                      {"created", "done"},
		"canceled before it began, with a transition of that name":      {"created", cancelBeforeExecState, "done"},
		"canceled before it began, with a last transition of that name": {"created", cancelBeforeExecState},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", 10*time.Second)
			run := Run{ID: "lost", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			if err := appendStartedWith(s, &run, &startRecord{Resource: []byte("{}"), Transitions: transitions}); err != nil {
				t.Fatal(err)
			}
			recordTestSignal(t, s, run, "pause")
			if err := s.cancelOwnedRun(ctx, run.token, &CancelError{Reason: "operator"}); err != nil {
				t.Fatal(err)
			}
			check(t, s, run)
		})
	}
}

// TestReconstructionKeepsAHaltedRunsResponse: the manifest is where a halted run's last response is,
// so a run rebuilt from it is archived without losing it.
func TestReconstructionKeepsAHaltedRunsResponse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newLeaseHarness(t).store("node-a", 10*time.Second)
	run := startRun(t, s, "halted")
	if _, err := s.Append(ctx, run, &fsmv1.StateEvent{
		Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName,
		Action: run.Action, State: "created", Response: []byte("w"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := finishWith(s, run, Abort(errors.New("boom"))); err != nil {
		t.Fatal(err)
	}
	loseFinish(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)

	if result, err := visit(s, markerOf(t, s, run.StartVersion)); result != archiveCompacted || err != nil {
		t.Fatalf("the pass made %q of the marker, %v; want %q", result, err, archiveCompacted)
	}
	if got, err := s.RunResult(ctx, run.StartVersion); err != nil || string(got) != "w" {
		t.Errorf("RunResult = %q, %v; want the response the run recorded", got, err)
	}
}

// TestHistoryUnavailable: between losing its FINISH event and the pass that rebuilds its history, a
// finished run is not called unknown, and its outcome and result are answered as ever.
func TestHistoryUnavailable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := newObjectBackendWith(t, quietLeases)
	m, _ := b.newManager(nil)
	s := m.store.(*objectStore)
	admin := &adminServer{m: m}

	run := startRun(t, s, "unavailable")
	finishRun(t, s, run)
	loseFinish(t, s, run)
	request := connect.NewRequest(&fsmv1.HistoryRequest{RunVersion: run.StartVersion.String()})

	if _, err := s.History(ctx, run.StartVersion); !errors.Is(err, ErrHistoryUnavailable) || errors.Is(err, ErrFsmNotFound) {
		t.Errorf("History = %v, want ErrHistoryUnavailable and not ErrFsmNotFound", err)
	}
	if _, err := admin.History(ctx, request); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("the RPC answered %v, want CodeFailedPrecondition", err)
	}
	if err := s.WaitRun(ctx, run.StartVersion); err != nil {
		t.Errorf("WaitRun = %v, want the recorded success", err)
	}
	if _, err := s.RunResult(ctx, run.StartVersion); err != nil {
		t.Errorf("RunResult: %v", err)
	}

	ageRun(t, s, run.StartVersion, pastRetention)
	s.runArchive(ctx)
	if resp, err := admin.History(ctx, request); err != nil || resp.Msg.GetOrigin() != fsmv1.HistoryOrigin_HISTORY_ORIGIN_MANIFEST {
		t.Errorf("after the pass the RPC answered %v, %v; want a record rebuilt from the manifest", resp, err)
	}

	// The compact record outlives the history rule, and then there is no record to wait for.
	deleteHistory(t, s, run.StartVersion)
	if _, err := s.History(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("with the record expired History = %v, want ErrFsmNotFound", err)
	}
}

// TestReconstructsOnlyWhatIsAbsent: only storage's word that the event does not exist has a history
// rebuilt without it. After any other answer nothing is written, and the marker stays.
func TestReconstructsOnlyWhatIsAbsent(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		status int
		body   string
	}{
		"refused":          {http.StatusForbidden, ""},
		"no such bucket":   {http.StatusNotFound, "<Error><Code>NoSuchBucket</Code></Error>"},
		"a 404 of its own": {http.StatusNotFound, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, wire := newLeaseHarness(t).wiredStore("node-a")
			run := startRun(t, s, "present")
			finishRun(t, s, run)
			deleteHistory(t, s, run.StartVersion)
			ageRun(t, s, run.StartVersion, pastRetention)
			marker, endKey := markerOf(t, s, run.StartVersion), string(mustManifest(t, s, run.StartVersion).GetEndEventKey())
			wire.on("GET "+endKey, 1, answers(tc.status, tc.body))

			if result, err := visit(s, marker); result != archiveFailed || err == nil {
				t.Fatalf("the pass made %q of the marker, %v; want %q", result, err, archiveFailed)
			}
			if _, err := s.readHistory(context.Background(), run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("history: %v, want none written", err)
			}
			if objectGone(t, s, marker) || isArchived(t, s, run.StartVersion) {
				t.Error("the run was not left for the next pass")
			}

			if result, err := visit(s, marker); result != archiveCompacted || err != nil {
				t.Fatalf("the next pass made %q of the marker, %v; want %q", result, err, archiveCompacted)
			}
			if he, err := s.readHistory(context.Background(), run.StartVersion); err != nil || he.GetOrigin() != fsmv1.HistoryOrigin_HISTORY_ORIGIN_UNSPECIFIED {
				t.Errorf("history = %v, %v; want the whole record", he, err)
			}
		})
	}
}

// TestReconstructionYieldsToARecord: a peer's pass that writes the record from the event, and then
// deletes the event, between this pass's reads of the two, has its record kept.
func TestReconstructionYieldsToARecord(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newLeaseHarness(t)
	s, wire := h.wiredStore("node-a")
	peer := h.store("node-b", 10*time.Second)
	run := startRun(t, s, "raced")
	finishRun(t, s, run)
	deleteHistory(t, s, run.StartVersion)
	ageRun(t, s, run.StartVersion, pastRetention)
	marker := markerOf(t, s, run.StartVersion)

	wire.on("GET "+string(mustManifest(t, s, run.StartVersion).GetEndEventKey()), 1, after(func() {
		if result, err := visit(peer, marker); result != archiveCompacted || err != nil {
			t.Errorf("the peer's pass made %q of the marker, %v", result, err)
		}
	}))
	if result, err := visit(s, marker); result != archiveContended || err != nil {
		t.Fatalf("the pass made %q of the marker, %v; want %q", result, err, archiveContended)
	}
	if he, err := s.readHistory(ctx, run.StartVersion); err != nil || he.GetOrigin() != fsmv1.HistoryOrigin_HISTORY_ORIGIN_UNSPECIFIED {
		t.Errorf("history = %v, %v; want the peer's record", he, err)
	}
}

// TestReconstructionAfterAHalt: with the FINISH event alone lost, every CANCEL event left has to agree
// with the manifest, whatever the kind of halt and whether or not the run was resumed before its
// FINISH. Nothing discounts one: not a COMPLETE of the same transition, which can be a fenced owner's
// as well, nor another CANCEL. Such a run is kept whole and counted, a healthy one included.
func TestReconstructionAfterAHalt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	boom, again, stop := Abort(errors.New("boom")), Abort(errors.New("again")), &CancelError{Reason: "stop"}
	handoff := Handoff(ulid.Make())
	type event = *fsmv1.StateEvent
	complete := func(iterations uint32) event {
		return &fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, State: "created", IterationsCompleted: iterations}
	}
	cancel := func(err error) event {
		e := &fsmv1.StateEvent{Type: fsmv1.EventType_EVENT_TYPE_CANCEL, State: "created"}
		RunErr{Err: halt(err), State: "created"}.stamp(e)
		return e
	}
	for name, tc := range map[string]struct {
		before  event   // of a fenced owner: it never reached the manifest
		events  []event // of the execution that finished the run
		after   event   // as before, by a clock that runs ahead
		end     error   // how the run ended, nil for a success
		resumed bool    // the FINISH is that of a run resumed after the halt
		lost    bool    // the manifest lost its outcome
		want    archiveResult
	}{
		"success":          {events: []event{complete(0)}, want: archiveCompacted},
		"abort":            {events: []event{cancel(boom)}, end: boom, want: archiveCompacted},
		"abort, resumed":   {events: []event{cancel(boom)}, end: boom, resumed: true, want: archiveCompacted},
		"handoff":          {events: []event{cancel(handoff)}, end: handoff, want: archiveCompacted},
		"handoff, resumed": {events: []event{cancel(handoff)}, end: handoff, resumed: true, want: archiveCompacted},

		"outcome lost":                         {events: []event{cancel(boom)}, end: boom, lost: true, want: archiveFailed},
		"outcome lost, in an iteration":        {events: []event{complete(1), cancel(boom)}, end: boom, lost: true, want: archiveFailed},
		"outcome lost, behind a stray success": {before: complete(0), events: []event{cancel(boom)}, end: boom, lost: true, want: archiveFailed},

		"stray halt, then a success":                     {before: cancel(boom), events: []event{complete(0)}, want: archiveFailed},
		"stray halt, by a clock ahead":                   {after: cancel(boom), events: []event{complete(0)}, want: archiveFailed},
		"stray halt, then another":                       {before: cancel(boom), events: []event{cancel(again)}, end: again, want: archiveFailed},
		"stray halt, then a cancel as an iteration ends": {before: cancel(boom), events: []event{complete(1)}, end: stop, want: archiveFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, _, reader := newLeaseHarness(t).countedStore("node-a")
			run := startRun(t, s, "halted")
			of := func(e event) event {
				e.Id, e.ResourceType, e.Action = run.ID, run.TypeName, run.Action
				return e
			}
			stray := func(e event) {
				t.Helper()
				if e == nil {
					return
				}
				if err := s.appendEvent(ctx, run.ID, run.Action, run.StartVersion, ulid.Make(), of(e)); err != nil {
					t.Fatal(err)
				}
			}

			stray(tc.before)
			for _, e := range tc.events {
				if _, err := s.Append(ctx, run, of(e)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.end != nil {
				run.fsmErr = RunErr{Err: halt(tc.end), State: "created"}
			}
			if tc.resumed {
				run.fsmErr = recordedRunErr(mustManifest(t, s, run.StartVersion))
			}
			if _, err := s.Append(ctx, run, finishEvent(run, "created")); err != nil {
				t.Fatal(err)
			}
			stray(tc.after)

			ageRun(t, s, run.StartVersion, pastRetention)
			deleteHistory(t, s, run.StartVersion)
			if err := s.deleteObject(ctx, string(mustManifest(t, s, run.StartVersion).GetEndEventKey())); err != nil {
				t.Fatal(err)
			}
			if tc.lost {
				setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { m.Error, m.HaltKind, m.ErrorState = "", 0, "" })
			}
			marker := markerOf(t, s, run.StartVersion)
			events := len(listed(t, s, s.eventPrefix(run.ID, run.Action, run.StartVersion)))

			s.runArchive(ctx)
			if archived := isArchived(t, s, run.StartVersion); archived != (tc.want == archiveCompacted) {
				t.Fatalf("archived = %t, want the run %s", archived, tc.want)
			}
			if tc.want == archiveCompacted {
				return
			}
			if got := counterValue(t, collect(t, reader), "fsm.object_storage.violations", attrViolation, violationRecord); got != 1 {
				t.Errorf("counted %d violations, want 1", got)
			}
			if _, err := s.readHistory(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("history: %v, want none written", err)
			}
			assertWhole(t, s, run, marker, events)
		})
	}
}

// TestReconstructionWaitsForTheResourceEntry: as for the event, only storage's word that the entry does
// not exist contradicts the manifest. Any other answer is a failure of storage's, not of the run's.
func TestReconstructionWaitsForTheResourceEntry(t *testing.T) {
	t.Parallel()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run := startRun(t, s, "lost")
	finishRun(t, s, run)
	loseFinish(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)
	marker := markerOf(t, s, run.StartVersion)
	wire.on("GET "+s.runEntryKey(run.TypeName, run.ID, run.Action, run.StartVersion), 1, answers(http.StatusNotFound, "<Error><Code>NoSuchBucket</Code></Error>"))

	if result, err := visit(s, marker); result != archiveFailed || err == nil || errors.Is(err, errRecordMismatch) {
		t.Errorf("the pass made %q of the marker, %v; want storage's failure", result, err)
	}
	if result, err := visit(s, marker); result != archiveCompacted || err != nil {
		t.Errorf("the next pass made %q of the marker, %v; want %q", result, err, archiveCompacted)
	}
}

// TestReconstructionYieldsToAPassUnderWay: a peer that wrote the record from the FINISH event, and has
// deleted that and not yet the event of an attempt that lost, has left no contradiction.
func TestReconstructionYieldsToAPassUnderWay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run := startRun(t, s, "raced")
	finishRun(t, s, run)
	history, err := s.readHistory(ctx, run.StartVersion)
	if err != nil {
		t.Fatal(err)
	}
	loseFinish(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)
	lost := reconstructedFinish(mustManifest(t, s, run.StartVersion))
	lost.Error, lost.HaltKind = "boom", fsmv1.HaltKind_HALT_KIND_ABORT
	body, err := proto.Marshal(lost)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.putIfAbsent(ctx, s.eventKey(run.ID, run.Action, run.StartVersion, ulid.Make()), body); err != nil {
		t.Fatal(err)
	}
	wire.on("GET "+string(mustManifest(t, s, run.StartVersion).GetEndEventKey()), 1, after(func() {
		if err := s.createHistory(ctx, run.StartVersion, history); err != nil {
			t.Error(err)
		}
	}))

	if result, err := visit(s, markerOf(t, s, run.StartVersion)); result != archiveCompacted || err != nil {
		t.Fatalf("the pass made %q of the marker, %v; want %q", result, err, archiveCompacted)
	}
	if he, err := s.readHistory(ctx, run.StartVersion); err != nil || he.GetOrigin() != fsmv1.HistoryOrigin_HISTORY_ORIGIN_UNSPECIFIED {
		t.Errorf("history = %v, %v; want the peer's record", he, err)
	}
}

// TestArchiveRefusesARecordOfAnotherOrigin: while the FINISH event is there, a record that says it was
// written from anything else is not the run's, even if it holds that event and even if this version does
// not know what it was written from.
func TestArchiveRefusesARecordOfAnotherOrigin(t *testing.T) {
	t.Parallel()
	for name, origin := range map[string]fsmv1.HistoryOrigin{
		"the manifest": fsmv1.HistoryOrigin_HISTORY_ORIGIN_MANIFEST,
		"unknown":      99,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := dueRun(t, s, "due", time.Hour)
			history, err := s.readHistory(context.Background(), run.StartVersion)
			if err != nil {
				t.Fatal(err)
			}
			history.Origin = origin
			storeHistory(t, s, run.StartVersion, history)

			assertWhole(t, s, run, markerOf(t, s, run.StartVersion), 3)
		})
	}
}

// TestReconstructionYieldsToNoOtherRunsRecord: a record that appears while one is being rebuilt from
// the manifest stays, so if it is another run's, this run's manifest and marker have to stay too.
func TestReconstructionYieldsToNoOtherRunsRecord(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run, other := dueRun(t, s, "run-a", 0), dueRun(t, s, "run-b", 0)
	record, err := s.readHistory(ctx, other.StartVersion)
	if err != nil {
		t.Fatal(err)
	}
	loseFinish(t, s, run)
	marker := markerOf(t, s, run.StartVersion)
	wire.on("GET "+string(mustManifest(t, s, run.StartVersion).GetEndEventKey()), 1, after(func() {
		if err := s.createHistory(ctx, run.StartVersion, record); err != nil {
			t.Error(err)
		}
	}))

	if result, err := visit(s, marker); result != archiveFailed || !errors.Is(err, errRecordMismatch) {
		t.Fatalf("the pass made %q of the marker, %v; want %q, %v", result, err, archiveFailed, errRecordMismatch)
	}
	if isArchived(t, s, run.StartVersion) || objectGone(t, s, marker) {
		t.Error("the run was not left whole")
	}
}

// TestReconstructionHoldsTheManifest: rebuilding from the manifest alone is a last resort, not a way
// round the records that contradict it. Each leaves the run whole and writes no history.
func TestReconstructionHoldsTheManifest(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	foreign := ulid.Make()
	// left writes a FINISH event of an attempt of the run's own beside the lost one.
	left := func(change func(*fsmv1.StateEvent)) func(*testing.T, *objectStore, Run) {
		return func(t *testing.T, s *objectStore, run Run) {
			event := reconstructedFinish(mustManifest(t, s, run.StartVersion))
			change(event)
			body, err := proto.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.putIfAbsent(ctx, s.eventKey(run.ID, run.Action, run.StartVersion, ulid.Make()), body); err != nil {
				t.Fatal(err)
			}
		}
	}
	manifest := func(change func(*objectStore, Run, *fsmv1.RunManifest)) func(*testing.T, *objectStore, Run) {
		return func(t *testing.T, s *objectStore, run Run) {
			setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { change(s, run, m) })
		}
	}
	for name, tc := range map[string]struct {
		contradict func(*testing.T, *objectStore, Run)
		want       archiveResult
	}{
		"nothing":                        {func(*testing.T, *objectStore, Run) {}, archiveCompacted},
		"an attempt that ended it alike": {left(func(*fsmv1.StateEvent) {}), archiveCompacted},
		"an attempt that halted":         {left(func(e *fsmv1.StateEvent) { e.Error, e.HaltKind = "boom", fsmv1.HaltKind_HALT_KIND_ABORT }), archiveFailed},
		"an attempt of another state":    {left(func(e *fsmv1.StateEvent) { e.State = "other" }), archiveFailed},
		"an attempt of another response": {left(func(e *fsmv1.StateEvent) { e.Response = []byte("other") }), archiveFailed},
		"a halt it does not tell": {left(func(e *fsmv1.StateEvent) {
			e.Type, e.Error, e.HaltKind = fsmv1.EventType_EVENT_TYPE_CANCEL, "boom", fsmv1.HaltKind_HALT_KIND_ABORT
		}), archiveFailed},
		"another parent": {manifest(func(_ *objectStore, _ Run, m *fsmv1.RunManifest) { m.Parent = versionBytes(foreign) }), archiveFailed},
		"another type":   {manifest(func(_ *objectStore, _ Run, m *fsmv1.RunManifest) { m.ResourceType = "other" }), archiveFailed},
		"another id":     {manifest(func(_ *objectStore, _ Run, m *fsmv1.RunManifest) { m.ResourceId = "other" }), archiveFailed},
		"another action": {manifest(func(_ *objectStore, _ Run, m *fsmv1.RunManifest) { m.Action = "other" }), archiveFailed},
		"an end that is no event's key": {manifest(func(_ *objectStore, _ Run, m *fsmv1.RunManifest) {
			m.EndEventKey = append(m.EndEventKey, "/x"...)
			m.LatestEventKey = m.EndEventKey
		}), archiveFailed},
		"another end than its last event": {manifest(func(s *objectStore, r Run, m *fsmv1.RunManifest) {
			m.EndEventKey = []byte(s.eventKey(r.ID, r.Action, r.StartVersion, foreign))
		}), archiveFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", 10*time.Second)
			run := startChild(t, s, "lost", ulid.Make())
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)
			loseFinish(t, s, run)
			tc.contradict(t, s, run)
			events := len(listed(t, s, s.eventPrefix(run.ID, run.Action, run.StartVersion)))

			marker := markerOf(t, s, run.StartVersion)
			result, err := visit(s, marker)
			if result != tc.want || (tc.want == archiveFailed) != errors.Is(err, errRecordMismatch) {
				t.Fatalf("the pass made %q of the marker, %v; want %q", result, err, tc.want)
			}
			if tc.want == archiveCompacted {
				return
			}
			if _, err := s.readHistory(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("history: %v, want none written", err)
			}
			if objectGone(t, s, marker) || isArchived(t, s, run.StartVersion) || len(listed(t, s, s.eventPrefix(run.ID, run.Action, run.StartVersion))) != events {
				t.Error("the run was not left whole")
			}
			if entries := listed(t, s, s.completionPrefix(foreign)); len(entries) != 0 {
				t.Errorf("the pass wrote %q", entries)
			}
		})
	}
}

// TestReconstructionReportsADisagreement: a run whose winning FINISH event is gone while one that tells
// another end is left waits for an operator. Each pass counts it and logs it at Error, once, though
// the attempt that lost has a marker too, and the marker it is found by stays in the backlog.
func TestReconstructionReportsADisagreement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, _, reader := newLeaseHarness(t).countedStore("node-a")
	logs := &logCapture{}
	s.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelError}))
	run := dueRun(t, s, "disputed", time.Hour)
	marker := markerOf(t, s, run.StartVersion)
	loseFinish(t, s, run)
	left := reconstructedFinish(mustManifest(t, s, run.StartVersion))
	left.Error, left.HaltKind = "boom", fsmv1.HaltKind_HALT_KIND_ABORT
	body, err := proto.Marshal(left)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.putIfAbsent(ctx, s.eventKey(run.ID, run.Action, run.StartVersion, ulid.Make()), body); err != nil {
		t.Fatal(err)
	}
	if err := s.putIfAbsent(ctx, s.archiveDueKey(s.parseMarker(marker).stamp+1, run.StartVersion), nil); err != nil {
		t.Fatal(err)
	}

	for pass := int64(1); pass <= 3; pass++ {
		s.runArchive(ctx)
		metrics := collect(t, reader)
		if got := counterValue(t, metrics, "fsm.object_storage.violations", attrViolation, violationRecord); got != pass {
			t.Errorf("after %d passes it was counted %d times", pass, got)
		}
		if got := logs.lines(); len(got) != int(pass) {
			t.Errorf("after %d passes it was logged %d times: %q", pass, len(got), got)
		}
		if got := metrics["fsm.archive.oldest_due"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value; got < 3600 {
			t.Errorf("the backlog is %d s old, want the run's marker in it", got)
		}
		if objectGone(t, s, marker) || isArchived(t, s, run.StartVersion) {
			t.Fatal("the run was not kept")
		}
	}
}

// TestArchiveNeedsStoragesWordThatTheEventIsGone: with a record there, an event that could not be read
// has not been held against it, so nothing is deleted.
func TestArchiveNeedsStoragesWordThatTheEventIsGone(t *testing.T) {
	t.Parallel()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run := dueRun(t, s, "due", time.Hour)
	wire.on("GET "+string(mustManifest(t, s, run.StartVersion).GetEndEventKey()), 1, answers(http.StatusNotFound, ""))
	assertWhole(t, s, run, markerOf(t, s, run.StartVersion), 3)
}

// TestCompactRecordDecidesEveryField: each field of a manifest is either copied to the compact record
// or listed here as dropped, so that adding one to the message takes a decision.
func TestCompactRecordDecidesEveryField(t *testing.T) {
	dropped := []protoreflect.Name{
		// In the history record.
		"resource", "transitions", "latest_response", "final_state", "start_event_key", "delay_until", "run_after", "trace_context",
		// Of a run in progress.
		"completed_states", "retry_count", "retried_state", "latest_event_key", "event_count", "iterations", "consumed_signals", "updated_at",
		// Of the run's owner: an archived run has none.
		"owner_node", "owner_epoch", "lease_epoch",
		// The run version tells it.
		"created_at",
		// Of a version that never had a run, which is not archived.
		"abort_cause",
	}

	manifest := &fsmv1.RunManifest{}
	fields := manifest.ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		setAny(manifest, fields.Get(i))
	}
	record := compactRecord(manifest).ProtoReflect()
	for i := range fields.Len() {
		field := fields.Get(i)
		if kept, listed := record.Has(field), slices.Contains(dropped, field.Name()); kept == listed {
			t.Errorf("%s: kept %t, listed as dropped %t", field.Name(), kept, listed)
		}
	}
	if len(dropped) != fields.Len()-populated(record) {
		t.Errorf("the list names a field the manifest does not have: %v", dropped)
	}
}

// setAny gives a field some value other than its default.
func setAny(m *fsmv1.RunManifest, field protoreflect.FieldDescriptor) {
	r := m.ProtoReflect()
	switch {
	case field.IsMap():
		value := protoreflect.ValueOfString("x")
		if field.MapValue().Kind() == protoreflect.Uint32Kind {
			value = protoreflect.ValueOfUint32(1)
		}
		r.Mutable(field).Map().Set(protoreflect.ValueOfString("x").MapKey(), value)
	case field.IsList():
		r.Mutable(field).List().Append(protoreflect.ValueOfString("x"))
	case field.Kind() == protoreflect.StringKind:
		r.Set(field, protoreflect.ValueOfString("x"))
	case field.Kind() == protoreflect.BytesKind:
		r.Set(field, protoreflect.ValueOfBytes([]byte("x")))
	case field.Kind() == protoreflect.BoolKind:
		r.Set(field, protoreflect.ValueOfBool(true))
	case field.Kind() == protoreflect.EnumKind:
		r.Set(field, protoreflect.ValueOfEnum(1))
	case field.Kind() == protoreflect.Int32Kind:
		r.Set(field, protoreflect.ValueOfInt32(1))
	case field.Kind() == protoreflect.Uint32Kind:
		r.Set(field, protoreflect.ValueOfUint32(1))
	case field.Kind() == protoreflect.Uint64Kind:
		r.Set(field, protoreflect.ValueOfUint64(1))
	case field.Kind() == protoreflect.Int64Kind:
		r.Set(field, protoreflect.ValueOfInt64(1))
	}
}

func populated(m protoreflect.Message) (n int) {
	m.Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool {
		n++
		return true
	})
	return n
}

// TestReconstructionOutlivesTheRegistration ends the node's registration while a pass rebuilds a
// record from the manifest alone, as it learns that the FINISH event is gone and as it writes what it
// made. Rebuilding needs no registration: that run and the one after it get their records.
func TestReconstructionOutlivesTheRegistration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for why, end := range map[string]error{"fenced": errNodeDead, "superseded": ErrNodeSuperseded} {
		for at, request := range map[string]func(*testing.T, *objectStore, Run) string{
			"asks for the event": func(t *testing.T, s *objectStore, run Run) string {
				return "GET " + string(mustManifest(t, s, run.StartVersion).GetEndEventKey())
			},
			"writes the record": func(_ *testing.T, s *objectStore, run Run) string {
				return "PUT " + s.historyKey(historyDate(run.StartVersion), run.StartVersion)
			},
		} {
			t.Run(why+" as the pass "+at, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				h.s3.PageSize = 1 // the second run's visit begins after the first's
				first, second := dueRun(t, h.self, "first", time.Hour), dueRun(t, h.self, "second", 0)
				loseFinish(t, h.peer, first)
				loseFinish(t, h.peer, second)

				ended := false
				h.next(request(t, h.self, first), after(func() {
					h.self.endRegistration(ctx, h.self.currentRegistration(), end)
					ended = true
				}))
				h.self.runArchive(ctx)
				if !ended || h.self.currentRegistration() != nil {
					t.Fatal("the registration did not end under the pass, so this tests nothing")
				}

				for _, run := range []Run{first, second} {
					if !isArchived(t, h.peer, run.StartVersion) {
						t.Errorf("%s was not archived", run.ID)
					}
					if record, err := h.peer.History(ctx, run.StartVersion); err != nil || record.GetOrigin() != fsmv1.HistoryOrigin_HISTORY_ORIGIN_MANIFEST {
						t.Errorf("history of %s = %v, %v; want one rebuilt from the manifest", run.ID, record, err)
					}
				}
			})
		}
	}
}
