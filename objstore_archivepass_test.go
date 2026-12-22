package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// dueRun finishes a run of its own id, due for archival age seconds ago or more.
func dueRun(t *testing.T, s *objectStore, id string, age time.Duration) Run {
	t.Helper()
	run := startRun(t, s, id)
	finishRun(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention+age)
	return run
}

// visit has the pass's step for one marker run, and returns what it made of it.
func visit(s *objectStore, key string) (archiveResult, error) {
	return s.archiveRun(context.Background(), s.parseMarker(key))
}

func listed(t *testing.T, s *objectStore, prefix string) []string {
	t.Helper()
	keys, err := s.listKeys(context.Background(), prefix)
	if err != nil {
		t.Fatalf("list %s: %v", prefix, err)
	}
	return keys
}

// TestArchiveStopsAnywhere: a pass whose every step in turn is refused leaves the marker, and
// everything the steps after it depend on, and the next pass ends where an unbroken one does. The
// run has all a pass deals with: a parent, a lost history record and link, a signal nobody read and a
// sentinel that came too late.
func TestArchiveStopsAnywhere(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	for _, tc := range []struct {
		step string
		// refused is the request the pass fails at.
		refused func(s *objectStore, run Run) string
		// kept is what must still be there, because the refused step was to replace it or comes
		// before its delete.
		kept func(s *objectStore, run Run) []string
	}{
		{"history", func(s *objectStore, _ Run) string { return "PUT " + s.key("history") },
			func(s *objectStore, run Run) []string {
				return []string{s.eventPrefix(run.ID, run.Action, run.StartVersion), s.childPrefix(run.Parent)}
			}},
		{"completion entry", func(s *objectStore, run Run) string { return "PUT " + s.completionPrefix(run.Parent) },
			func(s *objectStore, run Run) []string {
				return []string{s.eventPrefix(run.ID, run.Action, run.StartVersion), s.childPrefix(run.Parent)}
			}},
		{"link", func(s *objectStore, run Run) string { return "DELETE " + s.childPrefix(run.Parent) }, nil},
		{"events", func(s *objectStore, run Run) string {
			return "DELETE " + s.eventPrefix(run.ID, run.Action, run.StartVersion)
		}, nil},
		{"signals", func(s *objectStore, run Run) string { return "DELETE " + s.signalPrefix(run.StartVersion) }, nil},
		{"sentinel", func(s *objectStore, run Run) string { return "DELETE " + s.cancelKey(run.StartVersion) }, nil},
		{"compact record", func(s *objectStore, run Run) string { return "PUT " + s.manifestKey(run.StartVersion) }, nil},
		{"marker", func(s *objectStore, _ Run) string { return "DELETE " + s.archiveDuePrefix() }, nil},
	} {
		t.Run(tc.step, func(t *testing.T) {
			t.Parallel()
			s, wire := newLeaseHarness(t).wiredStore("node-a")
			run := startChild(t, s, "child-1", ulid.Make())
			recordTestSignal(t, s, run, "pause")
			wire.refuse("PUT " + s.key("history"))
			wire.refuse("PUT " + s.completionPrefix(run.Parent))
			finishRun(t, s, run)
			wire.allow()
			plantSentinel(t, s, run.StartVersion, "late")
			ageRun(t, s, run.StartVersion, pastRetention)
			marker := markerOf(t, s, run.StartVersion)

			sent := len(wire.requests())
			refused := tc.refused(s, run)
			wire.refuse(refused)
			s.runArchive(ctx)
			if !slices.ContainsFunc(wire.since(sent), func(r string) bool { return strings.HasPrefix(r, refused) }) {
				t.Fatalf("the pass never sent %s, so this tests nothing", refused)
			}
			if objectGone(t, s, marker) {
				t.Fatal("the marker went before the run was archived")
			}
			if got, want := isArchived(t, s, run.StartVersion), tc.step == "marker"; got != want {
				t.Errorf("the manifest is a compact record: %t, want %t", got, want)
			}
			if tc.kept != nil {
				for _, prefix := range tc.kept(s, run) {
					if len(listed(t, s, prefix)) == 0 {
						t.Errorf("nothing is left under %s", prefix)
					}
				}
			}

			wire.allow()
			s.runArchive(ctx)
			if !isArchived(t, s, run.StartVersion) {
				t.Error("the next pass did not archive the run")
			}
			for _, prefix := range []string{
				s.archiveDuePrefix(), s.eventPrefix(run.ID, run.Action, run.StartVersion),
				s.signalPrefix(run.StartVersion), s.cancelKey(run.StartVersion), s.childPrefix(run.Parent),
			} {
				if left := listed(t, s, prefix); len(left) != 0 {
					t.Errorf("the next pass left %q", left)
				}
			}
			if he, err := s.History(ctx, run.StartVersion); err != nil || he.GetLastEvent().GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
				t.Errorf("History = %v, %v; want the run's record", he, err)
			}
			if got, err := s.Children(ctx, run.Parent); err != nil || !slices.Equal(got, []ulid.ULID{run.StartVersion}) {
				t.Errorf("Children = %v, %v; want the run", got, err)
			}
		})
	}
}

// TestArchiveMarkerDecisions: what a due marker's run holds decides whether the marker goes, and
// nothing but a finished run that names the marker is touched.
func TestArchiveMarkerDecisions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stamp := time.Now().Add(-pastRetention).Unix()

	// finished is a due run and its own marker.
	finished := func(t *testing.T, s *objectStore) (Run, string) {
		run := dueRun(t, s, "marked", 0)
		return run, markerOf(t, s, run.StartVersion)
	}
	put := func(t *testing.T, s *objectStore, key string) string {
		if err := s.putIdempotent(ctx, key, nil); err != nil {
			t.Fatal(err)
		}
		return key
	}

	for _, tc := range []struct {
		name    string
		marker  func(t *testing.T, s *objectStore) string
		want    archiveResult
		dropped bool
		fails   bool
	}{
		{"finished under it", func(t *testing.T, s *objectStore) string {
			_, key := finished(t, s)
			return key
		}, archiveCompacted, true, false},
		{"finished under another", func(t *testing.T, s *objectStore) string {
			run, _ := finished(t, s)
			return put(t, s, s.archiveDueKey(stamp-60, run.StartVersion))
		}, archiveRedundant, true, false},
		{"already archived", func(t *testing.T, s *objectStore) string {
			run, key := finished(t, s)
			compactRun(t, s, run.StartVersion)
			return key
		}, archiveRedundant, true, false},
		{"pending", func(t *testing.T, s *objectStore) string {
			return put(t, s, s.archiveDueKey(stamp, startRun(t, s, "marked").StartVersion))
		}, archiveLive, false, false},
		{"running", func(t *testing.T, s *objectStore) string {
			return put(t, s, s.archiveDueKey(stamp, executingRun(t, s, "marked").StartVersion))
		}, archiveLive, false, false},
		{"no manifest", func(t *testing.T, s *objectStore) string {
			return put(t, s, s.archiveDueKey(stamp, ulid.Make()))
		}, archiveMissing, false, true},
		{"an empty manifest", func(t *testing.T, s *objectStore) string {
			version := ulid.Make()
			put(t, s, s.manifestKey(version))
			return put(t, s, s.archiveDueKey(stamp, version))
		}, archiveUnknown, false, true},
		{"finished, naming no marker", func(t *testing.T, s *objectStore) string {
			run, key := finished(t, s)
			setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { m.CompletionStamp = 0 })
			return key
		}, archiveUnknown, false, true},
		{"a state from a later version", func(t *testing.T, s *objectStore) string {
			run, key := finished(t, s)
			setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { m.Status = 99 })
			return key
		}, archiveUnknown, false, true},
		{"no stamp in its key", func(t *testing.T, s *objectStore) string {
			return put(t, s, s.archiveDuePrefix()+"0/x/"+ulid.Make().String())
		}, archiveUnknown, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", 10*time.Second)
			key := tc.marker(t, s)
			objects := len(listed(t, s, s.key("")))

			got, err := visit(s, key)
			if got != tc.want || (err != nil) != tc.fails {
				t.Fatalf("the pass made %q of the marker, %v; want %q, an error: %t", got, err, tc.want, tc.fails)
			}
			if gone := objectGone(t, s, key); gone != tc.dropped {
				t.Errorf("the marker is gone: %t, want %t", gone, tc.dropped)
			}
			if left := len(listed(t, s, s.key(""))); !tc.dropped && left != objects {
				t.Errorf("%d objects became %d over a marker that is kept", objects, left)
			}
		})
	}
}

func setManifest(t *testing.T, s *objectStore, version ulid.ULID, set func(*fsmv1.RunManifest)) {
	t.Helper()
	if _, err := s.casManifest(context.Background(), version, func(m *fsmv1.RunManifest) error {
		set(m)
		return nil
	}); err != nil {
		t.Fatalf("failed to change the manifest of %s: %v", version, err)
	}
}

// TestArchiveCompactionLosesItsAnswer: a compaction that landed and was answered with an error is met
// again by the client's own re-send, which is refused. The marker is kept, and the next pass, which
// finds the compact record, drops it.
func TestArchiveCompactionLosesItsAnswer(t *testing.T) {
	t.Parallel()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run := dueRun(t, s, "unanswered", 0)
	marker := markerOf(t, s, run.StartVersion)

	name := "PUT " + s.manifestKey(run.StartVersion)
	sends := 0
	for _, request := range wire.requests() {
		if request == name {
			sends++
		}
	}
	wire.on(name, sends+1, losesAnswer(http.StatusInternalServerError))

	if got, err := visit(s, marker); got != archiveContended || err != nil {
		t.Fatalf("the pass made %q of the marker, %v; want %q", got, err, archiveContended)
	}
	if !isArchived(t, s, run.StartVersion) || objectGone(t, s, marker) {
		t.Fatal("want the compact record in place and the marker kept")
	}
	if got, err := visit(s, marker); got != archiveRedundant || err != nil || !objectGone(t, s, marker) {
		t.Errorf("the next visit made %q of the marker, %v; want it dropped", got, err)
	}
}

// TestArchiveKeepsWhatRunResultAnswers: archival changes neither what RunResult nor what History
// answers for a run, however it ended. A run it would change it for is left whole.
func TestArchiveKeepsWhatRunResultAnswers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	boom := Abort(errors.New("boom"))

	for _, tc := range []struct {
		name string
		// recorded is the response of the run's COMPLETE, and final its FINISH's.
		recorded, final []byte
		cause           error
		want            archiveResult
	}{
		{"succeeded", []byte("w"), []byte("w"), nil, archiveCompacted},
		{"succeeded with an empty response", []byte{}, []byte{}, nil, archiveCompacted},
		{"succeeded with none", nil, nil, nil, archiveCompacted},
		{"halted with none", nil, nil, boom, archiveCompacted},
		{"halted after a response", []byte("w"), nil, boom, archiveWithheld},
		{"halted after an empty response", []byte{}, nil, boom, archiveWithheld},
		{"its manifest behind its FINISH", nil, []byte("w"), nil, archiveCompacted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", 10*time.Second)
			run := startRun(t, s, "result")
			if _, err := s.Append(ctx, run, &fsmv1.StateEvent{
				Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName,
				Action: run.Action, State: "created", Response: tc.recorded,
			}); err != nil {
				t.Fatal(err)
			}
			if tc.cause != nil {
				run.fsmErr = RunErr{Err: tc.cause, State: "created"}
			}
			finish := finishEvent(run, "done")
			finish.Response = tc.final
			if _, err := s.Append(ctx, run, finish); err != nil {
				t.Fatal(err)
			}
			ageRun(t, s, run.StartVersion, pastRetention)
			result, err := s.RunResult(ctx, run.StartVersion)
			if err != nil {
				t.Fatal(err)
			}
			history, err := s.History(ctx, run.StartVersion)
			if err != nil {
				t.Fatal(err)
			}

			objects := len(listed(t, s, s.key("")))
			if got, err := visit(s, markerOf(t, s, run.StartVersion)); got != tc.want || err != nil {
				t.Fatalf("the pass made %q of the marker, %v; want %q", got, err, tc.want)
			}
			if left := len(listed(t, s, s.key(""))); tc.want == archiveWithheld && left != objects {
				t.Errorf("a run that is kept went from %d objects to %d", objects, left)
			}
			if got, err := s.RunResult(ctx, run.StartVersion); err != nil || !sameResponse(got, result) {
				t.Errorf("RunResult = %q, %v; it was %q", got, err, result)
			}
			if got, err := s.History(ctx, run.StartVersion); err != nil || got.String() != history.String() {
				t.Errorf("History = %v, %v; it was %v", got, err, history)
			}
		})
	}
}

// TestArchiveRepairsWhatItWithholds: a run that is not archived still gets what its own cleanup left
// to the pass.
func TestArchiveRepairsWhatItWithholds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run := startChild(t, s, "child-1", ulid.Make())
	if _, err := s.Append(ctx, run, &fsmv1.StateEvent{
		Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName,
		Action: run.Action, State: "created", Response: []byte("w"),
	}); err != nil {
		t.Fatal(err)
	}
	recordTestSignal(t, s, run, "pause")
	plantSentinel(t, s, run.StartVersion, "operator")
	wire.refuse("PUT " + s.completionPrefix(run.Parent))
	wire.refuse("DELETE " + s.cancelKey(run.StartVersion))
	if err := finishWith(s, run, &CancelError{Reason: "operator"}); err != nil {
		t.Fatal(err)
	}
	wire.allow()
	ageRun(t, s, run.StartVersion, pastRetention)
	events := listed(t, s, s.eventPrefix(run.ID, run.Action, run.StartVersion))

	if got, err := visit(s, markerOf(t, s, run.StartVersion)); got != archiveWithheld || err != nil {
		t.Fatalf("the pass made %q of the marker, %v; want %q", got, err, archiveWithheld)
	}
	for _, prefix := range []string{s.cancelKey(run.StartVersion), s.signalPrefix(run.StartVersion), s.childPrefix(run.Parent)} {
		if left := listed(t, s, prefix); len(left) != 0 {
			t.Errorf("the pass left %q", left)
		}
	}
	if objectGone(t, s, s.completionKey(run.Parent, run.StartVersion)) {
		t.Error("the pass did not record the child under its parent")
	}
	if left := listed(t, s, s.eventPrefix(run.ID, run.Action, run.StartVersion)); !slices.Equal(left, events) {
		t.Errorf("the events of a run it keeps went from %q to %q", events, left)
	}
}

// TestArchiveKeepsUnusableHistory: a history object that is not a record is neither taken for one,
// which would delete the events it could be rebuilt from, nor written over.
func TestArchiveKeepsUnusableHistory(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct{ body, event []byte }{
		"empty":             {body: []byte{}},
		"not a record":      {body: []byte("\xff")},
		"an empty event":    {event: []byte{}},
		"not a FINISH":      {event: []byte("\xff")},
		"no history record": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			s := h.store("node-a", 10*time.Second)
			run := dueRun(t, s, "unusable", 0)
			deleteHistory(t, s, run.StartVersion)
			date := ulid.Time(run.StartVersion.Time()).Format(time.DateOnly)
			if tc.body != nil {
				if err := s.putIfAbsent(ctx, s.historyKey(date, run.StartVersion), tc.body); err != nil {
					t.Fatal(err)
				}
			}
			endKey := string(mustManifest(t, s, run.StartVersion).GetEndEventKey())
			if tc.event != nil {
				_, etag, err := s.getObject(ctx, endKey)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.putIfMatch(ctx, endKey, tc.event, etag); err != nil {
					t.Fatal(err)
				}
			}

			got, err := visit(s, markerOf(t, s, run.StartVersion))
			if tc.body == nil && tc.event == nil {
				if got != archiveCompacted {
					t.Fatalf("control: the pass made %q of a run it can back up, %v", got, err)
				}
				return
			}
			if got != archiveFailed || err == nil {
				t.Fatalf("the pass made %q of the marker, %v; want %q", got, err, archiveFailed)
			}
			if isArchived(t, s, run.StartVersion) || objectGone(t, s, endKey) {
				t.Error("the run was not left whole")
			}
		})
	}
}

// TestArchivePassesOverBlockedMarkers: markers it can do nothing about, more of them than a page
// holds and all of them older, do not keep a pass from the runs behind them.
func TestArchivePassesOverBlockedMarkers(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	h.s3.PageSize = 2
	s := h.store("node-a", 10*time.Second)
	for i := range 5 {
		key := s.archiveDueKey(time.Now().Add(-2*pastRetention).Unix()+int64(i), ulid.Make())
		if err := s.putIfAbsent(context.Background(), key, nil); err != nil {
			t.Fatal(err)
		}
	}
	first, second := dueRun(t, s, "behind-1", time.Hour), dueRun(t, s, "behind-2", 0)

	s.runArchive(context.Background())
	if !isArchived(t, s, first.StartVersion) || !isArchived(t, s, second.StartVersion) {
		t.Error("a run behind the blocked markers was not archived")
	}
	if left := listed(t, s, s.archiveDuePrefix()); len(left) != 5 {
		t.Errorf("%d markers are left, want the 5 blocked ones", len(left))
	}
}

// TestArchivePassResumes: a pass that runs out of time goes on, at the next one, from the page it
// stopped after, and wraps round to what is older than that.
func TestArchivePassResumes(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	h.s3.PageSize = 2
	s, err := newObjectStore(context.Background(), slog.Default(), testInstruments(t), &ObjectStorageConfig{
		Bucket:          h.s3.Bucket(),
		Client:          h.s3.Client(),
		ArchiveDisabled: true,            // the test runs the passes
		ArchiveInterval: time.Nanosecond, // spent by the end of its first page
	}, "node-a", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	var runs []Run
	for i := range 5 {
		runs = append(runs, dueRun(t, s, fmt.Sprintf("resumed-%d", i), time.Duration(10-i)*time.Hour))
	}
	archived := func() (n int) {
		for _, run := range runs {
			if isArchived(t, s, run.StartVersion) {
				n++
			}
		}
		return n
	}

	s.runArchive(context.Background())
	if got := archived(); got != 2 {
		t.Fatalf("the first pass archived %d runs, want the 2 of its first page", got)
	}
	older := dueRun(t, s, "older", 20*time.Hour)
	s.runArchive(context.Background())
	if got := archived(); got != 4 || isArchived(t, s, older.StartVersion) {
		t.Fatalf("after the second pass %d runs are archived, the older one: %t; want 4 and not it", got, isArchived(t, s, older.StartVersion))
	}
	// The next two end the round and wrap: the last run, then what fell due behind it.
	s.runArchive(context.Background())
	s.runArchive(context.Background())
	if archived() != 5 || !isArchived(t, s, older.StartVersion) {
		t.Errorf("the round left something behind: %d of 5, the older one: %t", archived(), isArchived(t, s, older.StartVersion))
	}
}

// TestArchiveRequests holds what a pass costs: a listing when nothing is due, however many runs
// are retained, and no more than its own requests for a run that is.
func TestArchiveRequests(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		due  func(t *testing.T, s *objectStore)
		want requests
	}{
		{"nothing due", func(*testing.T, *objectStore) {}, requests{lists: 1}},
		// The events are the START's, the COMPLETE's and the FINISH's; then the sentinel and the marker.
		{"a run", func(t *testing.T, s *objectStore) { dueRun(t, s, "due", 0) }, requests{gets: 2, lists: 3, puts: 1, deletes: 5}},
		{"a child", func(t *testing.T, s *objectStore) {
			run := startChild(t, s, "due", ulid.Make())
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)
		}, requests{gets: 2, lists: 3, puts: 2, deletes: 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, wire := newLeaseHarness(t).wiredStore("node-a")
			for i := range 5 {
				finishRun(t, s, startRun(t, s, fmt.Sprintf("retained-%d", i)))
			}
			startRun(t, s, "live")
			tc.due(t, s)
			sent := len(wire.requests())
			s.runArchive(ctx)
			if got := countRequests(wire.since(sent)); got != tc.want {
				t.Errorf("the pass sent %+v, want %+v: %q", got, tc.want, wire.since(sent))
			}
			if plain := wire.unrouted(); len(plain) != 0 {
				t.Errorf("not leader-routed: %q", plain)
			}
		})
	}
}

// TestArchiveDeletesNothingPermanent: a pass runs to its end under an access key that may delete
// nothing of what the format keeps for good.
func TestArchiveDeletesNothingPermanent(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	var permanent []string
	for _, prefix := range append(fake.PermanentPrefixes(), fake.PermanentKeys()...) {
		permanent = append(permanent, "fsm/"+prefix)
	}
	h.s3.DenyDeletes("worker", permanent...)
	s := h.storeWith("node-a", 10*time.Second, h.s3.ClientAs("worker"))

	run := startChild(t, s, "child-1", ulid.Make())
	finishRun(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)
	s.runArchive(context.Background())
	if !isArchived(t, s, run.StartVersion) || len(listed(t, s, s.archiveDuePrefix())) != 0 {
		t.Error("the pass did not finish")
	}
}

// TestArchivedRunNeverBlocksItsResource: a lock whose delete failed at FINISH is taken over by the
// next start of the id once the run is archived, with no claim scan to reap it first.
func TestArchivedRunNeverBlocksItsResource(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	run := startRun(t, s, "locked")
	h.s3.SetFailDelete(runLockKey(s, run))
	finishRun(t, s, run)
	h.s3.SetFailDelete("")
	ageRun(t, s, run.StartVersion, pastRetention)
	s.runArchive(context.Background())
	if !isArchived(t, s, run.StartVersion) || objectGone(t, s, runLockKey(s, run)) {
		t.Fatal("want an archived run and its lock, or this tests nothing")
	}
	startRun(t, s, "locked")
}

// TestArchiveMetrics: every marker visited is counted by what became of it, and the oldest that is
// due is reported by how long it has been.
func TestArchiveMetrics(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	reader := sdkmetric.NewManualReader()
	instruments, err := newInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("fsm"))
	if err != nil {
		t.Fatal(err)
	}
	s.instruments = instruments
	oldest := func() int64 {
		return collect(t, reader)["fsm.archive.oldest_due"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value
	}

	s.runArchive(context.Background())
	if got := oldest(); got != 0 {
		t.Errorf("with nothing due the oldest is %d s overdue, want 0", got)
	}

	blocked := s.archiveDueKey(time.Now().Add(-s.cfg.archiveRetention()-48*time.Hour).Unix(), ulid.Make())
	if err := s.putIfAbsent(context.Background(), blocked, nil); err != nil {
		t.Fatal(err)
	}
	dueRun(t, s, "counted", 0)
	s.runArchive(context.Background())
	if got := oldest(); got < 48*3600 || got > 48*3600+60 {
		t.Errorf("the oldest is %d s overdue, want 48 hours", got)
	}
	counts := map[string]int64{}
	for _, point := range collect(t, reader)["fsm.archive.markers"].Data.(metricdata.Sum[int64]).DataPoints {
		result, _ := point.Attributes.Value(attrArchiveResult)
		counts[result.AsString()] = point.Value
	}
	if len(counts) != 2 || counts["compacted"] != 1 || counts["missing"] != 1 {
		t.Errorf("counted %v, want one compacted and one missing", counts)
	}
}
