package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// countedStore is a wired node whose metrics can be read.
func (h *leaseHarness) countedStore(nodeID string) (*objectStore, *formatWire, *sdkmetric.ManualReader) {
	h.t.Helper()
	reader := sdkmetric.NewManualReader()
	instruments, err := newInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("fsm"))
	if err != nil {
		h.t.Fatalf("failed to create instruments: %v", err)
	}
	wire := newFormatWire(h.s3)
	cfg := wire.config()
	cfg.LeaseTimeout = 10 * time.Second
	s, err := newObjectStore(context.Background(), slog.New(slog.DiscardHandler), instruments, cfg, nodeID, nil, map[string]int{"jobs": 4}, defaultDrainTimeout)
	if err != nil {
		h.t.Fatalf("failed to create object store: %v", err)
	}
	h.t.Cleanup(func() { s.Close() })
	return s, wire, reader
}

func lockViolations(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	return counterValue(t, collect(t, reader), "fsm.object_storage.violations", "fsm.violation", "lock")
}

// contradiction is a lock naming a run that is not the one its key is for.
type contradiction struct {
	name string
	// lock is where the lock is, given the run it names.
	lock func(*objectStore, Run) string
}

var contradictions = []contradiction{
	{"another type", func(s *objectStore, run Run) string { run.TypeName = "aaa"; return s.lockKey(run) }},
	{"another action", func(s *objectStore, run Run) string { run.Action = "aaa"; return s.lockKey(run) }},
	{"another id", func(s *objectStore, run Run) string { run.ID = "aaa"; return s.lockKey(run) }},
	{"the form of a queued run", func(s *objectStore, run Run) string { run.Queue = "jobs"; return s.lockKey(run) }},
	{"another version", func(s *objectStore, run Run) string {
		run.Queue, run.StartVersion = "jobs", ulid.Make()
		return s.lockKey(run)
	}},
}

// TestContradictoryLockClaimsNothing: a claim scan that meets a lock naming a run of another identity
// claims that run once, by its own lock and for its own FSM, whichever lock is listed first. The
// contradictory lock is reported, and left for an operator.
func TestContradictoryLockClaimsNothing(t *testing.T) {
	t.Parallel()
	for _, tc := range contradictions {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, wire, reader := newLeaseHarness(t).countedStore("node-a")
			ctx := context.Background()
			run := startQueuedRun(t, s, "good-1", "") // no queue: only unowned
			lock := tc.lock(s, run)
			putLock(t, s, lock, run.StartVersion)

			sent := len(wire.requests())
			registered := []fsmKey{{typeName: "aaa", action: "deploy"}, {typeName: "orderReq", action: "aaa"}, deployKey}
			claimed, err := s.claimRuns(ctx, registered)
			if err != nil || len(claimed) != 1 || claimed[0].key != deployKey || claimed[0].resource.version != run.StartVersion {
				t.Fatalf("claimed %v, %v; want the run once, as %v", claimed, err, deployKey)
			}
			if n := countRequests(wire.since(sent)); n.deletes != 0 {
				t.Errorf("the scan deleted a lock: %q", wire.since(sent))
			}
			if n := lockViolations(t, reader); n != 1 {
				t.Errorf("%d violations counted, want 1", n)
			}

			run.token = claimed[0].resource.token
			finishRun(t, s, run)
			if objectGone(t, s, s.runEntryKey(run.TypeName, run.ID, run.Action, run.StartVersion)) {
				t.Error("the finished run has no entry under its own resource")
			}
			// The run is finished now, which is no reason to delete a lock that is not its own.
			if _, err := s.scanLocks(ctx, s.locksPrefix()); err != nil {
				t.Fatal(err)
			}
			if objectGone(t, s, lock) {
				t.Error("the contradictory lock was deleted")
			}
		})
	}
}

// TestStaleOwnerFreesNoOtherLock: a queued run's lock carries its version in its key. When its body
// names an old run that never was, the lock is not a stale one to delete: it is the live run's.
func TestStaleOwnerFreesNoOtherLock(t *testing.T) {
	t.Parallel()
	s, _, reader := newLeaseHarness(t).countedStore("node-a")
	run := startQueuedRun(t, s, "live-1", "jobs")
	old := testULID(t, uint64(time.Now().Add(-time.Hour).UnixMilli()))
	ctx := context.Background()
	hold, err := s.lockOwner(ctx, s.lockKey(run))
	if err != nil {
		t.Fatal(err)
	}
	body, err := lockBody(Run{StartVersion: old})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.putIfMatch(ctx, s.lockKey(run), body, hold.etag); err != nil {
		t.Fatal(err)
	}

	if _, err := s.scanLocks(ctx, s.locksPrefix()); err != nil {
		t.Fatal(err)
	}
	if objectGone(t, s, s.lockKey(run)) {
		t.Error("the scan deleted a live run's lock")
	}
	if n := lockViolations(t, reader); n != 1 {
		t.Errorf("%d violations counted, want 1", n)
	}
}

// TestContradictoryLockRefusesStart: a START that finds its lock naming a run of another identity
// fails with the contradiction, whether that run is live or finished. It neither says the resource
// is running nor takes the lock.
func TestContradictoryLockRefusesStart(t *testing.T) {
	t.Parallel()
	for _, finished := range []bool{false, true} {
		t.Run(fmt.Sprintf("finished %t", finished), func(t *testing.T) {
			t.Parallel()
			s, wire, reader := newLeaseHarness(t).countedStore("node-a")
			other := startRun(t, s, "other-1")
			if finished {
				finishRun(t, s, other)
			}
			run := Run{ID: "blocked-1", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			lock := s.lockKey(run)
			putLock(t, s, lock, other.StartVersion)

			sent := len(wire.requests())
			err := appendStarted(s, &run)
			if _, running := errors.AsType[*AlreadyRunningError](err); err == nil || running {
				t.Errorf("START = %v, want the contradiction", err)
			}
			if n := countRequests(wire.since(sent)); n.puts != 1 || n.deletes != 0 {
				t.Errorf("the refused START sent %q, want no write but its attempt at the lock", wire.since(sent))
			}
			if hold, err := s.lockOwner(context.Background(), lock); err != nil || hold.version != other.StartVersion {
				t.Errorf("the lock names %v, %v; want it left as it was", hold.version, err)
			}
			if n := lockViolations(t, reader); n != 1 {
				t.Errorf("%d violations counted, want 1", n)
			}
		})
	}
}

// TestStartAdoptsNoOtherRun: a START whose version already has a manifest adopts it as its own earlier
// attempt, and must not when that manifest is of another resource.
func TestStartAdoptsNoOtherRun(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	run := startRun(t, h.store("node-a", 10*time.Second), "first-1")
	// The same node restarted, so the lease it finds is its own.
	s, _, reader := h.countedStore("node-a")

	other := run
	other.ID, other.token = "second-1", nil
	err := appendStarted(s, &other)
	if _, unknown := errors.AsType[*StartUnknownError](err); !unknown {
		t.Errorf("START = %v, want unknown: its create was sent", err)
	}
	if owns(s, run.StartVersion) {
		t.Error("the START took the lease of another resource's run")
	}
	if n := lockViolations(t, reader); n != 1 {
		t.Errorf("%d violations counted, want 1", n)
	}
}

// TestContradictoryLockRunsNoOtherFSM: the same through a Manager, to the execution. The FSM of the
// type a contradictory lock is filed under never runs the run it names. That type's locks are scanned
// first, so its FSM would have the run before the run's own could.
func TestContradictoryLockRunsNoOtherFSM(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("submitter", 10*time.Second)
	run := startQueuedRun(t, s, "good-1", "")
	wrong := run
	wrong.TypeName = "gadgetReq"
	if wrong.TypeName >= run.TypeName {
		t.Fatalf("type %s is not scanned before %s", wrong.TypeName, run.TypeName)
	}
	putLock(t, s, s.lockKey(wrong), run.StartVersion)

	m := h.manager("worker", claimsFast)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ran := make(chan string, 8)
	if _, _, err := m.Register[gadgetReq, gadgetResp](run.Action).Start("created", func(context.Context, *Request[gadgetReq, gadgetResp]) (*Response[gadgetResp], error) {
		ran <- wrong.TypeName
		return nil, nil
	}).End("done").Build(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.Register[orderReq, orderResp](run.Action).Start("created", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) {
		ran <- run.TypeName
		return nil, nil
	}).End("done").Build(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Wait(ctx, run.StartVersion); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got := <-ran; got != run.TypeName || len(ran) != 0 {
		t.Errorf("the FSM of type %q ran the run, and %d more; want only that of %q", got, len(ran), run.TypeName)
	}
}

// TestClaimScanPassesAnUnusableLock: what will read the same again costs a claim scan that lock
// alone, on its own type and on the ones after it, and is reported and left. It is no failure of the
// scan, so the next pass begins where this one did. The queries refuse it.
func TestClaimScanPassesAnUnusableLock(t *testing.T) {
	t.Parallel()
	bad := Run{ID: "bad-1", Action: "deploy", TypeName: "orderReq", StartVersion: ulid.Make()}
	version, err := lockBody(bad)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name           string
		lock, manifest []byte
		spell          func(key string) string // nil for the library's own spelling
	}{
		{name: "a manifest that does not decode", lock: version, manifest: []byte{0xff}},
		{name: "a manifest that names no run", lock: version, manifest: []byte{}},
		{name: "a lock that names no run", lock: []byte("not a version")},
		{name: "a key spelled another way", lock: version, spell: func(key string) string { return strings.Replace(key, "/deploy", "/%64eploy", 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			s, _, reader := h.countedStore("node-a")
			ctx := context.Background()
			good := startQueuedRun(t, s, "good-1", "")
			next := Run{ID: "next-1", StartVersion: ulid.Make(), Action: "send", TypeName: "shipment"}
			if err := appendStartedWith(s, &next, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}); err != nil {
				t.Fatal(err)
			}
			lockKey := s.lockKey(bad)
			if tc.spell != nil {
				lockKey = tc.spell(lockKey)
			}
			seed(t, h.s3, lockKey, tc.lock)
			if tc.manifest != nil {
				seed(t, h.s3, s.manifestKey(bad.StartVersion), tc.manifest)
			}

			claimed, err := s.claimRuns(ctx, []fsmKey{deployKey, {typeName: "shipment", action: "send"}})
			if err != nil || len(claimed) != 2 || claimed[0].resource.version != good.StartVersion || claimed[1].resource.version != next.StartVersion {
				t.Errorf("claimRuns = %v, %v; want the two good runs", claimed, err)
			}
			if n := lockViolations(t, reader); n != 1 {
				t.Errorf("%d violations counted, want 1", n)
			}
			if last := s.failedScan.Load(); last != nil {
				t.Errorf("the next pass begins after type %q, as if its scan had failed", *last)
			}
			if objectGone(t, s, lockKey) {
				t.Error("the claim scan freed the resource of a run it could not read")
			}
			if active, err := s.ListActive(ctx); err == nil {
				t.Errorf("ListActive = %v and no error", active)
			}
			if runs, err := s.ActiveRuns(ctx, bad.TypeName, bad.ID); err == nil {
				t.Errorf("ActiveRuns = %v and no error", runs)
			}
		})
	}
}

// TestClaimScanReportsStorageFailure: a manifest storage did not answer for may be fine, so the scan
// fails, as it always has, and nothing is called a violation.
func TestClaimScanReportsStorageFailure(t *testing.T) {
	t.Parallel()
	s, wire, reader := newLeaseHarness(t).countedStore("node-a")
	run := startQueuedRun(t, s, "unread-1", "")
	wire.refuse("GET " + s.manifestKey(run.StartVersion))

	if claimed, err := s.claimRuns(context.Background(), []fsmKey{deployKey}); err == nil {
		t.Errorf("claimRuns = %v and no error", claimed)
	}
	if n := lockViolations(t, reader); n != 0 {
		t.Errorf("%d violations counted for a refused read", n)
	}
	wire.allow()
	if claimed, err := s.claimRuns(context.Background(), []fsmKey{deployKey}); err != nil || len(claimed) != 1 {
		t.Errorf("claimRuns = %v, %v once storage answers; want the run", claimed, err)
	}
}

// TestFailingScanStarvesNoOtherType: a type whose scan storage fails every time ends each pass it is
// met in, and is reported. The types around it are all claimed within a pass or two, because the
// next pass begins with the type after it.
func TestFailingScanStarvesNoOtherType(t *testing.T) {
	t.Parallel()
	s, wire, _ := newLeaseHarness(t).countedStore("node-a")
	var keys []fsmKey
	runs := map[string]Run{}
	for _, typeName := range []string{"a", "b", "c", "d"} {
		run := Run{ID: "res-1", StartVersion: ulid.Make(), Action: "deploy", TypeName: typeName}
		if err := appendStartedWith(s, &run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, fsmKey{typeName: typeName, action: run.Action})
		runs[typeName] = run
	}
	wire.refuse("GET " + s.manifestKey(runs["a"].StartVersion))
	wire.refuse("GET " + s.manifestKey(runs["c"].StartVersion))
	resume := func(typeName string) {
		t.Helper()
		if _, err := s.claimRuns(context.Background(), []fsmKey{{typeName: typeName, action: "deploy"}}); err == nil {
			t.Errorf("the resume of type %q reported no failure", typeName)
		}
	}

	for pass, want := range [][]string{nil, {"b"}, {"d"}} {
		// A failed Resume of one type between passes does not send the next pass back.
		resume("c")
		sent := len(wire.requests())
		claimed, err := s.claimRuns(context.Background(), keys)
		if err == nil {
			t.Errorf("pass %d reported no failure", pass)
		}
		var got []string
		for _, c := range claimed {
			got = append(got, c.key.typeName)
		}
		if !slices.Equal(got, want) {
			t.Errorf("pass %d claimed types %q, want %q", pass, got, want)
		}
		if last := wire.since(sent)[len(wire.since(sent))-1]; !strings.HasPrefix(last, "GET "+s.runsPrefix()) {
			t.Errorf("pass %d went on after the failure, to %s", pass, last)
		}
	}

	wire.allow()
	if claimed, err := s.claimRuns(context.Background(), keys); err != nil || len(claimed) != 2 {
		t.Errorf("claimed %v, %v once storage answers; want the last two", claimed, err)
	}
}

// TestNewRefusesAQueueItCannotStore: a queue whose roster key is over storage's limit could admit no
// run on any node, so the store is refused before it sends anything. One at the limit opens.
func TestNewRefusesAQueueItCannotStore(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	open := func(name string) (int, error) {
		wire := newFormatWire(h.s3)
		s, err := newObjectStore(context.Background(), slog.New(slog.DiscardHandler), testInstruments(t), wire.config(), "node-a", nil, map[string]int{"jobs": 1, name: 1}, defaultDrainTimeout)
		if err == nil {
			t.Cleanup(func() { s.Close() })
		}
		return len(wire.requests()), err
	}

	room := maxKeyBytes - len((&objectStore{cfg: &ObjectStorageConfig{}}).queueKey(""))
	// A slash is three bytes of key.
	fits := "/" + strings.Repeat("q", room-len("%2F"))
	if sent, err := open(fits + "q"); err == nil || sent != 0 {
		t.Errorf("one byte over: %v after %d requests, want a refusal before any", err, sent)
	}
	if _, err := open(fits); err != nil {
		t.Errorf("at the limit: %v", err)
	}
}

// TestStartChecksEveryKeyOfTheRun: a run is refused before anything is sent when any key it will ever
// need is over storage's limit, whichever of them is the longest, and runs to its end when that one
// is exactly at the limit.
func TestStartChecksEveryKeyOfTheRun(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		run  Run
		// longest is the key that meets the limit first.
		longest func(*objectStore, Run) string
	}{
		{"the event", Run{TypeName: "t", Action: "a"}, func(s *objectStore, r Run) string {
			return s.eventKey(r.ID, r.Action, r.StartVersion, r.StartVersion)
		}},
		{"the event of a child", Run{ID: "a-longer-id", TypeName: "t", Action: "a", Parent: ulid.Make()}, func(s *objectStore, r Run) string {
			return s.eventKey(r.ID, r.Action, r.StartVersion, r.StartVersion)
		}},
		{"the completion entry of a child", Run{ID: "i", TypeName: "t", Action: "a", Parent: ulid.Make()}, func(s *objectStore, r Run) string {
			return s.completionKey(r.Parent, r.StartVersion)
		}},
		{"the resource entry", Run{TypeName: "a/type/whose/name/is/longer/than/a/version", Action: "a"}, func(s *objectStore, r Run) string {
			return s.runEntryKey(r.TypeName, r.ID, r.Action, r.StartVersion)
		}},
		{"the queue", Run{ID: "i", TypeName: "t", Action: "a", Queue: strings.Repeat("q", 70)}, func(s *objectStore, r Run) string {
			return s.queueKey(r.Queue)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			run := tc.run
			run.StartVersion = ulid.Make()

			// The prefix is what takes the key to the limit, so a short name can meet it.
			open := func(over int) (*objectStore, *formatWire) {
				t.Helper()
				wire := newFormatWire(h.s3)
				cfg := wire.config()
				cfg.Prefix = "p"
				short := len(tc.longest(&objectStore{cfg: cfg}, run))
				cfg.Prefix = strings.Repeat("p", 1+maxKeyBytes-short+over)
				// A node that has not configured the queue may still be asked to start a run on it.
				s, err := newObjectStore(context.Background(), slog.New(slog.DiscardHandler), testInstruments(t), cfg, "node-a", nil, nil, defaultDrainTimeout)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close() })
				return s, wire
			}

			s, wire := open(1)
			sent := len(wire.requests())
			long := run
			if err := appendStarted(s, &long); !errors.Is(err, ErrIDTooLong) {
				t.Errorf("START one byte over = %v, want ErrIDTooLong", err)
			}
			if got := wire.since(sent); len(got) != 0 {
				t.Errorf("the refused START sent %q", got)
			}

			s, _ = open(0)
			if key := tc.longest(s, run); len(key) != maxKeyBytes {
				t.Fatalf("the key is %d bytes, want the limit", len(key))
			}
			if err := appendStarted(s, &run); err != nil {
				t.Fatalf("START at the limit: %v", err)
			}
			finishRun(t, s, run)
			if run.Parent != (ulid.ULID{}) && objectGone(t, s, s.completionKey(run.Parent, run.StartVersion)) {
				t.Error("the finished child has no completion entry")
			}
			ageRun(t, s, run.StartVersion, pastRetention)
			s.runArchive(context.Background())
			if !isArchived(t, s, run.StartVersion) {
				t.Error("the finished run was not archived")
			}
		})
	}
}

var (
	versionInKey = regexp.MustCompile(`[0-9A-HJKMNP-TV-Z]{26}`)
	dateInKey    = regexp.MustCompile(`\d{4}-\d{2}-\d{2}`)
	stampInKey   = regexp.MustCompile(`/\d{10}/`)
)

// TestRunKeysAreEveryKeyWritten holds the list START checks to what a run writes over its life: a
// queued child that is signaled, canceled, finished and archived.
func TestRunKeysAreEveryKeyWritten(t *testing.T) {
	t.Parallel()
	s, wire, _ := newLeaseHarness(t).countedStore("node-a")
	ctx := context.Background()
	shape := func(key string) string {
		key = stampInKey.ReplaceAllString(key, "/<stamp>/")
		return dateInKey.ReplaceAllString(versionInKey.ReplaceAllString(key, "<version>"), "<date>")
	}

	sent := len(wire.requests())
	run := startQueuedChild(t, s, "all-1", "jobs", ulid.Make())
	claimed, won := s.claimEntry(ctx, deployKey, scanOne(t, s), verdicts{})
	if !won {
		t.Fatal("the run was not claimed")
	}
	run.token = claimed.resource.token
	if err := s.recordSignal(ctx, run, &fsmv1.Signal{Id: ulid.Make().String(), Name: "poke"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.requestCancel(ctx, run.StartVersion, errors.New("stop")); err != nil {
		t.Fatal(err)
	}
	finishRun(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)
	s.runArchive(ctx)

	var listed, written []string
	for _, key := range s.runKeys(run) {
		listed = append(listed, shape(key))
	}
	for _, request := range wire.since(sent) {
		if key, put := strings.CutPrefix(request, http.MethodPut+" "); put {
			written = append(written, shape(key))
		}
	}
	for _, keys := range []*[]string{&listed, &written} {
		slices.Sort(*keys)
		*keys = slices.Compact(*keys)
	}
	if !slices.Equal(listed, written) {
		t.Errorf("START checks\n%s\nand the run wrote\n%s", strings.Join(listed, "\n"), strings.Join(written, "\n"))
	}
}
