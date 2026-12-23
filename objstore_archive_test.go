package fsm

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// pastRetention is an age comfortably beyond the default 7-day ArchiveRetention, so a run aged by
// it reads as reclaimable in every archive test.
const pastRetention = 8 * 24 * time.Hour

// ageRun moves a finished run's completion stamp, and with it its marker, to age in the past, so a
// pass finds it due without the test waiting out real time.
func ageRun(t *testing.T, s *objectStore, version ulid.ULID, age time.Duration) {
	t.Helper()
	ctx := context.Background()
	now := markerOf(t, s, version)
	stamp := time.Now().Add(-age).Unix()
	if err := s.putIdempotent(ctx, s.archiveDueKey(stamp, version), nil); err != nil {
		t.Fatalf("failed to age the marker of run %s: %v", version, err)
	}
	if _, err := s.casManifest(ctx, version, func(m *fsmv1.RunManifest) error {
		m.CompletionStamp = stamp
		return nil
	}); err != nil {
		t.Fatalf("failed to age run %s: %v", version, err)
	}
	if err := s.deleteObject(ctx, now); err != nil {
		t.Fatalf("failed to delete the old marker of run %s: %v", version, err)
	}
}

// markerOf is the key of the marker a finished run's manifest names.
func markerOf(t *testing.T, s *objectStore, version ulid.ULID) string {
	t.Helper()
	return s.archiveDueKey(mustManifest(t, s, version).GetCompletionStamp(), version)
}

// isArchived reports whether a compact record has taken the place of the run's manifest.
func isArchived(t *testing.T, s *objectStore, version ulid.ULID) bool {
	t.Helper()
	return manifestArchived(mustManifest(t, s, version))
}

// objectGone reports whether the key is absent, failing the test on any error other than not-found.
func objectGone(t *testing.T, s *objectStore, key string) bool {
	t.Helper()
	switch _, _, err := s.getObject(context.Background(), key); {
	case err == nil:
		return false
	case errors.Is(err, ErrFsmNotFound):
		return true
	default:
		t.Fatalf("unexpected error reading %s: %v", key, err)
		return false
	}
}

// TestFinishNamesItsMarker: a finished run's manifest names a marker that exists, which is all the
// archive pass finds it by, and leaves format 1's retention clock unset.
func TestFinishNamesItsMarker(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)

	run := startRun(t, s, "arch-marker")
	before := time.Now().Unix()
	finishRun(t, s, run)

	m := mustManifest(t, s, run.StartVersion)
	if got := m.GetCompletionStamp(); got < before {
		t.Fatalf("completion stamp is %d, want one set at the finish (>= %d)", got, before)
	}
	if objectGone(t, s, markerOf(t, s, run.StartVersion)) {
		t.Fatal("the marker the manifest names does not exist")
	}
}

func TestArchiveReapsCompletedRun(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	run := startRun(t, s, "arch-reap")
	finishRun(t, s, run)
	plantSentinel(t, s, run.StartVersion, "inert")
	ageRun(t, s, run.StartVersion, pastRetention)

	eventPrefix := s.eventPrefix(run.ID, run.Action, run.StartVersion)
	if keys, _ := s.listKeys(ctx, eventPrefix); len(keys) == 0 {
		t.Fatal("expected event objects before the pass")
	}

	s.runArchive(ctx)

	// Transient objects reclaimed.
	if !isArchived(t, s, run.StartVersion) {
		t.Fatal("expected the run archived")
	}
	if m := mustManifest(t, s, run.StartVersion); m.GetGeneration() != storageGeneration || m.GetOwnerNode() != "" || m.GetOwnerEpoch() != 0 {
		t.Errorf("the compact record is of generation %d, owned by %q under %d; want %d and no owner", m.GetGeneration(), m.GetOwnerNode(), m.GetOwnerEpoch(), storageGeneration)
	}
	if keys, _ := s.listKeys(ctx, eventPrefix); len(keys) != 0 {
		t.Fatalf("expected events deleted, %d remain", len(keys))
	}
	if !objectGone(t, s, s.cancelKey(run.StartVersion)) {
		t.Fatal("expected the cancel sentinel deleted")
	}

	// Durable record survives.
	if _, err := s.History(ctx, run.StartVersion); err != nil {
		t.Fatalf("history must survive archival, got %v", err)
	}
	runs, err := s.Runs(ctx, run.TypeName, run.ID, 0)
	if err != nil {
		t.Fatalf("Runs failed: %v", err)
	}
	if len(runs) != 1 || runs[0] != run.StartVersion {
		t.Fatalf("the resource entry must survive archival, got %v", runs)
	}
}

func TestArchiveKeepsWithinRetentionAndActive(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	// Completed but fresh: its stamp is now, within the default 7-day retention.
	fresh := startRun(t, s, "arch-fresh")
	finishRun(t, s, fresh)

	// Active: never finished, so still PENDING and still holding its resource lock.
	active := startRun(t, s, "arch-active")

	s.runArchive(ctx)

	if _, _, err := s.getManifest(ctx, fresh.StartVersion); err != nil {
		t.Fatalf("a within-retention run must be untouched, got %v", err)
	}
	if _, _, err := s.getManifest(ctx, active.StartVersion); err != nil {
		t.Fatalf("an active run must be untouched, got %v", err)
	}
	if objectGone(t, s, runLockKey(s, active)) {
		t.Fatal("an active run's lock must be untouched")
	}
}

func TestArchiveResumesPartialReap(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	run := startRun(t, s, "arch-partial")
	finishRun(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)

	// Simulate a crash after the events were deleted but before the manifest. Because the manifest
	// is deleted last, the run is still findable and the next pass finishes the reap.
	if err := s.deletePrefix(ctx, s.eventPrefix(run.ID, run.Action, run.StartVersion)); err != nil {
		t.Fatalf("failed to pre-delete events: %v", err)
	}

	s.runArchive(ctx)

	if !isArchived(t, s, run.StartVersion) {
		t.Fatal("expected the resumed pass to archive the run")
	}
	if _, err := s.History(ctx, run.StartVersion); err != nil {
		t.Fatalf("history must survive a resumed reap, got %v", err)
	}

	// A repeat pass over the already-reaped run is a clean no-op.
	s.runArchive(ctx)
}

func TestArchiveRepairsMissingHistory(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	run := startRun(t, s, "arch-repair")
	finishRun(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)

	// Simulate a finish that crashed after the manifest flip but before the history write.
	histKey := s.historyKey(ulid.Time(run.StartVersion.Time()).Format(time.DateOnly), run.StartVersion)
	if err := s.deleteObject(ctx, histKey); err != nil {
		t.Fatalf("failed to remove history: %v", err)
	}
	if _, err := s.readHistory(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("expected the history object gone before the pass, got %v", err)
	}

	s.runArchive(ctx)

	// History is reconstructed from the manifest and the FINISH event, then the run is reaped.
	hist, err := s.History(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("expected history reconstructed, got %v", err)
	}
	if hist.GetLastEvent().GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
		t.Fatalf("reconstructed history missing the finish event, got %v", hist.GetLastEvent().GetType())
	}
	if !isArchived(t, s, run.StartVersion) {
		t.Fatal("expected the run archived after repair")
	}
}

// TestHistoryReadableInFinishWindow verifies a peer can read a run's history the moment it can
// observe the run terminal. The owner flips the manifest before it writes history, and a peer's
// WaitRun returns at the flip — so a History that needed the history object would call a run that
// just finished unknown, and a caller deciding whether a child exists would start it again.
func TestHistoryReadableInFinishWindow(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)
	ctx := context.Background()

	run := startRun(t, a, "finish-window")
	run.fsmErr = RunErr{Err: errors.New("boom"), State: "exploding"}

	// Hold node-a inside its finish: the manifest is terminal, the history write has not landed.
	// The held write is released on every path, or a failure here would wedge the fake's shutdown.
	inWindow, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	h.s3.SetPrePut(func(key string) {
		if !strings.Contains(key, "/history/") {
			return
		}
		h.s3.SetPrePut(nil)
		close(inWindow)
		<-held
	})
	finished := make(chan error, 1)
	go func() {
		_, err := a.Append(ctx, run, finishEvent(run, "exploding"))
		finished <- err
	}()
	<-inWindow

	if err := b.WaitRun(ctx, run.StartVersion); err == nil || err.Error() != "boom" {
		t.Fatalf("expected the peer to observe the run's outcome at the manifest flip, got %v", err)
	}
	early, err := b.History(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("expected history readable once the run is observably terminal, got %v", err)
	}
	if got := early.GetLastEvent().GetError(); got != "boom" {
		t.Fatalf("expected the finish event's error in the early record, got %q", got)
	}

	release()
	if err := <-finished; err != nil {
		t.Fatalf("failed to finish run: %v", err)
	}
	durable, err := b.readHistory(ctx, run.StartVersion)
	if err != nil {
		t.Fatalf("failed to read the durable history: %v", err)
	}
	if !proto.Equal(early, durable) {
		t.Fatalf("the record read in the finish window differs from the durable one:\n early: %v\ndurable: %v", early, durable)
	}
}

func TestArchiveSkipsUnreconstructableHistory(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	run := startRun(t, s, "arch-norepair")
	finishRun(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)

	// Both the history record and the events (including the FINISH event) are gone, so the record
	// cannot be rebuilt: the run must be left intact rather than deleted.
	histKey := s.historyKey(ulid.Time(run.StartVersion.Time()).Format(time.DateOnly), run.StartVersion)
	if err := s.deleteObject(ctx, histKey); err != nil {
		t.Fatalf("failed to remove history: %v", err)
	}
	if err := s.deletePrefix(ctx, s.eventPrefix(run.ID, run.Action, run.StartVersion)); err != nil {
		t.Fatalf("failed to remove events: %v", err)
	}

	s.runArchive(ctx)

	if _, _, err := s.getManifest(ctx, run.StartVersion); err != nil {
		t.Fatalf("a run whose history cannot be rebuilt must not be deleted, got %v", err)
	}
	if _, err := s.History(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("expected history to remain absent, got %v", err)
	}
}

func TestArchivedFailedRunPreservesError(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)
	ctx := context.Background()

	// node-a starts and finishes a run with a halt error; the FINISH event and manifest both
	// record the cause.
	run := startRun(t, a, "arch-failed")
	run.fsmErr = RunErr{Err: halt(Abort(errors.New("boom"))), State: "exploding"}
	if _, err := a.Append(ctx, run, finishEvent(run, "exploding")); err != nil {
		t.Fatalf("failed to finish run with error: %v", err)
	}
	ageRun(t, a, run.StartVersion, pastRetention)

	a.runArchive(ctx)
	if !isArchived(t, a, run.StartVersion) {
		t.Fatal("expected the run archived")
	}

	// A peer that never ran the finish (no local finish state, manifest gone) must still observe
	// the run's error through the history fallback — otherwise archival turns a failure into a
	// silent success.
	switch err := b.WaitRun(ctx, run.StartVersion); {
	case err == nil:
		t.Fatal("archived failed run reported success; its error was lost when the manifest was reaped")
	case err.Error() != "boom":
		t.Fatalf("expected the run's error preserved through archival, got %v", err)
	case !isA[*AbortError](err):
		t.Fatalf("expected the run's error typed through archival, got %T", err)
	}
}

func TestArchiveConcurrentPassesAreSafe(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)
	ctx := context.Background()

	run := startRun(t, a, "arch-conc")
	finishRun(t, a, run)
	ageRun(t, a, run.StartVersion, pastRetention)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); a.runArchive(ctx) }()
	go func() { defer wg.Done(); b.runArchive(ctx) }()
	wg.Wait()

	if !isArchived(t, a, run.StartVersion) {
		t.Fatal("expected the run archived")
	}
	if _, err := a.History(ctx, run.StartVersion); err != nil {
		t.Fatalf("history must survive concurrent reaps, got %v", err)
	}
}

func TestArchiveLoopConsumesSignal(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)

	run := startRun(t, s, "arch-loop")
	finishRun(t, s, run)
	ageRun(t, s, run.StartVersion, pastRetention)

	// Waking the loop over archiveCh must run a pass; the send blocks until the loop receives.
	s.archiveCh <- struct{}{}

	deadline := time.After(5 * time.Second)
	for {
		if isArchived(t, s, run.StartVersion) {
			return
		}
		select {
		case <-deadline:
			t.Fatal("archive loop did not reap after the signal")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestArchiveDisabledStartsNoLoop(t *testing.T) {
	s3 := fake.NewS3(t)
	s, err := newObjectStore(context.Background(), slog.Default(), testInstruments(t), &ObjectStorageConfig{
		Bucket:          s3.Bucket(),
		Client:          s3.Client(),
		ArchiveDisabled: true,
	}, "node-a", nil, nil)
	if err != nil {
		t.Fatalf("failed to create object store: %v", err)
	}

	if s.archiveCh != nil || s.archiveDone != nil || s.archiveCancel != nil {
		t.Fatal("no archive loop state should be set when the loop is disabled")
	}
	// Close must not block waiting on a loop that never started.
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

// TestHistoryDuringArchival verifies History finds a run whose record the archive loop writes
// between History's reads: the first read is before the repair, and what the fallback then looks
// for has already been reaped.
func TestHistoryDuringArchival(t *testing.T) {
	for _, tc := range []struct {
		name string
		// parked is the fallback read held until the archive pass has finished.
		parked func(s *objectStore, manifest *fsmv1.RunManifest, version ulid.ULID) string
	}{
		{name: "manifest already reaped", parked: func(s *objectStore, _ *fsmv1.RunManifest, version ulid.ULID) string {
			return s.manifestKey(version)
		}},
		{name: "finish event already reaped", parked: func(_ *objectStore, manifest *fsmv1.RunManifest, _ ulid.ULID) string {
			return string(manifest.GetEndEventKey())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.store("node-a", 10*time.Second)
			ctx := context.Background()

			// A run past retention whose finish never wrote its history record.
			run := startRun(t, s, "arch-history-race")
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)
			date := ulid.Time(run.StartVersion.Time()).Format(time.DateOnly)
			if err := s.deleteObject(ctx, s.historyKey(date, run.StartVersion)); err != nil {
				t.Fatalf("failed to delete the history record: %v", err)
			}

			// Only the reader's request parks: the pass that follows reads the same key.
			key := tc.parked(s, mustManifest(t, s, run.StartVersion), run.StartVersion)
			var parked atomic.Bool
			held := h.s3.Hold(func(r *http.Request) bool {
				return r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, key) && parked.CompareAndSwap(false, true)
			})
			defer held.Release()

			type answer struct {
				history *fsmv1.HistoryEvent
				err     error
			}
			answered := make(chan answer, 1)
			go func() {
				he, err := s.History(ctx, run.StartVersion)
				answered <- answer{he, err}
			}()
			within(t, held.Arrived(), 5*time.Second, "the fallback read")

			s.runArchive(ctx)
			if !isArchived(t, s, run.StartVersion) {
				t.Fatal("expected the pass to archive the run")
			}
			held.Release()

			got := <-answered
			if got.err != nil {
				t.Fatalf("History = %v, want the record the pass wrote", got.err)
			}
			if typ := got.history.GetLastEvent().GetType(); typ != fsmv1.EventType_EVENT_TYPE_FINISH {
				t.Fatalf("the record ends in %v, want the run's FINISH", typ)
			}
		})
	}
}

// TestHistoryOfUnknownRun verifies a run no record of which exists is still not found, and what
// that answer costs.
func TestHistoryOfUnknownRun(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)

	before := h.s3.ConsistentReads() + h.s3.NonConsistentReads()
	if _, err := s.History(context.Background(), ulid.Make()); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("History = %v, want ErrFsmNotFound", err)
	}
	if got := h.s3.ConsistentReads() + h.s3.NonConsistentReads() - before; got != 3 {
		t.Fatalf("the answer took %d reads, want 3: the record, the manifest, the record again", got)
	}
}
