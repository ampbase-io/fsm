package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// archive is the object backend's background cleanup loop, the counterpart to boltStore.archive.
// A finished run is found by its marker, archive-due/<stamp>/<run_version>, which FINISH writes
// before the flip and names in the manifest. Once the marker is past ArchiveRetention the pass makes
// the run's history and its completion entry durable, deletes its events, signals, cancel sentinel
// and link, and replaces its manifest with a compact record, which is kept for good. The marker goes
// last, so a pass that stops anywhere is repaired by the next. Every step is idempotent or a
// compare-and-swap, so nodes running the pass at once cost each other requests and nothing more.
//
// The pass runs on a long jittered interval and exits when ctx is canceled (Close). archiveCh
// lets a test wake the loop between intervals; a test asserting on the effect drives runArchive
// directly.
func (s *objectStore) archive(ctx context.Context) {
	defer close(s.archiveDone)

	timer := time.NewTimer(withJitter(s.cfg.archiveInterval()))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.archiveCh:
			s.runArchive(ctx)
		case <-timer.C:
			s.runArchive(ctx)
			timer.Reset(withJitter(s.cfg.archiveInterval()))
		}
	}
}

// archivePassLimit is how many markers one pass visits at most.
const archivePassLimit = 10_000

// archiveResult is what the pass made of one marker, as fsm.archive.result reports it.
type archiveResult string

const (
	// The run was archived, and its marker deleted.
	archiveCompacted archiveResult = "compacted"
	// What an aborted START left was deleted, and its marker.
	archiveAborted archiveResult = "aborted"
	// The run was archived already, or finished under another marker: this one was deleted.
	archiveRedundant archiveResult = "redundant"
	// The marker of a FINISH that did not end its run, which is still live. Kept: the FINISH may
	// yet land.
	archiveLive archiveResult = "live"
	// The manifest changed under the pass, which is a peer archiving the same run. Kept for the
	// next visit to delete.
	archiveContended archiveResult = "contended"
	// No manifest under the run's version, a marker or a manifest this version cannot make sense
	// of, and a step that failed. Kept, and logged at Error.
	archiveMissing archiveResult = "missing"
	archiveUnknown archiveResult = "unknown"
	archiveFailed  archiveResult = "failed"
)

// archivePass is one pass over the due markers, those stamped no later than cutoff. It stops after
// the page of markers that uses up its time or its count.
type archivePass struct {
	cutoff int64

	deadline time.Time
	left     int

	results map[archiveResult]int

	// oldest is the lowest stamp of the markers met, 0 when none was. It is the oldest there is only
	// when no marker before it went unread: see runArchive.
	oldest int64
}

// met notes a page of markers. One whose key is malformed has no stamp to go by.
func (p *archivePass) met(due []archiveMarker) {
	for _, m := range due {
		if m.malformed == nil && (p.oldest == 0 || m.stamp < p.oldest) {
			p.oldest = m.stamp
		}
	}
}

// overdue is how long the oldest marker met has been due, 0 when none was met.
func (p *archivePass) overdue() int64 {
	if p.oldest == 0 {
		return 0
	}
	return p.cutoff - p.oldest
}

func (p *archivePass) spent() bool {
	return p.left <= 0 || time.Now().After(p.deadline)
}

// runArchive visits every due marker once, going on from where the last pass stopped and wrapping
// round at the retention cutoff, until it is done or spent. A marker that cannot be processed is
// passed over and met again on the next round, so it never holds up the rest.
func (s *objectStore) runArchive(ctx context.Context) {
	now := time.Now()
	pass := &archivePass{
		cutoff:   now.Add(-s.cfg.archiveRetention()).Unix(),
		deadline: now.Add(s.cfg.archiveInterval()),
		left:     archivePassLimit,
		results:  map[archiveResult]int{},
	}

	from, newest := s.archivedThrough, s.archiveDueKey(pass.cutoff, lastVersion)
	done, err := s.visitMarkers(ctx, pass, from, newest)
	fromOldest := from == ""
	if done && !fromOldest {
		// What this portion meets sorts before all the first one did, and meeting nothing says
		// nothing of what the first one left.
		later := pass.oldest
		pass.oldest = 0
		done, err = s.visitMarkers(ctx, pass, "", min(from, newest))
		fromOldest = pass.oldest != 0
		if !fromOldest {
			pass.oldest = later
		}
	}
	if done {
		s.archivedThrough = ""
	}

	if ctx.Err() != nil {
		return
	}
	// A pass that stopped short of the oldest markers does not know how old they are, so the gauge
	// keeps what an earlier one found.
	if done || (fromOldest && pass.oldest != 0) {
		s.instruments.archiveOldestDue(ctx, pass.overdue())
	}
	if err != nil {
		s.logger.ErrorContext(ctx, "archive: failed to list due markers", "error", err)
	}
	if len(pass.results) > 0 {
		s.logger.InfoContext(ctx, "archive: visited finished runs past retention", "results", pass.results, "complete", done)
	}
}

// visitMarkers visits the markers after one key, or from the oldest when it is empty, up to and
// including another. It reports whether it got to the end of them.
func (s *objectStore) visitMarkers(ctx context.Context, pass *archivePass, after, through string) (bool, error) {
	ended := true
	err := s.listPages(ctx, s.archiveDuePrefix(), after, nil, func(page []s3types.Object) bool {
		var due []archiveMarker
		more := true
		for _, object := range page {
			key := aws.ToString(object.Key)
			if key > through {
				more = false
				break
			}
			due = append(due, s.parseMarker(key))
		}

		pass.met(due)
		s.archiveMarkers(ctx, pass, due)
		// Only after a page that moved the position on: stopping at one that did not would stop
		// every later pass there too, and none would wrap round.
		if (more && len(due) > 0 && pass.spent()) || ctx.Err() != nil {
			ended = false
		}
		return more && ended
	})
	return ended && err == nil, err
}

// archiveMarkers visits markers, scanFanout at a time, and moves the pass's position past them.
func (s *objectStore) archiveMarkers(ctx context.Context, pass *archivePass, due []archiveMarker) {
	if len(due) == 0 {
		return
	}
	results, _ := fanOut(due, func(m archiveMarker) (archiveResult, error) {
		result, err := s.archiveRun(ctx, m)
		if errors.Is(err, errRecordMismatch) {
			s.instruments.violation(ctx, violationRecord)
		}
		if err != nil && ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "archive: kept a marker", "error", err, "key", m.key, "result", result)
		}
		return result, nil
	})
	for _, result := range results {
		pass.results[result]++
		s.instruments.archiveVisit(ctx, result)
	}
	pass.left -= len(due)
	s.archivedThrough = due[len(due)-1].key
}

// archiveMarker is a due marker, read from its key: its body is empty.
type archiveMarker struct {
	key string

	stamp int64

	version ulid.ULID

	malformed error
}

func (s *objectStore) archiveDuePrefix() string {
	return s.key("archive-due") + "/"
}

// archiveDueKey is the marker of a FINISH that began at stamp, in Unix seconds. The stamp's fixed
// width makes the listing's order the order the markers fall due in.
func (s *objectStore) archiveDueKey(stamp int64, version ulid.ULID) string {
	return s.archiveDuePrefix() + fmt.Sprintf("%010d", stamp) + "/" + version.String()
}

// lastVersion sorts after every other run version.
var lastVersion = invertVersion(ulid.ULID{})

// parseMarker reads a marker's key. Only the key archiveDueKey builds is a marker's: a stamp of any
// other width parses to the same second and sorts elsewhere, before the retention cutoff included.
func (s *objectStore) parseMarker(key string) archiveMarker {
	stamp, version, _ := strings.Cut(strings.TrimPrefix(key, s.archiveDuePrefix()), "/")
	seconds, err := strconv.ParseUint(stamp, 10, 63)
	if err != nil {
		return archiveMarker{key: key, malformed: fmt.Errorf("malformed archive marker: %w", err)}
	}
	parsed, err := ulid.ParseStrict(version)
	if err != nil {
		return archiveMarker{key: key, malformed: fmt.Errorf("malformed archive marker: %w", err)}
	}
	if want := s.archiveDueKey(int64(seconds), parsed); key != want {
		return archiveMarker{key: key, malformed: fmt.Errorf("malformed archive marker: the marker it parses to is %s", want)}
	}
	return archiveMarker{key: key, stamp: int64(seconds), version: parsed}
}

// archiveRun does what a due marker asks, going by what is stored under the run's version. A
// marker is deleted only over a run that is archived, or that finished under another marker:
// neither ever changes, so the delete needs no condition. Any other marker is kept.
func (s *objectStore) archiveRun(ctx context.Context, m archiveMarker) (archiveResult, error) {
	if m.malformed != nil {
		return archiveUnknown, m.malformed
	}

	manifest, etag, err := s.getManifest(ctx, m.version)
	if aborted, ok := errors.AsType[*startAborted](err); ok {
		return s.archiveAbort(ctx, m, aborted.record)
	}
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return archiveMissing, fmt.Errorf("run %s has a marker and no manifest", m.version)
	case errors.Is(err, errManifestUnusable):
		s.violation(ctx, violationOwnership, "a marked run's manifest is unusable, leaving it", "error", err, versionAttr(m.version))
		return archiveUnknown, err
	case err != nil:
		return archiveFailed, err
	case manifest.GetGeneration() != storageGeneration:
		// Compaction writes over a finished manifest, which nothing else does and no fence guards, and
		// would drop what this version does not know.
		s.violation(ctx, violationOwnership, "a marked run is of another storage generation, leaving it", "generation", manifest.GetGeneration(), versionAttr(m.version))
		return archiveUnknown, fmt.Errorf("run %s is of storage generation %d", m.version, manifest.GetGeneration())
	}

	switch status := manifest.GetStatus(); status {
	case fsmv1.RunState_RUN_STATE_PENDING, fsmv1.RunState_RUN_STATE_RUNNING:
		return archiveLive, nil
	case fsmv1.RunState_RUN_STATE_ARCHIVED:
		return s.dropMarker(ctx, m, archiveRedundant)
	case fsmv1.RunState_RUN_STATE_COMPLETE:
		switch manifest.GetCompletionStamp() {
		case m.stamp:
			return s.compactRun(ctx, m, manifest, etag)
		default:
			return s.dropOutrunMarker(ctx, m, manifest)
		}
	default: // getManifest returns no other
		return archiveUnknown, fmt.Errorf("run %s is in state %s", m.version, status)
	}
}

// dropOutrunMarker deletes the marker of a FINISH that did not end its run, which finished under
// another. The marker the manifest names has to be there: it was written before the flip and stays
// until the run is archived. Without it this one is all that still leads to the run.
func (s *objectStore) dropOutrunMarker(ctx context.Context, m archiveMarker, manifest *fsmv1.RunManifest) (archiveResult, error) {
	named := s.archiveDueKey(manifest.GetCompletionStamp(), m.version)
	switch _, _, err := s.getObject(ctx, named); {
	case errors.Is(err, ErrFsmNotFound):
		// A peer may have archived the run since its manifest was read; then the next visit drops it.
		return archiveUnknown, fmt.Errorf("finished run %s names the marker %s, which does not exist", m.version, named)
	case err != nil:
		return archiveFailed, err
	}
	return s.dropMarker(ctx, m, archiveRedundant)
}

func (s *objectStore) dropMarker(ctx context.Context, m archiveMarker, result archiveResult) (archiveResult, error) {
	if err := s.deleteObject(ctx, m.key); err != nil {
		return archiveFailed, err
	}
	return result, nil
}

// compactRun archives one finished run, whose manifest was read at etag. Nothing is deleted before
// what replaces it is durable: history before the events it can be rebuilt from, the completion
// entry before the link, and the compact record before the marker, which until then brings the next
// pass back to whatever this one left undone.
func (s *objectStore) compactRun(ctx context.Context, m archiveMarker, manifest *fsmv1.RunManifest, etag string) (archiveResult, error) {
	if err := s.ensureHistory(ctx, m.version, manifest); err != nil {
		return archiveFailed, err
	}

	// The links under children/<version>/ are not this run's to delete: each belongs to the child it
	// names, which may still be running.
	if _, err := s.completeChild(ctx, m.version, manifest); err != nil {
		return archiveFailed, fmt.Errorf("record %s under its parent: %w", m.version, err)
	}

	// Signals the run never read, and a sentinel whose cancel lost the race with FINISH.
	if err := s.deletePrefix(ctx, s.signalPrefix(m.version)); err != nil {
		return archiveFailed, err
	}
	if err := s.deleteObject(ctx, s.cancelKey(m.version)); err != nil {
		return archiveFailed, err
	}

	// TODO(scale): deletePrefix deletes one key per round trip; a very event-heavy run could use an
	// S3 batch delete (up to 1000 keys) or a bounded fan-out.
	if err := s.deletePrefix(ctx, s.eventPrefix(manifest.GetResourceId(), manifest.GetAction(), m.version)); err != nil {
		return archiveFailed, err
	}

	record, err := proto.Marshal(compactRecord(manifest))
	if err != nil {
		return archiveFailed, fmt.Errorf("marshal compact record of %s: %w", m.version, err)
	}
	switch err := s.putIfMatch(ctx, s.manifestKey(m.version), record, etag); {
	case errors.Is(err, errEtagMismatch):
		return archiveContended, nil
	case err != nil:
		return archiveFailed, err
	}
	return s.dropMarker(ctx, m, archiveCompacted)
}

// compactRecord is what is kept of an archived run's manifest, for good: which run it was, the two
// options its lock's key depends on, how it ended, and the event and the marker of the FINISH that
// ended it.
func compactRecord(m *fsmv1.RunManifest) *fsmv1.RunManifest {
	return &fsmv1.RunManifest{
		Status:          fsmv1.RunState_RUN_STATE_ARCHIVED,
		ResourceType:    m.GetResourceType(),
		ResourceId:      m.GetResourceId(),
		Action:          m.GetAction(),
		RunVersion:      m.GetRunVersion(),
		Parent:          m.GetParent(),
		Queue:           m.GetQueue(),
		Exclusive:       m.GetExclusive(),
		Error:           m.GetError(),
		HaltKind:        m.GetHaltKind(),
		ErrorState:      m.GetErrorState(),
		EndEventKey:     m.GetEndEventKey(),
		CompletionStamp: m.GetCompletionStamp(),
		Generation:      m.GetGeneration(),
	}
}

// ensureHistory makes sure the run has a durable history record, and that it is this run's: all that
// is left to tell what the pass deletes next. Every field of it is held to the manifest or to the
// FINISH event. When a finish that crashed after the manifest flip left it missing, one is written as
// that finish would have, from those two. Only when storage says that event does not exist is it built
// from the manifest alone, and says so (reconstructed). An error leaves the run whole for a later pass:
// storage failed, or what is stored of the run contradicts itself, which is never written over.
func (s *objectStore) ensureHistory(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) error {
	history, err := s.readHistoryOf(ctx, version, manifest)
	recorded := err == nil
	if err != nil && !errors.Is(err, ErrFsmNotFound) {
		return err
	}

	finishEvent, err := s.finishEventFromManifest(ctx, manifest)
	switch {
	case recorded && errors.Is(err, errKeyAbsent):
		// A pass that got further deleted it, having found that the record tells the same.
		return nil
	case err != nil && !errors.Is(err, errKeyAbsent):
		return fmt.Errorf("read what ended %s: %w", version, err)
	case recorded:
		return checkRecordedFinish(history, finishEvent)
	}

	// The history and the completion entry made from the manifest are for good.
	if err := s.checkLockLeft(ctx, version, manifest); err != nil {
		return err
	}
	if err := s.checkParent(ctx, version, manifest); err != nil {
		return err
	}
	if finishEvent == nil {
		return s.reconstructHistory(ctx, version, manifest)
	}
	err = s.createHistory(ctx, version, historyFromManifest(manifest, finishEvent))
	if errors.Is(err, errPreconditionFailed) {
		// The record that got there first is the one that stays.
		history, err = s.readHistoryOf(ctx, version, manifest)
		if err == nil {
			err = checkRecordedFinish(history, finishEvent)
		}
	}
	return err
}

// checkLockLeft holds a run with no history record to its lock, if its finisher crashed before
// deleting it. Nothing else tells of a parent or a queue option that the manifest has lost, so a lock
// nobody can read keeps the run too: waiting for its repair costs a marker, and compaction is for good.
func (s *objectStore) checkLockLeft(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) error {
	hold, err := s.lockOf(ctx, version, manifest)
	if errors.Is(err, ErrFsmNotFound) {
		return nil
	}
	if err == nil {
		err = s.checkLock(hold, manifest)
	}
	if unusableRecord(err) {
		return fmt.Errorf("%w: %w", errRecordMismatch, err)
	}
	return err
}

// checkParent holds the parent a manifest names to what the run's START or its finish wrote under
// that parent: the link, or the completion entry that took over from it. The link is read first,
// because it goes only once the entry is there.
func (s *objectStore) checkParent(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) error {
	parent, err := manifestParent(manifest)
	if err != nil || parent == (ulid.ULID{}) {
		return err
	}
	for _, key := range []string{s.childKey(parent, version), s.completionKey(parent, version)} {
		if _, _, err := s.getObject(ctx, key); !errors.Is(err, ErrFsmNotFound) {
			return err
		}
	}
	return fmt.Errorf("%w: manifest of %s names parent %s, which has no such child", errRecordMismatch, version, parent)
}

// readHistoryOf reads the history record of the run whose terminal manifest, or compact record, is
// given.
func (s *objectStore) readHistoryOf(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) (*fsmv1.HistoryEvent, error) {
	history, err := s.readHistory(ctx, version)
	if err != nil {
		return nil, err
	}
	if err := checkHistoryOf(manifest, history); err != nil {
		return nil, err
	}
	return history, nil
}

// reconstructHistory writes the run's history record from its manifest alone. A record that appears
// first stands: a peer's pass wrote it from the event and then deleted that, between this pass's
// reads of the two.
func (s *objectStore) reconstructHistory(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) error {
	if err := s.checkRemains(ctx, version, manifest); err != nil {
		// A peer's pass that wrote the record since may be part way through deleting the events.
		if _, readErr := s.readHistoryOf(ctx, version, manifest); readErr == nil {
			return nil
		}
		return err
	}
	history := historyFromManifest(manifest, reconstructedFinish(manifest))
	history.Reconstructed = true

	switch err := s.createHistory(ctx, version, history); {
	case errors.Is(err, errPreconditionFailed):
		_, err := s.readHistoryOf(ctx, version, manifest)
		return err
	case err != nil:
		return err
	}
	s.instruments.archiveReconstruction(ctx)
	s.logger.WarnContext(ctx, "archive: finish event is gone, rebuilt the run's history from its manifest", versionAttr(version))
	return nil
}

// checkRemains holds a manifest that a history is about to be made from to what else is left of the run.
func (s *objectStore) checkRemains(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) error {
	if err := s.checkResourceEntry(ctx, version, manifest); err != nil {
		return err
	}
	return s.checkLeftEvents(ctx, version, manifest)
}

// checkResourceEntry holds a finished run's manifest to the entry its FINISH wrote for its resource
// before the flip, and which is for good: with no event left, it is what else tells the run's type.
func (s *objectStore) checkResourceEntry(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) error {
	key := s.runEntryKey(manifest.GetResourceType(), manifest.GetResourceId(), manifest.GetAction(), version)
	_, _, err := s.getObject(ctx, key)
	if errors.Is(err, errKeyAbsent) {
		return fmt.Errorf("%w: finished run %s has no entry %s", errRecordMismatch, version, key)
	}
	return err
}

// checkLeftEvents holds a manifest whose FINISH event is gone to the run's other events that tell an
// end: any FINISH, and the CANCELs of transitions the run did not get past. One that tells the end the
// manifest does may be of an attempt that lost. One that does not may be of the attempt that ended the
// run, which the manifest then misnames, so nobody can tell which is right.
func (s *objectStore) checkLeftEvents(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) error {
	events, err := s.listRunEvents(ctx, manifest.GetResourceId(), manifest.GetAction(), version)
	if err != nil {
		return fmt.Errorf("read what is left of the events of %s: %w", version, err)
	}
	var (
		halts  []*fsmv1.StateEvent
		passed = map[string]bool{}
	)
	for _, event := range events {
		switch event.GetType() {
		case fsmv1.EventType_EVENT_TYPE_FINISH:
			if err := checkFinishOf(manifest, event); err != nil {
				return fmt.Errorf("the finish event of %s is gone and another is left: %w", version, err)
			}
		case fsmv1.EventType_EVENT_TYPE_CANCEL:
			halts = append(halts, event)
		case fsmv1.EventType_EVENT_TYPE_COMPLETE:
			// One of an iteration does not end a repeated transition, which can halt in the next.
			if event.GetIterationsCompleted() == 0 {
				passed[event.GetState()] = true
			}
		}
	}

	// An owner fenced as it halted leaves a CANCEL that did not stand, and the next one ran the
	// transition again. Two nodes' clocks differ, so the order of the events does not tell.
	halts = slices.DeleteFunc(halts, func(halt *fsmv1.StateEvent) bool { return passed[halt.GetState()] })
	agrees := func(halt *fsmv1.StateEvent) bool { return haltedAs(halt, manifest) }
	if len(halts) != 0 && !slices.ContainsFunc(halts, agrees) {
		return fmt.Errorf("%w: the finish event of %s is gone and its cancel events record another outcome", errRecordMismatch, version)
	}
	return nil
}

// haltedAs reports whether a CANCEL event records the outcome the manifest does. A run resumed between
// the two finished with the kind a resume rebuilds, which is not a HANDOFF's.
func haltedAs(halt *fsmv1.StateEvent, m *fsmv1.RunManifest) bool {
	resumed := outcomeKind(outcomeError(halt.GetHaltKind(), halt.GetError()))
	return halt.GetError() == m.GetError() &&
		halt.GetErrorState() == m.GetErrorState() &&
		(halt.GetHaltKind() == m.GetHaltKind() || resumed == m.GetHaltKind())
}

// reconstructedFinish is a finished run's FINISH event as far as its manifest tells it. Retries,
// iterations and consumed signals stay unset, as a FINISH never carries them; the signals the run
// left unread are lost.
func reconstructedFinish(m *fsmv1.RunManifest) *fsmv1.StateEvent {
	return &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_FINISH,
		Id:           m.GetResourceId(),
		ResourceType: m.GetResourceType(),
		Action:       m.GetAction(),
		State:        m.GetFinalState(),
		Error:        m.GetError(),
		HaltKind:     m.GetHaltKind(),
		ErrorState:   m.GetErrorState(),
		Response:     m.GetLatestResponse(),
		RunVersion:   m.GetRunVersion(),
	}
}

// checkEventKeys refuses a finished run's manifest whose event keys are not ones this run writes, or
// whose last event is not the one that ended it.
func (s *objectStore) checkEventKeys(version ulid.ULID, manifest *fsmv1.RunManifest) error {
	prefix := s.eventPrefix(manifest.GetResourceId(), manifest.GetAction(), version)
	for _, key := range []string{string(manifest.GetStartEventKey()), string(manifest.GetEndEventKey())} {
		event, ours := strings.CutPrefix(key, prefix)
		if _, err := canonicalVersion(event); !ours || err != nil {
			return fmt.Errorf("%w: event key %q of %s", errRecordMismatch, key, version)
		}
	}
	if latest := manifest.GetLatestEventKey(); !bytes.Equal(latest, manifest.GetEndEventKey()) {
		return fmt.Errorf("%w: %s ended with %q and its last event is %q", errRecordMismatch, version, manifest.GetEndEventKey(), latest)
	}
	return nil
}

// finishEventFromManifest reads the FINISH event the terminal manifest points at. The error is
// errKeyAbsent only when storage says the event does not exist.
func (s *objectStore) finishEventFromManifest(ctx context.Context, manifest *fsmv1.RunManifest) (*fsmv1.StateEvent, error) {
	endKey := string(manifest.GetEndEventKey())
	version, err := ulid.ParseStrict(string(manifest.GetRunVersion()))
	if err != nil {
		return nil, fmt.Errorf("manifest's run version: %w", err)
	}
	if err := s.checkEventKeys(version, manifest); err != nil {
		return nil, err
	}

	body, _, err := s.getObject(ctx, endKey)
	if err != nil {
		return nil, fmt.Errorf("read finish event %s: %w", endKey, err)
	}

	var event fsmv1.StateEvent
	if err := proto.Unmarshal(body, &event); err != nil {
		return nil, fmt.Errorf("unmarshal finish event %s: %w", endKey, err)
	}
	if err := checkFinishOf(manifest, &event); err != nil {
		return nil, err
	}
	return &event, nil
}
