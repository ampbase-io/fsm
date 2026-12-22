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
	// The run was archived already, or finished under another marker: this one was deleted.
	archiveRedundant archiveResult = "redundant"
	// The marker of a FINISH that did not end its run, which is still live. Kept: the FINISH may
	// yet land.
	archiveLive archiveResult = "live"
	// The manifest changed under the pass, which is a peer archiving the same run. Kept for the
	// next visit to delete.
	archiveContended archiveResult = "contended"
	// Archiving the run would change what RunResult answers. Kept, with its manifest and events.
	archiveWithheld archiveResult = "withheld"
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
	if done && from != "" {
		done, err = s.visitMarkers(ctx, pass, "", min(from, newest))
	}
	if done {
		s.archivedThrough = ""
	}

	if ctx.Err() != nil {
		return
	}
	if err != nil {
		s.logger.ErrorContext(ctx, "archive: failed to list due markers", "error", err)
	}
	if len(pass.results) > 0 {
		s.logger.InfoContext(ctx, "archive: visited finished runs past retention", "results", pass.results, "complete", done)
	}
	if n := pass.results[archiveWithheld]; n > 0 {
		s.logger.WarnContext(ctx, "archive: kept runs whose history lacks the result their manifest holds", "count", n)
	}
}

// visitMarkers visits the markers after one key, or from the oldest when it is empty, up to and
// including another. It reports whether it got to the end of them.
func (s *objectStore) visitMarkers(ctx context.Context, pass *archivePass, after, through string) (bool, error) {
	ended, oldest := true, after == ""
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

		if i := slices.IndexFunc(due, func(m archiveMarker) bool { return m.malformed == nil }); oldest && i >= 0 {
			oldest = false
			s.instruments.archiveOldestDue(ctx, pass.cutoff-due[i].stamp)
		}
		s.archiveMarkers(ctx, pass, due)
		// Only after a page that moved the position on: stopping at one that did not would stop
		// every later pass there too, and none would wrap round.
		if (more && len(due) > 0 && pass.spent()) || ctx.Err() != nil {
			ended = false
		}
		return more && ended
	})
	if oldest && err == nil {
		s.instruments.archiveOldestDue(ctx, 0)
	}
	return ended && err == nil, err
}

// archiveMarkers visits markers, scanFanout at a time, and moves the pass's position past them.
func (s *objectStore) archiveMarkers(ctx context.Context, pass *archivePass, due []archiveMarker) {
	if len(due) == 0 {
		return
	}
	results, _ := fanOut(due, func(m archiveMarker) (archiveResult, error) {
		result, err := s.archiveRun(ctx, m)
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
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return archiveMissing, fmt.Errorf("run %s has a marker and no manifest", m.version)
	case errors.Is(err, errManifestMismatch):
		return archiveUnknown, err
	case err != nil:
		return archiveFailed, err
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
		case 0:
			return archiveUnknown, fmt.Errorf("finished run %s names no marker", m.version)
		default:
			return s.dropMarker(ctx, m, archiveRedundant)
		}
	default:
		return archiveUnknown, fmt.Errorf("run %s is in state %s", m.version, status)
	}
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
	history, err := s.ensureHistory(ctx, m.version, manifest)
	if err != nil {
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

	// After the repairs above, which are owed to a run whether or not it can be archived.
	if losesResult(manifest, history) {
		return archiveWithheld, nil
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

// losesResult reports whether archiving the run would change what RunResult answers for it: from
// then on that is history's response, and a halted run's last one is only in its manifest.
//
// TODO(row 9): a stop-gap, under which such a run is never archived. It goes, with archiveWithheld,
// once every FINISH event carries the run's last recorded response.
func losesResult(manifest *fsmv1.RunManifest, history *fsmv1.HistoryEvent) bool {
	return !sameResponse(history.GetLastEvent().GetResponse(), manifest.GetLatestResponse())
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
	}
}

// sameResponse reports whether two recorded responses are the same, telling an empty response from
// none, which bytes.Equal does not.
func sameResponse(got, want []byte) bool {
	return (got == nil) == (want == nil) && bytes.Equal(got, want)
}

// ensureHistory returns the run's durable history record, writing it first when a finish that
// crashed after the manifest flip left it missing. The record is built as that finish would have
// built it, from the manifest and the FINISH event it names. Only when storage says that event does
// not exist is it built from the manifest alone, and says so (reconstructed). An error leaves the
// run to a later pass: storage failed, or holds something under either key that is not a record.
func (s *objectStore) ensureHistory(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) (*fsmv1.HistoryEvent, error) {
	history, err := s.durableHistory(ctx, version)
	if !errors.Is(err, ErrFsmNotFound) {
		return history, err
	}

	finishEvent, err := s.finishEventFromManifest(ctx, manifest)
	switch {
	case errors.Is(err, errKeyAbsent):
		return s.reconstructHistory(ctx, version, manifest)
	case err != nil:
		return nil, fmt.Errorf("rebuild history of %s: %w", version, err)
	}
	history = historyFromManifest(manifest, finishEvent)
	return history, s.writeHistory(ctx, version, history)
}

// durableHistory reads the run's history record and refuses one with no FINISH in it: an empty body
// parses, and is no reason to delete what the record could be rebuilt from.
func (s *objectStore) durableHistory(ctx context.Context, version ulid.ULID) (*fsmv1.HistoryEvent, error) {
	history, err := s.readHistory(ctx, version)
	if err != nil {
		return nil, err
	}
	if history.GetLastEvent().GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
		return nil, fmt.Errorf("history of %s holds no finish event", version)
	}
	return history, nil
}

// reconstructHistory writes the run's history record from its manifest alone. A record that appears
// first stands, and is the one returned: a peer's pass wrote it from the event and then deleted
// that, between this pass's reads of the two.
func (s *objectStore) reconstructHistory(ctx context.Context, version ulid.ULID, manifest *fsmv1.RunManifest) (*fsmv1.HistoryEvent, error) {
	history := historyFromManifest(manifest, reconstructedFinish(manifest))
	history.Reconstructed = true

	switch err := s.createHistory(ctx, version, history); {
	case errors.Is(err, errPreconditionFailed):
		return s.durableHistory(ctx, version)
	case err != nil:
		return nil, err
	}
	s.instruments.archiveReconstruction(ctx)
	s.logger.WarnContext(ctx, "archive: finish event is gone, rebuilt the run's history from its manifest", versionAttr(version))
	return history, nil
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
		State:        settledState(m),
		Error:        m.GetError(),
		HaltKind:     m.GetHaltKind(),
		ErrorState:   m.GetErrorState(),
		Response:     m.GetLatestResponse(),
		RunVersion:   m.GetRunVersion(),
	}
}

// settledState is the state a finished run's FINISH recorded: its last transition, or, for a run
// canceled before it began, the label it was settled under.
func settledState(m *fsmv1.RunManifest) string {
	transitions := m.GetTransitions()
	settled := m.GetErrorState() == cancelBeforeExecState && !slices.Contains(transitions, cancelBeforeExecState)
	if settled || len(transitions) == 0 {
		return m.GetErrorState()
	}
	return transitions[len(transitions)-1]
}

// finishEventFromManifest reads the FINISH event the terminal manifest points at. The error is
// errKeyAbsent only when storage says the event does not exist.
func (s *objectStore) finishEventFromManifest(ctx context.Context, manifest *fsmv1.RunManifest) (*fsmv1.StateEvent, error) {
	endKey := manifest.GetEndEventKey()
	if len(endKey) == 0 {
		return nil, errors.New("manifest has no end event key")
	}

	body, _, err := s.getObject(ctx, string(endKey))
	if err != nil {
		return nil, fmt.Errorf("read finish event %s: %w", endKey, err)
	}

	var event fsmv1.StateEvent
	if err := proto.Unmarshal(body, &event); err != nil {
		return nil, fmt.Errorf("unmarshal finish event %s: %w", endKey, err)
	}
	if event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
		return nil, fmt.Errorf("finish event %s is of type %s", endKey, event.GetType())
	}
	return &event, nil
}
