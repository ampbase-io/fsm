package fsm

import (
	"context"
	"errors"
	"fmt"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// A run version is used once: a START commits it by creating its manifest, or an abort record at the
// same key says that no START ever will. Both are conditional creates of one key, so there is one
// answer whoever asks, and a START that stalled finds the key taken when it goes on.
//
// The lock is what a stopped abort is repaired from. Whoever meets a lock whose version is aborted
// ensures the record's marker, which brings the archive pass to what the START left, and only then
// deletes the lock.

// startAborted is ErrStartAborted for a run version with an abort record.
type startAborted struct {
	record *fsmv1.RunManifest

	// cause is what the START itself failed with, when this is its outcome.
	cause error
}

func (e *startAborted) Error() string {
	return fmt.Sprintf("run %s: %v: %s", e.record.GetRunVersion(), ErrStartAborted, e.record.GetError())
}

func (e *startAborted) Unwrap() []error {
	if e.cause == nil {
		return []error{ErrStartAborted}
	}
	return []error{ErrStartAborted, e.cause}
}

// errAbortUnfinished reports an abort that stopped part way. The lock is still there, and the next
// to read it goes on.
var errAbortUnfinished = errors.New("abort of a start not finished")

// checkStatus sorts what is stored under a run's version by its status: nil for the manifest of a
// run, a *startAborted for an abort record, and errManifestUnusable for anything this version does
// not know, which must be neither run nor reported as never run.
func checkStatus(m *fsmv1.RunManifest) error {
	switch status := m.GetStatus(); status {
	case fsmv1.RunState_RUN_STATE_PENDING, fsmv1.RunState_RUN_STATE_RUNNING,
		fsmv1.RunState_RUN_STATE_COMPLETE, fsmv1.RunState_RUN_STATE_ARCHIVED:
		return nil
	case fsmv1.RunState_RUN_STATE_ABORTED:
		return checkAbort(m)
	default:
		return fmt.Errorf("%w: %s is in state %s", errManifestUnusable, m.GetRunVersion(), status)
	}
}

func checkAbort(m *fsmv1.RunManifest) error {
	switch cause := m.GetAbortCause(); {
	case cause != fsmv1.StartAbortCause_START_ABORT_CAUSE_STARTER && cause != fsmv1.StartAbortCause_START_ABORT_CAUSE_READER:
		return fmt.Errorf("%w: %s is aborted by cause %s", errManifestUnusable, m.GetRunVersion(), cause)
	case m.GetCompletionStamp() <= 0:
		return fmt.Errorf("%w: %s is aborted and names no marker", errManifestUnusable, m.GetRunVersion())
	}
	return &startAborted{record: m}
}

// startOverdue reports whether the START of a version is old enough to be given up. It says when to
// try and decides nothing: a START that is only slow and commits first has its run.
func (s *objectStore) startOverdue(version ulid.ULID) bool {
	return time.Since(ulid.Time(version.Time())) > 2*s.cfg.leaseTimeout()
}

// settleHolder resolves the run a lock names, for the two that act on a lock they did not take: the
// claim scan, and a START the lock is in the way of. A START that never committed is aborted once
// overdue, and an abort found under the lock is finished, so nil with no error means the lock is
// free. ErrFsmNotFound is a START that may still commit. A lock that is not the run's own resolves
// nothing, whatever became of the run.
func (s *objectStore) settleHolder(ctx context.Context, hold lockHold) (*fsmv1.RunManifest, error) {
	manifest, _, err := s.getManifest(ctx, hold.version)
	if errors.Is(err, ErrFsmNotFound) && s.startOverdue(hold.version) {
		manifest, err = s.abortStart(ctx, hold)
	}
	if aborted, ok := errors.AsType[*startAborted](err); ok {
		return nil, s.finishAbort(ctx, hold, aborted.record)
	}
	if err != nil {
		return nil, err
	}
	if err := s.checkLockOf(hold, manifest); err != nil {
		s.violation(ctx, violationLock, "resource lock is another run's, leaving it", "error", err, "key", hold.key)
		return nil, err
	}
	return manifest, nil
}

// abortStart aborts the version of an overdue START nothing is stored under. It returns what the key
// holds then: a *startAborted, whoever's it is, or the manifest of a START that was first.
func (s *objectStore) abortStart(ctx context.Context, hold lockHold) (*fsmv1.RunManifest, error) {
	record := abortRecord(hold, fsmv1.StartAbortCause_START_ABORT_CAUSE_READER, "the start did not commit in time")
	switch err := s.createAbort(ctx, hold.version, record); {
	case errors.Is(err, errPreconditionFailed):
		manifest, _, err := s.getManifest(ctx, hold.version)
		return manifest, err
	case err != nil:
		return nil, fmt.Errorf("%w: %w", errAbortUnfinished, err)
	}
	s.logger.WarnContext(ctx, "aborted a start that never made its run", "key", hold.key, versionAttr(hold.version))
	return nil, &startAborted{record: record}
}

func abortRecord(hold lockHold, by fsmv1.StartAbortCause, reason string) *fsmv1.RunManifest {
	return &fsmv1.RunManifest{
		Status:          fsmv1.RunState_RUN_STATE_ABORTED,
		ResourceType:    hold.typeName,
		ResourceId:      hold.id,
		Action:          hold.action,
		RunVersion:      versionBytes(hold.version),
		Parent:          optionalVersionBytes(hold.parent),
		Error:           reason,
		Generation:      storageGeneration,
		CompletionStamp: time.Now().Unix(),
		AbortCause:      by,
	}
}

// createAbort stores the record, or returns errPreconditionFailed when the version's key is taken.
func (s *objectStore) createAbort(ctx context.Context, version ulid.ULID, record *fsmv1.RunManifest) error {
	body, err := proto.Marshal(record)
	if err != nil {
		return fmt.Errorf("marshal the abort record of %s: %w", version, err)
	}
	return s.putIfAbsent(ctx, s.manifestKey(version), body)
}

// markAbort writes the marker of a stored record. It is at the record's own stamp, so however many
// finish one abort, there is one marker.
func (s *objectStore) markAbort(ctx context.Context, version ulid.ULID, record *fsmv1.RunManifest) error {
	return s.putIdempotent(ctx, s.archiveDueKey(record.GetCompletionStamp(), version), nil)
}

// finishAbort does what the lock of an aborted version stands for.
func (s *objectStore) finishAbort(ctx context.Context, hold lockHold, record *fsmv1.RunManifest) error {
	if err := checkAbortOf(hold, record); err != nil {
		s.violation(ctx, violationLock, "resource lock is not that of the start it names, leaving it", "error", err, "key", hold.key)
		return fmt.Errorf("%w: %w", errAbortUnfinished, err)
	}
	if err := s.markAbort(ctx, hold.version, record); err != nil {
		return fmt.Errorf("%w: %w", errAbortUnfinished, err)
	}
	if err := s.deleteUnchanged(ctx, hold.key, hold.etag); err != nil {
		return fmt.Errorf("%w: %w", errAbortUnfinished, err)
	}
	return nil
}

// checkAbortOf refuses an abort record of another resource than the lock that led to it. The key of a
// run's lock is compared whole, but it depends on the run's queue options, which no abort knows.
func checkAbortOf(hold lockHold, record *fsmv1.RunManifest) error {
	if record.GetGeneration() != storageGeneration {
		return fmt.Errorf("abort record of %s is of storage generation %d", hold.version, record.GetGeneration())
	}
	if record.GetResourceType() == hold.typeName && record.GetResourceId() == hold.id && record.GetAction() == hold.action {
		return nil
	}
	return fmt.Errorf("resource lock %s names run %s, aborted as a start of %s/%s/%s", hold.key, hold.version,
		record.GetResourceType(), record.GetResourceId(), record.GetAction())
}

// getRun is getManifest for a caller asking after a run: an aborted version never was one.
func (s *objectStore) getRun(ctx context.Context, version ulid.ULID) (*fsmv1.RunManifest, error) {
	manifest, _, err := s.getManifest(ctx, version)
	if errors.Is(err, ErrStartAborted) {
		// Without ErrStartAborted, which only a Start and a Wait report.
		return nil, fmt.Errorf("%w: %v", ErrFsmNotFound, err)
	}
	return manifest, err
}

// archiveAbort deletes what an aborted START left behind, once its marker is due. The record stays
// for good: it is what keeps the version from being used.
func (s *objectStore) archiveAbort(ctx context.Context, m archiveMarker, record *fsmv1.RunManifest) (archiveResult, error) {
	if record.GetCompletionStamp() != m.stamp {
		return s.dropMarker(ctx, m, archiveRedundant)
	}
	parent, err := manifestParent(record)
	if err != nil {
		return archiveUnknown, err
	}
	if err := s.deletePrefix(ctx, s.eventPrefix(record.GetResourceId(), record.GetAction(), m.version)); err != nil {
		return archiveFailed, err
	}
	if parent != (ulid.ULID{}) {
		if err := s.deleteObject(ctx, s.childKey(parent, m.version)); err != nil {
			return archiveFailed, err
		}
	}
	return s.dropMarker(ctx, m, archiveAborted)
}
