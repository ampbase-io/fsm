package fsm

import (
	"bytes"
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

// startAborted is what is under a run version that no START can use any more: ErrStartAborted for one that
// never had a run, and ErrStartExcluded for one a migration knows too little of. Whatever goes by a version
// having no run to act on asks for the type (startOver), and only what tells a caller asks which.
type startAborted struct {
	record *fsmv1.RunManifest

	// cause is what the START itself failed with, when this is its outcome.
	cause error
}

func (e *startAborted) Error() string {
	return fmt.Sprintf("run %s: %v: %s", e.record.GetRunVersion(), e.verdict(), e.record.GetError())
}

func (e *startAborted) Unwrap() []error {
	if e.cause == nil {
		return []error{e.verdict()}
	}
	return []error{e.verdict(), e.cause}
}

func (e *startAborted) verdict() error {
	if excluded(e.record) {
		return ErrStartExcluded
	}
	return ErrStartAborted
}

// startOver reports whether err is that of a version whose START is over with no run to act on.
func startOver(err error) bool {
	_, over := errors.AsType[*startAborted](err)
	return over
}

func excluded(record *fsmv1.RunManifest) bool {
	return record.GetAbortCause() == fsmv1.StartAbortCause_START_ABORT_CAUSE_EXCLUDED
}

// errAbortUnfinished reports an abort that stopped part way. The lock is still there, and the next
// to read it goes on.
var errAbortUnfinished = errors.New("abort of a start not finished")

// checkStatus sorts what is stored under a run's version by its status: nil for the manifest of a
// run, a *startAborted for an abort record, and errManifestUnusable for anything this version does
// not know, which must be neither run nor reported as never run. A run with an abort's cause is
// neither: one of the two is damage, and storage does not say which.
func checkStatus(m *fsmv1.RunManifest) error {
	switch status := m.GetStatus(); status {
	case fsmv1.RunState_RUN_STATE_ABORTED:
		return checkAbort(m)
	case fsmv1.RunState_RUN_STATE_PENDING, fsmv1.RunState_RUN_STATE_RUNNING,
		fsmv1.RunState_RUN_STATE_COMPLETE, fsmv1.RunState_RUN_STATE_ARCHIVED:
		if cause := m.GetAbortCause(); cause != fsmv1.StartAbortCause_START_ABORT_CAUSE_UNSPECIFIED {
			return fmt.Errorf("%w: %s is in state %s with abort cause %s", errManifestUnusable, m.GetRunVersion(), status, cause)
		}
		return nil
	default:
		return fmt.Errorf("%w: %s is in state %s", errManifestUnusable, m.GetRunVersion(), status)
	}
}

// checkAbort asks everything of an abort record that whoever goes by one relies on: the archive pass
// deletes by it.
func checkAbort(m *fsmv1.RunManifest) error {
	_, badParent := manifestParent(m)
	switch cause := m.GetAbortCause(); {
	case m.GetGeneration() != storageGeneration:
		return fmt.Errorf("%w: %s is aborted in storage generation %d", errManifestUnusable, m.GetRunVersion(), m.GetGeneration())
	case badParent != nil:
		return fmt.Errorf("%w: %w", errManifestUnusable, badParent)
	case cause != fsmv1.StartAbortCause_START_ABORT_CAUSE_STARTER && cause != fsmv1.StartAbortCause_START_ABORT_CAUSE_READER && !excluded(m):
		return fmt.Errorf("%w: %s is aborted by cause %s", errManifestUnusable, m.GetRunVersion(), cause)
	case !onlyAbort(m):
		return fmt.Errorf("%w: %s is aborted and has what no abort record has", errManifestUnusable, m.GetRunVersion())
	case excluded(m) && m.GetCompletionStamp() != 0:
		return fmt.Errorf("%w: %s is excluded and names a marker", errManifestUnusable, m.GetRunVersion())
	case !excluded(m) && m.GetCompletionStamp() <= 0:
		return fmt.Errorf("%w: %s is aborted and names no marker", errManifestUnusable, m.GetRunVersion())
	}
	return &startAborted{record: m}
}

// onlyAbort reports whether m has nothing but the fields an abort is written with. Any other, one this version
// does not know included, was a run's: which of the two the version is, storage does not say.
func onlyAbort(m *fsmv1.RunManifest) bool {
	rest := proto.Clone(m).(*fsmv1.RunManifest)
	rest.Status, rest.AbortCause, rest.Error = 0, 0, ""
	rest.ResourceType, rest.ResourceId, rest.Action = "", "", ""
	rest.RunVersion, rest.Parent = nil, nil
	rest.Generation, rest.CompletionStamp = 0, 0
	return proto.Equal(rest, &fsmv1.RunManifest{})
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
	manifest, err := s.lockHolder(ctx, hold)
	if errors.Is(err, ErrFsmNotFound) && s.startOverdue(hold.version) {
		manifest, err = s.abortStart(ctx, hold)
	}
	if aborted, ok := errors.AsType[*startAborted](err); ok {
		return nil, s.finishAbort(ctx, hold, aborted.record)
	}
	return manifest, err
}

// abortStart aborts the version of an overdue START nothing is stored under. It returns what the key
// holds then: a *startAborted, whoever's it is, or the manifest of a START that was first.
func (s *objectStore) abortStart(ctx context.Context, hold lockHold) (*fsmv1.RunManifest, error) {
	record := abortRecord(hold, fsmv1.StartAbortCause_START_ABORT_CAUSE_READER, "the start did not commit in time")
	switch err := s.createAbort(ctx, hold.version, record); {
	case errors.Is(err, errPreconditionFailed):
		return s.lockHolder(ctx, hold)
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

// finishAbort does what the lock of an aborted version stands for. The lock is known to be that of
// the START the record aborted (lockHolder). An excluded version has no marker to write.
func (s *objectStore) finishAbort(ctx context.Context, hold lockHold, record *fsmv1.RunManifest) error {
	if !excluded(record) {
		if err := s.markAbort(ctx, hold.version, record); err != nil {
			return fmt.Errorf("%w: %w", errAbortUnfinished, err)
		}
	}
	if err := s.deleteUnchanged(ctx, hold.key, hold.etag); err != nil {
		return fmt.Errorf("%w: %w", errAbortUnfinished, err)
	}
	return nil
}

// checkAbortOf refuses an abort record of another START than the lock that led to it, as checkLock
// does a manifest. The key of a run's lock is compared whole, but it depends on the run's queue
// options, which no abort knows.
func checkAbortOf(hold lockHold, record *fsmv1.RunManifest) error {
	if record.GetResourceType() == hold.typeName && record.GetResourceId() == hold.id && record.GetAction() == hold.action &&
		bytes.Equal(record.GetParent(), optionalVersionBytes(hold.parent)) {
		return nil
	}
	return fmt.Errorf("%w: %s names run %s, aborted as a start of %s/%s/%s under parent %q", errLockMismatch, hold.key, hold.version,
		record.GetResourceType(), record.GetResourceId(), record.GetAction(), record.GetParent())
}

// getRun is getManifest for a caller asking after a run: an aborted version never was one. Why it was
// aborted may be storage's own words, and a caller's error can reach an RPC, so it is only logged.
func (s *objectStore) getRun(ctx context.Context, version ulid.ULID) (*fsmv1.RunManifest, error) {
	manifest, _, err := s.getManifest(ctx, version)
	if startOver(err) {
		// Without the verdict, which only a Start and a Wait report.
		s.logger.DebugContext(ctx, "asked after a run whose start was aborted", "reason", err, versionAttr(version))
		return nil, ErrFsmNotFound
	}
	return manifest, err
}

// archiveAbort deletes what an aborted START left behind, once its marker is due. The record stays
// for good: it is what keeps the version from being used.
func (s *objectStore) archiveAbort(ctx context.Context, m archiveMarker, record *fsmv1.RunManifest) (archiveResult, error) {
	if excluded(record) {
		// Nothing writes one, and what it would have deleted is all that is left of a run that may have been.
		return archiveUnknown, fmt.Errorf("run %s was excluded at migration and has a marker", m.version)
	}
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
