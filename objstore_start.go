package fsm

import (
	"context"
	"errors"
	"fmt"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// A START is three steps: its lock, its event and link, and its manifest, which commits it. It
// ends in one of four ways, and says which: committed, whoever has the run by then; aborted, and its
// version used up; not started; or unknown, when the manifest's create was sent and storage does not
// say what became of it.

// errResourceHeld reports a START that did not happen and could not say so in storage: its lock may be
// there, and keeps the resource until a reader of it aborts the version.
var errResourceHeld = errors.New("start failed, and its resource may stay locked")

// startAttempt is a START on its way to one of them.
type startAttempt struct {
	run      Run
	lockKey  string
	eventKey string

	// r is the lease slot of an owned START, and nil for an unowned one.
	r *acquisition

	// lockETag and manifest are what storage acknowledged of the START's own lock and manifest.
	lockETag string
	manifest storedObject

	// loose is set when a write was sent whose object may exist, or come to, with this version in it.
	loose bool

	// committing is set once the manifest's create is about to be sent: from there the run may exist.
	committing bool
}

// hold is the START's lock as a reader of it would have it.
func (a *startAttempt) hold() lockHold {
	return lockHold{
		key: a.lockKey, typeName: a.run.TypeName, id: a.run.ID, action: a.run.Action,
		version: a.run.StartVersion, parent: a.run.Parent,
	}
}

func (s *objectStore) appendStart(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord, eventKey string, eventBytes []byte) error {
	if err := s.checkKeysFit(run); err != nil {
		return err
	}
	a := &startAttempt{run: run, lockKey: s.lockKey(run), eventKey: eventKey}

	// A local claim pass can see the manifest before its PUT returns.
	if !start.Unowned {
		r, err := s.reserve(run.StartVersion)
		switch {
		case errors.Is(err, errSlotTaken):
			return &AlreadyRunningError{Version: run.StartVersion}
		case err != nil:
			return err
		}
		defer s.advance(r, claimAbandoned)
		a.r = r
	}
	manifestBytes, err := s.startManifest(ctx, run, event, start, eventKey, a.r)
	if err != nil {
		return err
	}

	if err := s.writeStart(ctx, a, eventBytes, manifestBytes); err != nil {
		if err := s.settleStart(ctx, a, err); err != nil {
			return err
		}
	} else {
		if a.r != nil {
			a.r.knowManifest(a.manifest)
		}
		s.leaseStarted(ctx, a.r, startLeaseEpoch, "")
	}
	if a.r != nil { // the token is an interface, and has to be nil itself
		a.r.knowLock(a.lockKey, a.lockETag)
		start.token = a.r
	}
	return nil
}

// writeStart sends a START's writes. They have one lease timeout together: a request that is never
// answered must not hold its caller for good.
func (s *objectStore) writeStart(ctx context.Context, a *startAttempt, eventBytes, manifestBytes []byte) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.leaseTimeout())
	defer cancel()

	// 1. Acquire the resource lock.
	if err := s.acquireRunLock(ctx, a); err != nil {
		return err
	}

	// 2. Write the START event and the parent's link, neither of which means anything without the
	// manifest. Both have returned before anything else is sent. Before the manifest, so the link
	// can only be missing from a run that does not exist: a failure after it would leave a live run
	// its parent can never find.
	a.loose = true
	if err := together(
		func() error { return s.putIdempotent(ctx, a.eventKey, eventBytes) },
		func() error { return s.linkParent(ctx, a.run.Parent, a.run.StartVersion) },
	); err != nil {
		return err
	}

	// 3. Create the manifest, leased to this node if the START is an owned one: the run exists from
	// here.
	a.committing = true
	etag, err := s.createObject(ctx, s.manifestKey(a.run.StartVersion), manifestBytes)
	a.manifest = storedObject{body: manifestBytes, etag: etag}
	return err
}

// settleStart decides a START that failed with cause, and returns nil for one that committed. One
// that lost its resource to another run says that, whatever had to be done about its own lock.
func (s *objectStore) settleStart(ctx context.Context, a *startAttempt, cause error) error {
	if !a.loose {
		return cause
	}
	err := s.occupyVersion(ctx, a, cause)
	if _, running := errors.AsType[*AlreadyRunningError](cause); running && err != nil {
		return cause
	}
	return err
}

// occupyVersion aborts the version, unless the manifest's create was refused: once the record is
// acknowledged, no write still on its way can make the run. Otherwise what the key holds decides.
// Each request here has time of its own, since the one that failed may have used up the START's.
func (s *objectStore) occupyVersion(ctx context.Context, a *startAttempt, cause error) error {
	if !errors.Is(cause, errPreconditionFailed) {
		record := abortRecord(a.hold(), fsmv1.StartAbortCause_START_ABORT_CAUSE_STARTER, errorText(cause))
		err := s.bounded(ctx, func(ctx context.Context) error { return s.createAbort(ctx, a.run.StartVersion, record) })
		if err == nil {
			return s.abortedStart(ctx, a, &startAborted{record: record, cause: cause})
		}
		s.logger.WarnContext(ctx, "failed to abort a start, reading what became of it", "error", err, versionAttr(a.run.StartVersion))
	}

	var manifest *fsmv1.RunManifest
	err := s.bounded(ctx, func(ctx context.Context) (err error) {
		manifest, err = s.lockHolder(ctx, a.hold())
		return err
	})
	if unusableRecord(err) {
		s.reportUnusableLock(ctx, a.lockKey, err)
	}
	aborted, isAborted := errors.AsType[*startAborted](err)
	switch {
	case err == nil:
		s.startCommitted(ctx, a, manifest)
		return nil
	case isAborted:
		aborted.cause = cause
		return s.abortedStart(ctx, a, aborted)
	case a.committing:
		// A record that contradicts this START may be its own run's, damaged since, so it is no more an
		// answer than a read that failed. The read's error is only text: one that found nothing there, or
		// another's record, must not pass for an answer.
		return &StartUnknownError{Version: a.run.StartVersion, Err: fmt.Errorf("%w; and reading it back: %v", cause, err)}
	case errors.Is(err, errLockMismatch):
		// The create was never sent, so what is stored is not this START's. Versions are minted here and
		// used once, so something is broken, and what the START wrote is left for an operator: its link
		// may be the other run's as well.
		return fmt.Errorf("%w: %w", err, cause)
	}
	return fmt.Errorf("%w for up to %s: %w", errResourceHeld, 2*s.cfg.leaseTimeout(), cause)
}

// bounded runs one step of settling a START.
func (s *objectStore) bounded(ctx context.Context, step func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, leaseReleaseTimeout)
	defer cancel()
	return step(ctx)
}

// startCommitted takes the lease of a run whose START learned of its commit by reading its manifest.
// It is this node's if the manifest names the owner this START would have written, under the
// registration it captured: an earlier process of this node id shares its name and not its epoch.
// Otherwise the run has since become someone else's, which takes nothing from the START's success:
// its dispatch here is refused. A finished run's lock may be one this START took again.
func (s *objectStore) startCommitted(ctx context.Context, a *startAttempt, manifest *fsmv1.RunManifest) {
	if a.r != nil {
		s.heedOwner(manifest, a.r)
	}
	if manifestTerminal(manifest) {
		if err := s.bounded(ctx, func(ctx context.Context) error { return s.releaseLock(ctx, a.lockKey, a.run.StartVersion) }); err != nil {
			s.logger.ErrorContext(ctx, "failed to delete lock of completed run", "error", err, "key", a.lockKey)
		}
		return
	}
	invalid := checkOwnership(a.run.StartVersion, manifest)
	s.reportOwnership(ctx, invalid)
	if a.r == nil || invalid != nil || ownerOf(manifest) != s.ownerUnder(a.r) || manifest.GetLeaseEpoch() != startLeaseEpoch {
		return
	}
	s.leaseStarted(ctx, a.r, startLeaseEpoch, admissionQueue(manifest))
}

// abortedStart cleans up after a START whose version is aborted, by itself or by another, and
// returns that. The marker comes first: without it the lock is what brings the next reader to write
// it, and with it the archive pass deletes what is left here.
func (s *objectStore) abortedStart(ctx context.Context, a *startAttempt, aborted *startAborted) error {
	if excluded(aborted.record) {
		// It has no marker, and what is stored of it is kept. A claim scan frees the lock.
		return aborted
	}
	if err := s.bounded(ctx, func(ctx context.Context) error { return s.markAbort(ctx, a.run.StartVersion, aborted.record) }); err != nil {
		s.logger.ErrorContext(ctx, "failed to mark an aborted start, leaving its lock", "error", err, "key", a.lockKey)
		return aborted
	}
	if err := s.bounded(ctx, func(ctx context.Context) error {
		return together(
			func() error { return s.deleteObject(ctx, a.eventKey) },
			func() error {
				if a.run.Parent == (ulid.ULID{}) {
					return nil
				}
				return s.deleteObject(ctx, s.childKey(a.run.Parent, a.run.StartVersion))
			},
		)
	}); err != nil {
		s.logger.WarnContext(ctx, "failed to delete what an aborted start wrote, leaving it to the archive pass", "error", err, versionAttr(a.run.StartVersion))
	}
	if err := s.bounded(ctx, func(ctx context.Context) error { return s.releaseLock(ctx, a.lockKey, a.run.StartVersion) }); err != nil {
		s.logger.ErrorContext(ctx, "failed to delete the lock of an aborted start", "error", err, "key", a.lockKey)
	}
	return aborted
}
