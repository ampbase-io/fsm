package fsm

import (
	"context"
	"errors"
	"fmt"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// An operator settles a run that no node can take and that a cancel therefore never reaches
// (docs/notes/row-10-settle.md). Nothing in the library does so by itself.
//
// It takes no lease. The run goes from the manifest that was read to finished in one compare-and-swap, so
// a settle that stops part way leaves the run as it was, and never one that a worker may take up.

// settledState is the state the FINISH of a settled run records, which is what tells it from a canceled one.
const settledState = "settled"

// settleRefusal is why a run is not settled: reason in the library's own words, and the error behind it, which
// may have storage's in it.
type settleRefusal struct {
	reason string
	cause  error
}

func (e *settleRefusal) Error() string {
	if e.cause == nil {
		return fmt.Sprintf("%v: %s", ErrSettleRefused, e.reason)
	}
	return fmt.Sprintf("%v: %s: %v", ErrSettleRefused, e.reason, e.cause)
}

func (e *settleRefusal) Unwrap() []error {
	if e.cause == nil {
		return []error{ErrSettleRefused}
	}
	return []error{ErrSettleRefused, e.cause}
}

// settleRun ends the run without executing anything of it, and returns the transition it had come to.
func (s *objectStore) settleRun(ctx context.Context, req SettleRequest) (string, error) {
	if err := s.begin(); err != nil {
		return "", err
	}
	defer s.end()

	// The slot keeps this node from claiming the run meanwhile, and says that it is not executing it.
	token, err := s.reserve(req.Version)
	switch {
	case errors.Is(err, errSlotTaken):
		return "", &settleRefusal{reason: "this node still has hold of the run"}
	case err != nil:
		return "", err
	}
	defer s.advance(token, claimAbandoned)

	from, standing, err := s.settleable(ctx, token, req)
	if err != nil {
		return "", err
	}

	run := runFromManifest(req.Version, from)
	run.token = token
	if run.fsmErr.Err == nil {
		run.fsmErr = RunErr{Err: halt(standing), State: run.CurrentState}
	}
	event := finishEvent(run, settledState)
	event.RunVersion = versionBytes(req.Version)
	event.Response = from.LatestResponse
	event.DiscardedSignals, err = s.unreadSignalIDs(ctx, req.Version)
	if err != nil {
		s.logger.WarnContext(ctx, "failed to list unread signals of a run being settled", "error", err, versionAttr(req.Version))
	}

	// Said before the first write, so that no settled run is without its line.
	s.logger.WarnContext(ctx, "settling a run for an operator, its finalizers will not run",
		"reason", req.Reason, "state", run.fsmErr.State, "owner_node", from.GetOwnerNode(), "owner_epoch", from.GetOwnerEpoch(),
		"lease_epoch", from.GetLeaseEpoch(), "invalid", invalidOwnership(from), runAttr(run))
	// As for any other event, what is begun is not cut off by the caller's going away.
	if err := s.finishSettled(context.WithoutCancel(ctx), run, from, event); err != nil {
		return "", err
	}
	s.logger.InfoContext(ctx, "run settled", runAttr(run))
	return run.fsmErr.State, nil
}

// settleable reads the run and refuses one that is not to be settled. It returns the manifest all of it was
// asked of, which the flip then has to find unchanged, and the cancel that stands.
func (s *objectStore) settleable(ctx context.Context, token *acquisition, req SettleRequest) (*fsmv1.RunManifest, *CancelError, error) {
	m, stored, err := s.readManifest(ctx, req.Version)
	switch {
	case errors.Is(err, ErrStartAborted), err == nil && manifestTerminal(m):
		return nil, nil, ErrFsmNotFound
	case errors.Is(err, errManifestUnusable):
		return nil, nil, &settleRefusal{reason: "its manifest is unusable", cause: err}
	case err != nil:
		return nil, nil, err
	case m.GetResourceType() != req.TypeName || m.GetResourceId() != req.ID || m.GetAction() != req.Action:
		return nil, nil, fmt.Errorf("%w: run %s is not of the type, id and action named", errInvalidSettle, req.Version)
	}

	standing, err := s.readCancel(ctx, req.Version)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil, nil, &settleRefusal{reason: "it has not been canceled: cancel it, and settle it only if that does not end it"}
	case err != nil:
		return nil, nil, err
	}

	if err := s.checkOwnerOver(ctx, token, m); err != nil {
		return nil, nil, err
	}

	// What is recorded next is for good, as in cancelOwnedRun.
	lock, err := s.checkOwnLock(ctx, req.Version, m)
	switch {
	case unusableRecord(err):
		s.reportUnusableLock(ctx, s.lockKey(lockedRun(req.Version, m)), err)
		return nil, nil, &settleRefusal{reason: "its manifest and what else its start wrote contradict each other", cause: err}
	case err != nil:
		return nil, nil, err
	}
	token.knowLock(lock.key, lock.etag)
	token.knowManifest(stored)
	return m, standing, nil
}

// checkOwnerOver refuses a run that somebody alive may own, by the rule a claim goes by. An ownership that is
// invalid names nobody: no node takes such a run, and one that is executing it is refused its next write.
func (s *objectStore) checkOwnerOver(ctx context.Context, token *acquisition, m *fsmv1.RunManifest) error {
	if invalidOwnership(m) != "" {
		return nil
	}
	o, seen := ownerOf(m), verdicts{}
	err := s.ownerOver(o, token.registration, seen)
	if _, unjudged := errors.AsType[*errOwnerUnjudged](err); unjudged {
		s.judge(ctx, o, seen)
		err = s.ownerOver(o, token.registration, seen)
	}
	if err != nil {
		return &settleRefusal{reason: fmt.Sprintf("node %s, which owns it, is not known to be dead", o.node)}
	}
	return nil
}

// finishSettled records event as the end of the run whose manifest is from.
func (s *objectStore) finishSettled(ctx context.Context, run Run, from *fsmv1.RunManifest, event *fsmv1.StateEvent) error {
	finish := s.beginFinish(run.StartVersion)
	defer s.settleFinish(run.StartVersion, finish)

	eventKey := s.eventKey(run.ID, run.Action, run.StartVersion, ulid.Make())
	manifest, err := s.commitSettled(ctx, run, from, event, eventKey)
	if _, refused := errors.AsType[*settleRefusal](err); !refused && unconfirmed(err) {
		manifest, err = s.confirmSettled(ctx, run.StartVersion, eventKey, err)
	}
	switch {
	case errors.Is(err, errRunSettled):
		return ErrFsmNotFound
	case err != nil:
		return err
	}
	s.endFinished(ctx, finish, run, manifest, event)
	return nil
}

// commitSettled is commitFinish for a run nobody owns. In place of the fence stands the manifest itself: the
// run is settled as it was read or not at all, since all that allows it was asked of that. The owner it names
// is left, which has a process that still takes itself for it told that the run is finished.
func (s *objectStore) commitSettled(ctx context.Context, run Run, from *fsmv1.RunManifest, event *fsmv1.StateEvent, eventKey string) (*fsmv1.RunManifest, error) {
	eventBytes, err := proto.Marshal(event)
	if err != nil {
		return nil, err
	}
	stamp, err := s.recordFinish(ctx, run, event, eventKey, eventBytes)
	if err != nil {
		return nil, err
	}
	return s.casOwned(ctx, acquisitionFor(run), func(m *fsmv1.RunManifest) error {
		switch {
		case manifestTerminal(m) && !manifestArchived(m) && string(m.GetEndEventKey()) == eventKey:
			return errManifestNoChange
		case manifestTerminal(m):
			return errRunSettled
		case !proto.Equal(m, from):
			return &settleRefusal{reason: "it changed meanwhile"}
		}
		finishManifest(m, run, event, eventKey, stamp)
		// Whatever it was: the archive pass goes by no other.
		m.Generation = storageGeneration
		return nil
	})
}

// confirmSettled reads what became of a flip that failed with cause.
func (s *objectStore) confirmSettled(ctx context.Context, version ulid.ULID, eventKey string, cause error) (*fsmv1.RunManifest, error) {
	ctx, cancel := context.WithTimeout(ctx, leaseReleaseTimeout)
	defer cancel()
	m, _, err := s.getManifest(ctx, version)
	switch {
	case err != nil, !manifestTerminal(m):
		return nil, fmt.Errorf("settle of %s not confirmed: %w", version, cause)
	case manifestArchived(m), string(m.GetEndEventKey()) != eventKey:
		return nil, errRunSettled
	}
	return m, nil
}
