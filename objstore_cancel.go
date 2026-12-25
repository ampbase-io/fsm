package fsm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
)

// errRunStarted refuses a settle whose run started between the settle's read of the manifest
// and its write.
var errRunStarted = errors.New("run started before it could be settled")

// cancelBeforeExecState labels the terminal state recorded for a run canceled before it began
// executing: no transition was in flight, so there is no real state to attribute the cancel to,
// so the record names this label as where it stopped.
const cancelBeforeExecState = "canceled"

func (s *objectStore) cancelKey(version ulid.ULID) string {
	return s.key("cancel", version.String())
}

func (s *objectStore) cancelPrefix() string {
	return s.key("cancel") + "/"
}

// errCanceledBefore answers a cancel of a run whose earlier one stands, when that one's reason could not be read.
var errCanceledBefore = errors.New("the run was canceled before, and that cancel stands: its reason could not be read")

// cancelReadTimeout bounds one read of a recorded cancel. Whoever sends it sends it again, so one that is
// never answered holds nobody up for longer.
const cancelReadTimeout = 2 * time.Second

// requestCancel records a cancel durably, broadcasts it, and returns the one that stands. The sentinel is
// write-once, so of several cancels of a run the first one's reason stands, and every use of a reason, here
// and on every node, is of that one: a later cancel gets a 412 and reads it. A read that fails is tried
// again until ctx ends, for the reason would not be known without it. The cancel is recorded all the same,
// and whoever executes the run applies it. It returns no cancel if the run finished during that.
//
// A terminal or missing run has nothing to cancel and reports ErrFsmNotFound. The owner reacts via its sweep or the broadcast; requestCancel never drives
// the run itself, so a cancel accepted on any node reaches whichever node owns the run. The node
// needs no registration to ask, but a store that has closed or been superseded refuses.
func (s *objectStore) requestCancel(ctx context.Context, version ulid.ULID, cause error) (*CancelError, error) {
	var (
		standing *CancelError
		recorded bool  // by an earlier cancel, or by a write of this one whose answer was lost
		unread   error // why that one could not be read
	)
	err := backoff.Retry(func() error {
		if err := s.begin(); err != nil {
			return backoff.Permanent(err)
		}
		defer s.end()

		if !recorded {
			err := s.recordCancel(ctx, version, cause.Error())
			recorded = errors.Is(err, errPreconditionFailed)
			switch {
			case recorded:
			case errors.Is(err, ErrFsmNotFound) && unread != nil:
				return nil // the earlier cancel stood until the run finished, and there is nothing left to end
			case err != nil:
				return backoff.Permanent(err)
			default:
				standing = &CancelError{Reason: cause.Error()}
				return nil
			}
		}
		if standing, unread = s.readCancel(ctx, version); unread != nil {
			// Gone, it went with a run that finished meanwhile, which recording it again finds out.
			recorded = !errors.Is(unread, ErrFsmNotFound)
			return errCancelUnread
		}
		return nil
	}, backoff.WithContext(expBackoff(20*time.Millisecond, 100*time.Millisecond), ctx))
	switch {
	case err != nil && unread != nil && ctx.Err() != nil:
		return nil, fmt.Errorf("%w: %w: %w", errCanceledBefore, ctx.Err(), unread)
	case err != nil:
		return nil, err
	}

	if standing != nil && busIsLive(s.bus) {
		s.publishControl(subjectCancel, fsmv1.RunEventKind_RUN_EVENT_KIND_CANCEL, version, standing.Reason)
	}
	return standing, nil
}

// recordCancel writes the run's cancel sentinel, errPreconditionFailed if it has one.
func (s *objectStore) recordCancel(ctx context.Context, version ulid.ULID, reason string) error {
	if _, err := s.liveRun(ctx, version); err != nil {
		return err
	}
	return s.putIfAbsent(ctx, s.cancelKey(version), []byte(reason))
}

// readCancel reads the run's cancel sentinel, ErrFsmNotFound if it has none.
func (s *objectStore) readCancel(ctx context.Context, version ulid.ULID) (*CancelError, error) {
	ctx, cancel := context.WithTimeout(ctx, cancelReadTimeout)
	defer cancel()
	body, _, err := s.getObject(ctx, s.cancelKey(version))
	if err != nil {
		return nil, err
	}
	return &CancelError{Reason: string(body)}, nil
}

// pendingCancellations returns the cancel sentinels covering runs this node owns — keyed by
// acquisition, valued by cause — as ONE keys-only listing of the cancel/ prefix intersected with the
// owned set. The sentinel body (the cause) is fetched only on a match, so the check costs one
// list plus a GET per owned cancel, never a GET per run. Sentinels for runs another node owns
// are that node's concern; a sentinel for a terminal run is inert here (its run is unowned) and
// waits for retention to prune the cancel/ prefix.
func (s *objectStore) pendingCancellations(ctx context.Context) (map[fenceable]error, error) {
	owned := s.snapshotOwned()
	if len(owned) == 0 {
		return nil, nil
	}
	keys, err := s.listKeys(ctx, s.cancelPrefix())
	if err != nil {
		return nil, err
	}

	cancels := map[fenceable]error{}
	for _, key := range keys {
		version, err := canonicalVersion(strings.TrimPrefix(key, s.cancelPrefix()))
		if err != nil {
			s.reportMalformedKey(ctx, key, err)
			continue
		}
		token, ok := owned[version]
		if !ok {
			continue
		}
		body, _, err := s.getObject(ctx, key)
		if err != nil {
			s.logger.ErrorContext(ctx, "failed to read cancel sentinel", "error", err, "key", key)
			continue
		}
		cancels[token] = &CancelError{Reason: string(body)}
	}
	return cancels, nil
}

// recordedCancel reads the run's own sentinel, whichever lease the run is on: one on its first can have
// waited unowned, or for its delay, while it was canceled.
func (s *objectStore) recordedCancel(ctx context.Context, run Run) (*CancelError, error) {
	recorded, err := s.readCancel(ctx, run.StartVersion)
	if errors.Is(err, ErrFsmNotFound) {
		return nil, nil
	}
	return recorded, err
}

// cancelOwnedRun drives a run this node owns but is not executing — pending, delayed, or queued
// when the cancel arrived — to a terminal canceled state, so its waiters resolve instead of
// polling to their deadline. It reuses the finish path: a single FINISH append records the
// cause, deletes the lock, writes history, drops the lease, and publishes done; no transitions
// run and no finalizers fire, because nothing has happened that needs finalizing. A run that has
// started — a takeover not yet dispatched — or gone terminal, or that this node no longer owns,
// is left alone.
func (s *objectStore) cancelOwnedRun(ctx context.Context, token fenceable, cause error) error {
	if s.begin() != nil {
		return nil // the lease has gone with the node's registration
	}
	defer s.end()
	if !s.holds(token) {
		return nil
	}
	version := token.fence().RunVersion
	manifest, err := s.getRun(ctx, version)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		s.endSettled(ctx, acquisitionOf(token))
		return nil
	case err != nil:
		return err
	}
	s.heedOwner(manifest, acquisitionOf(token))
	// A run that has started is the run loop's to cancel, through its context, so its finalizers
	// run; once this node dispatches it, the sweep reaches it there. A terminal run has nothing left,
	// and nothing else would end a lease on one that no goroutine here is running.
	if manifestTerminal(manifest) {
		s.endSettled(ctx, acquisitionOf(token))
		return nil
	}
	if !unstarted(manifest) {
		return nil
	}

	// What is recorded next is for good, and the run rebuilt here has nothing but the manifest to go
	// by, so the manifest is held to the run's lock first. One it contradicts is left as it is.
	lock, err := s.checkOwnLock(ctx, version, manifest)
	switch {
	case unusableRecord(err):
		s.reportUnusableLock(ctx, s.lockKey(lockedRun(version, manifest)), err)
		return err
	case err != nil:
		return err
	}

	acquisitionOf(token).knowLock(lock.key, lock.etag)

	run := runFromManifest(version, manifest)
	run.token = token
	run.fsmErr = RunErr{Err: halt(cause), State: cancelBeforeExecState}
	run.unstarted = true
	event := finishEvent(run, cancelBeforeExecState)
	// A run canceled before it ran read nothing, so every signal sent to it is discarded.
	event.DiscardedSignals, err = s.unreadSignalIDs(ctx, version)
	if err != nil {
		s.logger.WarnContext(ctx, "failed to list unread signals at cancel", "error", err, versionAttr(version))
	}
	switch _, err := s.Append(ctx, run, event); {
	case errors.Is(err, errRunStarted):
		// The sentinel stays, and the next sweep cancels the run through its context.
		return nil
	case errors.Is(err, errRunSettled):
		// Finished since the read above, and the append has ended the lease.
		return nil
	default:
		return err
	}
}

// cancelPending settles a run no node has started — pending, or queued behind a full queue, where
// nothing applies the cancel sentinel until a slot frees. Ownership is the arbiter: it takes the
// same lease claim a claim pass takes, minus queue admission, so a cancel and an admission can
// never both win the run. Losing the claim is not a failure: the run is owned, or has started and
// belongs to whichever node takes it over, and either way the sentinel reaches it through its
// context; or it has gone terminal. A node that may not claim at all, its registration lost, says
// so: it has settled nothing, though the sentinel stands for whoever takes the run.
func (s *objectStore) cancelPending(ctx context.Context, version ulid.ULID, cause error) error {
	if err := s.begin(); err != nil {
		return err
	}
	defer s.end()

	token, err := s.claimPending(ctx, version)
	switch {
	case errors.Is(err, errClaimLost):
		// Lost to another node, unless this one lost its registration meanwhile.
		return s.refusal()
	case errors.Is(err, ErrFsmNotFound):
		return nil
	case err != nil:
		return err
	}

	if err := s.cancelOwnedRun(ctx, token, cause); err != nil {
		// The lease was taken to settle the run, not to execute it: held, it would
		// keep every other node from the run for as long as this one lives.
		s.releaseLease(ctx, token, 0)
		return err
	}
	return nil
}
