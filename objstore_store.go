package fsm

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"
)

// maxManifestRereads bounds how often an owner reads again a manifest that does not name its run.
const maxManifestRereads = 3

// maxManifestCASRetries bounds re-read-and-retry loops on manifest If-Match failures. In
// practice contention on a single run's manifest is near-zero because one goroutine drives a
// run sequentially; the bound exists for Phase 4, where lease takeovers introduce competitors.
const maxManifestCASRetries = 10

var _ Store = (*objectStore)(nil)

func (s *objectStore) manifestKey(runVersion ulid.ULID) string {
	return s.key("runs", runVersion.String())
}

// runsPrefix is where every run manifest and compact record is.
func (s *objectStore) runsPrefix() string {
	return s.key("runs") + "/"
}

// lockedRun is the run a manifest's lock key is built from: the identity and the two fields the
// key depends on, without the state and outcome runFromManifest reconstructs.
func lockedRun(version ulid.ULID, m *fsmv1.RunManifest) Run {
	return Run{
		ID:           m.GetResourceId(),
		StartVersion: version,
		Action:       m.GetAction(),
		TypeName:     m.GetResourceType(),
		Queue:        m.GetQueue(),
		Exclusive:    m.GetExclusive(),
	}
}

// lockKey is the run's resource lock: locks/<type>/<id>/<action>, which only one run holds at a
// time, plus the run version for a run that stacks behind it (Run.stacks).
func (s *objectStore) lockKey(run Run) string {
	resource := s.key("locks", escapeSegment(run.TypeName), escapeSegment(run.ID), escapeSegment(run.Action))
	if !run.stacks() {
		return resource
	}
	return resource + "/" + run.StartVersion.String()
}

func (s *objectStore) lockPrefix(resourceType string) string {
	return s.key("locks", escapeSegment(resourceType)) + "/"
}

func (s *objectStore) locksPrefix() string {
	return s.key("locks") + "/"
}

// lockResourcePrefix narrows a lock listing to a single resource. The trailing slash keeps ids
// that are prefixes of one another (machine-1, machine-10) from matching each other's locks.
func (s *objectStore) lockResourcePrefix(resourceType, resourceID string) string {
	return s.key("locks", escapeSegment(resourceType), escapeSegment(resourceID)) + "/"
}

// What makes a stored lock or manifest unusable for good: reading it again finds the same, unlike a
// read that storage failed. Each needs an operator.
var (
	// errManifestUnusable reports an object under a run's version that is no record of it: it does
	// not decode, names another run or none, is in a state this version does not know,
	// or is an abort record this version cannot go by.
	errManifestUnusable = errors.New("unusable manifest")

	// errLockMalformed reports a lock whose key or body names no run, or whose key and body name two.
	errLockMalformed = errors.New("malformed resource lock")

	// errLockMismatch reports a lock and a run's manifest that disagree on what the run was started
	// as: the lock is under another key, names another parent, or is not there at all.
	errLockMismatch = errors.New("resource lock is not that of the run it names")
)

// unusableRecord tells a lock or manifest that is unusable for good from a read that failed.
func unusableRecord(err error) bool {
	for _, unusable := range []error{errManifestUnusable, errLockMalformed, errLockMismatch} {
		if errors.Is(err, unusable) {
			return true
		}
	}
	return false
}

// getManifest reads a run's manifest with a consistent read, returning it and the ETag to CAS
// against. A version with an abort record has none, and is a *startAborted: a caller that does not
// know of aborts gets an error and never a run.
func (s *objectStore) getManifest(ctx context.Context, runVersion ulid.ULID) (*fsmv1.RunManifest, string, error) {
	body, etag, err := s.getObject(ctx, s.manifestKey(runVersion))
	if err != nil {
		return nil, "", err
	}

	var manifest fsmv1.RunManifest
	if err := proto.Unmarshal(body, &manifest); err != nil {
		return nil, "", fmt.Errorf("%w: unmarshal %s: %w", errManifestUnusable, runVersion, err)
	}
	// An empty body parses, as a run in no state.
	if recorded := string(manifest.GetRunVersion()); recorded != runVersion.String() {
		return nil, "", fmt.Errorf("%w: manifest %s records run version %q", errManifestUnusable, runVersion, recorded)
	}
	if err := checkStatus(&manifest); err != nil {
		return nil, "", err
	}
	return &manifest, etag, nil
}

var errManifestNoChange = errors.New("manifest unchanged")

// casManifest retries mutate against fresh state on an If-Match conflict.
// Returning errManifestNoChange accepts the current manifest without a write.
// Any other mutation error aborts the CAS, and one that says the manifest's ownership is invalid is
// reported here, for every writer.
func (s *objectStore) casManifest(ctx context.Context, runVersion ulid.ULID, mutate func(*fsmv1.RunManifest) error) (*fsmv1.RunManifest, error) {
	key := s.manifestKey(runVersion)
	var updated *fsmv1.RunManifest
	op := func() error {
		manifest, etag, err := s.getManifest(ctx, runVersion)
		if err != nil {
			return backoff.Permanent(err)
		}

		switch err := mutate(manifest); {
		case errors.Is(err, errManifestNoChange):
			updated = manifest
			return nil
		case err != nil:
			return backoff.Permanent(err)
		}
		manifest.UpdatedAt = time.Now().Unix()

		body, err := proto.Marshal(manifest)
		if err != nil {
			return backoff.Permanent(fmt.Errorf("marshal manifest %s: %w", runVersion, err))
		}

		switch err := s.putIfMatch(ctx, key, body, etag); {
		case err == nil:
			updated = manifest
			return nil
		case errors.Is(err, errEtagMismatch):
			s.instruments.casRetry(ctx, "manifest")
			s.logger.DebugContext(ctx, "manifest changed concurrently, retrying", "key", key)
			return err
		default:
			return backoff.Permanent(err)
		}
	}
	if err := backoff.Retry(op, retryBackoff(ctx, maxManifestCASRetries)); err != nil {
		s.reportOwnership(ctx, err)
		return nil, err
	}
	return updated, nil
}

// casOwned is casManifest for a write this node makes as the run's owner. A manifest that is
// unusable is read again first: it may have been one bad answer, and what the write records, a
// transition that has run, would be done again if it were lost. A release does without, since it is
// sent again on a timer of its own. An abort record cannot be there while this node owns the run, and
// is a lost lease: the run must not go on.
func (s *objectStore) casOwned(ctx context.Context, runVersion ulid.ULID, mutate func(*fsmv1.RunManifest) error) (*fsmv1.RunManifest, error) {
	var updated *fsmv1.RunManifest
	op := func() error {
		var err error
		updated, err = s.casManifest(ctx, runVersion, mutate)
		if errors.Is(err, errManifestUnusable) {
			return err
		}
		if errors.Is(err, ErrStartAborted) {
			return backoff.Permanent(fmt.Errorf("%w: %w", ErrLeaseLost, err))
		}
		if err != nil {
			return backoff.Permanent(err)
		}
		return nil
	}
	err := backoff.Retry(op, retryBackoff(ctx, maxManifestRereads))
	return updated, err
}

func (s *objectStore) Start(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord) (ulid.ULID, error) {
	if err := s.beginStart(); err != nil {
		return ulid.ULID{}, err
	}
	defer s.end()
	return s.record(ctx, run, event, start)
}

func (s *objectStore) Append(ctx context.Context, run Run, event *fsmv1.StateEvent) (ulid.ULID, error) {
	if err := s.begin(); err != nil {
		return ulid.ULID{}, fmt.Errorf("%w: %w", ErrLeaseLost, err)
	}
	defer s.end()
	return s.record(ctx, run, event, nil)
}

// record writes an event object and updates the run manifest according to the event type. It
// is the object storage implementation of the single mutation path all run state flows through;
// start is set for START only. Its two callers bracket it with begin and end.
func (s *objectStore) record(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord) (ulid.ULID, error) {
	// Persistence must complete even when the run itself is being canceled — the CANCEL and
	// FINISH events are appended from an already-canceled run context, and BoltDB's local
	// writes are likewise not interruptible. Values (e.g. trace context) are preserved. An event with a
	// pendingAppend comes with a context that a cancel does not end (recordEnd).
	if run.pending == nil {
		ctx = context.WithoutCancel(ctx)
	}

	if start == nil && event.GetType() == fsmv1.EventType_EVENT_TYPE_START {
		return ulid.ULID{}, errors.New("start record must be set")
	}

	if run.StartVersion.Compare(ulid.ULID{}) == 0 {
		return ulid.ULID{}, errors.New("runVersion must be set")
	}
	runVersionBytes, err := run.StartVersion.MarshalText()
	if err != nil {
		return ulid.ULID{}, err
	}
	event.RunVersion = runVersionBytes

	// The event version is derived once, before any write attempt, so retries inside this call
	// re-put the same key and observe create-if-absent semantics. An event appended again keeps the
	// one it had: the manifest then says whether an earlier attempt recorded it (appendMidRun).
	eventVersion := ulid.Make()
	if p := run.pending; p != nil {
		if p.version == (ulid.ULID{}) {
			p.version = eventVersion
		}
		eventVersion = p.version
	}
	eventKey := s.eventKey(event.GetId(), event.GetAction(), run.StartVersion, eventVersion)

	eventBytes, err := proto.Marshal(event)
	if err != nil {
		return ulid.ULID{}, s.unrecordable(ctx, run, event, err)
	}

	switch event.GetType() {
	case fsmv1.EventType_EVENT_TYPE_START:
		err = s.appendStart(ctx, run, event, start, eventKey, eventBytes)
	case fsmv1.EventType_EVENT_TYPE_ERROR,
		fsmv1.EventType_EVENT_TYPE_COMPLETE,
		fsmv1.EventType_EVENT_TYPE_CANCEL:
		err = s.appendMidRun(ctx, run, event, eventKey, eventBytes)
	case fsmv1.EventType_EVENT_TYPE_FINISH:
		err = s.appendFinish(ctx, run, event, eventKey, eventBytes)
	default:
		err = fmt.Errorf("%T: %w", event.Type, errInvalidEventType)
	}
	switch {
	case errors.Is(err, errRunStarted), errors.Is(err, errRunSettled):
		return ulid.ULID{}, err
	case errors.Is(err, ErrLeaseLost):
		// Expected control flow after a takeover, not a storage failure.
		s.logger.WarnContext(ctx, "append fenced, run no longer owned", "error", err)
		return ulid.ULID{}, err
	case err != nil:
		s.logger.Log(ctx, appendFailureLevel(run), "failed to append event", "error", err)
		return ulid.ULID{}, err
	}

	// Publish after the durable write, skipping construction entirely under the no-op bus — this
	// runs on every transition. FINISH publishes its own fsm.run.done, between the manifest flip
	// and the cleanup that follows it (appendFinish).
	if busIsLive(s.bus) {
		switch event.GetType() {
		case fsmv1.EventType_EVENT_TYPE_START:
			s.publishControl(subjectPending, fsmv1.RunEventKind_RUN_EVENT_KIND_PENDING, run.StartVersion, "")
		case fsmv1.EventType_EVENT_TYPE_COMPLETE,
			fsmv1.EventType_EVENT_TYPE_ERROR,
			fsmv1.EventType_EVENT_TYPE_CANCEL:
			s.publishTransition(run, event, eventVersion)
		}
	}

	return eventVersion, nil
}

// publishControl emits a control event — pending, done, cancel, or signal — carrying only
// the run identity (and, for a cancel, its cause). Its meaning is the kind and the subject it
// rides on. Best-effort per the EventBus contract; the durable log and sentinels are the source
// of truth.
func (s *objectStore) publishControl(subject string, kind fsmv1.RunEventKind, version ulid.ULID, cause string) {
	runVersion, _ := version.MarshalText() // a valid ULID never fails to marshal
	s.bus.Publish(subject, &fsmv1.RunEvent{
		Kind:       kind,
		RunVersion: runVersion,
		Error:      cause,
	})
}

// publishTransition emits a durable transition on the run's event stream, reusing the
// StateEvent's EventType so the live stream and the durable log speak one schema. Best-effort.
func (s *objectStore) publishTransition(run Run, event *fsmv1.StateEvent, eventVersion ulid.ULID) {
	runVersion, _ := run.StartVersion.MarshalText()
	eventBytes, _ := eventVersion.MarshalText()
	s.bus.Publish(eventSubject(run.StartVersion), &fsmv1.RunEvent{
		Kind:         fsmv1.RunEventKind_RUN_EVENT_KIND_TRANSITION,
		RunVersion:   runVersion,
		EventVersion: eventBytes,
		Type:         event.GetType(),
		ResourceType: event.GetResourceType(),
		ResourceId:   event.GetId(),
		Action:       event.GetAction(),
		State:        event.GetState(),
		Error:        event.GetError(),
	})
}

// lockOwner reads a resource lock: who holds it, and the ETag a delete of that holder's lock is
// conditioned on. The holder is the one its body names. A key that names a version as well has to
// name the same one, or the lock says nothing of either. Whether the lock is that run's is
// checkLock's to say.
func (s *objectStore) lockOwner(ctx context.Context, lockKey string) (lockHold, error) {
	hold, err := s.parseLockKey(lockKey)
	if err != nil {
		return lockHold{}, err
	}
	body, etag, err := s.getObject(ctx, lockKey)
	if err != nil {
		return lockHold{}, fmt.Errorf("resource lock %s is held but unreadable: %w", lockKey, err)
	}
	hold.etag = etag
	hold.version, hold.parent, err = parseLock(body)
	if err == nil && hold.suffix != "" && hold.suffix != hold.version.String() {
		err = fmt.Errorf("its key names %s and its body %s", hold.suffix, hold.version)
	}
	if err != nil {
		return lockHold{}, fmt.Errorf("%w: %s: %w", errLockMalformed, lockKey, err)
	}
	return hold, nil
}

// lockBody is what a run writes in its resource lock.
func lockBody(run Run) ([]byte, error) {
	return proto.Marshal(&fsmv1.ResourceLock{
		RunVersion: versionBytes(run.StartVersion),
		Parent:     optionalVersionBytes(run.Parent),
	})
}

// parseLock returns the run a lock's body names, and that run's parent, zero for none. Nothing is
// guessed at: a body with no version, or with a version or parent that is not one, names nobody.
func parseLock(body []byte) (version, parent ulid.ULID, err error) {
	var lock fsmv1.ResourceLock
	if err := proto.Unmarshal(body, &lock); err != nil {
		return ulid.ULID{}, ulid.ULID{}, err
	}
	if named := lock.GetParent(); len(named) != 0 {
		if parent, err = ulid.ParseStrict(string(named)); err != nil {
			return ulid.ULID{}, ulid.ULID{}, fmt.Errorf("parent: %w", err)
		}
	}
	if version, err = ulid.ParseStrict(string(lock.GetRunVersion())); err != nil {
		return ulid.ULID{}, ulid.ULID{}, fmt.Errorf("run version: %w", err)
	}
	return version, parent, nil
}

// lockHolder reads the manifest of the run a lock names, and holds it to that lock (checkLock). Every
// reader of a lock that goes on to its manifest comes through here. Of an aborted START's own lock it
// answers the *startAborted.
func (s *objectStore) lockHolder(ctx context.Context, hold lockHold) (*fsmv1.RunManifest, error) {
	manifest, _, err := s.getManifest(ctx, hold.version)
	if aborted, ok := errors.AsType[*startAborted](err); ok {
		return nil, cmp.Or(checkAbortOf(hold, aborted.record), err)
	}
	if err != nil {
		return nil, err
	}
	if err := s.checkLock(hold, manifest); err != nil {
		return nil, err
	}
	return manifest, nil
}

// checkLock is the one place that decides whether a lock is that of the run it names, and with it
// whether that run's manifest still says what its START did. The two are separate objects, written
// from one START. The key holds the type, the id, the action, and whether the run stacks; the body
// holds the parent, for which it is the only witness of a manifest that has lost its own. A lock that
// is not the run's must be neither acted on nor deleted.
func (s *objectStore) checkLock(hold lockHold, m *fsmv1.RunManifest) error {
	if want := s.lockKey(lockedRun(hold.version, m)); want != hold.key {
		return fmt.Errorf("%w: %s names run %s, whose lock is %s", errLockMismatch, hold.key, hold.version, want)
	}
	if parent := optionalVersionBytes(hold.parent); !bytes.Equal(m.GetParent(), parent) {
		return fmt.Errorf("%w: %s gives run %s parent %q and its manifest has %q", errLockMismatch, hold.key, hold.version, parent, m.GetParent())
	}
	return nil
}

// lockOf finds the lock that names a run: under the key its manifest gives, or else under the other
// form of it, stacked or not, where a manifest whose queue options changed would leave it.
// ErrFsmNotFound means there is none. An unusable lock met on the way is an error: it may be the
// run's, and may tell another story than the manifest.
func (s *objectStore) lockOf(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest) (lockHold, error) {
	recorded := lockedRun(version, m)
	other := recorded
	other.Queue, other.Exclusive = "any", recorded.stacks()

	for _, form := range []Run{recorded, other} {
		switch hold, err := s.lockOwner(ctx, s.lockKey(form)); {
		case errors.Is(err, ErrFsmNotFound):
		case err != nil:
			return lockHold{}, err
		case hold.version == version:
			return hold, nil
		}
	}
	return lockHold{}, fmt.Errorf("no lock names run %s: %w", version, ErrFsmNotFound)
}

// checkOwnLock holds an unfinished run's manifest to the lock its START took, for a caller about to
// act on the manifest alone.
func (s *objectStore) checkOwnLock(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest) error {
	hold, err := s.lockOf(ctx, version, m)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return s.checkUnlocked(ctx, version, m)
	case err != nil:
		return err
	}
	return s.checkLock(hold, m)
}

// checkUnlocked holds the manifest of an unfinished run that no lock names to what else its START
// wrote. Nothing here leaves such a run, since the lock of a START goes only once its version is
// aborted; one whose lock was deleted by hand is found by no claim, and only a cancel can end it. Its
// START event says which run it is, and the parent it names, if any, has it as a child. A parent the
// manifest has lost shows in neither.
func (s *objectStore) checkUnlocked(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest) error {
	body, _, err := s.getObject(ctx, string(m.GetStartEventKey()))
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return fmt.Errorf("%w: run %s has no lock and no start event", errLockMismatch, version)
	case err != nil:
		return err
	}
	var start fsmv1.StateEvent
	if err := proto.Unmarshal(body, &start); err != nil {
		return fmt.Errorf("%w: run %s has no lock and its start event is unreadable: %w", errLockMismatch, version, err)
	}
	if start.GetType() != fsmv1.EventType_EVENT_TYPE_START || !ofRun(&start, m) {
		return fmt.Errorf("%w: run %s has no lock and its start event is another run's", errLockMismatch, version)
	}

	err = s.checkParent(ctx, version, m)
	if errors.Is(err, errRecordMismatch) {
		return fmt.Errorf("%w: run %s has no lock: %w", errLockMismatch, version, err)
	}
	return err
}

// ofRun reports whether an event is of the run the manifest is of.
func ofRun(event *fsmv1.StateEvent, m *fsmv1.RunManifest) bool {
	return bytes.Equal(event.GetRunVersion(), m.GetRunVersion()) &&
		event.GetResourceType() == m.GetResourceType() &&
		event.GetId() == m.GetResourceId() &&
		event.GetAction() == m.GetAction()
}

// reportUnusableLock logs and counts a lock that err makes unusable for good, which is left as it is.
func (s *objectStore) reportUnusableLock(ctx context.Context, lockKey string, err error) {
	s.instruments.violation(ctx, violationLock)
	s.logger.ErrorContext(ctx, "resource lock is unusable, leaving it", "error", err, "key", lockKey)
}

// releaseLock deletes a resource lock only while it still records version as its holder. Once a
// run's manifest is terminal a new start may reap its lock and take the key for itself, so the
// finished run's own delete must not land on its successor's lock.
//
// This deviates from the RFC's unconditional lock DELETE, and it is the fix for a race the
// unconditional form already loses: a node that read a terminal lock, then paused while another
// node reaped it and took the key, deletes the new holder's lock and lets a second run start on
// the resource. Both deletes here are conditional, so the stale one is refused.
//
// The fix only holds once **every** worker against the bucket performs it. A worker on an earlier
// version still deletes unconditionally, and no node can detect that; publishing done at the
// terminal flip (see appendFinish) also shortens the gap between a lock being freed and the next
// one being created, so the window an old worker can lose is wider than it was. Deploying this to
// the whole fleet is a coordinated cutover the operator keeps.
func (s *objectStore) releaseLock(ctx context.Context, lockKey string, version ulid.ULID) error {
	hold, err := s.lockOwner(ctx, lockKey)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil
	case err != nil:
		return err
	case hold.version != version:
		return nil
	}
	return s.deleteUnchanged(ctx, lockKey, hold.etag)
}

// errLockFreed reports a lock whose holder finished while a start was looking at it: the key is
// free now, so the start tries again.
var errLockFreed = errors.New("resource lock freed")

// maxLockAttempts bounds a start's attempts at a lock that keeps being freed and retaken under it.
const maxLockAttempts = 3

// acquireRunLock takes the resource lock, trying again at once when the run holding it turns out
// to have finished: a caller that restarts a resource right after waiting on its completion is
// ahead of that run's own lock delete, and must not see a spurious AlreadyRunning.
func (s *objectStore) acquireRunLock(ctx context.Context, lockKey string, run Run) error {
	body, err := lockBody(run)
	if err != nil {
		return fmt.Errorf("marshal lock %s: %w", lockKey, err)
	}
	op := func() error {
		switch err := s.takeLock(ctx, lockKey, run.StartVersion, body); {
		case err == nil:
			return nil
		case errors.Is(err, errLockFreed):
			return err
		default:
			return backoff.Permanent(err)
		}
	}
	return backoff.Retry(op, backoff.WithContext(backoff.WithMaxRetries(&backoff.ZeroBackOff{}, maxLockAttempts-1), ctx))
}

// takeLock makes one attempt at the resource lock. A lock held by a run whose manifest is
// terminal is that run's finish not yet at its lock delete, or crashed before it: the delete is
// done here and errLockFreed returned, as it is when the holder deleted the lock itself between
// the refused create and the read. So it is for a holder that stopped before it made its run, once
// its version is aborted (settleHolder).
//
// A 412 on a lock that names this run is this run's own lock: a create that landed but whose
// answer was lost, re-sent by the S3 client's retryer.
func (s *objectStore) takeLock(ctx context.Context, lockKey string, version ulid.ULID, body []byte) error {
	switch err := s.putIfAbsent(ctx, lockKey, body); {
	case err == nil:
		return nil
	case !errors.Is(err, errPreconditionFailed):
		return err
	}

	hold, err := s.lockOwner(ctx, lockKey)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return errLockFreed
	case unusableRecord(err):
		s.reportUnusableLock(ctx, lockKey, err)
		return err
	case err != nil:
		return err
	case hold.version == version:
		return nil
	}
	// A manifest that cannot be read is not a manifest that says the holder is finished. Only a
	// missing one is treated as a holder still mid-start, whose lock is left alone; anything else
	// is propagated, so a failed read is not reported to the caller as a live run. Nor is a lock
	// that is not the holder's: that run finishing would not free it.
	manifest, err := s.settleHolder(ctx, hold)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return &AlreadyRunningError{Version: hold.version}
	case unusableRecord(err):
		s.reportUnusableLock(ctx, lockKey, err)
		return err
	case err != nil:
		return err
	case manifest == nil:
		return errLockFreed
	case !manifestTerminal(manifest):
		return &AlreadyRunningError{Version: hold.version}
	}

	if err := s.reapTerminalLock(ctx, lockKey, hold.etag); err != nil {
		return fmt.Errorf("failed to delete orphaned lock %s: %w", lockKey, err)
	}
	return errLockFreed
}

func (s *objectStore) appendStart(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord, eventKey string, eventBytes []byte) error {
	runVersionBytes, err := run.StartVersion.MarshalText()
	if err != nil {
		return err
	}
	if err := s.checkKeysFit(run); err != nil {
		return err
	}

	// A local claim pass can see the manifest before its PUT returns.
	var r *acquisition
	if !start.Unowned {
		r, err = s.reserve(run.StartVersion)
		switch {
		case errors.Is(err, errSlotTaken):
			return &AlreadyRunningError{Version: run.StartVersion}
		case err != nil:
			return err
		}
		defer s.advance(r, claimAbandoned)
	}

	// 1. Acquire the resource lock. A 412 means another run holds it.
	lockKey := s.lockKey(run)
	if err := s.acquireRunLock(ctx, lockKey, run); err != nil {
		return err
	}

	// 2. Write the START event.
	if err := s.putIdempotent(ctx, eventKey, eventBytes); err != nil {
		return err
	}

	// 3. Record the parent-child relationship. Before the manifest, so the link can only be
	// missing from a run that does not exist: everything up to here is provisional (a crash
	// leaves a lock, whose next reader aborts the version, and a link with no manifest is not a
	// child), while a failure after the manifest would leave a live run its parent can never find. A START sent
	// again after its run finished writes back the link that run's cleanup deleted, which the
	// archive loop removes with the run.
	if err := s.linkParent(ctx, run.Parent, run.StartVersion); err != nil {
		return err
	}

	// 4. Create the manifest, leased to this node: the run exists from here.
	manifestBytes, err := s.startManifest(ctx, run, event, start, eventKey, runVersionBytes, r)
	if err != nil {
		return err
	}
	if err := s.createRunManifest(ctx, run, lockKey, manifestBytes, r); err != nil {
		return err
	}
	if r != nil {
		start.token = r
	}
	return nil
}

// startLeaseEpoch is the lease epoch of a run its own START acquires, the first there can be.
const startLeaseEpoch = 1

// startManifest materializes a new run's initial manifest. By default it is leased to this node
// from the start, under the registration r captured — the embedded start executes the run
// immediately. An unowned START (the RPC ingress' persist-then-ack) has no r and names no owner,
// so the claim loop distributes the run across the worker pool; its epoch is bumped from zero on
// the first
// claim.
func (s *objectStore) startManifest(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord, eventKey string, runVersionBytes []byte, r *acquisition) ([]byte, error) {
	var (
		by         owner
		leaseEpoch int64
	)
	if r != nil {
		by = s.ownerUnder(r)
		leaseEpoch = startLeaseEpoch
	}

	manifest := &fsmv1.RunManifest{
		Status:         fsmv1.RunState_RUN_STATE_PENDING,
		ResourceType:   event.GetResourceType(),
		ResourceId:     event.GetId(),
		Action:         event.GetAction(),
		RunVersion:     runVersionBytes,
		StartEventKey:  []byte(eventKey),
		LatestEventKey: []byte(eventKey),
		EventCount:     1,
		Transitions:    start.Transitions,
		Resource:       start.Resource,
		Queue:          run.Queue,
		Exclusive:      run.Exclusive,
		Parent:         optionalVersionBytes(run.Parent),
		DelayUntil:     delayMillis(start.DelayUntil),
		RunAfter:       optionalVersionBytes(start.RunAfter),
		Generation:     storageGeneration,
		OwnerNode:      by.node,
		OwnerEpoch:     by.epoch,
		LeaseEpoch:     leaseEpoch,
		TraceContext:   map[string]string{},
		CreatedAt:      time.Now().Unix(),
		UpdatedAt:      time.Now().Unix(),
	}
	(propagation.TraceContext{}).Inject(ctx, propagation.MapCarrier(manifest.TraceContext))

	return proto.Marshal(manifest)
}

// createRunManifest writes the run's initial manifest and tracks its lease. An unowned START
// carries no lease, so nothing is tracked — the claim loop leases it on pickup. A manifest of this
// very run that is there already is an earlier send of the same create: the START has committed.
// An abort record there is ErrStartAborted, and its lock is left to whoever finishes the abort.
func (s *objectStore) createRunManifest(ctx context.Context, run Run, lockKey string, manifestBytes []byte, r *acquisition) error {
	switch err := s.putIfAbsent(ctx, s.manifestKey(run.StartVersion), manifestBytes); {
	case err == nil:
		s.leaseStarted(ctx, r, startLeaseEpoch, "")
		return nil
	case errors.Is(err, errPreconditionFailed):
		manifest, err := s.lockHolder(ctx, lockHold{
			key: lockKey, typeName: run.TypeName, id: run.ID, action: run.Action, version: run.StartVersion, parent: run.Parent,
		})
		if unusableRecord(err) {
			s.reportUnusableLock(ctx, lockKey, err)
		}
		if err != nil {
			return err
		}
		s.startCommitted(ctx, run, lockKey, manifest, r)
		return nil
	default:
		return err
	}
}

// startCommitted takes the lease of a run whose START learned of its commit by reading its manifest.
// It is this node's if the manifest names the owner this START would have written, under the
// registration it captured: an earlier process of this node id shares its name and not its epoch.
// Otherwise the run has since become someone else's, which takes nothing from the START's success:
// its dispatch here is refused. A finished run's lock may be one this START took again.
func (s *objectStore) startCommitted(ctx context.Context, run Run, lockKey string, manifest *fsmv1.RunManifest, r *acquisition) {
	if r != nil {
		s.heedOwner(manifest, r)
	}
	if manifestTerminal(manifest) {
		if err := s.releaseLock(ctx, lockKey, run.StartVersion); err != nil {
			s.logger.ErrorContext(ctx, "failed to delete lock of completed run", "error", err, "key", lockKey)
		}
		return
	}
	invalid := checkOwnership(run.StartVersion, manifest)
	s.reportOwnership(ctx, invalid)
	if r == nil || invalid != nil || ownerOf(manifest) != s.ownerUnder(r) || manifest.GetLeaseEpoch() != startLeaseEpoch {
		return
	}
	s.leaseStarted(ctx, r, startLeaseEpoch, admissionQueue(manifest))
}

// leaseStarted installs the lease of a run whose START is durable, if the START was an owned one.
// The registration may have been lost while its manifest was being written, and then there is none:
// the run exists all the same, so the START succeeds, its dispatch here is refused on the token,
// and a claim takes it.
func (s *objectStore) leaseStarted(ctx context.Context, r *acquisition, leaseEpoch int64, queue string) {
	if r == nil || s.installLease(r, leaseEpoch, queue) {
		return
	}
	s.logger.WarnContext(ctx, "run lease lost while its start was being recorded, leaving it to a claim", versionAttr(r.version))
}

// linkParent records the parent-child relationship for runs started with a parent.
func (s *objectStore) linkParent(ctx context.Context, parent, child ulid.ULID) error {
	if parent.Compare(ulid.ULID{}) == 0 {
		return nil
	}
	return s.writeChild(ctx, parent, child)
}

// recorded answers from the manifest, which alone says what is recorded. A run that is not this node's
// any more, or whose manifest says nothing, has no event of this execution to confirm: the append that
// comes next is told so, and does what that takes.
func (s *objectStore) recorded(ctx context.Context, run Run, event *fsmv1.StateEvent) (bool, error) {
	if run.pending.version == (ulid.ULID{}) {
		return false, nil
	}
	if s.begin() != nil {
		return false, nil
	}
	defer s.end()

	token := acquisitionFor(run)
	m, _, err := s.getManifest(ctx, run.StartVersion)
	switch {
	case errors.Is(err, errManifestUnusable), errors.Is(err, ErrFsmNotFound), errors.Is(err, ErrStartAborted):
		return false, nil
	case err != nil:
		return false, err
	case manifestTerminal(m), !s.holds(token), s.checkFence(m, token) != nil:
		return false, nil
	case string(m.GetLatestEventKey()) != s.eventKey(event.GetId(), event.GetAction(), run.StartVersion, run.pending.version):
		return false, nil
	}
	s.deleteConsumedSignals(ctx, token, event.GetConsumedSignals())
	return true, nil
}

func (s *objectStore) appendMidRun(ctx context.Context, run Run, event *fsmv1.StateEvent, eventKey string, eventBytes []byte) error {
	// The local ownership guard keeps a fenced writer from creating orphan event objects in
	// the common case; the fence check inside the CAS is authoritative for the true race.
	token := acquisitionFor(run)
	if !s.holds(token) {
		return ErrLeaseLost
	}

	replaced := ""
	if p := run.pending; p != nil && p.replaces != (ulid.ULID{}) {
		// Asked before the event is written, so that one with no place in the record leaves no object
		// behind, and again in the CAS, which decides between the two.
		replaced = s.eventKey(event.GetId(), event.GetAction(), run.StartVersion, p.replaces)
		switch m, _, err := s.getManifest(ctx, run.StartVersion); {
		case errors.Is(err, errManifestUnusable), errors.Is(err, ErrFsmNotFound), errors.Is(err, ErrStartAborted):
			// The CAS meets it too, and answers it.
		case err != nil:
			return err
		case string(m.GetLatestEventKey()) == replaced:
			return errReplacedRecorded
		}
	}

	if err := s.putIdempotent(ctx, eventKey, eventBytes); err != nil {
		return err
	}

	// A COMPLETE also prunes the consumed IDs whose markers this node has since deleted.
	pruned := s.deletedSignals(token)
	_, err := s.casOwned(ctx, run.StartVersion, func(m *fsmv1.RunManifest) error {
		if err := s.checkFence(m, token); err != nil {
			return err
		}
		switch {
		case !s.holds(token):
			return ErrLeaseLost
		case manifestTerminal(m):
			return errRunSettled
		case string(m.LatestEventKey) == eventKey:
			// The execution appends serially, so its next event cannot overtake this retry.
			return errManifestNoChange
		case replaced != "" && string(m.LatestEventKey) == replaced:
			return errReplacedRecorded
		}
		m.LatestEventKey = []byte(eventKey)
		m.EventCount++
		if m.Status == fsmv1.RunState_RUN_STATE_PENDING {
			m.Status = fsmv1.RunState_RUN_STATE_RUNNING
		}

		switch event.GetType() {
		case fsmv1.EventType_EVENT_TYPE_COMPLETE:
			m.CompletedStates = appendUniqueState(m.CompletedStates, event.GetState())
			if event.GetResponse() != nil {
				m.LatestResponse = event.GetResponse()
			}
			m.Iterations = recordIteration(m.Iterations, event)
			m.ConsumedSignals = append(withoutIDs(m.ConsumedSignals, pruned), event.GetConsumedSignals()...)
		case fsmv1.EventType_EVENT_TYPE_CANCEL:
			m.CompletedStates = appendUniqueState(m.CompletedStates, event.GetState())
			recordOutcome(m, event)
		case fsmv1.EventType_EVENT_TYPE_ERROR:
			m.RetryCount = event.GetRetryCount()
		}
		return nil
	})
	// What this node gives back is given back though the run's context has ended by now.
	endCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseReleaseTimeout)
	defer cancel()
	if errors.Is(err, errManifestUnusable) {
		// Every read of it said so. Tried again in place, the transition would run again each time, for
		// as long as the manifest is so. The release is sent until it reads one it can give back.
		s.reportUnusableManifest(ctx, err, "run", run.StartVersion.String())
		s.releaseLease(endCtx, token, 0)
		return fmt.Errorf("%w: %w", ErrLeaseLost, err)
	}
	if errors.Is(err, ErrFsmNotFound) {
		// As for a FINISH: nothing here deletes a manifest, so something outside removed this one.
		// Nothing but its own writes finds a run gone, and one that took this for a storage failure
		// would go on executing.
		s.logger.WarnContext(ctx, "manifest not found, stopping the run", versionAttr(run.StartVersion))
		s.endSettled(endCtx, token)
		return errRunSettled
	}
	if errors.Is(err, ErrLeaseLost) || errors.Is(err, errRunSettled) {
		s.endFenced(endCtx, token, err)
	}
	if err != nil {
		return err
	}
	if event.GetType() == fsmv1.EventType_EVENT_TYPE_COMPLETE {
		s.forgetDeletedSignals(token, pruned)
	}
	s.deleteConsumedSignals(ctx, token, event.GetConsumedSignals())
	return nil
}

// withoutIDs is ids with every one in drop removed.
func withoutIDs(ids, drop []string) []string {
	return slices.DeleteFunc(ids, func(id string) bool { return slices.Contains(drop, id) })
}

// appendFinish records a run's outcome. It returns nil only when this event is the one the
// manifest records as the run's FINISH, which is what the run loop takes a nil to mean (execute).
func (s *objectStore) appendFinish(ctx context.Context, run Run, event *fsmv1.StateEvent, eventKey string, eventBytes []byte) error {
	finish := s.beginFinish(run.StartVersion)
	// A waiter that meets a terminal manifest holds for this attempt until it is decided,
	// so an attempt that did not win says so before it frees its queue slot.
	decided := sync.OnceFunc(func() { s.settleFinish(run.StartVersion, finish) })
	defer decided()

	token := acquisitionFor(run)
	if !s.holds(token) {
		return ErrLeaseLost
	}

	manifest, err := s.commitFinish(ctx, run, token, event, eventKey, eventBytes)
	if unconfirmed(err) {
		manifest, err = s.reconcileFinish(ctx, run, token, eventKey, err, decided)
	}
	switch {
	case errors.Is(err, ErrFsmNotFound):
		// Nothing here deletes a manifest: the loop leaves a compact record in its place. Whatever
		// removed this one, the FINISH is not known to have ended the run.
		s.logger.WarnContext(ctx, "manifest not found for finish event", versionAttr(run.StartVersion))
		decided()
		s.endSettled(ctx, token)
		return errRunSettled
	case errors.Is(err, ErrLeaseLost):
		decided()
		s.endFenced(ctx, token, err)
		return err
	case errors.Is(err, errRunSettled):
		decided()
		s.endSettled(ctx, token)
		return err
	case err != nil:
		// errRunStarted, or a settle that could not be confirmed: the run keeps its lease, and
		// the FINISH object just put is named by no manifest, as a fenced owner's can be.
		return err
	}

	s.advance(token, leaseLost)

	// The run is finished from the flip: a waiter is released here, here and on any node, not
	// after the cleanup. The distributed-execution addendum first published done after it; what a
	// released waiter can meet instead is repaired where it is met — a start reaps a terminal
	// run's lock (acquireRunLock), and History answers from the terminal manifest.
	s.completeFinish(finish, run.fsmErr)
	if busIsLive(s.bus) {
		s.publishControl(doneSubject(run.StartVersion), fsmv1.RunEventKind_RUN_EVENT_KIND_DONE, run.StartVersion, "")
	}

	s.cleanUpFinished(ctx, run, manifest, event)
	return nil
}

// unrecordable disposes of an event that does not serialize, and returns the error its append
// reports. Nothing was written, so there is nothing to reconcile, and the next attempt fails the
// same way. A FINISH from the run's own goroutine therefore gives the run back as a failed
// resume does, on that interval, and reports the lease lost so the finisher and its finalizers
// are not retried in place. Any other event, and a settle, report cause and keep the lease.
func (s *objectStore) unrecordable(ctx context.Context, run Run, event *fsmv1.StateEvent, cause error) error {
	if event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH || run.unstarted {
		return cause
	}
	s.logger.ErrorContext(ctx, "finish event does not serialize, releasing the run", "error", cause, versionAttr(run.StartVersion))
	s.ForgetRun(run)
	return fmt.Errorf("%w: finish not recordable: %w", ErrLeaseLost, cause)
}

// commitFinish writes the FINISH event, the run's resource entry and its archive marker, then flips
// the manifest to terminal under the fence. All three are acknowledged before the flip, so a
// finished run always has them; if any fails, the flip is not sent. An entry whose FINISH is then
// refused names a run that is still live, which a reader finds by its lock as well, and a marker
// whose FINISH is refused is dropped by the archive pass once the run finishes another way.
//
// It returns the terminal manifest when this event is the one that settled the run, whether this
// call's write did it or an earlier send of the same write.
func (s *objectStore) commitFinish(ctx context.Context, run Run, token *acquisition, event *fsmv1.StateEvent, eventKey string, eventBytes []byte) (*fsmv1.RunManifest, error) {
	entryKey := s.runEntryKey(event.GetResourceType(), event.GetId(), event.GetAction(), run.StartVersion)
	// Taken once, outside the CAS's retries: the marker and the manifest must name the same second.
	stamp := time.Now().Unix()
	if err := together(
		func() error { return s.putIdempotent(ctx, eventKey, eventBytes) },
		func() error { return s.putIdempotent(ctx, entryKey, nil) },
		func() error { return s.putIdempotent(ctx, s.archiveDueKey(stamp, run.StartVersion), nil) },
	); err != nil {
		return nil, err
	}

	return s.casOwned(ctx, run.StartVersion, func(m *fsmv1.RunManifest) error {
		if err := s.checkFence(m, token); err != nil {
			return err
		}
		// Only the FINISH that committed this key may continue its cleanup.
		switch {
		case manifestTerminal(m) && string(m.EndEventKey) == eventKey:
			return errManifestNoChange
		case manifestTerminal(m):
			return errRunSettled
		case !s.holds(token):
			return ErrLeaseLost
		case run.unstarted && m.Status != fsmv1.RunState_RUN_STATE_PENDING:
			return errRunStarted
		}
		m.Status = fsmv1.RunState_RUN_STATE_COMPLETE
		m.EndEventKey = []byte(eventKey)
		m.LatestEventKey = []byte(eventKey)
		m.EventCount++
		m.CompletionStamp = stamp
		m.FinalState = event.GetState()
		// The one the last COMPLETE recorded here: a run does not reach its FINISH without that
		// (recordEnd). Taken from the event all the same, so RunResult and History answer alike.
		if event.GetResponse() != nil {
			m.LatestResponse = event.GetResponse()
		}
		if run.fsmErr.Err != nil {
			recordOutcome(m, event)
		}
		return nil
	})
}

// together runs independent writes at once and waits for every one, whichever fail.
func together(writes ...func() error) error {
	var (
		errs = make([]error, len(writes))
		wg   sync.WaitGroup
	)
	for i, write := range writes {
		wg.Go(func() { errs[i] = write() })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// unconfirmed reports whether err leaves a FINISH's fate unknown: storage failed, so the
// manifest may or may not have been flipped by it. Every other error is an answer.
func unconfirmed(err error) bool {
	switch {
	case err == nil,
		errors.Is(err, ErrFsmNotFound),
		errors.Is(err, ErrLeaseLost),
		errors.Is(err, errRunSettled),
		errors.Is(err, errRunStarted):
		return false
	}
	return true
}

// reconcileFinish decides a FINISH that failed with cause from what the manifest says now. A
// manifest settled under eventKey makes this attempt the winner, and it is handed back for the
// cleanup; one settled under another key makes it a loser. That is read off the manifest alone,
// never the slot: the lease may have been lost meanwhile.
// Otherwise the run is not finished, or nothing could be read: the run's own goroutine has
// given its lease back and reports it lost, and a settle reports why it failed.
//
// Only a release this call began is its to end. A winner's leaves the queue admission to
// cleanUpFinished, which frees it once the waiters are released, as for any winner. Any other
// attempt has its verdict here, and calls decided before it frees its own.
func (s *objectStore) reconcileFinish(ctx context.Context, run Run, token *acquisition, eventKey string, cause error, decided func()) (*fsmv1.RunManifest, error) {
	ctx, cancel := context.WithTimeout(ctx, leaseReleaseTimeout)
	defer cancel()

	rel := s.settledAfter(ctx, run, token)
	settled := rel.settled
	// A compact record names the winning event too, but the winner's cleanup is long done by then
	// and cannot be repeated from a record without the run's resource, options and transitions.
	won := settled != nil && !manifestArchived(settled) && string(settled.GetEndEventKey()) == eventKey
	switch {
	case rel.began && won:
		s.advance(token, releaseEnded)
	case rel.began:
		decided()
		s.endRelease(ctx, token, rel, s.finishRetryInterval())
	}

	switch {
	case won:
		return settled, nil
	case settled != nil:
		return nil, errRunSettled
	case run.unstarted:
		return nil, cause
	}
	return nil, fmt.Errorf("%w: finish not confirmed: %w", ErrLeaseLost, cause)
}

// settledAfter returns the terminal manifest of a run whose FINISH could not be confirmed, as a
// release's settled, or none when the run is not finished or its manifest cannot be read. Only
// the run's own goroutine
// gives the lease back on the way, so a peer can finish the run: the release is then the read,
// and began reports one the caller has to end. A settle only reads: its run never started, and
// the lease it holds may by now belong to an execution that began under it, which a failure of
// the settle must not end.
func (s *objectStore) settledAfter(ctx context.Context, run Run, token *acquisition) release {
	if !run.unstarted {
		if rel := s.releaseManifest(ctx, token); rel.began {
			return rel
		}
	}
	manifest, _, err := s.getManifest(ctx, run.StartVersion)
	if err != nil {
		s.logger.WarnContext(ctx, "failed to read the manifest after an unconfirmed finish", "error", err, versionAttr(run.StartVersion))
		return release{}
	}
	s.heedOwner(manifest, token)
	if !manifestTerminal(manifest) {
		return release{}
	}
	return release{settled: manifest}
}

// cleanUpFinished removes what a finished run no longer needs and writes its history record. It
// returns nothing, because the run is finished whatever becomes of it: an error from here would
// reach the finisher's retry, which answers one by running the finalizers again. A step that
// fails is logged and counted, and left to what repairs a crash at the same point — a lock scan
// or a start for the lock, the archive loop for the sentinel, the history record and the child's
// completion, the stale reclaim for the roster entry.
func (s *objectStore) cleanUpFinished(ctx context.Context, run Run, manifest *fsmv1.RunManifest, event *fsmv1.StateEvent) {
	failed := func(step, msg string, err error, attrs ...any) {
		s.instruments.cleanupFailure(ctx, step)
		s.logger.ErrorContext(ctx, msg, append([]any{"error", err, versionAttr(run.StartVersion)}, attrs...)...)
	}

	// Deviates from the RFC's unconditional lock DELETE: see releaseLock.
	lockKey := s.lockKey(lockedRun(run.StartVersion, manifest))
	if err := s.releaseLock(ctx, lockKey, run.StartVersion); err != nil {
		failed(cleanupLock, "failed to delete resource lock", err, "key", lockKey)
	}

	// A canceled run's sentinel is inert once the manifest is terminal; deleting it here keeps
	// the cancel/ prefix every heartbeat sweep lists from carrying a week of finished cancels.
	// Only a cancel outcome has one — every other finish pays no request — and the archive reap
	// is the backstop for a sentinel whose cancel lost the race with FINISH.
	if _, canceled := errors.AsType[*CancelError](run.fsmErr.Err); canceled {
		if err := s.deleteObject(ctx, s.cancelKey(run.StartVersion)); err != nil {
			failed(cleanupCancelSentinel, "failed to delete cancel sentinel", err)
		}
	}

	// History is written before the queue slot is freed but does not gate it: this run is over
	// either way, and a slot held back by a failed history write blocks the next run on a
	// capacity-one queue until the roster entry goes stale. Until the archive loop rewrites a
	// record that failed here, History answers from the terminal manifest (terminalHistory).
	//
	// Until the completion entry is there a finished child is found by its link and its terminal
	// manifest.
	//
	// Both are for good, so the parent is the run's own and not whatever the manifest has come to say,
	// and in the history so are the queue options, which the FINISH event does not carry.
	// Where the two differ, a cleared one included, the history says the run's, which has the archive
	// pass find that it contradicts the manifest and keep the run whole, and the link stays.
	history := historyFromManifest(manifest, event)
	options := history.ActiveEvent.Options
	options.Parent, options.Queue, options.Exclusive = optionalVersionBytes(run.Parent), run.Queue, run.Exclusive
	if err := s.writeHistory(ctx, run.StartVersion, history); err != nil {
		failed(cleanupHistory, "failed to write history record", err)
	}
	if err := checkRunParent(run, manifest); err != nil {
		failed(cleanupCompletionEntry, "not recording a finished child whose manifest names another parent", err)
	} else if step, err := s.completeChild(ctx, run.StartVersion, manifest); err != nil {
		failed(step, "failed to record finished child under its parent", err)
	}

	// Free the queue slot this run held, then wake peers so a run pending on this queue is admitted
	// at once instead of on the next periodic pass. Gated on admission-controlled runs — a
	// delayed/run-after run holds no roster slot, and gating the wakeup keeps an ordinary finish
	// from stampeding every node's claim loop. The publish follows the release rather than
	// preceding it, so no peer is woken while this node's own entry is still on the roster. The
	// release reports success once this node holds no slot for the run, which a takeover or a
	// stale reclaim can also bring about, so this is not proof that the call removed anything;
	// admission reads the roster and counts capacity itself, and needs none.
	if releaseQueue := admissionQueue(manifest); releaseQueue != "" {
		switch err := s.releaseQueued(ctx, releaseQueue, acquisitionFor(run)); {
		case err != nil:
			failed(cleanupQueueSlot, "failed to release queue slot", err, "queue", releaseQueue)
		case busIsLive(s.bus):
			s.publishControl(subjectPending, fsmv1.RunEventKind_RUN_EVENT_KIND_PENDING, run.StartVersion, "")
		}
	}
}

// checkRunParent refuses a manifest that names another parent than the run was started or resumed with.
func checkRunParent(run Run, m *fsmv1.RunManifest) error {
	if bytes.Equal(m.GetParent(), optionalVersionBytes(run.Parent)) {
		return nil
	}
	return fmt.Errorf("%w: manifest names parent %q, the run has %s", errRecordMismatch, m.GetParent(), run.Parent)
}

func appendUniqueState(states []string, state string) []string {
	for _, s := range states {
		if s == state {
			return states
		}
	}
	return append(states, state)
}

// activeEventFromManifest rebuilds the ActiveEvent representation used by the resume path and
// history records from the manifest's materialized fields.
func activeEventFromManifest(m *fsmv1.RunManifest) *fsmv1.ActiveEvent {
	return &fsmv1.ActiveEvent{
		StartEvent:   m.GetStartEventKey(),
		StartVersion: m.GetRunVersion(),
		EndEvent:     m.GetEndEventKey(),
		Action:       m.GetAction(),
		ResourceId:   m.GetResourceId(),
		Resource:     m.GetResource(),
		Transitions:  m.GetTransitions(),
		Options: &fsmv1.EventOptions{
			DelayUntil: m.GetDelayUntil(),
			RunAfter:   m.GetRunAfter(),
			Queue:      m.GetQueue(),
			Exclusive:  m.GetExclusive(),
			Parent:     m.GetParent(),
		},
		TraceContext: m.GetTraceContext(),
	}
}

// historyFromManifest builds the durable history record for a completed run from its manifest and
// its FINISH event. Both the finish path and the archive loop's crash-repair go through it, so the
// record the two write cannot drift.
func historyFromManifest(m *fsmv1.RunManifest, finishEvent *fsmv1.StateEvent) *fsmv1.HistoryEvent {
	return &fsmv1.HistoryEvent{
		ActiveEvent: activeEventFromManifest(m),
		LastEvent:   finishEvent,
	}
}

// checkHistoryOf refuses a history record that checkHistory passed and that does not tell what the
// finished run's manifest tells, field for field, or its compact record, as far as that goes.
func checkHistoryOf(m *fsmv1.RunManifest, he *fsmv1.HistoryEvent) error {
	recorded := he.GetActiveEvent()
	if manifestArchived(m) {
		recorded = archivedActiveEvent(recorded)
	}
	if !proto.Equal(recorded, activeEventFromManifest(m)) {
		return fmt.Errorf("%w: history of %s disagrees with its manifest on how it was started or which event ended it", errRecordMismatch, m.GetRunVersion())
	}
	return checkFinishOf(m, he.GetLastEvent())
}

// archivedActiveEvent is what of a history record's active event the run's compact record keeps too.
func archivedActiveEvent(ae *fsmv1.ActiveEvent) *fsmv1.ActiveEvent {
	return &fsmv1.ActiveEvent{
		StartVersion: ae.GetStartVersion(),
		EndEvent:     ae.GetEndEvent(),
		Action:       ae.GetAction(),
		ResourceId:   ae.GetResourceId(),
		Options: &fsmv1.EventOptions{
			Queue:     ae.GetOptions().GetQueue(),
			Exclusive: ae.GetOptions().GetExclusive(),
			Parent:    ae.GetOptions().GetParent(),
		},
	}
}

// checkRecordedFinish refuses a history record whose FINISH is not, field for field, the event. The
// manifest does not keep all of one, so while the event is there it is what the record answers to, and
// a record of any other origin, one this version does not know included, is not this one's.
func checkRecordedFinish(he *fsmv1.HistoryEvent, finish *fsmv1.StateEvent) error {
	if he.GetOrigin() != fsmv1.HistoryOrigin_HISTORY_ORIGIN_UNSPECIFIED || !proto.Equal(he.GetLastEvent(), finish) {
		return fmt.Errorf("%w: history of %s does not hold the finish event its manifest names", errRecordMismatch, finish.GetRunVersion())
	}
	return nil
}

// checkFinishOf refuses an event that is not the FINISH of the manifest's run, ending as it did.
func checkFinishOf(m *fsmv1.RunManifest, event *fsmv1.StateEvent) error {
	switch {
	case event.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH:
		return fmt.Errorf("%w: event of %s is of type %s", errRecordMismatch, m.GetRunVersion(), event.GetType())
	case !ofRun(event, m):
		return fmt.Errorf("%w: finish event of %s names another run", errRecordMismatch, m.GetRunVersion())
	case event.GetError() != m.GetError(),
		event.GetHaltKind() != m.GetHaltKind(),
		event.GetErrorState() != m.GetErrorState():
		return fmt.Errorf("%w: finish event of %s records another outcome", errRecordMismatch, m.GetRunVersion())
	case !manifestArchived(m) && event.GetState() != m.GetFinalState():
		// As with the response below, the compact record keeps none.
		return fmt.Errorf("%w: finish event of %s records another final state", errRecordMismatch, m.GetRunVersion())
	case !manifestArchived(m) && !sameResponse(event.GetResponse(), m.GetLatestResponse()):
		// A FINISH leaves its response in the manifest; the compact record keeps none.
		return fmt.Errorf("%w: finish event of %s records another response", errRecordMismatch, m.GetRunVersion())
	}
	return nil
}

// sameResponse reports whether two recorded responses are the same, telling an empty response from
// none, which bytes.Equal does not.
func sameResponse(got, want []byte) bool {
	return (got == nil) == (want == nil) && bytes.Equal(got, want)
}

// manifestTerminal reports whether the manifest records a run that will make no further
// progress.
func manifestTerminal(m *fsmv1.RunManifest) bool {
	return m.GetStatus() == fsmv1.RunState_RUN_STATE_COMPLETE || m.GetStatus() == fsmv1.RunState_RUN_STATE_ARCHIVED
}

// manifestArchived reports whether the manifest is an archived run's compact record: its identity,
// lock options, outcome and end event key, and nothing else. The record is written once the run's
// history is durable, so whatever it leaves out is in history or nowhere.
func manifestArchived(m *fsmv1.RunManifest) bool {
	return m.GetStatus() == fsmv1.RunState_RUN_STATE_ARCHIVED
}

// admissionQueue returns the queue whose cluster-wide capacity gates this run, or "" when the run
// does not pass through a queue's shared limit — the manifest-side counterpart of
// admissionControlled, classifying through the same queueGated rule. A delay or run-after
// dependency takes precedence over the queue, so such a run executes locally on its owner and holds
// no queue-roster slot.
func admissionQueue(m *fsmv1.RunManifest) string {
	if !queueGated(m.GetQueue(), m.GetDelayUntil() != 0, len(m.GetRunAfter()) != 0) {
		return ""
	}
	return m.GetQueue()
}

// recordOutcome projects a stamped event's error triple onto the manifest: the one way the
// manifest learns how a run halted, so it and the event log never disagree.
func recordOutcome(m *fsmv1.RunManifest, event *fsmv1.StateEvent) {
	m.Error, m.HaltKind, m.ErrorState = event.GetError(), event.GetHaltKind(), event.GetErrorState()
}

// runFromManifest rebuilds a Run from the manifest's materialized fields. The resource alias is
// not recorded in the manifest; the Manager restores it from the registered FSM.
func runFromManifest(version ulid.ULID, m *fsmv1.RunManifest) Run {
	parent, _ := manifestParent(m) // zero when it does not parse
	return Run{
		ID:           m.GetResourceId(),
		StartVersion: version,
		Action:       m.GetAction(),
		CurrentState: nextState(m.GetTransitions(), m.GetCompletedStates(), m.GetIterations()),
		TypeName:     m.GetResourceType(),
		Queue:        m.GetQueue(),
		Exclusive:    m.GetExclusive(),
		Parent:       parent,
		fsmErr:       recordedRunErr(m),
	}
}

// lockEntry pairs an active resource lock with the manifest of the run holding it.
type lockEntry struct {
	lockHold

	manifest *fsmv1.RunManifest
}

// scanFanout bounds the concurrent object storage operations of a lock scan or a lease pass;
// a serial pass over many runs could outrun the interval that scheduled it.
const scanFanout = 8

// scanLocks is the claim pass's scan. It lists resource locks under prefix and resolves each to its
// owning run's manifest (keys-only listing plus one lock GET and one manifest GET per active run,
// scanFanout at a time — event bodies are never read, per the RFC's resumability contract). Crash
// windows are handled inline: a lock without a manifest is skipped, or its version aborted once
// overdue, and a lock whose manifest is terminal is deleted. Queries use readLocks, which deletes nothing and
// skips nothing it could not read.
func (s *objectStore) scanLocks(ctx context.Context, prefix string) ([]lockEntry, error) {
	lockKeys, err := s.listKeys(ctx, prefix)
	if err != nil {
		return nil, err
	}

	entries, err := fanOut(lockKeys, func(lockKey string) (*lockEntry, error) { return s.resolveLock(ctx, lockKey) })
	if err != nil {
		return nil, err
	}
	return present(entries), nil
}

// resolveLock resolves a single lock key to its owning run's manifest. Skips — crash windows,
// terminal-manifest cleanup, a lock or manifest unusable for good — return (nil, nil), so one bad
// object costs the pass that run alone. A manifest storage failed to read fails the scan.
func (s *objectStore) resolveLock(ctx context.Context, lockKey string) (*lockEntry, error) {
	logger := s.logger.With("key", lockKey)

	hold, err := s.lockOwner(ctx, lockKey)
	switch {
	case unusableRecord(err):
		s.reportUnusableLock(ctx, lockKey, err)
		return nil, nil
	case err != nil:
		logger.ErrorContext(ctx, "failed to resolve lock owner", "error", err)
		return nil, nil
	}

	manifest, err := s.settleHolder(ctx, hold)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		logger.WarnContext(ctx, "lock held but manifest missing, skipping")
		return nil, nil
	case unusableRecord(err):
		s.reportUnusableLock(ctx, lockKey, err)
		return nil, nil
	case errors.Is(err, errAbortUnfinished):
		logger.ErrorContext(ctx, "failed to abort a start that never made its run", "error", err)
		return nil, nil
	case err != nil:
		return nil, err
	case manifest == nil:
		return nil, nil
	}

	if manifestTerminal(manifest) {
		if err := s.reapTerminalLock(ctx, lockKey, hold.etag); err != nil {
			logger.ErrorContext(ctx, "failed to delete orphaned lock", "error", err)
		}
		return nil, nil
	}

	// The lock is the run's, so its action is the one the key names.
	return &lockEntry{lockHold: hold, manifest: manifest}, nil
}

// reapTerminalLock deletes a completed run's lock, read at etag, on behalf of a finish that has
// not reached its own delete yet or crashed before it.
func (s *objectStore) reapTerminalLock(ctx context.Context, lockKey, etag string) error {
	s.logger.DebugContext(ctx, "completed run still holds its lock, removing", "key", lockKey)
	return s.deleteUnchanged(ctx, lockKey, etag)
}

// Active returns every incomplete run of one FSM, enumerated from the locks/ prefix, whether or not
// this node may take it. The Manager resumes through claimRuns on this backend.
func (s *objectStore) Active(ctx context.Context, key fsmKey) ([]*activeResource, error) {
	locks, err := s.readActive(ctx, s.lockPrefix(key.typeName))
	if err != nil {
		return nil, err
	}

	var active []*activeResource
	for _, l := range locks {
		if l.action != key.action {
			continue
		}
		active = append(active, manifestResource(l.version, l.manifest))
	}
	return active, nil
}

// manifestResource rebuilds the resume-path DTO from the manifest's materialized fields.
func manifestResource(version ulid.ULID, m *fsmv1.RunManifest) *activeResource {
	return &activeResource{
		version:              version,
		active:               activeEventFromManifest(m),
		completedTransitions: m.GetCompletedStates(),
		consumedSignals:      m.GetConsumedSignals(),
		iterations:           m.GetIterations(),
		response:             m.GetLatestResponse(),
		retryCount:           m.GetRetryCount(),
		fsmError:             recordedRunErr(m),
	}
}

// ActiveRuns also reports a lock whose START has not created its run, in no state: the resource is
// held, and a start on it refused, though there is no run to resume or wait for.
func (s *objectStore) ActiveRuns(ctx context.Context, resourceType, resourceID string) (ActiveSet, error) {
	locks, err := s.readLocks(ctx, s.lockResourcePrefix(resourceType, resourceID))
	if err != nil {
		return nil, err
	}

	active := ActiveSet{}
	for _, l := range locks {
		if manifestTerminal(l.manifest) {
			continue
		}
		active[ActiveKey{Action: l.action, Version: l.version}] = l.manifest.GetStatus()
	}
	return active, nil
}

// WaitRun blocks until the run records a terminal state, polling its manifest under exponential
// backoff with the bus as a fast path: a fsm.run.done event wakes the wait immediately instead
// of on the next poll tick, and a live bus relaxes the poll floor to a rare insurance interval
// (waitBackoff). Outcomes of runs this process completed are answered from the in-process
// finished map, which preserves typed run errors; a missing manifest is answered from history.
// A waiter that reads the terminal manifest before this process has recorded that outcome polls
// once more for it.
func (s *objectStore) WaitRun(ctx context.Context, runVersion ulid.ULID) error {
	// Subscribe before the first manifest read: a completion landing between the read and the
	// wait still wakes us, and one that landed before Subscribe returned is caught by that
	// first read.
	done, unsubscribe := subscribeWakeup(s.bus, doneSubject(runVersion), s.logger)
	defer unsubscribe()

	var outcome error
	terminal := func() (bool, error) {
		if runErr, state := s.localFinish(runVersion); state == finishDone {
			outcome = runErr.Err
			return true, nil
		}

		manifest, _, err := s.getManifest(ctx, runVersion)
		switch {
		case errors.Is(err, ErrFsmNotFound):
			outcome = historyOutcome(ctx, s, runVersion)
			return true, nil
		case err != nil:
			return false, err
		}
		if !manifestTerminal(manifest) {
			return false, nil
		}

		// The terminal manifest is durable truth; localFinish decides atomically whether this
		// process's finish supplies a typed outcome, is about to, or never ran here (a run
		// finished by another node).
		switch runErr, state := s.localFinish(runVersion); state {
		case finishDone:
			outcome = runErr.Err
			return true, nil
		case finishInFlight:
			return false, nil
		}
		outcome = recordedRunErr(manifest).Err
		return true, nil
	}

	b := s.waitBackoff(ctx)
	timer := stoppedTimer()
	defer timer.Stop()
	for {
		switch done, err := terminal(); {
		case err != nil:
			return err
		case done:
			return outcome
		}

		d := b.NextBackOff()
		if d == backoff.Stop { // the ctx-bound backoff stops only when ctx ends
			return ctx.Err()
		}
		timer.Reset(d)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case <-done:
			if !timer.Stop() {
				<-timer.C
			}
			b.Reset() // the bus is delivering; tighten the next poll back to the floor
		}
	}
}

func (s *objectStore) ListActive(ctx context.Context) ([]runSnapshot, error) {
	locks, err := s.readActive(ctx, s.locksPrefix())
	if err != nil {
		return nil, err
	}

	active := make([]runSnapshot, 0, len(locks))
	for _, l := range locks {
		active = append(active, runSnapshot{
			Run:   runFromManifest(l.version, l.manifest),
			State: l.manifest.GetStatus(),
			Error: recordedRunErr(l.manifest),
		})
	}
	return active, nil
}

// SetRunning flips the manifest to RUNNING under the fence. Appending a transition would set it
// too, but not until the first one finished — too late to tell an executing run from a waiting one.
// A write that fails releases the run and reports ErrLeaseLost, so it is claimed and started again
// rather than executed unrecorded or stranded under a lease nobody is running.
func (s *objectStore) SetRunning(ctx context.Context, run Run) error {
	if err := s.begin(); err != nil {
		return fmt.Errorf("%w: %w", ErrLeaseLost, err)
	}
	defer s.end()

	token := acquisitionFor(run)
	if !s.holds(token) {
		return ErrLeaseLost
	}

	_, err := s.casOwned(ctx, run.StartVersion, func(m *fsmv1.RunManifest) error {
		if err := s.checkFence(m, token); err != nil {
			return err
		}
		if !s.holds(token) {
			return ErrLeaseLost
		}
		switch m.Status {
		case fsmv1.RunState_RUN_STATE_PENDING:
			m.Status = fsmv1.RunState_RUN_STATE_RUNNING
			return nil
		case fsmv1.RunState_RUN_STATE_RUNNING:
			return errManifestNoChange
		default:
			return errRunSettled
		}
	})
	switch {
	case err == nil && !s.holds(token):
		// The lease can change while a successful CAS response is in flight.
		return ErrLeaseLost
	case errors.Is(err, ErrLeaseLost), errors.Is(err, errRunSettled):
		// The run's own context may be ending, and nothing would ask for its queue slot again.
		endCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseReleaseTimeout)
		defer cancel()
		s.endFenced(endCtx, token, err)
		return err
	case err == nil:
		return nil
	}
	// A run must not execute while its manifest says it never started — a cancel takes that as
	// leave to settle it without finalizers — so hand it back to be claimed again instead.
	releaseCtx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	s.releaseLease(releaseCtx, token, 0)
	return fmt.Errorf("%w: run start not recorded: %w", ErrLeaseLost, err)
}

// ForgetRun releases a failed resume to peers and delays local retries.
func (s *objectStore) ForgetRun(run Run) error {
	token := acquisitionFor(run)
	if token == nil {
		return nil
	}
	if s.begin() != nil {
		// Closed: the lease has gone with the node's registration.
		return nil
	}
	defer s.end()
	ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	s.releaseLease(ctx, token, withJitter(s.cfg.resumeRetryInterval()))
	return nil
}

// finishState is this process's knowledge of a run's finish.
type finishState int

const (
	finishUnknown  finishState = iota // never finished here; the manifest is all there is
	finishInFlight                    // appendFinish is flipping the manifest here; the outcome is coming
	finishDone                        // finished here; the typed outcome is recorded
)

type runFinish struct {
	pending int // zero once the typed outcome is available
	err     RunErr
}

// maxFinishes bounds the finishes map; see evictSettledFinish for the eviction policy.
const maxFinishes = 4096

// beginFinish marks the run's finish as in flight before the manifest turns terminal, so a
// waiter that observes the flip holds for the typed outcome instead of the manifest's copy.
func (s *objectStore) beginFinish(version ulid.ULID) *runFinish {
	s.finishMu.Lock()
	defer s.finishMu.Unlock()
	finish := s.finishes[version]
	switch {
	case finish == nil:
		finish = &runFinish{pending: 1}
		s.finishes[version] = finish
	case finish.pending > 0:
		finish.pending++
	}
	return finish
}

// completeFinish records the run's typed outcome once the manifest is terminal.
func (s *objectStore) completeFinish(finish *runFinish, runErr RunErr) {
	s.finishMu.Lock()
	defer s.finishMu.Unlock()

	if finish.pending == 0 {
		return
	}
	if len(s.finishes) >= maxFinishes {
		s.evictSettledFinish()
	}
	finish.err = runErr
	finish.pending = 0
}

// evictSettledFinish drops one arbitrary settled finish to bound the map; its waiters fall
// back to the manifest's recorded error. In-flight entries are never evicted — they gate
// waiter release — and are bounded by concurrent finishes. Callers hold finishMu.
func (s *objectStore) evictSettledFinish() {
	for version, finish := range s.finishes {
		if finish.pending > 0 {
			continue
		}
		delete(s.finishes, version)
		return
	}
}

// Only the last failed attempt may remove the entry. A completed entry may
// already have been evicted and replaced before this defer runs.
func (s *objectStore) settleFinish(version ulid.ULID, finish *runFinish) {
	s.finishMu.Lock()
	defer s.finishMu.Unlock()
	if finish.pending == 0 {
		return
	}
	finish.pending--
	if finish.pending == 0 {
		delete(s.finishes, version)
	}
}

// localFinish reports the run's finish state and recorded outcome in one atomic lookup, so a
// caller that observed a terminal manifest gets a definitive answer: use the typed outcome,
// keep waiting for it, or fall back to the manifest.
func (s *objectStore) localFinish(version ulid.ULID) (RunErr, finishState) {
	s.finishMu.Lock()
	defer s.finishMu.Unlock()

	finish, ok := s.finishes[version]
	if !ok {
		return RunErr{}, finishUnknown
	}
	if finish.pending > 0 {
		return RunErr{}, finishInFlight
	}
	return finish.err, finishDone
}

// History returns the terminal record for a completed run, on any node, from the moment the run
// is observably terminal. The history object is written after the manifest flip every waiter is
// released at, so a run without one is not yet archived, not unknown, and is answered from its
// terminal manifest. If the event it is answered with is gone as well, the error is
// ErrHistoryUnavailable until the archive pass rebuilds the record.
func (s *objectStore) History(ctx context.Context, runVersion ulid.ULID) (*fsmv1.HistoryEvent, error) {
	history, err := s.readHistory(ctx, runVersion)
	if !errors.Is(err, ErrFsmNotFound) {
		return history, err
	}

	history, missing := s.terminalHistory(ctx, runVersion)
	if !errors.Is(missing, ErrFsmNotFound) && !errors.Is(missing, ErrHistoryUnavailable) {
		return history, missing
	}

	// The archive loop writes a missing record before it deletes what the record is rebuilt from,
	// so a run the fallback did not find may have been archived since the first read. Its record
	// is durable by then, which makes this read conclusive.
	history, err = s.readHistory(ctx, runVersion)
	if errors.Is(err, ErrFsmNotFound) {
		return nil, missing
	}
	return history, err
}

// terminalHistory builds a run's history record from its terminal manifest and the FINISH event
// it points at — the same record the finish writes and the archive loop repairs. It writes
// nothing: the owner's finish, or the archive loop after a crashed one, makes the record durable.
func (s *objectStore) terminalHistory(ctx context.Context, runVersion ulid.ULID) (*fsmv1.HistoryEvent, error) {
	notFound := fmt.Errorf("history event not found, %s, %w", runVersion, ErrFsmNotFound)

	manifest, err := s.getRun(ctx, runVersion)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil, notFound
	case err != nil:
		return nil, err
	}
	if !manifestTerminal(manifest) || manifestArchived(manifest) {
		return nil, notFound
	}

	finishEvent, err := s.finishEventFromManifest(ctx, manifest)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil, fmt.Errorf("%w: run %s has neither a history record nor its finish event", ErrHistoryUnavailable, runVersion)
	case err != nil:
		return nil, err
	}
	return historyFromManifest(manifest, finishEvent), nil
}

// RunResult returns the run's marshaled response. It reads the terminal manifest, whose
// LatestResponse the FINISH settled — durable and cross-node the moment WaitRun returns. An
// archived run's is in its history record.
func (s *objectStore) RunResult(ctx context.Context, runVersion ulid.ULID) ([]byte, error) {
	switch manifest, err := s.getRun(ctx, runVersion); {
	case errors.Is(err, ErrFsmNotFound):
		// No manifest: the run's history record, if there is one, is all there is of it.
		return responseFromHistory(s.History(ctx, runVersion))
	case err != nil:
		return nil, err
	case manifestArchived(manifest):
		return responseFromHistory(s.readHistoryOf(ctx, runVersion, manifest))
	default:
		return manifest.GetLatestResponse(), nil
	}
}

// recordedOutcome reads a finished run's outcome off its manifest, which holds it for as long as
// the manifest or its compact record is there; history is the operator's to expire.
func (s *objectStore) recordedOutcome(ctx context.Context, runVersion ulid.ULID) (RunErr, error) {
	// What this process finished itself it knows for longer than storage may, as WaitRun does.
	if runErr, state := s.localFinish(runVersion); state == finishDone {
		return runErr, nil
	}

	switch manifest, err := s.getRun(ctx, runVersion); {
	case errors.Is(err, ErrFsmNotFound):
		return historyRunErr(ctx, s, runVersion)
	case err != nil:
		return RunErr{}, err
	default:
		return recordedRunErr(manifest), nil
	}
}

// Close stops the archive loop and hands this node's runs to its peers, so they can claim them
// immediately instead of waiting out the lease timeout. The store refuses writes from then on.
func (s *objectStore) Close() error {
	s.closing.Do(s.shutDown)
	return nil
}

func (s *objectStore) shutDown() {
	s.logger.Info("shutting down object store")

	if s.archiveCancel != nil {
		s.archiveCancel()
		<-s.archiveDone
	}

	ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
	defer cancel()
	s.handOver(ctx)
}
