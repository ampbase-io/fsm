package fsm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/oklog/ulid/v2"
)

// How a run is found by its resource, and a child by its parent. A run that is not finished is
// named by its lock, and a child by its link under children/. A finished run is named by its
// resource entry and a finished child by its completion entry, both permanent. The entry always
// exists before the lock or link it takes over from is deleted, so a reader that lists locks or
// links first and entries second misses nothing: what finished between the two listings is in the
// second.
//
// A lock or a link alone proves nothing, because a START writes both before the manifest that
// makes the run exist. Queries therefore resolve each to its manifest. They write nothing and
// return every storage error: an answer that cannot be used is not an empty answer.

// maxKeyBytes is S3's limit on an object key.
const maxKeyBytes = 1024

// runEntryKey is a finished run's permanent entry under its resource. The version is inverted, so
// a listing gives the newest run first.
func (s *objectStore) runEntryKey(resourceType, resourceID, action string, version ulid.ULID) string {
	return s.runEntryPrefix(resourceType, resourceID) + invertVersion(version).String() + "/" + escapeSegment(action)
}

func (s *objectStore) runEntryPrefix(resourceType, resourceID string) string {
	return s.key("runs-by-resource", escapeSegment(resourceType), escapeSegment(resourceID)) + "/"
}

// completionKey is a finished child's permanent entry under its parent.
func (s *objectStore) completionKey(parent, child ulid.ULID) string {
	return s.completionPrefix(parent) + child.String()
}

func (s *objectStore) completionPrefix(parent ulid.ULID) string {
	return s.key("runs-by-parent", parent.String()) + "/"
}

// invertVersion flips every bit, which reverses the order versions sort in. It is its own inverse.
func invertVersion(version ulid.ULID) ulid.ULID {
	for i := range version {
		version[i] = ^version[i]
	}
	return version
}

// runKeys is every key a run writes over its life, from its START to its archival, whichever node
// writes it and whether or not this run comes to need it. A change that has a run write a new key
// adds it here. Versions are all of one length, so the run's own stands in for those not minted yet.
func (s *objectStore) runKeys(run Run) []string {
	version := run.StartVersion
	keys := []string{
		s.lockKey(run),
		s.eventKey(run.ID, run.Action, version, version),
		s.manifestKey(version),
		s.runEntryKey(run.TypeName, run.ID, run.Action, version),
		s.historyKey(historyDate(version), version),
		s.archiveDueKey(ulid.Time(version.Time()).Unix(), version),
		s.cancelKey(version),
		s.signalKey(version, version.String()),
	}
	if run.Parent != (ulid.ULID{}) {
		keys = append(keys, s.childKey(run.Parent, version), s.completionKey(run.Parent, version))
	}
	if run.Queue != "" {
		keys = append(keys, s.queueKey(run.Queue))
	}
	return keys
}

// checkKeysFit refuses a run with a key storage would not take, before its START writes anything.
// Most of a run's keys are first written long after it, so without this the run would start, and
// fail for good at its first claim, its FINISH or its cleanup.
func (s *objectStore) checkKeysFit(run Run) error {
	longest := slices.MaxFunc(s.runKeys(run), func(a, b string) int { return cmp.Compare(len(a), len(b)) })
	if len(longest) <= maxKeyBytes {
		return nil
	}
	return fmt.Errorf("%w: the run needs a %d-byte key and storage's limit is %d", ErrIDTooLong, len(longest), maxKeyBytes)
}

// errEntryUnusable reports a resource entry whose key names no run, or a run another entry already
// names. The library writes neither, and reading it again finds the same.
var errEntryUnusable = errors.New("unusable resource entry")

// entryVersion is the run a resource entry's key names. The action after it may be empty, because
// an FSM may be registered under an empty one: whatever runEntryKey writes has to be readable, or
// one such run fails every query of its resource for good.
func entryVersion(key, prefix string) (ulid.ULID, error) {
	segment, action, ok := strings.Cut(strings.TrimPrefix(key, prefix), "/")
	if !ok || strings.Contains(action, "/") {
		return ulid.ULID{}, fmt.Errorf("%w: malformed key %s", errEntryUnusable, key)
	}
	inverted, err := canonicalVersion(segment)
	if err == nil {
		_, err = canonicalSegment(action)
	}
	if err != nil {
		return ulid.ULID{}, fmt.Errorf("%w: malformed key %s: %w", errEntryUnusable, key, err)
	}
	return invertVersion(inverted), nil
}

// manifestParent is the parent a manifest records, zero for a run started without one.
func manifestParent(m *fsmv1.RunManifest) (ulid.ULID, error) {
	if len(m.GetParent()) == 0 {
		return ulid.ULID{}, nil
	}
	parent, err := ulid.ParseStrict(string(m.GetParent()))
	if err != nil {
		return ulid.ULID{}, fmt.Errorf("manifest %s has an invalid parent: %w", m.GetRunVersion(), err)
	}
	return parent, nil
}

// completeChild records a finished child under its parent for good, then removes the link that
// named it until now. An entry that could not be written keeps the link, the child's only other
// record. It reports the cleanup step that failed, and does nothing for a run with no parent.
func (s *objectStore) completeChild(ctx context.Context, child ulid.ULID, manifest *fsmv1.RunManifest) (step string, err error) {
	parent, err := manifestParent(manifest)
	switch {
	case err != nil:
		return cleanupCompletionEntry, err
	case parent == ulid.ULID{}:
		return "", nil
	}
	if err := s.putIdempotent(ctx, s.completionKey(parent, child), nil); err != nil {
		return cleanupCompletionEntry, err
	}
	return cleanupChildLink, s.deleteObject(ctx, s.childKey(parent, child))
}

// heldLock is a resource lock as a query reads it. The manifest is nil while the START that took
// the lock has not created it, and may never: there is no run then, though the resource is held.
type heldLock struct {
	action string

	version ulid.ULID

	manifest *fsmv1.RunManifest
}

// readLocks resolves every lock under prefix. It is the read-only counterpart of the claim pass's
// scanLocks, which skips what it cannot read and reaps what is over.
func (s *objectStore) readLocks(ctx context.Context, prefix string) ([]heldLock, error) {
	keys, err := s.listKeys(ctx, prefix)
	if err != nil {
		return nil, err
	}
	locks, err := fanOut(keys, func(key string) (*heldLock, error) { return s.readLock(ctx, key) })
	if err != nil {
		return nil, err
	}
	return present(locks), nil
}

// readLock resolves one listed lock, or returns nil when it is gone, its run having finished or its
// START been aborted, or is only waiting to go after such an abort.
func (s *objectStore) readLock(ctx context.Context, lockKey string) (*heldLock, error) {
	hold, err := s.lockOwner(ctx, lockKey)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil, nil
	case err != nil:
		return nil, err
	}

	manifest, err := s.lockHolder(ctx, hold)
	switch {
	case errors.Is(err, ErrStartAborted):
		return nil, nil
	case errors.Is(err, ErrFsmNotFound):
		return &heldLock{action: hold.action, version: hold.version}, nil
	case err != nil:
		return nil, err
	}
	return &heldLock{action: hold.action, version: hold.version, manifest: manifest}, nil
}

// lockHold is a resource lock as it was read: what its key says is locked, and the START its body
// says took it.
type lockHold struct {
	key string

	typeName, id, action string

	// suffix is the run version in the key of a stacked run's lock, and empty for any other.
	suffix string

	version, parent ulid.ULID

	etag string
}

// parseLockKey takes a lock's key apart: locks/<type>/<id>/<action>[/<run_version>].
func (s *objectStore) parseLockKey(lockKey string) (lockHold, error) {
	segments := strings.Split(strings.TrimPrefix(lockKey, s.locksPrefix()), "/")
	hold := lockHold{key: lockKey}
	switch len(segments) {
	case 3:
	case 4:
		hold.suffix = segments[3]
		if _, err := canonicalVersion(hold.suffix); err != nil {
			return lockHold{}, fmt.Errorf("%w: key %s: %w", errLockMalformed, lockKey, err)
		}
	default:
		return lockHold{}, fmt.Errorf("%w: key %s", errLockMalformed, lockKey)
	}
	for i, part := range []*string{&hold.typeName, &hold.id, &hold.action} {
		var err error
		if *part, err = canonicalSegment(segments[i]); err != nil {
			return lockHold{}, fmt.Errorf("%w: key %s: %w", errLockMalformed, lockKey, err)
		}
	}
	return hold, nil
}

// readActive is the locks under prefix whose runs exist and are not finished.
func (s *objectStore) readActive(ctx context.Context, prefix string) ([]heldLock, error) {
	locks, err := s.readLocks(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(locks, func(l heldLock) bool {
		return l.manifest == nil || manifestTerminal(l.manifest)
	}), nil
}

// linkedChild is a child found by its link, with the manifest that proves it was started.
type linkedChild struct {
	version ulid.ULID

	manifest *fsmv1.RunManifest
}

// linkedChildren resolves every link left under parent, oldest child first. A link with no manifest,
// or over an abort record, is a START that did not commit, not a child.
func (s *objectStore) linkedChildren(ctx context.Context, parent ulid.ULID) ([]linkedChild, error) {
	links, err := s.listChildren(ctx, parent)
	if err != nil {
		return nil, err
	}
	children, err := fanOut(links, func(child ulid.ULID) (*linkedChild, error) {
		manifest, err := s.getRun(ctx, child)
		switch {
		case errors.Is(err, ErrFsmNotFound):
			return nil, nil
		case err != nil:
			return nil, err
		}
		switch recorded, err := manifestParent(manifest); {
		case err != nil:
			return nil, err
		case recorded != parent:
			return nil, fmt.Errorf("run %s is linked under parent %s and records parent %s", child, parent, recorded)
		}
		return &linkedChild{version: child, manifest: manifest}, nil
	})
	if err != nil {
		return nil, err
	}
	return present(children), nil
}

func (s *objectStore) ActiveChildren(ctx context.Context, parent ulid.ULID) ([]Run, error) {
	children, err := s.linkedChildren(ctx, parent)
	if err != nil {
		return nil, err
	}

	active := []Run{}
	for _, child := range children {
		if manifestTerminal(child.manifest) {
			continue
		}
		active = append(active, runFromManifest(child.version, child.manifest))
	}
	return active, nil
}

// Children returns every run started from parent, oldest first: those not finished from their
// links, then the finished from their completion entries.
func (s *objectStore) Children(ctx context.Context, parent ulid.ULID) ([]ulid.ULID, error) {
	linked, err := s.linkedChildren(ctx, parent)
	if err != nil {
		return nil, err
	}
	children, err := s.listVersions(ctx, s.completionPrefix(parent))
	if err != nil {
		return nil, err
	}
	for _, child := range linked {
		children = append(children, child.version)
	}
	return distinctVersions(children), nil
}

// Runs returns the runs of the resource, oldest first: those not finished from their locks, then
// the finished from their entries, which outlive the manifest and the events. A newest above zero
// limits both the answer and the entries read for it. The locks are read whatever it is.
func (s *objectStore) Runs(ctx context.Context, resourceType, resourceID string, newest int) ([]ulid.ULID, error) {
	locks, err := s.readLocks(ctx, s.lockResourcePrefix(resourceType, resourceID))
	if err != nil {
		return nil, err
	}
	runs, err := s.newestEntries(ctx, resourceType, resourceID, newest)
	if err != nil {
		return nil, err
	}
	for _, lock := range locks {
		if lock.manifest != nil {
			runs = append(runs, lock.version)
		}
	}
	// A finished run that still has its lock is in both.
	return newestVersions(runs, newest), nil
}

// LatestRun is the first resource entry, which is the newest.
func (s *objectStore) LatestRun(ctx context.Context, resourceType, resourceID string) (ulid.ULID, error) {
	entries, err := s.newestEntries(ctx, resourceType, resourceID, 1)
	if err != nil || len(entries) == 0 {
		return ulid.ULID{}, err
	}
	return entries[0], nil
}

// maxPageKeys is the most keys S3 puts on one page of a listing.
const maxPageKeys = 1000

// newestEntries is the resource's finished runs, newest first: at least the first so many when newest
// is above zero, for no more pages than those take, or all of them. Entries are never deleted, so a
// small page has no delete markers to step over.
//
// Which runs are the newest is read off the listing's order, so keys out of order are an error, and so
// are two entries of one run, which would each take a place in the limit: a wrong answer would look
// like a right one. Every page read is checked to its end, whatever the limit takes of it.
func (s *objectStore) newestEntries(ctx context.Context, resourceType, resourceID string, newest int) ([]ulid.ULID, error) {
	var pageSize *int32
	if newest > 0 {
		pageSize = aws.Int32(int32(min(newest, maxPageKeys)))
	}

	var (
		prefix = s.runEntryPrefix(resourceType, resourceID)

		entries []ulid.ULID

		last string

		unusable error
	)
	err := s.listPages(ctx, prefix, "", pageSize, func(page []s3types.Object) bool {
		for _, object := range page {
			key := aws.ToString(object.Key)
			if key <= last {
				unusable = fmt.Errorf("list objects with prefix %s: unusable answer: key %q does not sort after %q, the one before it", prefix, key, last)
				return false
			}
			version, err := entryVersion(key, prefix)
			if err != nil {
				unusable = err
				return false
			}
			if n := len(entries); n > 0 && version.Compare(entries[n-1]) >= 0 {
				unusable = fmt.Errorf("%w: %s does not name an older run than %s, the one before it", errEntryUnusable, key, last)
				return false
			}
			last = key
			entries = append(entries, version)
		}
		return newest == 0 || len(entries) < newest
	})
	if errors.Is(unusable, errEntryUnusable) {
		s.instruments.violation(ctx, violationEntry)
		s.logger.ErrorContext(ctx, "resource entry is unusable, leaving it", "error", unusable)
	}
	if err := cmp.Or(err, unusable); err != nil {
		return nil, err
	}
	return entries, nil
}

// fanOut resolves every item, scanFanout at a time, keeping their order. If any failed it returns
// all the errors and nothing else.
func fanOut[T, R any](items []T, resolve func(T) (R, error)) ([]R, error) {
	var (
		resolved = make([]R, len(items))
		errs     = make([]error, len(items))
		sem      = make(chan struct{}, scanFanout)
		wg       sync.WaitGroup
	)
	for i, item := range items {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			resolved[i], errs[i] = resolve(item)
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return resolved, nil
}

// present is the items that resolved to something.
func present[T any](resolved []*T) []T {
	items := make([]T, 0, len(resolved))
	for _, item := range resolved {
		if item != nil {
			items = append(items, *item)
		}
	}
	return items
}
