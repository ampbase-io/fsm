package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// targetGeneration is the storage generation convert writes: the library's storageGeneration, to which a
// test holds it. Raise it only after looking at what the library's new layout asks of a converted store.
const targetGeneration int32 = 1019

// firstDevelopmentGeneration is where the generations no release runs begin.
const firstDevelopmentGeneration int32 = 1001

const formatKey = "format"

// conversion turns a format 1 store, which scan has found nothing against, into a format 2 one. It goes by
// what is stored and keeps no journal: started again it lists everything, passes what is done, and writes
// what the first one would have. So every write is the same whenever it is made, its times included.
//
// The order is what makes it safe to stop anywhere: every run version's key is filled before any lock
// goes, and what a record promises is there before the record is.
type conversion struct {
	*bucketWriter

	// migration names the conversion, and its time stands in for any a record does not have.
	migration ulid.ULID

	// inventory is what the source has to be, still, as the conversion begins. A dry run may have none.
	inventory *inventory

	manifests map[ulid.ULID]string
	histories map[ulid.ULID]string
	locks     []string
	links     []string
	rosters   []string

	// starts is what is known of a version by its events, locks and links, for one with nothing else.
	starts map[ulid.ULID]*startLeft
}

// startLeft is what a START left. event is a key, of whichever of its events was listed first.
type startLeft struct {
	resource
	parent string
	event  string
}

// liveRun is an unfinished run as far as its lock and its link go.
type liveRun struct {
	lock   string
	parent string
}

// begin claims the store for this migration, or finds that it has it. The record is the point of no
// return, and nothing else is written before it.
func (c *conversion) begin(ctx context.Context, resume bool) error {
	body, _, err := c.fetch(ctx, formatKey)
	switch {
	case errors.Is(err, errGone) && resume:
		return errors.New("there is no migration to resume: the store has no format record")
	case errors.Is(err, errGone):
		return c.claim(ctx)
	case err != nil:
		return err
	}

	var record fsmv1.StorageFormat
	if err := decode(body, &record); err != nil {
		return fmt.Errorf("the format record: %w", err)
	}
	switch {
	case record.GetState() != fsmv1.StorageFormat_STATE_MIGRATING || record.GetGeneration() != targetGeneration:
		return fmt.Errorf("the store is on storage generation %d, state %s", record.GetGeneration(), record.GetState())
	case record.GetMigration() != c.migration.String():
		return fmt.Errorf("the store is being converted by migration %q", record.GetMigration())
	case !resume:
		return errors.New("this migration has begun: once its process has exited and the settle interval has passed, go on with -resume")
	}
	return nil
}

// claim first holds the store to a scan. A create that was refused or not answered is not looked into: the
// record may be of another process under the same identifier, and two must not go on.
func (c *conversion) claim(ctx context.Context) error {
	src, err := scan(ctx, c.bucketReader, time.Now())
	if err != nil {
		return err
	}
	if c.inventory != nil {
		src.compare(c.bucketReader, c.inventory)
	}
	for _, f := range src.findings {
		if f.stops() {
			return fmt.Errorf("%w: %s %s: %s. Run inventory for the rest", errRefused, f.Problem, f.Key, f.Detail)
		}
	}

	body, err := proto.Marshal(&fsmv1.StorageFormat{
		Generation: targetGeneration, State: fsmv1.StorageFormat_STATE_MIGRATING, Migration: c.migration.String(),
	})
	if err != nil {
		return err
	}
	if !c.note("create", formatKey) {
		return nil
	}
	if err := c.createOnce(ctx, formatKey, body); err != nil {
		return fmt.Errorf("the migration may or may not have begun. If no other process runs it, start again, with -resume if that is asked for: %w", err)
	}
	return nil
}

func (c *conversion) run(ctx context.Context) error {
	if err := c.enumerate(ctx); err != nil {
		return err
	}

	if err := each(ctx, slices.Collect(maps.Keys(c.histories)), c.copyHistory); err != nil {
		return err
	}

	// Every version's key is filled.
	live, err := c.convertManifests(ctx)
	if err != nil {
		return err
	}
	if err := each(ctx, c.without(maps.Keys(c.histories), c.manifests), c.convertHistory); err != nil {
		return err
	}
	excluded := c.without(maps.Keys(c.starts), c.manifests, c.histories)
	if err := each(ctx, excluded, c.exclude); err != nil {
		return err
	}

	// Only now does a lock go, or a link.
	if err := c.convertLocks(ctx, live); err != nil {
		return err
	}
	if err := each(ctx, c.links, func(ctx context.Context, key string) error { return c.convertLink(ctx, key, live) }); err != nil {
		return err
	}
	return each(ctx, c.rosters, c.convertRoster)
}

// enumerate lists the store. It takes the keys for what scan found them to be, and parses them for itself.
func (c *conversion) enumerate(ctx context.Context) error {
	keys, err := c.list(ctx)
	if err != nil {
		return err
	}
	c.manifests, c.histories = map[ulid.ULID]string{}, map[ulid.ULID]string{}
	c.starts = map[ulid.ULID]*startLeft{}
	c.locks, c.links, c.rosters = nil, nil, nil

	for _, key := range keys {
		parts := strings.Split(key, "/")
		var err error
		switch parts[0] {
		case "runs":
			err = c.version(parts, 1, func(v ulid.ULID) { c.manifests[v] = key })
		case "history":
			// Of two, the last. They are the same: scan has compared them, or the second is this migration's copy.
			err = c.version(parts, 2, func(v ulid.ULID) { c.histories[v] = key })
		case "events":
			err = c.version(parts, 3, func(v ulid.ULID) {
				if left := c.left(v); left.event == "" {
					left.event = key
				}
			})
		case "children":
			c.links = append(c.links, key)
			err = c.version(parts, 2, func(child ulid.ULID) {
				// Only an exclusion goes by it.
				c.left(child).parent = parts[1]
			})
		case "locks":
			c.locks = append(c.locks, key)
		case "queues":
			c.rosters = append(c.rosters, key)
		}
		if err != nil {
			return fmt.Errorf("key %s: %w", key, err)
		}
	}
	return each(ctx, c.locks, c.startOfLock)
}

func (c *conversion) version(parts []string, at int, use func(ulid.ULID)) error {
	if len(parts) <= at {
		return errors.New("it has too few segments")
	}
	version, err := ulid.ParseStrict(parts[at])
	if err != nil {
		return err
	}
	use(version)
	return nil
}

func (c *conversion) left(version ulid.ULID) *startLeft {
	if c.starts[version] == nil {
		c.starts[version] = &startLeft{}
	}
	return c.starts[version]
}

// startOfLock notes whose lock a format 1 one is. One that is converted already is an unfinished run's, whose record
// has to be there: without it the run would look like a START that left none.
func (c *conversion) startOfLock(ctx context.Context, key string) error {
	body, _, err := c.fetch(ctx, key)
	if err != nil {
		return err
	}
	holder, err := ulid.ParseStrict(string(body))
	if err != nil {
		var lock fsmv1.ResourceLock
		if err := proto.Unmarshal(body, &lock); err != nil {
			return fmt.Errorf("lock %s: %w", key, err)
		}
		if holder, err = ulid.ParseStrict(string(lock.GetRunVersion())); err != nil {
			return fmt.Errorf("lock %s: %w", key, err)
		}
		if c.manifests[holder] == "" {
			return fmt.Errorf("run %s was converted, by its lock %s, and its record is gone: restore the store", holder, key)
		}
		return nil
	}
	parts := strings.Split(key, "/")
	var of resource
	for i, part := range []*string{&of.Type, &of.ID, &of.Action} {
		if *part, err = url.PathUnescape(parts[i+1]); err != nil {
			return fmt.Errorf("lock %s: %w", key, err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.left(holder).resource = of
	return nil
}

// without is the versions that are in none of the maps.
func (c *conversion) without(versions func(func(ulid.ULID) bool), in ...map[ulid.ULID]string) []ulid.ULID {
	var out []ulid.ULID
	for v := range versions {
		if !slices.ContainsFunc(in, func(m map[ulid.ULID]string) bool { return m[v] != "" }) {
			out = append(out, v)
		}
	}
	return out
}

// convertManifests converts every manifest, the finished runs' first, and returns the unfinished runs.
func (c *conversion) convertManifests(ctx context.Context) (map[ulid.ULID]liveRun, error) {
	live := map[ulid.ULID]liveRun{}
	for _, finished := range []bool{true, false} {
		if err := each(ctx, slices.Collect(maps.Keys(c.manifests)), func(ctx context.Context, version ulid.ULID) error {
			m, err := c.convertManifest(ctx, version, finished)
			if err != nil {
				return fmt.Errorf("run %s: %w", version, err)
			}
			if m != nil {
				c.mu.Lock()
				defer c.mu.Unlock()
				live[version] = liveRun{lock: lockKeyOf(m), parent: string(m.GetParent())}
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return live, nil
}

// convertManifest converts one manifest if it is of the kind this pass is for. It returns an unfinished
// run's, converted before now or not.
func (c *conversion) convertManifest(ctx context.Context, version ulid.ULID, finished bool) (*fsmv1.RunManifest, error) {
	body, etag, err := c.fetch(ctx, c.manifests[version])
	if err != nil {
		return nil, err
	}
	var m fsmv1.RunManifest
	if err := proto.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	unfinished := m.GetStatus() == fsmv1.RunState_RUN_STATE_PENDING || m.GetStatus() == fsmv1.RunState_RUN_STATE_RUNNING
	switch {
	case unfinished == finished:
		return nil, nil
	case m.GetGeneration() == targetGeneration && unfinished:
		return &m, c.createLink(ctx, version, &m)
	case m.GetGeneration() == targetGeneration:
		return nil, c.completeOver(ctx, version, &m)
	}

	var old format1v1.RunManifest
	if err := decode(body, &old); err != nil {
		return nil, err
	}
	// The two formats number the fields they share alike. The two that format 2 has no name for are its
	// unknown fields: lease_expiry goes, and completed_at becomes the stamp.
	m.ProtoReflect().SetUnknown(nil)
	m.OwnerNode, m.Generation = "", targetGeneration
	if finished {
		if err := c.prepareFinished(ctx, version, &m, old.GetCompletedAt()); err != nil {
			return nil, err
		}
	} else if err := c.createLink(ctx, version, &m); err != nil {
		return nil, err
	}
	converted, err := marshal(&m)
	if err != nil {
		return nil, err
	}
	if err := c.replace(ctx, c.manifests[version], converted, etag); err != nil {
		return nil, err
	}
	if finished {
		return nil, nil
	}
	return &m, nil
}

// prepareFinished gives a finished run's manifest what format 2 holds it to its FINISH by, and writes the
// entries and the marker it promises. The response is the FINISH's, which v0.1.x answers from once it has
// archived the run: the manifest may have one of a halted run's, or lack the last.
func (c *conversion) prepareFinished(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest, completedAt int64) error {
	finish, err := c.finishOf(ctx, version, string(m.GetEndEventKey()))
	if err != nil {
		return err
	}
	if finish != nil {
		m.FinalState, m.LatestResponse = finish.GetState(), finish.Response
	}
	m.CompletionStamp = completedAt
	if completedAt == 0 {
		m.CompletionStamp = seconds(c.migration)
	}
	return c.completeOver(ctx, version, m)
}

// completeOver makes sure of what the record of a version that is over promises. A resume does it again for one
// that is converted: nothing says otherwise that all of it is still there.
func (c *conversion) completeOver(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest) error {
	if m.GetStatus() == fsmv1.RunState_RUN_STATE_ABORTED {
		return nil
	}
	if err := c.createEntries(ctx, version, m); err != nil || m.GetStatus() != fsmv1.RunState_RUN_STATE_COMPLETE {
		return err
	}
	return c.create(ctx, fmt.Sprintf("archive-due/%010d/%s", m.GetCompletionStamp(), version), nil)
}

// createLink makes sure of the link that leads from an unfinished run's parent to it.
func (c *conversion) createLink(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest) error {
	if len(m.GetParent()) == 0 {
		return nil
	}
	return c.create(ctx, "children/"+string(m.GetParent())+"/"+version.String(), []byte(version.String()))
}

// finishOf is the event that ended a run, from its history record if the event is gone, or nil if both are.
func (c *conversion) finishOf(ctx context.Context, version ulid.ULID, eventKey string) (*format1v1.StateEvent, error) {
	body, _, err := c.fetch(ctx, strings.TrimPrefix(eventKey, c.prefix))
	if err == nil {
		var event format1v1.StateEvent
		return &event, decode(body, &event)
	}
	if !errors.Is(err, errGone) {
		return nil, err
	}
	key, ok := c.histories[version]
	if !ok {
		return nil, nil
	}
	history, err := c.history(ctx, key)
	return history.GetLastEvent(), err
}

func (c *conversion) history(ctx context.Context, key string) (*format1v1.HistoryEvent, error) {
	body, _, err := c.fetch(ctx, key)
	if err != nil {
		return nil, err
	}
	var h format1v1.HistoryEvent
	return &h, decode(body, &h)
}

// copyHistory files a run's history under its date in UTC, where format 2 looks for it. v0.1.x filed it under
// the date in the writer's time zone.
func (c *conversion) copyHistory(ctx context.Context, version ulid.ULID) error {
	utc := "history/" + ulid.Time(version.Time()).UTC().Format(time.DateOnly) + "/" + version.String()
	if c.histories[version] == utc {
		return nil
	}
	body, _, err := c.fetch(ctx, c.histories[version])
	if err != nil {
		return err
	}
	return c.create(ctx, utc, body)
}

// createEntries writes the permanent entries of a run that is over: its resource's, and its parent's.
func (c *conversion) createEntries(ctx context.Context, version ulid.ULID, m *fsmv1.RunManifest) error {
	inverted := version
	for i := range inverted {
		inverted[i] = ^inverted[i]
	}
	entry := "runs-by-resource/" + url.PathEscape(m.GetResourceType()) + "/" + url.PathEscape(m.GetResourceId()) + "/" +
		inverted.String() + "/" + url.PathEscape(m.GetAction())
	if err := c.create(ctx, entry, nil); err != nil {
		return err
	}
	if len(m.GetParent()) == 0 {
		return nil
	}
	return c.create(ctx, "runs-by-parent/"+string(m.GetParent())+"/"+version.String(), nil)
}

// convertHistory gives a run v0.1.x archived the record format 2 keeps of one for good.
func (c *conversion) convertHistory(ctx context.Context, version ulid.ULID) error {
	h, err := c.history(ctx, c.histories[version])
	if err != nil {
		return fmt.Errorf("run %s: %w", version, err)
	}
	active, finish := h.GetActiveEvent(), h.GetLastEvent()
	end := string(active.GetEndEvent())
	ended, err := ulid.ParseStrict(end[strings.LastIndex(end, "/")+1:])
	if err != nil {
		return fmt.Errorf("run %s ended with event %q: %w", version, end, err)
	}
	record := &fsmv1.RunManifest{
		Status:       fsmv1.RunState_RUN_STATE_ARCHIVED,
		ResourceType: finish.GetResourceType(),
		ResourceId:   active.GetResourceId(),
		Action:       active.GetAction(),
		RunVersion:   []byte(version.String()),
		Parent:       active.GetOptions().GetParent(),
		Queue:        active.GetOptions().GetQueue(),
		Exclusive:    active.GetOptions().GetExclusive(),
		Error:        finish.GetError(),
		HaltKind:     fsmv1.HaltKind(finish.GetHaltKind()),
		ErrorState:   finish.GetErrorState(),
		EndEventKey:  active.GetEndEvent(),
		// When the FINISH began, by the event's version: v0.1.x recorded no other time.
		CompletionStamp: seconds(ended),
		Generation:      targetGeneration,
	}
	if err := c.createEntries(ctx, version, record); err != nil {
		return err
	}
	return c.createRecord(ctx, version, record)
}

// exclude fills the key of a version that has objects of a START and no record of a run, so that no late
// write of that START can make one. Whether it ran is not known, and the record does not say it did not.
func (c *conversion) exclude(ctx context.Context, version ulid.ULID) error {
	left := c.starts[version]
	of := left.resource
	if of == (resource{}) && left.event != "" {
		body, _, err := c.fetch(ctx, left.event)
		if err != nil {
			return err
		}
		// Nothing goes by who an excluded version was, so an event that does not decode costs only that.
		var event format1v1.StateEvent
		if decode(body, &event) == nil {
			of = resource{event.GetResourceType(), event.GetId(), event.GetAction()}
		}
	}
	record := &fsmv1.RunManifest{
		Status:       fsmv1.RunState_RUN_STATE_ABORTED,
		AbortCause:   fsmv1.StartAbortCause_START_ABORT_CAUSE_EXCLUDED,
		ResourceType: of.Type,
		ResourceId:   of.ID,
		Action:       of.Action,
		RunVersion:   []byte(version.String()),
		Error:        "migration " + c.migration.String() + " found objects of a start and no record of a run",
		Generation:   targetGeneration,
	}
	if left.parent != "" {
		record.Parent = []byte(left.parent)
	}
	return c.createRecord(ctx, version, record)
}

func (c *conversion) createRecord(ctx context.Context, version ulid.ULID, record *fsmv1.RunManifest) error {
	body, err := marshal(record)
	if err != nil {
		return err
	}
	return c.create(ctx, "runs/"+version.String(), body)
}

// convertLocks leaves each unfinished run the lock it holds, in format 2's form, and no other lock.
func (c *conversion) convertLocks(ctx context.Context, live map[ulid.ULID]liveRun) error {
	owed := map[string]*fsmv1.ResourceLock{}
	for version, run := range live {
		if other := owed[run.lock]; other != nil {
			// A scan refuses two such runs, so the manifest of one landed since.
			return fmt.Errorf("runs %s and %s have not finished and both need %s", other.GetRunVersion(), version, run.lock)
		}
		lock := &fsmv1.ResourceLock{RunVersion: []byte(version.String())}
		if run.parent != "" {
			lock.Parent = []byte(run.parent)
		}
		owed[run.lock] = lock
	}
	keys := slices.Collect(maps.Keys(owed))
	for _, key := range c.locks {
		if owed[key] == nil {
			keys = append(keys, key)
		}
	}
	return each(ctx, keys, func(ctx context.Context, key string) error { return c.convertLock(ctx, key, owed[key], live) })
}

// convertLock makes one lock what is owed under its key, nil for nothing. It takes a lock from a run that is
// over or never was, and never from an unfinished one.
func (c *conversion) convertLock(ctx context.Context, key string, owed *fsmv1.ResourceLock, live map[ulid.ULID]liveRun) error {
	var want []byte
	if owed != nil {
		var err error
		if want, err = marshal(owed); err != nil {
			return err
		}
	}
	body, etag, err := c.fetch(ctx, key)
	switch {
	case errors.Is(err, errGone) && owed == nil:
		return nil
	case errors.Is(err, errGone):
		return c.create(ctx, key, want)
	case err != nil:
		return err
	case owed == nil:
		return c.remove(ctx, key, etag)
	case bytes.Equal(body, want):
		return nil
	}
	holder, err := ulid.ParseStrict(string(body))
	if err != nil {
		return fmt.Errorf("lock %s: %w", key, err)
	}
	if _, unfinished := live[holder]; unfinished && holder.String() != string(owed.GetRunVersion()) {
		return fmt.Errorf("lock %s is run %s's and names %s, which has not finished either", key, owed.GetRunVersion(), holder)
	}
	return c.replace(ctx, key, want, etag)
}

// convertLink deletes the link of a child that is over. A finished one's completion entry is there by now.
func (c *conversion) convertLink(ctx context.Context, key string, live map[ulid.ULID]liveRun) error {
	child, err := ulid.ParseStrict(key[strings.LastIndex(key, "/")+1:])
	if err != nil {
		return fmt.Errorf("link %s: %w", key, err)
	}
	if _, unfinished := live[child]; unfinished {
		return nil
	}
	_, etag, err := c.fetch(ctx, key)
	switch {
	case errors.Is(err, errGone):
		return nil
	case err != nil:
		return err
	}
	return c.remove(ctx, key, etag)
}

// convertRoster empties a roster. The revision is what tells it from a drained one of format 1, whose ETag
// it might have otherwise, and a late admission of the old fleet would land on.
func (c *conversion) convertRoster(ctx context.Context, key string) error {
	body, etag, err := c.fetch(ctx, key)
	if err != nil {
		return err
	}
	var q fsmv1.QueueFile
	if err := proto.Unmarshal(body, &q); err != nil {
		return fmt.Errorf("roster %s: %w", key, err)
	}
	if q.GetRevision() != 0 {
		return nil
	}
	empty, err := marshal(&fsmv1.QueueFile{Capacity: q.GetCapacity(), Revision: 1})
	if err != nil {
		return err
	}
	return c.replace(ctx, key, empty, etag)
}

func lockKeyOf(m *fsmv1.RunManifest) string {
	key := "locks/" + resource{m.GetResourceType(), m.GetResourceId(), m.GetAction()}.path()
	if m.GetQueue() != "" && !m.GetExclusive() {
		key += "/" + string(m.GetRunVersion())
	}
	return key
}

func seconds(version ulid.ULID) int64 { return ulid.Time(version.Time()).Unix() }

// marshal gives the same bytes for the same record, by which a write made before is known.
func marshal(m proto.Message) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(m)
}
