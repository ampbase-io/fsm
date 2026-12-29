package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"path/filepath"
	"slices"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/hashicorp/go-memdb"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

const (
	stateDB   = "fsm-state.db"
	historyDB = "fsm-history.db"
)

var (
	activeBucket   = []byte("ACTIVE")
	archiveBucket  = []byte("ARCHIVE")
	eventsBucket   = []byte("EVENTS")
	childrenBucket = []byte("CHILDREN")
	historyBucket  = []byte("HISTORY")

	keySeparator = []byte("#")
	emptyPrefix  = []byte{}

	errInvalidEventType = errors.New("invalid event type")

	errEventArchived = errors.New("event archived")
)

const (
	fsmTable          = "fsm"
	idIndex           = "id"
	runIndex          = "run"
	parentIndex       = "parent"
	parentPrefixIndex = parentIndex + "_prefix"
)

// fsmSchema indexes run state for the BoltDB backend's run-state queries. It is private to
// boltStore: the object storage backend answers the same queries from object storage.
var fsmSchema = &memdb.DBSchema{
	Tables: map[string]*memdb.TableSchema{
		fsmTable: {
			Name: fsmTable,
			Indexes: map[string]*memdb.IndexSchema{
				idIndex: {
					Name:   idIndex,
					Unique: true,
					Indexer: ulidIndexer{
						fieldFn: func(rs runSnapshot) ulid.ULID {
							return rs.StartVersion
						},
					},
				},
				runIndex: {
					Name:    runIndex,
					Unique:  false,
					Indexer: &memdb.StringFieldIndex{Field: "ID"},
				},
				parentIndex: {
					Name:         parentIndex,
					AllowMissing: true,
					Unique:       false,
					Indexer: ulidIndexer{
						fieldFn: func(rs runSnapshot) ulid.ULID {
							return rs.Parent
						},
					},
				},
			},
		},
	},
}

// historyOutcome reports a completed run's terminal result from the store: a recorded error
// rebuilt with its type, and no record at all as the History error — the backend does not know
// the run, and a caller must be able to tell that from a success.
func historyOutcome(ctx context.Context, s Store, version ulid.ULID) error {
	outcome, err := historyRunErr(ctx, s, version)
	if err != nil {
		return err
	}
	return outcome.Err
}

// historyRunErr is a completed run's outcome, the state it halted in included, from its history.
func historyRunErr(ctx context.Context, s Store, version ulid.ULID) (RunErr, error) {
	he, err := s.History(ctx, version)
	if err != nil {
		return RunErr{}, err
	}
	return recordedRunErr(he.GetLastEvent()), nil
}

// resumeAt is the index in transitions a run executes next, and resumes at: the one after the
// last transition it completed, or that one again when it recorded iterations, since only its
// predicate knows whether another follows. A run completes its transitions in order and both
// backends list them in completion order, so the last one listed is the furthest reached. It is
// len(transitions) for a run that is through them, and ErrRunRecordCorrupt if the last one is none of
// them: then nothing says how much the run has done.
func resumeAt(transitions, completed []string, iterations map[string]uint32) (int, error) {
	if len(completed) == 0 {
		return 0, nil
	}
	last := completed[len(completed)-1]
	i := slices.Index(transitions, last)
	if i < 0 {
		return 0, fmt.Errorf("%w: it completed %q, which is not one of its transitions", ErrRunRecordCorrupt, last)
	}
	if _, repeats := iterations[last]; repeats {
		return i, nil
	}
	return i + 1, nil
}

// nextState is the transition a run is executing or will execute next; empty once every
// transition ran, and for a run whose record does not tell.
func nextState(transitions, completed []string, iterations map[string]uint32) string {
	i, err := resumeAt(transitions, completed, iterations)
	if err != nil || i >= len(transitions) {
		return ""
	}
	return transitions[i]
}

var _ Store = (*boltStore)(nil)

type boltStore struct {
	logger *slog.Logger

	tracer trace.Tracer

	cancel context.CancelFunc

	db *bbolt.DB

	history *bbolt.DB

	memDB *memdb.MemDB

	// versions mints every event version, inside the write transaction that
	// stores it, so a run's events sort in commit order; see orderedid.go.
	versions *orderedIDs

	// archiveCh is only used in tests to signal the archive loop to run.
	archiveCh chan struct{}
}

func newStore(logger *slog.Logger, tracer trace.Tracer, path string) (*boltStore, error) {
	memDB, err := memdb.NewMemDB(fsmSchema)
	if err != nil {
		return nil, fmt.Errorf("failed to create memdb, %w", err)
	}

	db, err := bbolt.Open(filepath.Join(path, stateDB), 0o600, &bbolt.Options{
		Timeout: 1 * time.Second,
	})
	if err != nil {
		return nil, err
	}

	if err := db.Update(func(tx *bbolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(activeBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(eventsBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(archiveBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(childrenBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(signalsBucket); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}

	history, err := bbolt.Open(filepath.Join(path, historyDB), 0o600, &bbolt.Options{
		Timeout: 1 * time.Second,
	})
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &boltStore{
		logger:    logger,
		tracer:    tracer,
		cancel:    cancel,
		archiveCh: make(chan struct{}),
		db:        db,
		history:   history,
		memDB:     memDB,
		versions:  newOrderedIDs(ulid.Now),
	}

	go s.archive(ctx)

	return s, nil
}

func (s *boltStore) Close() error {
	s.logger.Info("shutting down store")

	s.cancel()

	s.logger.Info("waiting for archive loop to finish")
	<-s.archiveCh
	s.logger.Info("archive loop finished")

	var err error
	if dbErr := s.db.Close(); dbErr != nil {
		err = fmt.Errorf("failed to close state db, %w", dbErr)
	}

	if historyErr := s.history.Close(); historyErr != nil {
		err = errors.Join(err, fmt.Errorf("failed to close history db, %w", historyErr))
	}

	return err
}

// archiveEvent is one finished run on its way from the state database to history. It outlives the
// transaction it was read in, so it holds no memory of bbolt's.
type archiveEvent struct {
	archiveKey []byte

	// entry is the run's ARCHIVE entry: what is deleted is what it names, not what a record does.
	entry *fsmv1.ActiveEvent

	historyEvent *fsmv1.HistoryEvent
}

// archive runs a pass every minute until ctx is canceled (Close).
func (s *boltStore) archive(ctx context.Context) {
	defer close(s.archiveCh)

	for {
		select {
		case <-ctx.Done():
			s.logger.DebugContext(ctx, "context canceled, exiting archive loop")
			return
		case <-s.archiveCh:
			s.logger.DebugContext(ctx, "archive loop signaled to run")
		case <-time.After(1 * time.Minute):
			s.logger.DebugContext(ctx, "running event archive")
		}
		s.runArchive(ctx)
	}
}

// runArchive moves every finished run to history. History is another database, so no transaction
// covers the move: a run's records are deleted only once its history has committed, and a run
// whose history did not is left whole for the next pass. A pass that stops in between leaves a run
// in both, and the next one finds the record it would write. A run whose entry, FINISH event or
// record is another's is left whole too, and nothing is written over.
func (s *boltStore) runArchive(ctx context.Context) {
	// TODO: clear out date buckets older than X days
	ctx, rootSpan := s.tracer.Start(ctx, "store.archive")
	defer rootSpan.End()

	archiveEvents := s.gatherArchive(ctx)
	switch {
	case ctx.Err() != nil:
		s.logger.DebugContext(ctx, "context canceled, exiting archive loop")
		return
	case len(archiveEvents) == 0:
		s.logger.DebugContext(ctx, "no active events to archive")
		return
	}

	ctx, processSpan := s.tracer.Start(ctx, "store.archive.process",
		trace.WithAttributes(attribute.Int("archive_events", len(archiveEvents))),
	)
	defer processSpan.End()
	for date, events := range archiveEvents {
		if ctx.Err() != nil {
			s.logger.DebugContext(ctx, "context canceled, exiting archive loop")
			return
		}

		s.logger.DebugContext(ctx, "archiving events", "date", date, "count", len(events))
		written, err := s.writeHistory(ctx, date, events)
		if err != nil {
			s.logger.ErrorContext(ctx, "failed to write history, keeping its runs for the next pass", "error", err, "date", date, "count", len(events))
			processSpan.RecordError(err)
			continue
		}

		for _, event := range written {
			if ctx.Err() != nil {
				s.logger.DebugContext(ctx, "context canceled, exiting archive loop")
				return
			}
			if err := s.dropArchived(event); err != nil {
				s.logger.ErrorContext(ctx, "failed to delete an archived run's records, keeping them for the next pass", "error", err, "key", string(event.archiveKey))
				processSpan.RecordError(err)
			}
		}
	}
}

// gatherArchive reads the finished runs, by the date of their history bucket. One that cannot be
// read whole is logged and left where it is.
func (s *boltStore) gatherArchive(ctx context.Context) map[string][]*archiveEvent {
	_, span := s.tracer.Start(ctx, "store.archive.gather")
	defer span.End()

	archiveEvents := map[string][]*archiveEvent{}
	err := s.db.View(func(tx *bbolt.Tx) error {
		return tx.Bucket(archiveBucket).ForEach(func(k, v []byte) error {
			var ae fsmv1.ActiveEvent
			if err := proto.Unmarshal(v, &ae); err != nil {
				s.logger.ErrorContext(ctx, "failed to unmarshal active event", "error", err)
				span.RecordError(err)
				return nil
			}

			var version ulid.ULID
			if err := version.UnmarshalText(k); err != nil {
				s.logger.ErrorContext(ctx, "failed to unmarshal version", "error", err)
				span.RecordError(err)
				// TODO: delete active event
				return nil
			}

			history, err := s.archivedRun(tx, version, &ae)
			if err != nil {
				s.logger.ErrorContext(ctx, "failed to read finished run", "error", err, versionAttr(version))
				span.RecordError(err)
				// TODO: delete archive event
				return nil
			}

			startDate := ulid.Time(version.Time()).Format(time.DateOnly)
			archiveEvents[startDate] = append(archiveEvents[startDate], &archiveEvent{
				// bbolt's key is valid only for the life of this transaction.
				archiveKey:   bytes.Clone(k),
				entry:        &ae,
				historyEvent: history,
			})
			return nil
		})
	})
	if err != nil {
		s.logger.ErrorContext(ctx, "failed to read the runs to archive", "error", err)
		span.RecordError(err)
	}
	return archiveEvents
}

// archivedRun builds the history record of a run that has an ARCHIVE entry from that entry and the
// FINISH event it names. An event that is not there is never taken for an empty one, which would
// read as a run that succeeded: the answer is then the record history already holds, or that the
// run is not found. Earlier versions could delete a run's events, its history written, and leave
// its entry behind. An entry, event or record that is another run's is an errRecordMismatch.
func (s *boltStore) archivedRun(tx *bbolt.Tx, version ulid.ULID, ae *fsmv1.ActiveEvent) (*fsmv1.HistoryEvent, error) {
	// The run's events between these two keys are what the archive deletes.
	prefix := eventPrefix(ae.GetResourceId(), ae.GetAction(), versionBytes(version))
	if !isEventUnder(prefix, ae.GetStartEvent()) || !isEventUnder(prefix, ae.GetEndEvent()) {
		return nil, fmt.Errorf("%w: archive entry of %s names the events %q to %q", errRecordMismatch, version, ae.GetStartEvent(), ae.GetEndEvent())
	}

	v := tx.Bucket(eventsBucket).Get(ae.GetEndEvent())
	if v == nil {
		history, err := s.recordedHistory(version)
		if err != nil {
			return nil, fmt.Errorf("no end event %q: %w", ae.GetEndEvent(), err)
		}
		// A run's record holds its entry as it was.
		if !proto.Equal(history.GetActiveEvent(), ae) {
			return nil, fmt.Errorf("%w: history of %s does not hold its archive entry", errRecordMismatch, version)
		}
		return history, nil
	}
	var event fsmv1.StateEvent
	if err := proto.Unmarshal(v, &event); err != nil {
		return nil, fmt.Errorf("unmarshal end event %q: %w", ae.GetEndEvent(), err)
	}
	history := &fsmv1.HistoryEvent{ActiveEvent: ae, LastEvent: &event}
	if err := checkHistory(version, history); err != nil {
		return nil, err
	}
	return history, nil
}

// errRecordMismatch reports a history record or FINISH event that is not the one of the run it was
// read for.
var errRecordMismatch = errors.New("record is not of its run")

// checkHistory refuses a history record that is not version's own: another run's, or one put together
// from two. Every read of a record asks it.
func checkHistory(version ulid.ULID, he *fsmv1.HistoryEvent) error {
	start, finish := he.GetActiveEvent(), he.GetLastEvent()
	switch {
	case finish.GetType() != fsmv1.EventType_EVENT_TYPE_FINISH:
		return fmt.Errorf("%w: history of %s holds no finish event", errRecordMismatch, version)
	case string(start.GetStartVersion()) != version.String(), string(finish.GetRunVersion()) != version.String():
		return fmt.Errorf("%w: history of %s is of %q and %q", errRecordMismatch, version, start.GetStartVersion(), finish.GetRunVersion())
	case start.GetResourceId() != finish.GetId(), start.GetAction() != finish.GetAction():
		return fmt.Errorf("%w: history of %s holds the finish of another resource or action", errRecordMismatch, version)
	}
	return nil
}

// recordedHistory reads a run's record from the history database.
func (s *boltStore) recordedHistory(version ulid.ULID) (*fsmv1.HistoryEvent, error) {
	date := ulid.Time(version.Time()).Format(time.DateOnly)
	var history fsmv1.HistoryEvent
	err := s.history.View(func(tx *bbolt.Tx) error {
		historyB := tx.Bucket(historyDateBucket(date))
		if historyB == nil {
			return fmt.Errorf("history bucket not found, %s, %w", date, ErrFsmNotFound)
		}
		v := historyB.Get([]byte(version.String()))
		if v == nil {
			return fmt.Errorf("history event not found, %s, %w", version, ErrFsmNotFound)
		}
		if err := proto.Unmarshal(v, &history); err != nil {
			return fmt.Errorf("unmarshal history event: %w", err)
		}
		return checkHistory(version, &history)
	})
	if err != nil {
		return nil, err
	}
	return &history, nil
}

func historyDateBucket(date string) []byte {
	return bytes.Join([][]byte{historyBucket, []byte(date)}, keySeparator)
}

// writeHistory records the runs of one date in one transaction, and returns those it recorded once
// that has committed. A run that cannot be written is logged and left out, so it does not hold back
// the others.
func (s *boltStore) writeHistory(ctx context.Context, date string, events []*archiveEvent) ([]*archiveEvent, error) {
	written := make([]*archiveEvent, 0, len(events))
	err := s.history.Update(func(tx *bbolt.Tx) error {
		historyB, err := tx.CreateBucketIfNotExists(historyDateBucket(date))
		if err != nil {
			return fmt.Errorf("create history bucket: %w", err)
		}

		for _, event := range events {
			// Keyed by run version to match the archive bucket and History lookups.
			if err := putHistory(historyB, event); err != nil {
				s.logger.ErrorContext(ctx, "failed to write history event", "error", err, "key", string(event.archiveKey))
				trace.SpanFromContext(ctx).RecordError(err)
				continue
			}
			written = append(written, event)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return written, nil
}

// putHistory records a run. A record already there stays if it is the same one, which a pass that
// stopped before its deletes wrote, and is refused if it is any other: whose it is cannot be known.
func putHistory(b *bbolt.Bucket, event *archiveEvent) error {
	v := b.Get(event.archiveKey)
	if v == nil {
		return putProto(b, event.archiveKey, event.historyEvent)
	}
	var recorded fsmv1.HistoryEvent
	if err := proto.Unmarshal(v, &recorded); err != nil {
		return fmt.Errorf("unmarshal the record already there: %w", err)
	}
	if !proto.Equal(&recorded, event.historyEvent) {
		return fmt.Errorf("%w: another record is there", errRecordMismatch)
	}
	return nil
}

func putProto(b *bbolt.Bucket, key []byte, m proto.Message) error {
	v, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	return b.Put(key, v)
}

// dropArchived deletes the events, child links and archive entry of a run whose history is
// durable, all or none.
func (s *boltStore) dropArchived(event *archiveEvent) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		// Keys are collected before any is deleted, because a write can invalidate the cursor, and
		// copied, so that nothing here depends on what a delete does to the memory they came from.
		var events, children [][]byte
		eventB := tx.Bucket(eventsBucket)
		for k := range runEvents(eventB, event.entry) {
			if bytes.Compare(k, event.entry.GetEndEvent()) > 0 {
				break
			}
			events = append(events, bytes.Clone(k))
		}
		if err := deleteKeys(eventB, events); err != nil {
			return fmt.Errorf("delete events: %w", err)
		}

		// <parent_run_version>#<child_run_version>, both of one length: no other run's begins so.
		links := bytes.Join([][]byte{event.archiveKey, emptyPrefix}, keySeparator)
		childrenB := tx.Bucket(childrenBucket)
		c := childrenB.Cursor()
		for k, _ := c.Seek(links); k != nil && bytes.HasPrefix(k, links); k, _ = c.Next() {
			children = append(children, bytes.Clone(k))
		}
		if err := deleteKeys(childrenB, children); err != nil {
			return fmt.Errorf("delete child links: %w", err)
		}
		if err := tx.Bucket(archiveBucket).Delete(event.archiveKey); err != nil {
			return fmt.Errorf("delete archive entry: %w", err)
		}
		return nil
	})
}

func deleteKeys(b *bbolt.Bucket, keys [][]byte) error {
	for _, k := range keys {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

// eventPrefix begins the key of every event of a run: <resource_id>#<action>#<run_version>#
func eventPrefix(id, action string, version []byte) []byte {
	return bytes.Join([][]byte{[]byte(id), []byte(action), version, emptyPrefix}, keySeparator)
}

// isEventUnder reports whether k is prefix and one event version, which makes it an event of the run
// prefix is of. The prefix alone does not: an id may hold the separator, and another run's id may
// begin with this run's prefix, or with a whole key of one of its events.
func isEventUnder(prefix, k []byte) bool {
	eventVersion, ok := bytes.CutPrefix(k, prefix)
	if !ok {
		return false
	}
	_, err := ulid.ParseStrict(string(eventVersion))
	return err == nil
}

// mintEvent mints the version of a new event of the run prefix is of. A run's events are read in the order of
// their keys, by whichever process has the file then, so it sorts after the last one there, whatever the clock says.
func (s *boltStore) mintEvent(b *bbolt.Bucket, prefix []byte) (ulid.ULID, error) {
	c := b.Cursor()
	past := append(bytes.Clone(prefix), 0xff) // no version begins so
	k, _ := c.Seek(past)
	if k == nil {
		k, _ = c.Last()
	} else {
		k, _ = c.Prev()
	}
	for ; bytes.HasPrefix(k, prefix); k, _ = c.Prev() {
		if isEventUnder(prefix, k) {
			return s.versions.mintAfter(ulid.MustParseStrict(string(bytes.TrimPrefix(k, prefix))))
		}
	}
	return s.versions.mint(), nil
}

// runEvents walks the events of ae's run in the order of their versions, passing over those of other runs
// that sort among them. What it yields is valid only until the transaction ends or writes.
func runEvents(b *bbolt.Bucket, ae *fsmv1.ActiveEvent) iter.Seq2[[]byte, []byte] {
	prefix := eventPrefix(ae.GetResourceId(), ae.GetAction(), ae.GetStartVersion())
	return func(yield func(k, v []byte) bool) {
		c := b.Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			if isEventUnder(prefix, k) && !yield(k, v) {
				return
			}
		}
	}
}

type activeResource struct {
	token   fenceable
	version ulid.ULID

	active *fsmv1.ActiveEvent

	completedTransitions []string

	// iterations counts the completed iterations of each repeated transition, by name.
	iterations map[string]uint32

	// consumedSignals are the IDs of signals the run's transitions consumed, where the backend
	// keeps a pending signal after consuming it.
	consumedSignals []string

	response []byte

	// retryCount is the retry index the run goes on at in the transition named retried (recordRetries).
	retryCount uint64
	retried    string

	fsmError RunErr

	// progress counts the events that moved the run on: any but its START and the signals sent to it, which change
	// nothing that a dispatch carries. Only the BoltDB fold sets it; the object
	// backend's manifest has a status, and a claim reads what it takes the run with.
	progress int

	// corrupt is a run whose record does not tell where it is (ErrRunRecordCorrupt), so only what its
	// ACTIVE entry says is here.
	corrupt bool
}

// resumedState is the state a resumed run's row starts in: running once it has progressed, as the
// object backend's manifest records it, so a cancel leaves it to its own context and finalizers
// instead of settling it as never started. BoltDB does not record a start durably, so a run that
// crashed in its first transition before recording anything resumes pending, unless it was canceled
// there: only a run that has started carries a requested halt (requestCancel). A run whose
// record is corrupt has no progress to tell of, and is pending: no execution will be there for a cancel to
// reach, so the cancel settles it, which is the only end it can have.
func resumedState(r *activeResource) fsmv1.RunState {
	if r.progress > 0 || r.active.GetRequestedHalt() != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED {
		return fsmv1.RunState_RUN_STATE_RUNNING
	}
	return fsmv1.RunState_RUN_STATE_PENDING
}

func (s *boltStore) Active(ctx context.Context, key fsmKey) ([]*activeResource, error) {
	var (
		resourceType = key.typeName
		activeEvents []*activeResource
		corrupt      []*activeResource // runs that are known and not resumed
		unusable     error             // what is wrong with them
		// "<resource_name>#"
		resourcePrefixKey = bytes.Join([][]byte{[]byte(resourceType), emptyPrefix}, keySeparator)
	)

	// The index writer is held from before the scan, as record holds it across its own bolt
	// transaction, so no FINISH or START lands between reading a run as active and seeding its
	// row: a run that finished in that gap, its row since evicted by a later start of its id,
	// would be seeded as waiting to start and its resume would execute it again.
	txn := s.memDB.Txn(true)
	defer txn.Abort()

	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(activeBucket)
		eventB := tx.Bucket(eventsBucket)

		cursor := b.Cursor()
		for k, v := cursor.Seek(resourcePrefixKey); k != nil && bytes.HasPrefix(k, resourcePrefixKey); k, v = cursor.Next() {
			logger := s.logger.With("key", string(k))
			var ae fsmv1.ActiveEvent
			if err := proto.Unmarshal(v, &ae); err != nil {
				logger.ErrorContext(ctx, "failed to unmarshal active event", "error", err)
				continue
			}

			if ae.EndEvent != nil {
				logger.DebugContext(ctx, "active event has end event, skipping")
				continue
			}

			// The scan prefix is the type alone, but the ACTIVE key is
			// <type>#<id>#<action>#<version>, so every action on this type is walked. The
			// caller resumes what it gets under its own action.
			if ae.GetAction() != key.action {
				continue
			}

			var version ulid.ULID
			if err := version.UnmarshalText(ae.StartVersion); err != nil {
				logger.ErrorContext(ctx, "failed to unmarshal version", "error", err)
				continue
			}

			resource, err := s.foldEvents(eventB, &ae)
			if err != nil {
				logger.ErrorContext(ctx, "run's record is corrupt, not resuming it", "error", err, versionAttr(version))
				unusable = errors.Join(unusable, fmt.Errorf("run %s: %w", version, err))
				corrupt = append(corrupt, &activeResource{active: &ae, version: version, corrupt: true})
				continue
			}
			resource.version = version
			activeEvents = append(activeEvents, &resource)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	var canceled []Run
	for _, ae := range slices.Concat(activeEvents, corrupt) {
		// A row that is there stands, since it knows more than the entry. One that records an outcome is of a
		// run that was settled — takePending records the outcome before the FINISH that deletes the
		// entry — so seeding it PENDING here would undo the settle and let the resume run a
		// canceled run. SetRunning refuses the resume that follows.
		//
		// A RUNNING one is of a run executing here, which a second Resume reads again, and a record
		// with no progress would seed it PENDING: the Manager
		// refuses that dispatch, nothing would put the row back, and a cancel that found the run
		// no longer registered would settle a started run as one that never ran.
		row, err := runRow(txn, ae.version)
		if err != nil {
			return nil, err
		}
		if row.StartVersion == ae.version {
			row.holders++
			if err := txn.Insert(fsmTable, row); err != nil {
				return nil, err
			}
			if ae.corrupt && row.State == fsmv1.RunState_RUN_STATE_COMPLETE {
				canceled = append(canceled, row.Run) // its FINISH was refused before
			}
			continue
		}

		// The queue and parent are restored from the persisted event options rather than from f,
		// whose fields only reflect the most recent Start call.
		var parent ulid.ULID
		if parentBytes := ae.active.GetOptions().GetParent(); parentBytes != nil {
			if err := parent.UnmarshalText(parentBytes); err != nil {
				s.logger.ErrorContext(ctx, "failed to unmarshal parent", "error", err)
			}
		}
		rs := runSnapshot{
			Run: Run{
				ID:           ae.active.GetResourceId(),
				StartVersion: ae.version,
				Action:       key.action,
				// Restored by the Manager from the registered FSM, as on the object backend.
				ResourceName: "",
				TypeName:     key.typeName,
				Queue:        ae.active.GetOptions().GetQueue(),
				Exclusive:    ae.active.GetOptions().GetExclusive(),
				Parent:       parent,
				fsmErr:       ae.fsmError,
			},
			State:   resumedState(ae),
			holders: 1,
		}
		if ae.corrupt && ae.active.GetRequestedHalt() == fsmv1.HaltKind_HALT_KIND_CANCELED {
			// Its cancel was taken, and no dispatch will come to apply it.
			rs.State = fsmv1.RunState_RUN_STATE_COMPLETE
			rs.Error = RunErr{Err: halt(&CancelError{Reason: ae.active.GetRequestedHaltReason()}), State: cancelBeforeExecState}
			rs.Run.fsmErr = rs.Error
			canceled = append(canceled, rs.Run)
		}
		if err := txn.Insert(fsmTable, rs); err != nil {
			return nil, err
		}
	}
	txn.Commit()

	for _, run := range canceled {
		// Its row says it is canceled, so another cancel or Resume records what this does not.
		if err := s.settle(ctx, run); err != nil && !errors.Is(err, ErrFsmNotFound) {
			unusable = errors.Join(unusable, fmt.Errorf("settle the canceled run %s: %w", run.StartVersion, err))
		}
	}
	return activeEvents, unusable
}

// foldEvents walks a run's recorded events and returns what resume needs from them: the transitions
// completed, the latest response, the retry count and any halt.
func (s *boltStore) foldEvents(eventB *bbolt.Bucket, ae *fsmv1.ActiveEvent) (activeResource, error) {
	folded := activeResource{active: ae}
	steps := stepOrder{
		transitions: ae.GetTransitions(),
		canceling:   ae.GetRequestedHalt() != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED,
	}
	started := false
	for eventKey, eventValue := range runEvents(eventB, ae) {
		var event fsmv1.StateEvent
		if err := proto.Unmarshal(eventValue, &event); err != nil {
			return activeResource{}, fmt.Errorf("%w: event %q: %w", ErrRunRecordCorrupt, eventKey, err)
		}
		if event.GetType() == fsmv1.EventType_EVENT_TYPE_SIGNAL {
			continue // wherever it sorts: it does not move the run, and its pending entry is what delivers it
		}
		if bytes.Equal(eventKey, ae.GetStartEvent()) {
			started = true
			continue
		}
		if !started {
			return activeResource{}, fmt.Errorf("%w: %q sorts before its start", ErrRunRecordCorrupt, eventKey)
		}
		folded.progress++
		switch steps.place(&event) {
		case outOfPlace:
			return activeResource{}, fmt.Errorf("%w: %q is a %s of %q, where the run records none", ErrRunRecordCorrupt, eventKey, event.GetType(), event.GetState())
		case repeated:
			if event.GetResponse() != nil {
				folded.response = event.GetResponse()
			}
			continue
		}
		switch event.Type {
		case fsmv1.EventType_EVENT_TYPE_COMPLETE:
			folded.completedTransitions = append(folded.completedTransitions, event.GetState())
			if event.GetResponse() != nil {
				folded.response = event.GetResponse()
			}
			folded.iterations = recordIteration(folded.iterations, &event)
		case fsmv1.EventType_EVENT_TYPE_CANCEL:
			folded.completedTransitions = append(folded.completedTransitions, event.GetState())
			folded.fsmError = recordedRunErr(&event)
		}
		recordRetries(&folded.retryCount, &folded.retried, &event)
	}
	if !started {
		return activeResource{}, fmt.Errorf("%w: its start %q is not there", ErrRunRecordCorrupt, ae.GetStartEvent())
	}
	return folded, nil
}

// stepOrder follows a run through the transitions its START recorded, event by event.
type stepOrder struct {
	transitions []string
	canceling   bool   // a cancel was accepted, so the finisher may come next with no event that says so
	at          int    // the transition the run is in, or comes to next
	ended       string // the last one it ended
	iterations  uint32 // completed in that one
}

// placing is what an event is to the ones before it.
type placing int

const (
	outOfPlace placing = iota // no run records it there
	inPlace
	repeated // one more of what the run was through with, by a stale dispatch of an earlier version: it moves nothing
)

// place says what event is, of a run that ends its transitions in order, and goes on to the next.
func (o *stepOrder) place(event *fsmv1.StateEvent) placing {
	state, finisher := event.GetState(), len(o.transitions)-1
	i := slices.Index(o.transitions[min(o.at, len(o.transitions)):], state)
	ahead := i >= 0
	i += o.at

	switch n := event.GetIterationsCompleted(); event.GetType() {
	case fsmv1.EventType_EVENT_TYPE_ERROR:
		// The finisher's name is that of the End of the definition it ran under, and may be any.
		switch {
		case ahead && i == o.at, o.at >= finisher:
			return inPlace
		case state == o.ended:
			return repeated
		case o.canceling:
			o.moveTo(finisher)
			return inPlace
		}
		// The steps before a later one had run, though nothing says so, or a cancel had the run skip them.
		return outOfPlace
	case fsmv1.EventType_EVENT_TYPE_CANCEL:
		if !ahead && state != o.ended {
			return outOfPlace
		}
		o.moveTo(max(o.at, finisher))
		o.ended = state
		return inPlace
	case fsmv1.EventType_EVENT_TYPE_COMPLETE:
		switch {
		case !ahead && n == 0 && state == o.ended:
			return repeated
		case !ahead, n > 0 && i == o.at && n < o.iterations:
			return outOfPlace
		case n > 0 && i == o.at && n == o.iterations:
			return repeated
		case n > 0:
			o.moveTo(i)
			o.iterations = n
			return inPlace
		}
		o.moveTo(i + 1)
		o.ended = state
		return inPlace
	}
	return outOfPlace // a run that is not finished has no other
}

// moveTo has the run at transition i, with no iteration of it completed unless it was there.
func (o *stepOrder) moveTo(i int) {
	if i != o.at {
		o.at, o.iterations = i, 0
	}
}

// currentState is the transition a run is executing or will execute next, read off its record
// the way resume reads it, so the answer is the same after a restart as before one.
func (s *boltStore) currentState(ctx context.Context, tx *bbolt.Tx, run Run) string {
	key, err := activeKey(run)
	if err != nil {
		return ""
	}
	v := tx.Bucket(activeBucket).Get(key)
	if v == nil {
		return ""
	}
	var ae fsmv1.ActiveEvent
	if err := proto.Unmarshal(v, &ae); err != nil {
		s.logger.ErrorContext(ctx, "failed to unmarshal active event", "error", err, "key", string(key))
		return ""
	}
	folded, err := s.foldEvents(tx.Bucket(eventsBucket), &ae)
	if err != nil {
		s.logger.ErrorContext(ctx, "failed to read where a run is", "error", err, versionAttr(run.StartVersion))
		return ""
	}
	return nextState(ae.GetTransitions(), folded.completedTransitions, folded.iterations)
}

// activeKey is a run's ACTIVE bucket key, <resource_type>#<resource_id>#<action>#<run_version>,
// with the zero version for a run that holds its resource: only one such run per resource is
// active at a time, while queued runs stack behind it (Run.stacks).
func activeKey(run Run) ([]byte, error) {
	version := ulid.ULID{}
	if run.stacks() {
		version = run.StartVersion
	}
	versionBytes, err := version.MarshalText()
	if err != nil {
		return nil, err
	}
	return bytes.Join([][]byte{[]byte(run.TypeName), []byte(run.ID), []byte(run.Action), versionBytes}, keySeparator), nil
}

// ActiveRuns answers from the in-memory index. resourceType is unused because memdb rows are
// keyed by resource id alone (matching Runs).
func (s *boltStore) ActiveRuns(ctx context.Context, resourceType, resourceID string) (ActiveSet, error) {
	txn := s.memDB.Txn(false)
	defer txn.Abort()

	it, err := txn.Get(fsmTable, runIndex, resourceID)
	if err != nil {
		return nil, err
	}

	active := ActiveSet{}
	for next := it.Next(); next != nil; next = it.Next() {
		rs := next.(runSnapshot)
		if rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
			continue
		}
		active[ActiveKey{Action: rs.Action, Version: rs.StartVersion}] = rs.State
	}

	return active, nil
}

func (s *boltStore) ActiveChildren(ctx context.Context, parent ulid.ULID) ([]Run, error) {
	txn := s.memDB.Txn(false)
	defer txn.Abort()

	it, err := txn.Get(fsmTable, parentPrefixIndex, parent)
	if err != nil {
		return nil, err
	}

	children := []Run{}
	for next := it.Next(); next != nil; next = it.Next() {
		rs := next.(runSnapshot)
		if rs.StartVersion.Compare(ulid.ULID{}) == 0 {
			continue
		}
		if rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
			continue
		}
		children = append(children, rs.Run)
	}

	return children, nil
}

// WaitRun parks on the index's watch channel, which fires on the next state change of the
// watched run. A run missing from the index is answered from history: the store is
// authoritative for a run that already finished.
func (s *boltStore) WaitRun(ctx context.Context, runVersion ulid.ULID) error {
	for {
		txn := s.memDB.Txn(false)
		ch, item, err := txn.FirstWatch(fsmTable, idIndex, runVersion.String())
		txn.Abort()
		switch {
		case err != nil:
			s.logger.ErrorContext(ctx, "failed to wait for FSM", "error", err)
			return err
		case item == nil:
			return historyOutcome(ctx, s, runVersion)
		}

		rs, ok := item.(runSnapshot)
		if !ok {
			return fmt.Errorf("unexpected type %T", item)
		}
		if rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
			return rs.Error.Err
		}

		ws := memdb.NewWatchSet()
		ws.Add(ch)
		if err := ws.WatchCtx(ctx); err != nil {
			return err
		}
	}
}

func (s *boltStore) ListActive(ctx context.Context) ([]runSnapshot, error) {
	txn := s.memDB.Txn(false)
	defer txn.Abort()

	it, err := txn.Get(fsmTable, idIndex)
	if err != nil {
		return nil, err
	}

	active := []runSnapshot{}
	for next := it.Next(); next != nil; next = it.Next() {
		rs := next.(runSnapshot)
		if rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
			continue
		}
		active = append(active, rs)
	}

	// The row records no progress; the state each run is in comes off its record.
	err = s.db.View(func(tx *bbolt.Tx) error {
		for i := range active {
			active[i].CurrentState = s.currentState(ctx, tx, active[i].Run)
		}
		return nil
	})
	return active, err
}

// errRunSettled reports that the run reached its outcome without the caller. To a dispatch it
// means the run may not begin: a cancel that arrived while it waited for a runner settled it, or
// it finished under an earlier dispatch. To an append it means the event records nothing, and to
// a FINISH that it is not the run's outcome.
var errRunSettled = errors.New("run settled before it started")

// errRunUnverified reports that the backend could not establish whether the run is one this node
// may begin executing: the record that would say so could not be read. It is a refusal, like
// errRunSettled, because executing a run on the strength of an unreadable record could repeat a
// finished one; it is a different one because the run has not been found settled.
var errRunUnverified = errors.New("run not verified as active")

// errDispatchStale refuses a dispatch made before the run got to where it is.
var errDispatchStale = errors.New("run went on since it was dispatched")

// SetRunning claims the run for execution, refusing one already settled. It and takePending are
// the two sides of the arbiter for a cancel racing a dispatch: memdb serializes writers, so the
// check and the write cannot straddle the settle, and exactly one of them finds the run still to
// be started.
//
// A dispatch can also be stale: a Resume's scan can outlive the run, whose row a later start of
// its id then evicts. So the run must still be the one its ACTIVE entry names, or executing it
// would repeat a finished run's side effects. A missing row is no evidence of that. The entry is
// read under the index writer, as record writes it, so no FINISH lands in between. An entry that
// cannot be read refuses the run too (errRunUnverified); a failure after that, to record a start
// the entry allowed, is an ordinary error the run loop carries on past.
func (s *boltStore) SetRunning(ctx context.Context, run Run) error {
	txn := s.memDB.Txn(true)
	defer txn.Abort()

	rs, err := runRow(txn, run.StartVersion)
	if err != nil {
		return err
	}
	if rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
		return errRunSettled
	}
	// Another dispatch may have executed part of the run while this one waited, and given it up. No other
	// does from here on: this one is registered.
	switch active, progress, err := s.progressOf(run); {
	case err != nil:
		return fmt.Errorf("%w: %w", errRunUnverified, err)
	case !active:
		return errRunSettled
	case progress != run.progress:
		return errDispatchStale
	}

	if err := txn.Insert(fsmTable, runSnapshot{Run: run, State: fsmv1.RunState_RUN_STATE_RUNNING, holders: max(rs.holders, 1)}); err != nil {
		return err
	}
	txn.Commit()
	return nil
}

// active reports whether run is still the one its ACTIVE entry names.
func (s *boltStore) active(run Run) (bool, error) {
	var active bool
	err := s.db.View(func(tx *bbolt.Tx) (err error) {
		active, err = activeIn(tx, run)
		return err
	})
	return active, err
}

// runRow reads a run's row within txn. A run the index does not hold comes back as the zero
// snapshot, whose state is neither pending nor complete, so callers need no second check.
func runRow(txn *memdb.Txn, version ulid.ULID) (runSnapshot, error) {
	item, err := txn.First(fsmTable, idIndex, version.String())
	if err != nil {
		return runSnapshot{}, err
	}
	rs, _ := item.(runSnapshot)
	return rs, nil
}

// requestCancel settles a run that never started, whose FINISH is then the record, and otherwise records
// the cancel on the run's ACTIVE entry, which goes when the run finishes. A never-started run carries no
// such record: after a crash it would wait out its delay, and then run finalizers it is not to have. A run
// no Resume has found since a restart is unknown here, as it is to every query of this store.
func (s *boltStore) requestCancel(ctx context.Context, version ulid.ULID, cause error) (*CancelError, error) {
	standing := &CancelError{Reason: errorText(cause)}
	if err := s.cancelPending(ctx, version, cause); !errors.Is(err, ErrFsmNotFound) {
		return standing, err
	}
	rs, err := runRow(s.memDB.Txn(false), version)
	if err != nil {
		return nil, err
	}
	if rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
		return standing, s.resettle(ctx, rs.Run)
	}
	return standing, s.db.Update(func(tx *bbolt.Tx) error {
		ae, err := activeEntry(tx, rs.Run)
		switch {
		case err != nil:
			return err
		case ae == nil:
			return ErrFsmNotFound
		case ae.GetRequestedHalt() != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED:
			standing.Reason = ae.GetRequestedHaltReason()
			return nil
		}
		ae.RequestedHalt, ae.RequestedHaltReason = fsmv1.HaltKind_HALT_KIND_CANCELED, standing.Reason
		value, err := proto.Marshal(ae)
		if err != nil {
			return err
		}
		key, err := activeKey(rs.Run)
		if err != nil {
			return err
		}
		return tx.Bucket(activeBucket).Put(key, value)
	})
}

// recordedCancel reads the cancel off the run's ACTIVE entry. A run its own Start dispatches at once is not
// asked about: until SetRunning takes its row a cancel settles it, and from there on finds it registered. A
// resumed one that started before has a row that says so while it waits, so a cancel then is on the entry alone.
func (s *boltStore) recordedCancel(_ context.Context, run Run) (canceled *CancelError, err error) {
	err = s.db.View(func(tx *bbolt.Tx) error {
		ae, err := activeEntry(tx, run)
		if ae.GetRequestedHalt() == fsmv1.HaltKind_HALT_KIND_CANCELED {
			canceled = &CancelError{Reason: ae.GetRequestedHaltReason()}
		}
		return err
	})
	return canceled, err
}

// cancelPending settles a run this node has not started executing — queued behind a full queue, or
// waiting out a delay — so its waiters resolve and its resource frees instead of the cancel waiting
// for a slot that may never come. takePending takes the run first, which is what makes this and a
// dispatch mutually exclusive; a run already executing or already finished reports ErrFsmNotFound,
// an executing run's cancel having already reached its context through Manager.Cancel.
func (s *boltStore) cancelPending(ctx context.Context, version ulid.ULID, cause error) error {
	run, err := s.takePending(version, RunErr{Err: halt(cause), State: cancelBeforeExecState})
	if err != nil {
		return err
	}

	return s.settle(ctx, run)
}

// resettle records the settle of a run whose row was settled and whose FINISH was then not recorded: its
// entry is still there. Reports ErrFsmNotFound for one that has finished.
func (s *boltStore) resettle(ctx context.Context, run Run) error {
	switch live, err := s.active(run); {
	case err != nil:
		return err
	case !live:
		return ErrFsmNotFound
	}
	return s.settle(ctx, run)
}

// settle records the FINISH of a run takePending took.
func (s *boltStore) settle(ctx context.Context, run Run) error {
	event := finishEvent(run, cancelBeforeExecState)
	var err error
	// A run canceled before it ran read nothing, so every signal sent to it is discarded.
	event.DiscardedSignals, err = s.unreadSignalIDs(ctx, run.StartVersion)
	if err != nil {
		s.logger.WarnContext(ctx, "failed to list unread signals at cancel", "error", err, versionAttr(run.StartVersion))
	}
	if _, err := s.Append(ctx, run, event); !errors.Is(err, errRunSettled) {
		return err
	}
	return ErrFsmNotFound
}

// takePending records the outcome of a run still waiting to start and returns the run it took,
// carrying that outcome. Only a pending run is taken, so a dispatch that got there first keeps the
// run; the row holds the outcome from here on, so a waiter released between this and the FINISH
// append sees the same one.
func (s *boltStore) takePending(version ulid.ULID, outcome RunErr) (Run, error) {
	txn := s.memDB.Txn(true)
	defer txn.Abort()

	rs, err := runRow(txn, version)
	if err != nil {
		return Run{}, err
	}
	if rs.State != fsmv1.RunState_RUN_STATE_PENDING {
		return Run{}, ErrFsmNotFound
	}

	rs.State = fsmv1.RunState_RUN_STATE_COMPLETE
	rs.Error = outcome
	rs.Run.fsmErr = outcome
	if err := txn.Insert(fsmTable, rs); err != nil {
		return Run{}, err
	}
	txn.Commit()
	return rs.Run, nil
}

// ForgetRun gives up the hold of a Resume that could not dispatch the run, and drops the row if no other dispatch
// goes by it: by it Wait and Cancel know a run that is executing here or that a dispatch still waits with. The
// row of a settled run stands whoever held it, since it is what has SetRunning refuse the run.
func (s *boltStore) ForgetRun(run Run) error {
	txn := s.memDB.Txn(true)
	defer txn.Abort()
	rs, err := runRow(txn, run.StartVersion)
	if err != nil || rs.StartVersion != run.StartVersion || rs.State == fsmv1.RunState_RUN_STATE_COMPLETE {
		return err
	}
	rs.holders--
	if rs.holders > 0 {
		err = txn.Insert(fsmTable, rs)
	} else {
		err = txn.Delete(fsmTable, rs)
	}
	if err != nil {
		return err
	}
	txn.Commit()
	return nil
}

// startRecord is what a START append records beyond the event and the run itself: the initial
// resource and transition list, plus the scheduling the run was started with. The run's queue and
// parent are on the Run already, so they are not repeated here.
type startRecord struct {
	// The object store returns the installed acquisition for a leased START.
	token fenceable

	Transitions []string

	Resource []byte

	// DelayUntil defers the first transition; zero starts at once.
	DelayUntil time.Time

	// RunAfter is the run this one waits on; zero waits on nothing.
	RunAfter ulid.ULID

	// Unowned records a START that must be persisted without a lease, so the claim loop
	// distributes it across the worker pool rather than the accepting node executing it. Only
	// the lease-coordinated object backend reads it; BoltDB has no leases and ignores it.
	Unowned bool
}

// delayMillis is the persisted form of DelayUntil: Unix milliseconds, so a
// delayed run's dispatch is deterministic within the second it was scheduled for. Zero stays zero.
func delayMillis(until time.Time) int64 {
	if until.IsZero() {
		return 0
	}
	return until.UnixMilli()
}

// optionalVersionBytes is the persisted form of a version that may be absent: nil for the zero
// version, so an absent parent or run-after is recorded as absent rather than as zero.
func optionalVersionBytes(version ulid.ULID) []byte {
	if version.Compare(ulid.ULID{}) == 0 {
		return nil
	}
	return versionBytes(version)
}

func (s *boltStore) Start(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord) (ulid.ULID, error) {
	return s.record(ctx, run, event, start)
}

func (s *boltStore) Append(ctx context.Context, run Run, event *fsmv1.StateEvent) (ulid.ULID, error) {
	return s.record(ctx, run, event, nil)
}

// record is the single mutation path all BoltDB run state flows through: one write
// transaction across the ACTIVE, EVENTS, and CHILDREN buckets plus the in-memory index. start is
// set for START only.
func (s *boltStore) record(ctx context.Context, run Run, event *fsmv1.StateEvent, start *startRecord) (ulid.ULID, error) {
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

	eventBytes, err := proto.Marshal(event)
	if err != nil {
		return ulid.ULID{}, err
	}

	eventIdentifier := bytes.Join([][]byte{
		[]byte(event.GetId()),
		[]byte(event.GetAction()),
	}, keySeparator)

	aeEventKey, err := activeKey(run)
	if err != nil {
		return ulid.ULID{}, err
	}
	parentBytes := optionalVersionBytes(run.Parent)

	rs := runSnapshot{
		Run: run,
	}

	txn := s.memDB.Txn(true)
	defer txn.Abort()
	var (
		eventVersion ulid.ULID
		stale        bool
	)
	err = s.db.Update(func(tx *bbolt.Tx) error {
		activeB := tx.Bucket(activeBucket)
		eventB := tx.Bucket(eventsBucket)

		// EVENT Bucket
		// <resource_id>#<action>#<run_version>#<event_version>
		keyOf := func(version ulid.ULID) []byte {
			return bytes.Join([][]byte{eventIdentifier, event.GetRunVersion(), []byte(version.String())}, keySeparator)
		}

		// A commit that failed may stand all the same: bbolt writes the page that makes it current
		// before it syncs it. An event appended again is recorded if the version of the last attempt
		// is there, and with it all that attempt wrote.
		if p := run.pending; p != nil && p.version != (ulid.ULID{}) && eventB.Get(keyOf(p.version)) != nil {
			eventVersion = p.version
			return nil
		}

		// Minted inside the transaction, so a run's event keys sort in the order
		// bolt commits them: a version minted before another writer's commit would
		// sort before an event committed ahead of it.
		// And after every event the run has, one of a process whose clock was ahead included.
		var err error
		if eventVersion, err = s.mintEvent(eventB, eventPrefix(event.GetId(), event.GetAction(), event.GetRunVersion())); err != nil {
			return err
		}
		if p := run.pending; p != nil {
			p.version = eventVersion
		}
		eventKey := keyOf(eventVersion)

		switch event.GetType() {
		case fsmv1.EventType_EVENT_TYPE_START:
			ae := &fsmv1.ActiveEvent{
				StartEvent:   eventKey,
				StartVersion: runVersionBytes,
				Action:       event.GetAction(),
				ResourceId:   event.GetId(),
				Resource:     start.Resource,
				Transitions:  start.Transitions,
				Options: &fsmv1.EventOptions{
					DelayUntil: delayMillis(start.DelayUntil),
					RunAfter:   optionalVersionBytes(start.RunAfter),
					Queue:      run.Queue,
					Exclusive:  run.Exclusive,
					Parent:     parentBytes,
				},
				TraceContext: map[string]string{},
			}
			(propagation.TraceContext{}).Inject(ctx, propagation.MapCarrier(ae.TraceContext))
			aeEventBytes, err := proto.Marshal(ae)
			if err != nil {
				return err
			}

			// One active event per resource, unless the run stacks behind the one holding it.
			if !run.stacks() && activeB.Get(aeEventKey) != nil {
				var ae fsmv1.ActiveEvent
				if err := proto.Unmarshal(activeB.Get(aeEventKey), &ae); err != nil {
					return err
				}

				if ae.EndEvent == nil {
					var sv ulid.ULID
					if err := sv.UnmarshalText(ae.StartVersion); err != nil {
						return err
					}
					return &AlreadyRunningError{Version: sv}
				}
			}

			if err := activeB.Put(aeEventKey, aeEventBytes); err != nil {
				return err
			}

			if err := eventB.Put(eventKey, eventBytes); err != nil {
				return err
			}

			if parentBytes != nil {
				// <parent_run_version>#<child_run_version>
				parentKey := bytes.Join([][]byte{parentBytes, runVersionBytes}, keySeparator)
				if err := tx.Bucket(childrenBucket).Put(parentKey, runVersionBytes); err != nil {
					return err
				}
			}

			// Clear out finished runs for this resource id so stale rows don't accumulate.
			// Runs that are still in flight are left alone: the same id may be actively running
			// under a different action, and deleting its row would make waiters believe it
			// finished. So are runs that were settled and whose FINISH is not recorded, though their
			// rows are complete: without the row a dispatch that waits would execute a canceled run.
			switch iter, err := txn.Get(fsmTable, runIndex, run.ID); {
			case err != nil:
				return err
			default:
				deleted := 0
				for next := iter.Next(); next != nil; next = iter.Next() {
					rs := next.(runSnapshot)
					if rs.State != fsmv1.RunState_RUN_STATE_COMPLETE {
						continue
					}
					// An entry that cannot be read does not say that the run finished.
					if live, err := activeIn(tx, rs.Run); err != nil || live {
						continue
					}
					if err := txn.Delete(fsmTable, rs); err != nil {
						return err
					}
					deleted++
				}
				if deleted > 0 {
					s.logger.DebugContext(ctx, "deleted completed runs", "id", run.ID)
				}
			}

			rs.State, rs.holders = fsmv1.RunState_RUN_STATE_PENDING, 1
			if err := txn.Insert(fsmTable, rs); err != nil {
				return fmt.Errorf("failed to update state: %w", err)
			}

			return nil
		case fsmv1.EventType_EVENT_TYPE_ERROR,
			fsmv1.EventType_EVENT_TYPE_COMPLETE,
			fsmv1.EventType_EVENT_TYPE_CANCEL:
			if err := eventB.Put(eventKey, eventBytes); err != nil {
				return err
			}
			return consumeSignals(tx, run.StartVersion, event.GetConsumedSignals())
		case fsmv1.EventType_EVENT_TYPE_FINISH:
			// A run that does not stack shares its ACTIVE key with every other run of its
			// resource, so the entry there may be a later run's. Only its own run finishes it.
			switch live, err := activeIn(tx, run); {
			case err != nil:
				return err
			case !live:
				stale = true
				return nil
			}

			if err := eventB.Put(eventKey, eventBytes); err != nil {
				return err
			}
			if err := discardSignals(tx, run.StartVersion); err != nil {
				return err
			}

			var ae fsmv1.ActiveEvent
			if err := proto.Unmarshal(activeB.Get(aeEventKey), &ae); err != nil {
				return err
			}
			ae.EndEvent = eventKey

			activeVersionBytes, err := proto.Marshal(&ae)
			if err != nil {
				return err
			}

			if err := activeB.Delete(aeEventKey); err != nil {
				return err
			}

			// ARCHIVE Bucket
			// <run_version>
			if err := tx.Bucket(archiveBucket).Put(runVersionBytes, activeVersionBytes); err != nil {
				return err
			}

			rs.State = fsmv1.RunState_RUN_STATE_COMPLETE
			rs.Error = run.fsmErr
			if err := txn.Insert(fsmTable, rs); err != nil {
				return fmt.Errorf("failed to update state: %w", err)
			}

			return nil
		default:
			return fmt.Errorf("%T: %w", event.Type, errInvalidEventType)
		}
	})
	if err != nil {
		s.logger.Log(ctx, appendFailureLevel(run), "failed to append event", "error", err)
		return ulid.ULID{}, err
	}
	if stale {
		s.logger.WarnContext(ctx, "run is not the active one, its finish records nothing", "key", string(aeEventKey), versionAttr(run.StartVersion))
		if err := dropIncompleteRow(txn, run); err != nil {
			return ulid.ULID{}, err
		}
		return ulid.ULID{}, errRunSettled
	}
	txn.Commit()

	return eventVersion, nil
}

// recorded looks for the event of the last attempt. What a mid-run event writes is all in its own
// transaction, so an event that is there needs nothing more done.
func (s *boltStore) recorded(_ context.Context, run Run, event *fsmv1.StateEvent) (bool, error) {
	if run.pending.version == (ulid.ULID{}) {
		return false, nil
	}
	key := bytes.Join([][]byte{
		[]byte(event.GetId()), []byte(event.GetAction()), []byte(run.StartVersion.String()), []byte(run.pending.version.String()),
	}, keySeparator)
	found := false
	err := s.db.View(func(tx *bbolt.Tx) error {
		found = tx.Bucket(eventsBucket).Get(key) != nil
		return nil
	})
	return found, err
}

// dropIncompleteRow removes the row a stale dispatch left for a run that is no longer the active
// one, leaving its waiters to its history: nothing else would ever complete that row. A row that
// already records the run's outcome stands, since it is what the run's own FINISH wrote and holds
// the outcome as the run returned it.
func dropIncompleteRow(txn *memdb.Txn, run Run) error {
	rs, err := runRow(txn, run.StartVersion)
	if err != nil {
		return err
	}
	if rs.State != fsmv1.RunState_RUN_STATE_PENDING && rs.State != fsmv1.RunState_RUN_STATE_RUNNING {
		return nil
	}
	if err := txn.Delete(fsmTable, rs); err != nil {
		return err
	}
	txn.Commit()
	return nil
}

// progressOf reports whether run is still the one its ACTIVE entry names, and how many events have moved it on,
// folded from that entry as Active folds them.
func (s *boltStore) progressOf(run Run) (active bool, progress int, err error) {
	err = s.db.View(func(tx *bbolt.Tx) error {
		ae, err := activeEntry(tx, run)
		if err != nil || ae == nil {
			return err
		}
		folded, err := s.foldEvents(tx.Bucket(eventsBucket), ae)
		active, progress = true, folded.progress
		return err
	})
	return active, progress, err
}

// History answers from the run's ARCHIVE entry until the archive loop has moved the run, and from
// the history database after.
func (s *boltStore) History(ctx context.Context, runVersion ulid.ULID) (*fsmv1.HistoryEvent, error) {
	var history *fsmv1.HistoryEvent
	err := s.db.View(func(tx *bbolt.Tx) (err error) {
		v := tx.Bucket(archiveBucket).Get([]byte(runVersion.String()))
		if v == nil {
			history, err = s.recordedHistory(runVersion)
			return err
		}

		var ae fsmv1.ActiveEvent
		if err := proto.Unmarshal(v, &ae); err != nil {
			return fmt.Errorf("unmarshal archived run: %w", err)
		}
		history, err = s.archivedRun(tx, runVersion, &ae)
		return err
	})
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil, err
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to read history", "error", err, versionAttr(runVersion))
		return nil, err
	}
	return history, nil
}

// recordedOutcome reads a finished run's outcome off its row, as WaitRun does: the row can outlive
// the history, and has a cancel before the run's FINISH does. A run without one is left to its history.
func (s *boltStore) recordedOutcome(ctx context.Context, runVersion ulid.ULID) (RunErr, error) {
	txn := s.memDB.Txn(false)
	defer txn.Abort()
	switch row, err := runRow(txn, runVersion); {
	case err != nil:
		return RunErr{}, err
	case row.State == fsmv1.RunState_RUN_STATE_COMPLETE:
		return row.Error, nil
	}
	return historyRunErr(ctx, s, runVersion)
}

// RunResult returns the run's marshaled response from the FINISH record, written into the
// archive at completion so it is available as soon as WaitRun returns.
func (s *boltStore) RunResult(ctx context.Context, runVersion ulid.ULID) ([]byte, error) {
	result, err := responseFromHistory(s.History(ctx, runVersion))
	if !errors.Is(err, ErrFsmNotFound) {
		return result, err
	}

	// A run without a record may be unfinished: still going, waiting to be resumed, or canceled before
	// it began, when cancelPending releases its waiters ahead of its FINISH.
	unfinished, scanErr := s.unfinished(runVersion)
	if unfinished {
		return nil, nil
	}

	// It may have finished since the first read. FINISH writes the record as it drops the run's ACTIVE
	// entry, so a record found now is the answer, whatever kept the entries from being read.
	result, err = responseFromHistory(s.History(ctx, runVersion))
	if scanErr != nil && errors.Is(err, ErrFsmNotFound) {
		return nil, scanErr
	}
	return result, err
}

// unfinished reports whether an ACTIVE entry names the run. The index tells where the entry of a run
// it holds would be. For any other, such as one waiting to be resumed, every entry is read, their keys
// being by resource; one that cannot be read may be the run's, so without a readable one that is, the
// answer is an error.
func (s *boltStore) unfinished(version ulid.ULID) (bool, error) {
	txn := s.memDB.Txn(false)
	defer txn.Abort()
	switch row, err := runRow(txn, version); {
	case err != nil:
		return false, err
	case row.StartVersion == version:
		return s.active(row.Run)
	}

	found := false
	var unread error
	err := s.db.View(func(tx *bbolt.Tx) error {
		cursor := tx.Bucket(activeBucket).Cursor()
		for k, v := cursor.First(); k != nil && !found; k, v = cursor.Next() {
			var active fsmv1.ActiveEvent
			var named ulid.ULID
			if err := errors.Join(proto.Unmarshal(v, &active), named.UnmarshalText(active.GetStartVersion())); err != nil {
				unread = fmt.Errorf("read active event %s: %w", k, err)
				continue
			}
			found = named == version
		}
		return nil
	})
	if err != nil || found {
		return found, err
	}
	return false, unread
}

// responseFromHistory extracts a run's marshaled response from its history record. It takes
// History's return pair directly so callers pipe straight through.
func responseFromHistory(he *fsmv1.HistoryEvent, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return he.GetLastEvent().GetResponse(), nil
}

// Runs returns the versions of runs recorded for the resource by scanning the events bucket,
// oldest first. Events for archived runs have been deleted, so only unarchived runs appear;
// resourceType is unused because BoltDB event keys do not carry it. Keys sort by action before
// version, so newest limits the answer and not the scan.
func (s *boltStore) Runs(ctx context.Context, resourceType, resourceID string, newest int) ([]ulid.ULID, error) {
	// EVENT bucket keys: <resource_id>#<action>#<run_version>#<event_version>
	prefix := bytes.Join([][]byte{[]byte(resourceID), emptyPrefix}, keySeparator)

	runs := []ulid.ULID{}
	err := s.db.View(func(tx *bbolt.Tx) error {
		cursor := tx.Bucket(eventsBucket).Cursor()
		for k, v := cursor.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = cursor.Next() {
			version, id, err := eventRun(k, v)
			if err != nil {
				return err
			}
			// A run's events are together, so this drops all but a few repeats.
			if id != resourceID || (len(runs) > 0 && runs[len(runs)-1] == version) {
				continue
			}
			runs = append(runs, version)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return newestVersions(runs, newest), nil
}

// eventRun is the run an EVENT entry belongs to and the resource id it is of, by the rule runEvents
// goes by: the key is the run's prefix and one event version (isEventUnder). An id or an action may
// hold the separator, so a key with more of them than its form has does not say where the id ends.
// The event does, and only as long as its own id and action make that prefix.
func eventRun(k, v []byte) (ulid.ULID, string, error) {
	parts := bytes.Split(k, keySeparator)
	if len(parts) < 4 {
		return ulid.ULID{}, "", fmt.Errorf("malformed event key %q", k)
	}
	recorded := parts[len(parts)-2]
	version, err := ulid.ParseStrict(string(recorded))
	if err != nil {
		return ulid.ULID{}, "", fmt.Errorf("malformed event key %q: %w", k, err)
	}

	id, action := string(parts[0]), string(parts[1])
	if len(parts) > 4 {
		var event fsmv1.StateEvent
		if err := proto.Unmarshal(v, &event); err != nil {
			return ulid.ULID{}, "", fmt.Errorf("unmarshal event %q: %w", k, err)
		}
		id, action = event.GetId(), event.GetAction()
	}
	if !isEventUnder(eventPrefix(id, action, recorded), k) {
		return ulid.ULID{}, "", fmt.Errorf("event key %q is not one of id %q and action %q", k, id, action)
	}
	return version, id, nil
}

// LatestRun is the last of Runs, so of the runs whose events are not yet archived.
func (s *boltStore) LatestRun(ctx context.Context, resourceType, resourceID string) (ulid.ULID, error) {
	runs, err := s.Runs(ctx, resourceType, resourceID, 1)
	if err != nil || len(runs) == 0 {
		return ulid.ULID{}, err
	}
	return runs[0], nil
}

func (s *boltStore) Children(ctx context.Context, parent ulid.ULID) ([]ulid.ULID, error) {
	parentyBytes, err := parent.MarshalText()
	if err != nil {
		return nil, err
	}

	children := []ulid.ULID{}
	err = s.db.View(func(tx *bbolt.Tx) error {
		childrenB := tx.Bucket(childrenBucket)
		cursor := childrenB.Cursor()
		parentPrefix := bytes.Join([][]byte{parentyBytes, emptyPrefix}, keySeparator)
		for k, v := cursor.Seek(parentPrefix); k != nil && bytes.HasPrefix(k, parentPrefix); k, v = cursor.Next() {
			if v == nil {
				continue
			}

			var child ulid.ULID
			if err := child.UnmarshalText(v); err != nil {
				return err
			}
			children = append(children, child)
		}
		return nil
	})
	return children, err
}
