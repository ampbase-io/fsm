package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

// finishBoltRun records a whole run directly on the store: START, one COMPLETE, FINISH.
func finishBoltRun(s *boltStore, id string, response []byte) (Run, error) {
	ctx := context.Background()
	run := Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	event := func(typ fsmv1.EventType, state string) *fsmv1.StateEvent {
		return &fsmv1.StateEvent{Type: typ, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, State: state}
	}

	if _, err := s.Start(ctx, run, event(fsmv1.EventType_EVENT_TYPE_START, "created"),
		&startRecord{Resource: response, Transitions: []string{"created", "done"}}); err != nil {
		return Run{}, fmt.Errorf("start: %w", err)
	}
	complete := event(fsmv1.EventType_EVENT_TYPE_COMPLETE, "created")
	complete.Response = response
	if _, err := s.Append(ctx, run, complete); err != nil {
		return Run{}, fmt.Errorf("complete: %w", err)
	}
	finish := event(fsmv1.EventType_EVENT_TYPE_FINISH, "done")
	finish.Response = response
	if _, err := s.Append(ctx, run, finish); err != nil {
		return Run{}, fmt.Errorf("finish: %w", err)
	}
	return run, nil
}

func mustFinishBoltRun(t *testing.T, s *boltStore, id string) Run {
	t.Helper()
	run, err := finishBoltRun(s, id, []byte("result of "+id))
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// bucketKeys counts the keys of a state bucket that start with prefix.
func bucketKeys(t *testing.T, s *boltStore, bucket []byte, prefix string) int {
	t.Helper()
	n := 0
	if err := s.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(bucket).Cursor()
		for k, _ := c.Seek([]byte(prefix)); k != nil && bytes.HasPrefix(k, []byte(prefix)); k, _ = c.Next() {
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// assertKept fails unless the run is as its FINISH left it: three events and an archive entry.
func assertKept(t *testing.T, s *boltStore, run Run) {
	t.Helper()
	if n := bucketKeys(t, s, eventsBucket, run.ID+"#"); n != 3 {
		t.Errorf("%s has %d events, want its 3 kept", run.ID, n)
	}
	if n := bucketKeys(t, s, archiveBucket, run.StartVersion.String()); n != 1 {
		t.Errorf("%s has %d archive entries, want it kept", run.ID, n)
	}
}

// assertArchived fails unless the run is in history alone.
func assertArchived(t *testing.T, s *boltStore, run Run) {
	t.Helper()
	if n := bucketKeys(t, s, eventsBucket, run.ID+"#"); n != 0 {
		t.Errorf("%s has %d events left, want none", run.ID, n)
	}
	if n := bucketKeys(t, s, archiveBucket, run.StartVersion.String()); n != 0 {
		t.Errorf("%s has %d archive entries, want none", run.ID, n)
	}
	assertHistory(t, s, run)
}

func assertHistory(t *testing.T, s *boltStore, run Run) {
	t.Helper()
	he, err := s.History(context.Background(), run.StartVersion)
	if err != nil {
		t.Errorf("history of %s: %v", run.ID, err)
		return
	}
	if id := he.GetLastEvent().GetId(); id != run.ID {
		t.Errorf("history of %s is of %q", run.ID, id)
	}
}

// TestBoltArchive_AgainstWriters archives continuously while runs start and finish. The loop's
// transactions are separate, so writers commit between them, reuse the pages the last one read and
// grow the file until it is mapped elsewhere: a key kept from an earlier transaction then names
// another record, or faults and takes the process down.
func TestBoltArchive_AgainstWriters(t *testing.T) {
	const writers, runsEach = 8, 100

	s := boltStoreOf(t)
	// No crash of the machine is at issue, and an fsync per commit is most of the time.
	s.db.NoSync, s.history.NoSync = true, true

	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case s.archiveCh <- struct{}{}:
			}
		}
	}()

	var (
		wg   sync.WaitGroup
		runs [writers][]Run
	)
	for w := range writers {
		wg.Go(func() {
			for i := range runsEach {
				run, err := finishBoltRun(s, fmt.Sprintf("run-%d-%d", w, i), bytes.Repeat([]byte("r"), 1024))
				if err != nil {
					t.Error(err)
					return
				}
				runs[w] = append(runs[w], run)
			}
		})
	}
	wg.Wait()
	close(stop)
	<-stopped

	// The first send is taken once the pass in flight ends, the second once a whole pass has run
	// after the last FINISH.
	s.archiveCh <- struct{}{}
	s.archiveCh <- struct{}{}
	for _, written := range runs {
		for _, run := range written {
			assertArchived(t, s, run)
		}
	}
}

// TestBoltArchive_GatheredRunsOutliveTheirRead: gathered runs are still themselves after writers
// have reused the pages they were read from and the file has been mapped elsewhere.
func TestBoltArchive_GatheredRunsOutliveTheirRead(t *testing.T) {
	// A read of an unmapped page is then a panic of this test, not the end of the process.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))

	// Enough runs that the archive bucket has pages of its own: bbolt stores a small bucket inside
	// its parent, and hands out copies of what is in one.
	const runs = 64

	s := boltStoreOf(t)
	s.db.NoSync = true
	want := map[string]bool{}
	for i := range runs {
		want[mustFinishBoltRun(t, s, fmt.Sprintf("gathered-%d", i)).StartVersion.String()] = true
	}

	events := gatheredEvents(s)
	for i := range runs {
		if _, err := finishBoltRun(s, fmt.Sprintf("later-%d", i), bytes.Repeat([]byte("r"), 16<<10)); err != nil {
			t.Fatal(err)
		}
	}

	for _, event := range events {
		key := string(event.archiveKey)
		if !want[key] {
			t.Errorf("a gathered run's key now reads %q, which is no run's gathered", key)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Errorf("%d of %d runs were not gathered", len(want), runs)
	}
}

// TestBoltArchive_KeepsRunsWhoseHistoryDidNotCommit: the history transaction is refused, so the
// pass deletes nothing, and the next one archives the run.
func TestBoltArchive_KeepsRunsWhoseHistoryDidNotCommit(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	run := mustFinishBoltRun(t, s, "refused")

	path := s.history.Path()
	reopen := func(readOnly bool) {
		t.Helper()
		if err := s.history.Close(); err != nil {
			t.Fatal(err)
		}
		history, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: time.Second, ReadOnly: readOnly})
		if err != nil {
			t.Fatal(err)
		}
		s.history = history
	}

	reopen(true)
	s.runArchive(ctx)
	assertKept(t, s, run)
	assertHistory(t, s, run)

	reopen(false)
	s.runArchive(ctx)
	assertArchived(t, s, run)
}

// TestBoltArchive_KeepsOnlyTheRunItCannotWrite: one run's history Put is refused, by a bucket that
// holds its key. That run is kept and the others of its date are archived.
func TestBoltArchive_KeepsOnlyTheRunItCannotWrite(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	blocked := mustFinishBoltRun(t, s, "blocked")
	other := mustFinishBoltRun(t, s, "other")

	date := ulid.Time(blocked.StartVersion.Time()).Format(time.DateOnly)
	bucket, key := []byte("HISTORY#"+date), []byte(blocked.StartVersion.String())
	if err := s.history.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucket)
		if err != nil {
			return err
		}
		_, err = b.CreateBucket(key)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	s.runArchive(ctx)
	assertKept(t, s, blocked)
	assertHistory(t, s, blocked)
	assertArchived(t, s, other)

	if err := s.history.Update(func(tx *bbolt.Tx) error { return tx.Bucket(bucket).DeleteBucket(key) }); err != nil {
		t.Fatal(err)
	}
	s.runArchive(ctx)
	assertArchived(t, s, blocked)
}

// TestBoltArchive_DeletesAllOfARunOrNone: the delete of a child link is refused, by a bucket that
// holds its key, after the run's events were deleted in the same transaction. The events stand, and
// the next pass deletes them with the link.
func TestBoltArchive_DeletesAllOfARunOrNone(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	run := mustFinishBoltRun(t, s, "parent")

	link := []byte(run.StartVersion.String() + "#child")
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.Bucket(childrenBucket).CreateBucket(link)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	s.runArchive(ctx)
	assertKept(t, s, run)

	if err := s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(childrenBucket)
		if err := b.DeleteBucket(link); err != nil {
			return err
		}
		return b.Put(link, []byte(ulid.Make().String()))
	}); err != nil {
		t.Fatal(err)
	}
	s.runArchive(ctx)
	assertArchived(t, s, run)
	if n := bucketKeys(t, s, childrenBucket, run.StartVersion.String()); n != 0 {
		t.Errorf("%d child links left, want none", n)
	}
}

// TestBoltArchive_MissingFinishIsNotASuccess: a run whose FINISH event is gone has no outcome to
// read. It is neither reported nor archived as a run that succeeded, which is what an empty event
// unmarshals to.
func TestBoltArchive_MissingFinishIsNotASuccess(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	run := mustFinishBoltRun(t, s, "gone")

	deleteFinishEvent(t, s, run)

	s.runArchive(ctx)
	if n := bucketKeys(t, s, archiveBucket, run.StartVersion.String()); n != 1 {
		t.Errorf("%d archive entries, want the run kept", n)
	}
	if _, err := s.History(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("history: %v, want ErrFsmNotFound", err)
	}
}

// TestBoltArchive_ClearsAnEntryLeftBehind: earlier versions could write a run's history, delete its
// events and leave its archive entry. The record answers for the run, and the next pass deletes the
// entry without replacing the record.
func TestBoltArchive_ClearsAnEntryLeftBehind(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	run := mustFinishBoltRun(t, s, "left")
	if _, err := s.writeHistory(ctx, ulid.Time(run.StartVersion.Time()).Format(time.DateOnly), gatheredEvents(s)); err != nil {
		t.Fatal(err)
	}
	deleteFinishEvent(t, s, run)

	assertHistory(t, s, run)
	s.runArchive(ctx)
	assertArchived(t, s, run)
}

// TestBoltArchive_KeepsARunWhoseRecordIsNotIts: while an archive entry, FINISH event or history record
// of a run is not that run's, the pass writes and deletes nothing, of it or of the run it names, and
// History does not answer with the other's.
func TestBoltArchive_KeepsARunWhoseRecordIsNotIts(t *testing.T) {
	ctx := context.Background()
	dateBucket := func(run Run) []byte {
		return historyDateBucket(ulid.Time(run.StartVersion.Time()).Format(time.DateOnly))
	}
	plantRecord := func(t *testing.T, s *boltStore, run Run, he *fsmv1.HistoryEvent) {
		t.Helper()
		if err := s.history.Update(func(tx *bbolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists(dateBucket(run))
			if err != nil {
				return err
			}
			return putProto(b, []byte(run.StartVersion.String()), he)
		}); err != nil {
			t.Fatal(err)
		}
	}
	plantState := func(t *testing.T, s *boltStore, bucket, key []byte, m proto.Message) {
		t.Helper()
		if err := s.db.Update(func(tx *bbolt.Tx) error { return putProto(tx.Bucket(bucket), key, m) }); err != nil {
			t.Fatal(err)
		}
	}
	// recovered loses run's FINISH, so that all there is of its end is its own record with one change.
	recovered := func(change func(he, other *fsmv1.HistoryEvent)) func(*testing.T, *boltStore, Run, *fsmv1.HistoryEvent, *fsmv1.HistoryEvent) {
		return func(t *testing.T, s *boltStore, run Run, he, other *fsmv1.HistoryEvent) {
			change(he, other)
			plantRecord(t, s, run, he)
			deleteFinishEvent(t, s, run)
		}
	}
	entry := func(change func(ae, other *fsmv1.ActiveEvent)) func(*testing.T, *boltStore, Run, *fsmv1.HistoryEvent, *fsmv1.HistoryEvent) {
		return func(t *testing.T, s *boltStore, run Run, he, other *fsmv1.HistoryEvent) {
			change(he.ActiveEvent, other.ActiveEvent)
			plantState(t, s, archiveBucket, []byte(run.StartVersion.String()), he.ActiveEvent)
		}
	}
	event := func(change func(e, other *fsmv1.StateEvent)) func(*testing.T, *boltStore, Run, *fsmv1.HistoryEvent, *fsmv1.HistoryEvent) {
		return func(t *testing.T, s *boltStore, _ Run, he, other *fsmv1.HistoryEvent) {
			change(he.LastEvent, other.LastEvent)
			plantState(t, s, eventsBucket, he.GetActiveEvent().GetEndEvent(), he.LastEvent)
		}
	}

	for name, tc := range map[string]struct {
		plant func(t *testing.T, s *boltStore, run Run, he, other *fsmv1.HistoryEvent)
		// answers: the run's entry and events are sound, so History still tells how it ended.
		answers bool
	}{
		"record: another run's":            {plant: recovered(func(he, other *fsmv1.HistoryEvent) { proto.Reset(he); proto.Merge(he, other) })},
		"record: another run's entry":      {plant: recovered(func(he, other *fsmv1.HistoryEvent) { he.ActiveEvent = other.ActiveEvent })},
		"record: another run's FINISH":     {plant: recovered(func(he, other *fsmv1.HistoryEvent) { he.LastEvent = other.LastEvent })},
		"record: no FINISH":                {plant: recovered(func(he, _ *fsmv1.HistoryEvent) { he.LastEvent = nil })},
		"record: another event":            {plant: recovered(func(he, _ *fsmv1.HistoryEvent) { he.LastEvent.Type = fsmv1.EventType_EVENT_TYPE_COMPLETE })},
		"record: a FINISH of another id":   {plant: recovered(func(he, _ *fsmv1.HistoryEvent) { he.LastEvent.Id = "other" })},
		"record: another action's FINISH":  {plant: recovered(func(he, _ *fsmv1.HistoryEvent) { he.LastEvent.Action = "other" })},
		"record: another version's FINISH": {plant: recovered(func(he, other *fsmv1.HistoryEvent) { he.LastEvent.RunVersion = other.LastEvent.RunVersion })},
		"record: another end event":        {plant: recovered(func(he, other *fsmv1.HistoryEvent) { he.ActiveEvent.EndEvent = other.ActiveEvent.EndEvent })},
		"record: another start event":      {plant: recovered(func(he, other *fsmv1.HistoryEvent) { he.ActiveEvent.StartEvent = other.ActiveEvent.StartEvent })},

		"entry: another run's":       {plant: entry(func(ae, other *fsmv1.ActiveEvent) { proto.Reset(ae); proto.Merge(ae, other) })},
		"entry: another version":     {plant: entry(func(ae, other *fsmv1.ActiveEvent) { ae.StartVersion = other.StartVersion })},
		"entry: another start event": {plant: entry(func(ae, other *fsmv1.ActiveEvent) { ae.StartEvent = other.StartEvent })},
		"entry: another end event":   {plant: entry(func(ae, other *fsmv1.ActiveEvent) { ae.EndEvent = other.EndEvent })},
		"entry: the start event of a run named after it": {plant: entry(func(ae, other *fsmv1.ActiveEvent) {
			ae.StartEvent = slices.Concat(ae.StartEvent, keySeparator, other.StartEvent)
		})},
		"entry: past another run's end, and a record that agrees": {plant: func(t *testing.T, s *boltStore, run Run, he, other *fsmv1.HistoryEvent) {
			he.ActiveEvent.EndEvent = append(bytes.Clone(other.ActiveEvent.EndEvent), 'x')
			plantState(t, s, archiveBucket, []byte(run.StartVersion.String()), he.ActiveEvent)
			plantRecord(t, s, run, he)
		}},

		"event: another run's": {plant: event(func(e, other *fsmv1.StateEvent) { proto.Reset(e); proto.Merge(e, other) })},
		"event: not a FINISH":  {plant: event(func(e, _ *fsmv1.StateEvent) { e.Type = fsmv1.EventType_EVENT_TYPE_COMPLETE })},

		"record: another run's, over a sound run": {answers: true, plant: func(t *testing.T, s *boltStore, run Run, _, other *fsmv1.HistoryEvent) {
			plantRecord(t, s, run, other)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s := boltStoreOf(t)
			// "a" sorts before "b", so a range that runs from one's events to the other's is not empty.
			run, other := mustFinishBoltRun(t, s, "a"), mustFinishBoltRun(t, s, "b")
			he, err := s.History(ctx, run.StartVersion)
			if err != nil {
				t.Fatal(err)
			}
			otherHistory, err := s.History(ctx, other.StartVersion)
			if err != nil {
				t.Fatal(err)
			}
			tc.plant(t, s, run, he, otherHistory)

			// The other run's own history write is refused, so its events are all there is of it.
			if err := s.history.Update(func(tx *bbolt.Tx) error {
				b, err := tx.CreateBucketIfNotExists(dateBucket(other))
				if err != nil {
					return err
				}
				_, err = b.CreateBucket([]byte(other.StartVersion.String()))
				return err
			}); err != nil {
				t.Fatal(err)
			}

			switch got, err := s.History(ctx, run.StartVersion); {
			case tc.answers && (err != nil || got.GetLastEvent().GetId() != run.ID):
				t.Errorf("History = %v, %v; want the run's own", got, err)
			case !tc.answers && !errors.Is(err, errRecordMismatch):
				t.Errorf("History = %v, %v; want %v", got, err, errRecordMismatch)
			}
			if !tc.answers {
				if result, err := s.RunResult(ctx, run.StartVersion); !errors.Is(err, errRecordMismatch) {
					t.Errorf("RunResult = %q, %v; want %v", result, err, errRecordMismatch)
				}
			}

			before := contents(t, s.db, s.history)
			s.runArchive(ctx)
			if after := contents(t, s.db, s.history); !maps.Equal(after, before) {
				t.Errorf("the pass left %q, want %q", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
			}
			assertHistory(t, s, other)
		})
	}
}

// TestBoltHistory_IsNotAnotherRuns: once a run is archived its record is all there is of it, and one
// that is another's answers for nobody.
func TestBoltHistory_IsNotAnotherRuns(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	run, other := mustFinishBoltRun(t, s, "a"), mustFinishBoltRun(t, s, "b")
	s.runArchive(ctx)
	he, err := s.History(ctx, other.StartVersion)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.history.Update(func(tx *bbolt.Tx) error {
		date := ulid.Time(run.StartVersion.Time()).Format(time.DateOnly)
		return putProto(tx.Bucket(historyDateBucket(date)), []byte(run.StartVersion.String()), he)
	}); err != nil {
		t.Fatal(err)
	}

	if got, err := s.History(ctx, run.StartVersion); !errors.Is(err, errRecordMismatch) {
		t.Errorf("History = %v, %v; want %v", got, err, errRecordMismatch)
	}
	if got, err := s.RunResult(ctx, run.StartVersion); !errors.Is(err, errRecordMismatch) {
		t.Errorf("RunResult = %q, %v; want %v", got, err, errRecordMismatch)
	}
	if err := historyOutcome(ctx, s, run.StartVersion); !errors.Is(err, errRecordMismatch) {
		t.Errorf("the outcome = %v, want %v", err, errRecordMismatch)
	}

	// Over the RPC a client is told not to ask again, whether the outcome is still in the index or, as
	// after a restart, is not.
	admin, version := &adminServer{m: &Manager{logger: s.logger, store: s}}, run.StartVersion.String()
	check := func(when string) {
		t.Helper()
		if _, err := admin.Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: version})); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("%s the RPC Wait = %v, want DataLoss", when, err)
		}
		if _, err := admin.History(ctx, connect.NewRequest(&fsmv1.HistoryRequest{RunVersion: version})); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("%s the RPC History = %v, want DataLoss", when, err)
		}
	}
	check("with the run's row")
	if err := s.ForgetRun(run); err != nil {
		t.Fatal(err)
	}
	check("without it")
}

// TestRPCWaitTellsAnOutcomeFromAFailure: a run that halted on what it was told of another run, that it
// is unknown or its record is not its own, is answered for by its own outcome.
func TestRPCWaitTellsAnOutcomeFromAFailure(t *testing.T) {
	ctx := context.Background()
	for _, cause := range []error{ErrFsmNotFound, errRecordMismatch} {
		s := boltStoreOf(t)
		run := Run{ID: "parent", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
		if _, err := s.Start(ctx, run, &fsmv1.StateEvent{
			Type: fsmv1.EventType_EVENT_TYPE_START, Id: run.ID, ResourceType: run.TypeName, Action: run.Action,
		}, &startRecord{Resource: []byte("{}"), Transitions: []string{"one", "done"}}); err != nil {
			t.Fatal(err)
		}
		run.fsmErr = RunErr{Err: halt(Abort(fmt.Errorf("child: %w", cause))), State: "one"}
		if _, err := s.Append(ctx, run, finishEvent(run, "done")); err != nil {
			t.Fatal(err)
		}

		admin := &adminServer{m: &Manager{logger: s.logger, store: s}}
		resp, err := admin.Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: run.StartVersion.String()}))
		if err != nil || resp.Msg.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_ABORT || resp.Msg.GetErrorState() != "one" {
			t.Errorf("a run that aborted on %q: Wait = %v, %v; want its abort", cause, resp, err)
		}
	}
}

// contents reads every key of the databases, with its value.
func contents(t *testing.T, dbs ...*bbolt.DB) map[string]string {
	t.Helper()
	all := map[string]string{}
	for _, db := range dbs {
		if err := db.View(func(tx *bbolt.Tx) error {
			return tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
				return b.ForEach(func(k, v []byte) error {
					all[string(name)+"/"+string(k)] = string(v)
					return nil
				})
			})
		}); err != nil {
			t.Fatal(err)
		}
	}
	return all
}

func gatheredEvents(s *boltStore) []*archiveEvent {
	var events []*archiveEvent
	for _, e := range s.gatherArchive(context.Background()) {
		events = append(events, e...)
	}
	return events
}

func deleteFinishEvent(t *testing.T, s *boltStore, run Run) {
	t.Helper()
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		var ae fsmv1.ActiveEvent
		if err := proto.Unmarshal(tx.Bucket(archiveBucket).Get([]byte(run.StartVersion.String())), &ae); err != nil {
			return err
		}
		return tx.Bucket(eventsBucket).Delete(ae.GetEndEvent())
	}); err != nil {
		t.Fatal(err)
	}
}
