package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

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
