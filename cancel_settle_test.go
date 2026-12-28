package fsm

import (
	"context"
	"errors"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

// TestSettledRunStaysSettled verifies a BoltDB run canceled while it waited never executes, whatever comes
// between the settle's taking its row and its FINISH, or after a FINISH that was refused: another run of its
// resource starts, by another action or behind it in the queue, or a Resume meets it. Wait tells it as canceled
// all along, and a cancel asked for again settles it. The object backend has no such window: its settle holds the
// run's lease, and the cancel is recorded before it.
func TestSettledRunStaysSettled(t *testing.T) {
	const otherAction, behind, resumed, undecodable = "a start of another action", "a start behind it", "a resume", "a resume that cannot decode it"
	for name, meets := range map[string][]string{
		otherAction:                  {otherAction},
		behind:                       {behind},
		resumed:                      {resumed},
		otherAction + ", " + resumed: {otherAction, resumed},
		undecodable:                  {undecodable},
	} {
		for _, when := range []string{"before the FINISH", "after a refused FINISH"} {
			t.Run(name+", "+when, func(t *testing.T) {
				ctx := context.Background()
				m, _ := newBoltBackend(t).newManager(map[string]int{"q": 1, "never": 0})
				s := m.store.(*boltStore)
				holding, done := make(chan struct{}, 1), make(chan struct{})
				holder, err := blockingFSM(t, m, "holder", holding, done)(ctx, "holder-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
				if err != nil {
					t.Fatal(err)
				}
				within(t, holding, 5*time.Second, "the run that holds the slot")
				first := make(chan struct{}, 2)
				start, resume := startedFSM(t, m, "waiting", first, make(chan struct{}, 2), make(chan RunErr, 2))
				version, err := start(ctx, "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
				if err != nil {
					t.Fatal(err)
				}

				if when == "before the FINISH" {
					if _, err := s.takePending(version, RunErr{Err: halt(&CancelError{Reason: "operator"}), State: cancelBeforeExecState}); err != nil {
						t.Fatal(err)
					}
				} else {
					allow := refuseFinish(t, s, version)
					if err := m.Cancel(ctx, version, "operator"); err == nil {
						t.Fatal("Cancel = nil for a run that was not settled")
					}
					allow()
				}
				for _, what := range meets {
					switch what {
					case otherAction:
						_, err = blockingFSM(t, m, "other", make(chan struct{}, 1), done)(ctx, "order-1", NewRequest(&orderReq{}, &orderResp{}))
					case behind:
						_, err = start(ctx, "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("never"))
					case resumed:
						err = resume(ctx)
					case undecodable:
						spoilResources(t, s)
						if resume(ctx) == nil {
							t.Fatal("Resume = nil for a run it cannot decode")
						}
					}
					if err != nil {
						t.Fatalf("%s: %v", what, err)
					}
				}

				// The slot comes free, and the run's own dispatch goes on.
				close(done)
				if err := waitFor(m, holder); err != nil {
					t.Fatal(err)
				}
				if !noSignal(first) {
					t.Error("the canceled run executed")
				}
				canceled := func(what string) {
					t.Helper()
					err := waitFor(m, version)
					if cerr, ok := errors.AsType[*CancelError](err); !ok || cerr.Reason != "operator" {
						t.Errorf("Wait, %s = %v, want the cancel", what, err)
					}
				}
				canceled("with no FINISH recorded")
				if err := m.Cancel(ctx, version, "another"); err != nil {
					t.Errorf("Cancel, asked again = %v", err)
				}
				canceled("with it recorded")
				if _, err := m.History(ctx, version); err != nil {
					t.Errorf("History = %v, want the run finished", err)
				}
			})
		}
	}
}

// TestFailedResumeLeavesTheWaitingRun verifies a Resume that cannot decode a run which its own start has yet to
// dispatch leaves the run known: Cancel settles it, and it does not execute.
func TestFailedResumeLeavesTheWaitingRun(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(map[string]int{"q": 0})
	start, resume := startedFSM(t, m, "waiting", make(chan struct{}, 1), make(chan struct{}, 1), make(chan RunErr, 1))
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
	if err != nil {
		t.Fatal(err)
	}
	spoilResources(t, m.store.(*boltStore))
	if err := resume(context.Background()); err == nil {
		t.Fatal("Resume = nil for a run it cannot decode")
	}
	if err := m.Cancel(context.Background(), version, "operator"); err != nil {
		t.Errorf("Cancel = %v", err)
	}
	mustCancelError(t, waitFor(m, version), "operator", "Wait")
}

// TestFailedResumeForgetsItsOwnRow verifies a Resume after a restart that cannot decode a run forgets it, so that
// its waiters are not held by a run nobody will execute, but not if a cancel has settled it meanwhile.
func TestFailedResumeForgetsItsOwnRow(t *testing.T) {
	b := newBoltBackend(t)
	before, stop := b.newManager(map[string]int{"never": 0})
	start, _ := startedFSM(t, before, "waiting", nil, nil, nil)
	version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("never"))
	if err != nil {
		t.Fatal(err)
	}
	stop()

	after, _ := b.newManager(map[string]int{"never": 0})
	s := after.store.(*boltStore)
	spoilResources(t, s)
	_, resume := startedFSM(t, after, "waiting", nil, nil, nil)
	if err := resume(context.Background()); err == nil {
		t.Fatal("Resume = nil for a run it cannot decode")
	}
	if s.hasRow(t, version) {
		t.Error("the run has a row after the failed resume")
	}

	run := Run{ID: "order-1", Action: "waiting", TypeName: "orderReq", Queue: "never", StartVersion: version}
	if _, err := s.Active(context.Background(), fsmKey{typeName: run.TypeName, action: run.Action}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.takePending(version, RunErr{Err: halt(&CancelError{Reason: "operator"}), State: cancelBeforeExecState}); err != nil {
		t.Fatal(err)
	}
	if err := s.ForgetRun(run); err != nil {
		t.Fatal(err)
	}
	if !s.hasRow(t, version) {
		t.Error("the settled run was forgotten")
	}
}

// TestFailedResumeLeavesAnotherOnesRun verifies a Resume that fails to decode a run leaves its row while another
// Resume has been handed the run by it, whether that one's dispatch waits or executes, and that the last of them
// to fail takes the row with it.
func TestFailedResumeLeavesAnotherOnesRun(t *testing.T) {
	for goes, stands := range map[string]bool{"waits": true, "executes": true, "fails": false, "fails, and one after them": false} {
		b := newBoltBackend(t)
		before, stop := b.newManager(map[string]int{"never": 0})
		start, _ := startedFSM(t, before, "waiting", nil, nil, nil)
		version, err := start(context.Background(), "order-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("never"))
		if err != nil {
			t.Fatal(err)
		}
		stop()

		after, _ := b.newManager(nil)
		s := after.store.(*boltStore)
		scan := func() Run {
			t.Helper()
			active, err := s.Active(context.Background(), fsmKey{typeName: "orderReq", action: "waiting"})
			if err != nil || len(active) != 1 {
				t.Fatalf("Active = %d runs, %v", len(active), err)
			}
			return Run{ID: "order-1", Action: "waiting", TypeName: "orderReq", Queue: "never", StartVersion: version}
		}
		fails, goesOn := scan(), scan()
		if goes == "executes" {
			if err := s.SetRunning(context.Background(), goesOn); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.ForgetRun(fails); err != nil {
			t.Fatal(err)
		}
		if !s.hasRow(t, version) {
			t.Errorf("the other Resume %s: its run was forgotten", goes)
		}
		if !stands {
			if err := s.ForgetRun(goesOn); err != nil {
				t.Fatal(err)
			}
		}
		if goes == "fails, and one after them" {
			if err := s.ForgetRun(scan()); err != nil {
				t.Fatal(err)
			}
		}
		if got := s.hasRow(t, version); got != stands {
			t.Errorf("the other Resume %s: the run has a row: %v", goes, got)
		}
	}
}

// TestStartEvictsOnlyFinishedRows verifies what a START makes of the rows of its resource: those of finished runs
// go, and the row of a settled run goes once its FINISH is recorded and not before, an entry that cannot be read
// being no word that it was.
func TestStartEvictsOnlyFinishedRows(t *testing.T) {
	ctx, s := context.Background(), boltStoreOf(t)
	begin := func(action string) Run {
		t.Helper()
		run := Run{ID: "order-1", StartVersion: ulid.Make(), Action: action, TypeName: "orderReq"}
		if _, err := s.Start(ctx, run, &fsmv1.StateEvent{
			Type: fsmv1.EventType_EVENT_TYPE_START, Id: run.ID, ResourceType: run.TypeName, Action: run.Action,
		}, &startRecord{Resource: []byte("{}"), Transitions: []string{"one", "done"}}); err != nil {
			t.Fatal(err)
		}
		return run
	}
	settled, unreadable := begin("settled"), begin("unreadable")
	for _, run := range []Run{settled, unreadable} {
		if _, err := s.takePending(run.StartVersion, RunErr{Err: halt(&CancelError{Reason: "operator"}), State: cancelBeforeExecState}); err != nil {
			t.Fatal(err)
		}
	}
	key, err := activeKey(unreadable)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.db.Update(func(tx *bbolt.Tx) error { return tx.Bucket(activeBucket).Put(key, []byte("\xff")) }); err != nil {
		t.Fatal(err)
	}
	has := func(run Run) bool { return s.hasRow(t, run.StartVersion) }

	begin("second")
	if !has(settled) || !has(unreadable) {
		t.Errorf("rows of runs that are not finished: settled %v, unreadable %v, want both", has(settled), has(unreadable))
	}
	if err := s.resettle(ctx, settled); err != nil {
		t.Fatal(err)
	}
	begin("third")
	if has(settled) {
		t.Error("the row of a finished run stands")
	}
}

// refuseFinish has the FINISH of a run refused until allow is called.
func refuseFinish(t *testing.T, s *boltStore, version ulid.ULID) (allow func()) {
	t.Helper()
	update := func(fn func(archive *bbolt.Bucket) error) {
		t.Helper()
		if err := s.db.Update(func(tx *bbolt.Tx) error { return fn(tx.Bucket(archiveBucket)) }); err != nil {
			t.Fatal(err)
		}
	}
	key := []byte(version.String())
	// A bucket is where its ARCHIVE entry would go.
	update(func(archive *bbolt.Bucket) error { _, err := archive.CreateBucket(key); return err })
	return func() {
		t.Helper()
		update(func(archive *bbolt.Bucket) error { return archive.DeleteBucket(key) })
	}
}

// spoilResources leaves no active run with a resource that a Resume can decode.
func spoilResources(t *testing.T, s *boltStore) {
	t.Helper()
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		activeB := tx.Bucket(activeBucket)
		entries := map[string][]byte{}
		if err := activeB.ForEach(func(k, v []byte) error {
			var ae fsmv1.ActiveEvent
			if err := proto.Unmarshal(v, &ae); err != nil {
				return err
			}
			ae.Resource = []byte("{")
			value, err := proto.Marshal(&ae)
			entries[string(k)] = value
			return err
		}); err != nil {
			return err
		}
		for k, v := range entries {
			if err := activeB.Put([]byte(k), v); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func (s *boltStore) hasRow(t *testing.T, version ulid.ULID) bool {
	t.Helper()
	row, err := runRow(s.memDB.Txn(false), version)
	if err != nil {
		t.Fatal(err)
	}
	return row.StartVersion == version
}

// dropRow leaves a run without a row, as it is after a restart.
func dropRow(t *testing.T, s *boltStore, run Run) {
	t.Helper()
	txn := s.memDB.Txn(true)
	defer txn.Abort()
	if err := txn.Delete(fsmTable, runSnapshot{Run: run}); err != nil {
		t.Fatal(err)
	}
	txn.Commit()
}
