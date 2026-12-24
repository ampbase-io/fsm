package fsm

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

// TestRestartAppliesTheCancel verifies BoltDB keeps a cancel of a running run across a crash: the resume
// applies it before another transition runs. The cancel reaches the run's context only after the crash
// here, so its record is all the resume has. TestTakeoverAppliesTheCancel is the object backend's.
func TestRestartAppliesTheCancel(t *testing.T) {
	for unrecorded, canceled := range map[string]bool{ // the event the run crashes before: whether a cancel then is in time
		"COMPLETE first":   true,
		"COMPLETE stage 2": true,
		"COMPLETE last":    true,
		"FINISH done":      false,
	} {
		t.Run(unrecorded, func(t *testing.T) {
			b := newBoltBackend(t)
			before, stop := b.newManager(nil)
			reached := make(chan struct{})
			reach := sync.OnceFunc(func() { close(reached) })
			faultAppends(before).set(func(event *fsmv1.StateEvent) error {
				if eventName(event) != unrecorded {
					return nil
				}
				reach()
				return errStorageDown
			}, nil)
			start, _, _ := stagedFSM(t, before, &steps{})
			version := startStaged(t, start)
			within(t, reached, 5*time.Second, unrecorded)
			for _, reason := range []string{"operator", "another"} { // the first stands
				if _, err := before.store.requestCancel(context.Background(), version, &CancelError{Reason: reason}); err != nil {
					t.Fatal(err)
				}
			}
			stop()

			after, _ := b.newManager(nil)
			faultAppends(after)
			ran := &steps{}
			_, resume, _ := stagedFSM(t, after, ran)
			if err := resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			err := waitFor(after, version)
			if canceled {
				mustCancelError(t, err, "operator", "Wait")
			} else if err != nil {
				t.Errorf("Wait = %v, want the run's own outcome", err)
			}
			if got, want := ran.all(), []string{"finalizer"}; !slices.Equal(got, want) {
				t.Errorf("ran %q after the restart, want %q", got, want)
			}
		})
	}
}

// TestCancelMeetsAWaitingDispatch verifies a cancel of a resumed run that waits for a slot is applied when
// it gets one, though the dispatch was made before the cancel. A run canceled before the restart, in its
// first transition and with nothing recorded of that, is no run that never started: its entry says so, and
// a second cancel neither settles it nor replaces the first.
func TestCancelMeetsAWaitingDispatch(t *testing.T) {
	for name, tc := range map[string]struct {
		unrecorded string   // the event the run crashes before
		cancels    []string // before the restart
		again      string   // while the resumed run waits
	}{
		"canceled while it waits":                 {unrecorded: "CANCEL second", again: "operator"},
		"canceled in its first transition, twice": {unrecorded: "COMPLETE first", cancels: []string{"operator"}, again: "another"},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBoltBackend(t)
			before, stop := b.newManager(map[string]int{"q": 1})
			faults := faultAppends(before)
			faults.set(named(tc.unrecorded, errStorageDown), nil)
			first, second := make(chan struct{}, 1), make(chan struct{}, 1)
			start, _ := startedFSM(t, before, "waiting", first, second, make(chan RunErr, 1))
			version, err := start(context.Background(), "waiting-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
			if err != nil {
				t.Fatal(err)
			}
			within(t, first, 5*time.Second, "the first transition")
			if tc.unrecorded != "COMPLETE first" {
				within(t, second, 5*time.Second, "the second transition")
			}
			for _, reason := range tc.cancels {
				if _, err := before.store.requestCancel(context.Background(), version, &CancelError{Reason: reason}); err != nil {
					t.Fatal(err)
				}
			}
			stop()

			after, _ := b.newManager(map[string]int{"q": 1})
			holding := make(chan struct{}, 1)
			hold, _ := startedFSM(t, after, "holds-the-slot", make(chan struct{}, 1), holding, make(chan RunErr, 1))
			holder, err := hold(context.Background(), "holder-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("q"))
			if err != nil {
				t.Fatal(err)
			}
			within(t, holding, 5*time.Second, "the run that holds the slot")
			finalized := make(chan RunErr, 1)
			first, second = make(chan struct{}, 1), make(chan struct{}, 1)
			_, resume := startedFSM(t, after, "waiting", first, second, finalized)
			if err := resume(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := after.Cancel(context.Background(), version, tc.again); err != nil {
				t.Fatalf("Cancel of the waiting run = %v", err)
			}
			if err := after.Cancel(context.Background(), holder, "make room"); err != nil {
				t.Fatalf("Cancel of the holder = %v", err)
			}
			mustCancelError(t, waitFor(after, version), "operator", "Wait")
			mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizers").Err, "operator", "the finalizers")
			if !noSignal(first) || !noSignal(second) {
				t.Error("a transition ran after the cancel")
			}
		})
	}
}

// TestFirstCancelStands verifies a second cancel ends the run's context with the first one's cause. The first
// is recorded and its caller has yet to end the context, as between two concurrent calls. A resume would
// report the recorded cause, so the live run does too. On the object backend that costs the second one a GET.
func TestFirstCancelStands(t *testing.T) {
	bucket := fake.NewS3(t)
	wire := newFormatWire(bucket)
	object := &ObjectStorageConfig{Bucket: bucket.Bucket(), Client: wire.client()}
	quietLeases(object)
	for name, cfg := range map[string]Config{
		"bolt":   {DBPath: t.TempDir()},
		"object": {ObjectStorage: object, NodeID: "node-1"},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { m.Shutdown(5 * time.Second) })
			second, finalized := make(chan struct{}, 1), make(chan RunErr, 1)
			start, _ := startedFSM(t, m, "twice", make(chan struct{}, 1), second, finalized)
			version, err := start(context.Background(), "twice-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatal(err)
			}
			within(t, second, 5*time.Second, "the second transition")
			if _, err := m.store.requestCancel(context.Background(), version, &CancelError{Reason: "operator"}); err != nil {
				t.Fatal(err)
			}
			read := func() int { return 0 }
			if s, ok := m.store.(*objectStore); ok {
				read = func() int { return count(wire.requests(), "GET "+s.cancelKey(version)) }
			}
			if n := read(); n != 0 {
				t.Errorf("the first cancel read the sentinel %d times", n)
			}
			if err := m.Cancel(context.Background(), version, "another"); err != nil {
				t.Fatalf("Cancel = %v", err)
			}
			if n := read(); name == "object" && n != 1 {
				t.Errorf("the second cancel read the sentinel %d times, want 1", n)
			}
			mustCancelError(t, within(t, finalized, 5*time.Second, "the finalizers").Err, "operator", "the finalizers")
			mustCancelError(t, waitFor(m, version), "operator", "Wait")
		})
	}
}

// TestSecondCancelDoesNotWaitForAStalledRead verifies a second cancel ends the run though the read of the
// first one's cause gets no answer: it may be there to release a run that waits for that very read.
func TestSecondCancelDoesNotWaitForAStalledRead(t *testing.T) {
	bucket := fake.NewS3(t)
	wire := newFormatWire(bucket)
	cfg := &ObjectStorageConfig{Bucket: bucket.Bucket(), Client: wire.client()}
	quietLeases(cfg)
	m, err := New(Config{ObjectStorage: cfg, NodeID: "node-1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Shutdown(5 * time.Second) })
	second := make(chan struct{}, 1)
	start, _ := startedFSM(t, m, "stalled", make(chan struct{}, 1), second, make(chan RunErr, 1))
	version, err := start(context.Background(), "stalled-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, second, 5*time.Second, "the second transition")
	if _, err := m.store.requestCancel(context.Background(), version, &CancelError{Reason: "operator"}); err != nil {
		t.Fatal(err)
	}
	wire.on("GET "+m.store.(*objectStore).cancelKey(version), 1, func(req *http.Request, _ sender) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	answered := make(chan error, 1)
	go func() { answered <- m.Cancel(context.Background(), version, "another") }()
	if err := within(t, answered, 5*time.Second, "the second cancel"); err != nil {
		t.Errorf("Cancel = %v", err)
	}
	mustCancelError(t, waitFor(m, version), "another", "Wait")
}

// TestCancelThatIsNotRecordedIsRefused verifies Cancel answers the error of a BoltDB file that takes no
// write, and leaves the run executing: nil would promise what a crash then loses.
func TestCancelThatIsNotRecordedIsRefused(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	second := make(chan struct{}, 1)
	start, _ := startedFSM(t, m, "unrecorded", make(chan struct{}, 1), second, make(chan RunErr, 1))
	version, err := start(context.Background(), "unrecorded-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, second, 5*time.Second, "the second transition")
	s := m.store.(*boltStore)
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		key, err := activeKey(Run{ID: "unrecorded-1", Action: "unrecorded", TypeName: "orderReq", StartVersion: version})
		if err != nil {
			return err
		}
		return tx.Bucket(activeBucket).Put(key, []byte("\xff"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.Cancel(context.Background(), version, "operator"); err == nil {
		t.Error("Cancel = nil for a cancel that was not recorded")
	}
	if _, executing := m.executing(version); !executing {
		t.Error("the run was canceled")
	}
}

// TestUnstartedCancelIsSettledOrRefused verifies the cancel of a BoltDB run that never started leaves
// nothing half done when its FINISH is not recorded: Cancel answers the error, asked again it settles the
// run, and a restart meanwhile finds a run
// that was not canceled, since one that was would wait out its delay and then run finalizers.
func TestUnstartedCancelIsSettledOrRefused(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	start, _ := startedFSM(t, m, "delayed", make(chan struct{}, 1), make(chan struct{}, 1), make(chan RunErr, 1))
	version, err := start(context.Background(), "delayed-1", NewRequest(&orderReq{}, &orderResp{}), WithDelayedStart(time.Now().Add(time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	s := m.store.(*boltStore)
	run := Run{ID: "delayed-1", Action: "delayed", TypeName: "orderReq", StartVersion: version}
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.Bucket(archiveBucket).CreateBucket([]byte(version.String())) // so its FINISH is refused
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.Cancel(context.Background(), version, "operator"); err == nil {
		t.Error("Cancel = nil for a run that was not settled")
	}
	if canceled, err := s.recordedCancel(context.Background(), run); err != nil || canceled != nil {
		t.Errorf("recorded cancel %v, %v, want none", canceled, err)
	}

	if err := s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(archiveBucket).DeleteBucket([]byte(version.String()))
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.Cancel(context.Background(), version, "another"); err != nil {
		t.Errorf("Cancel, asked again = %v", err)
	}
	if live, err := s.active(run); err != nil || live {
		t.Errorf("active: %v, %v, want the run finished", live, err)
	}
	if err := m.Cancel(context.Background(), version, "late"); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("Cancel of the finished run = %v", err)
	}
}

// TestFailedResumeLeavesTheExecutingRun verifies a second Resume that cannot decode a run which is
// executing leaves its row, by which Cancel and Wait know it.
func TestFailedResumeLeavesTheExecutingRun(t *testing.T) {
	m, _ := newBoltBackend(t).newManager(nil)
	running := make(chan context.Context, 1)
	start, resume, err := m.Register[orderReq, orderResp]("undecodable").
		Start("work", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			running <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		}).
		End("done").
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	version, err := start(context.Background(), "undecodable-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, running, 5*time.Second, "the run")
	run := Run{ID: "undecodable-1", Action: "undecodable", TypeName: "orderReq", StartVersion: version}
	if err := m.store.(*boltStore).db.Update(func(tx *bbolt.Tx) error {
		ae, err := activeEntry(tx, run)
		if err != nil {
			return err
		}
		ae.Resource = []byte("{")
		value, err := proto.Marshal(ae)
		if err != nil {
			return err
		}
		key, err := activeKey(run)
		if err != nil {
			return err
		}
		return tx.Bucket(activeBucket).Put(key, value)
	}); err != nil {
		t.Fatal(err)
	}
	if err := resume(context.Background()); err == nil {
		t.Fatal("Resume = nil for a run it cannot decode")
	}
	if err := m.Cancel(context.Background(), version, "operator"); err != nil {
		t.Errorf("Cancel = %v", err)
	}
	mustCancelError(t, waitFor(m, version), "operator", "Wait")
}
