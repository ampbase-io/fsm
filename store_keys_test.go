package fsm

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
)

// startEventKey is the key of run's START.
func startEventKey(t *testing.T, s *boltStore, run Run) string {
	t.Helper()
	var key string
	if err := s.db.View(func(tx *bbolt.Tx) error {
		k, _ := tx.Bucket(eventsBucket).Cursor().Seek([]byte(run.ID + "#" + run.Action + "#" + run.StartVersion.String() + "#"))
		key = string(k)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return key
}

// nestedIDs are resource ids that put another run's events among those of the run whose START is at
// startKey: right after it.
func nestedIDs(startKey string) map[string]string {
	return map[string]string{
		"the START's key":              startKey,
		"the START's key and a part":   startKey + "#x",
		"the START's key and a letter": startKey + "x",
	}
}

// TestBoltArchive_LeavesRunsNamedAfterAnother archives a run while another, whose resource id begins
// with the key of the first one's START event, is active: its events sort between the first run's
// START and FINISH, and are not the first run's.
func TestBoltArchive_LeavesRunsNamedAfterAnother(t *testing.T) {
	for _, name := range []string{"the START's key", "the START's key and a part", "the START's key and a letter"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := boltStoreOf(t)
			finished := mustFinishBoltRun(t, s, "archived")
			live := startBoltRun(t, s, nestedIDs(startEventKey(t, s, finished))[name])
			own := finished.ID + "#" + finished.Action + "#" + finished.StartVersion.String() + "#"
			if n := bucketKeys(t, s, eventsBucket, own); n != 4 {
				t.Fatalf("%d events under the finished run's prefix, want its 3 and the live run's", n)
			}

			s.runArchive(ctx)

			if n := bucketKeys(t, s, eventsBucket, live.ID+"#"+live.Action+"#"+live.StartVersion.String()+"#"); n != 1 {
				t.Errorf("the live run has %d events, want 1", n)
			}
			if n := bucketKeys(t, s, eventsBucket, own); n != 1 {
				t.Errorf("%d events under the finished run's prefix, want the live run's alone", n)
			}
			if n := bucketKeys(t, s, archiveBucket, finished.StartVersion.String()); n != 0 {
				t.Errorf("%d archive entries, want the finished run archived", n)
			}
			assertHistory(t, s, finished)
		})
	}
}

// TestBoltResume_FoldsItsOwnEventsAlone reads back a run that has recorded no progress while another
// named after it has completed a transition: taken for the first run's, that COMPLETE would have it
// skip work it never did.
func TestBoltResume_FoldsItsOwnEventsAlone(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	run := startBoltRun(t, s, "resumed")
	for name, id := range nestedIDs(startEventKey(t, s, run)) {
		other := startBoltRun(t, s, id)
		if _, err := s.Append(ctx, other, &fsmv1.StateEvent{
			Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: other.ID, ResourceType: other.TypeName, Action: other.Action,
			State: "created", Response: []byte(name),
		}); err != nil {
			t.Fatal(err)
		}
	}

	active, err := s.Active(ctx, fsmKey{typeName: run.TypeName, action: run.Action})
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 4 {
		t.Fatalf("%d active runs, want 4", len(active))
	}
	for _, a := range active {
		var want []string
		if a.version != run.StartVersion {
			want = []string{"created"}
		}
		if !slices.Equal(a.completedTransitions, want) {
			t.Errorf("run of %q resumes with %q completed and response %q, want %q", a.active.GetResourceId(), a.completedTransitions, a.response, want)
		}
	}
}

// TestBoltActiveKey_SharedBySeparator pins a known gap: the ACTIVE key joins type, id and action, so
// id "a#b" with action "c" and id "a" with action "b#c" have one key. The second start is refused as
// if the first were its own; nothing of the first run changes.
func TestBoltActiveKey_SharedBySeparator(t *testing.T) {
	ctx := context.Background()
	s := boltStoreOf(t)
	start := func(id, action string) (Run, error) {
		run := Run{ID: id, StartVersion: ulid.Make(), Action: action, TypeName: "orderReq"}
		_, err := s.Start(ctx, run, &fsmv1.StateEvent{
			Type: fsmv1.EventType_EVENT_TYPE_START, Id: id, ResourceType: run.TypeName, Action: action, State: "created",
		}, &startRecord{Transitions: []string{"created", "done"}})
		return run, err
	}
	first, err := start("a#b", "c")
	if err != nil {
		t.Fatal(err)
	}
	before := contents(t, s.db)

	_, err = start("a", "b#c")
	var running *AlreadyRunningError
	if !errors.As(err, &running) || running.Version != first.StartVersion {
		t.Fatalf("start: %v, want it refused for run %s", err, first.StartVersion)
	}
	if after := contents(t, s.db); !maps.Equal(before, after) {
		t.Error("the refused start changed what is stored")
	}
	if active, err := s.Active(ctx, fsmKey{typeName: "orderReq", action: "b#c"}); err != nil || len(active) != 0 {
		t.Errorf("active under the refused run's action: %d, %v, want none", len(active), err)
	}
}
