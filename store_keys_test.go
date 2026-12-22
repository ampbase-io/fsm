package fsm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// TestBoltKeys_TellRunsApart builds the keys of every combination of awkward names. While no type or
// action holds the separator, no two runs share an ACTIVE key or an event prefix, whatever their ids.
func TestBoltKeys_TellRunsApart(t *testing.T) {
	versions := []ulid.ULID{ulid.Make(), ulid.Make()}
	zero := ulid.ULID{}.String()
	names := []string{"", "a", versions[0].String(), zero}
	ids := []string{""}
	for _, part := range []string{"#", "a", versions[0].String(), zero} {
		for _, id := range slices.Clone(ids) {
			ids = append(ids, id+part, part+id, "#"+id+part, id+part+"#", part+"#"+id)
		}
		slices.Sort(ids)
		ids = slices.Compact(ids)
	}

	// shared returns the names of two runs that have a key in common, if any two do.
	shared := func(types, actions, ids []string) (one, other string) {
		owners := map[string]string{}
		claim := func(key []byte, owner string) {
			if held, ok := owners[string(key)]; ok && held != owner {
				one, other = held, owner
			}
			owners[string(key)] = owner
		}
		for _, id := range ids {
			for _, action := range actions {
				for _, version := range versions {
					claim(eventPrefix(id, action, versionBytes(version)), fmt.Sprintf("events of %q %q %s", id, action, version))
				}
				for _, typeName := range types {
					for _, run := range []Run{{}, {StartVersion: versions[0], Queue: "q"}, {StartVersion: versions[1], Queue: "q"}} {
						run.TypeName, run.ID, run.Action = typeName, id, action
						key, err := activeKey(run)
						if err != nil {
							t.Fatal(err)
						}
						claim(append([]byte("ACTIVE/"), key...), fmt.Sprintf("active %q %q %q %s", typeName, id, action, run.StartVersion))
					}
				}
			}
		}
		return one, other
	}

	if one, other := shared(names, names, ids); one != "" {
		t.Errorf("one key for %s and %s", one, other)
	}
	// The search does find the collisions a separator makes.
	few := []string{"a", "b", "a#b", "b#a"}
	if one, _ := shared([]string{"a"}, few, few); one == "" {
		t.Error("no shared key found with a separator in an action")
	}
	if one, _ := shared(few, []string{"a"}, few); one == "" {
		t.Error("no shared key found with a separator in a type")
	}
}

type labeled[T any] struct{ Value T }

// TestSeparatorInAnFSMsName: BoltDB refuses an FSM it could not tell from another, and the object
// backend, which escapes every part of its keys, takes it.
func TestSeparatorInAnFSMsName(t *testing.T) { runBackends(t, testSeparatorInAnFSMsName) }

func testSeparatorInAnFSMsName(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()
	_, bolt := m.store.(*boltStore)
	pass := func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) { return nil, nil }

	_, _, action := m.Register[orderReq, orderResp]("b#c").
		Start("one", pass).End("done").Build(ctx)
	// A type's name holds the tags of a struct it was instantiated with.
	type tagged = labeled[struct {
		A int `json:"a#b"`
	}]
	_, _, typeName := m.Register[tagged, orderResp]("deploy").
		Start("one", func(context.Context, *Request[tagged, orderResp]) (*Response[orderResp], error) { return nil, nil }).
		End("done").Build(ctx)
	start, _, err := m.Register[orderReq, orderResp]("c").
		Start("one", pass).End("done").Build(ctx)
	if err != nil {
		t.Fatal(err)
	}

	for of, err := range map[string]error{"action": action, "type name": typeName} {
		if refused := err != nil && strings.Contains(err.Error(), "the "+of+` holds "#"`); refused != bolt {
			t.Errorf("a separator in the %s: %v, want it refused: %t", of, err, bolt)
		}
	}
	version, err := start(ctx, "a#b#", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("an id may hold the separator: %v", err)
	}
	if err := m.Wait(ctx, version); err != nil {
		t.Error(err)
	}
}

// TestBoltActiveKey_OfARefusedFSM: an unfinished run an earlier version stored, of an FSM that is now
// refused, stays where it is, and holds the one id whose key it has.
func TestBoltActiveKey_OfARefusedFSM(t *testing.T) {
	ctx := context.Background()
	b := newBoltBackend(t)
	m, stop := b.newManager(nil)
	old := Run{ID: "a", StartVersion: ulid.Make(), Action: "b#c", TypeName: "orderReq"}
	if _, err := m.store.Start(ctx, old, &fsmv1.StateEvent{
		Type: fsmv1.EventType_EVENT_TYPE_START, Id: old.ID, ResourceType: old.TypeName, Action: old.Action, State: "one",
	}, &startRecord{Transitions: []string{"one", "done"}}); err != nil {
		t.Fatal(err)
	}
	stop()

	m, _ = b.newManager(nil)
	pass := func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) { return nil, nil }
	start, resume, err := m.Register[orderReq, orderResp]("c").
		Start("one", pass).End("done").Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := resume(ctx); err != nil {
		t.Fatal(err)
	}
	var running *AlreadyRunningError
	if _, err := start(ctx, "a#b", NewRequest(&orderReq{}, &orderResp{})); !errors.As(err, &running) || running.Version != old.StartVersion {
		t.Errorf("start of the id whose key it has: %v, want it refused for run %s", err, old.StartVersion)
	}
	if _, err := start(ctx, "a", NewRequest(&orderReq{}, &orderResp{})); err != nil {
		t.Errorf("start of its own id under another action: %v", err)
	}
}
