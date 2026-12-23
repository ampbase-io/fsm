package fsm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

// TestRunsNewest: a limit takes the newest runs of an id over every type and action, unfinished
// runs among them by when they started, each once and oldest first. Finished runs enough to fill the
// limit do not hide an unfinished one that is newer.
func TestRunsNewest(t *testing.T) { runBackends(t, testRunsNewest) }

func testRunsNewest(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	entered, block := make(chan struct{}, 3), make(chan struct{})
	defer close(block)
	holdFirst := blockingFSM(t, m, "hold-first", entered, block)
	holdLater := blockingFSM(t, m, "hold-later", entered, block)
	holdLast := blockingFSM(t, m, "hold-last", entered, block)
	order, _, err := m.Register[orderReq, orderResp]("order").
		Start("created", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) { return nil, nil }).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	gadget, _, err := m.Register[gadgetReq, gadgetResp]("gadget").
		Start("created", func(context.Context, *Request[gadgetReq, gadgetResp]) (*Response[gadgetResp], error) { return nil, nil }).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	var want []ulid.ULID
	started := func(version ulid.ULID, err error) ulid.ULID {
		t.Helper()
		if err != nil {
			t.Fatalf("START: %v", err)
		}
		want = append(want, version)
		// Versions of one millisecond are in no order.
		time.Sleep(2 * time.Millisecond)
		return version
	}
	finished := func(version ulid.ULID, err error) {
		t.Helper()
		if err := m.Wait(ctx, started(version, err)); err != nil {
			t.Fatalf("Wait: %v", err)
		}
	}
	const id = "newest-1"
	first := started(holdFirst(ctx, id, NewRequest(&orderReq{}, &orderResp{})))
	finished(order(ctx, id, NewRequest(&orderReq{}, &orderResp{})))
	finished(gadget(ctx, id, NewRequest(&gadgetReq{}, &gadgetResp{})))
	finished(order(ctx, id, NewRequest(&orderReq{}, &orderResp{})))
	later := started(holdLater(ctx, id, NewRequest(&orderReq{}, &orderResp{})))
	finished(gadget(ctx, id, NewRequest(&gadgetReq{}, &gadgetResp{})))
	last := started(holdLast(ctx, id, NewRequest(&orderReq{}, &orderResp{})))
	finished(order(ctx, "newest-2", NewRequest(&orderReq{}, &orderResp{})))
	want = want[:7]

	// What the limits below are about: the finished runs of the order type fill a limit of one or
	// two, and unfinished runs of that type are newer.
	eventually(t, 5*time.Second, func() bool {
		active, err := m.Active(ctx, id)
		if err != nil || len(active) != 3 {
			return false
		}
		for key := range active {
			if key.Version != first && key.Version != later && key.Version != last {
				return false
			}
		}
		return true
	}, "want exactly the three held runs unfinished")

	admin := &adminServer{m: m}
	overRPC := func(newest uint32) []ulid.ULID {
		t.Helper()
		resp, err := admin.Runs(ctx, connect.NewRequest(&fsmv1.RunsRequest{Id: id, Newest: newest}))
		if err != nil {
			t.Fatalf("Runs RPC for the newest %d: %v", newest, err)
		}
		var versions []ulid.ULID
		for _, v := range resp.Msg.GetVersions() {
			versions = append(versions, ulid.MustParse(v))
		}
		return versions
	}

	if got, err := m.Runs(ctx, id); err != nil || !slices.Equal(got, want) {
		t.Errorf("Runs = %v, %v; want %v", got, err, want)
	}
	if got := overRPC(0); !slices.Equal(got, want) {
		t.Errorf("Runs RPC with no limit = %v, want %v", got, want)
	}
	for n := 1; n <= len(want)+1; n++ {
		newest := want[max(0, len(want)-n):]
		if got, err := m.Runs(ctx, id, WithNewest(n)); err != nil || !slices.Equal(got, newest) {
			t.Errorf("the newest %d = %v, %v; want %v", n, got, err, newest)
		}
		if got := overRPC(uint32(n)); !slices.Equal(got, newest) {
			t.Errorf("the newest %d over RPC = %v, want %v", n, got, newest)
		}
	}
	for _, n := range []int{0, -1} {
		if got, err := m.Runs(ctx, id, WithNewest(n)); err == nil {
			t.Errorf("the newest %d = %v and no error", n, got)
		}
	}
}

// TestNewestRunIsUnfinished: the object store's own answer has the unfinished run in it when the
// entries alone fill the limit, and drops the oldest finished run for it.
func TestNewestRunIsUnfinished(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	entries := storedEntries(t, h.s3, s, "live-1", 3)
	run := startRun(t, s, "live-1")

	all := append(entries, run.StartVersion)
	for n := 1; n <= len(all); n++ {
		want := all[len(all)-n:]
		if got, err := s.Runs(context.Background(), run.TypeName, run.ID, n); err != nil || !slices.Equal(got, want) {
			t.Errorf("the newest %d = %v, %v; want %v", n, got, err, want)
		}
	}
}

// TestRunsKeepsIDsApart: an id or an action with BoltDB's key separator in it does not put a run
// under another id, where it would take a place among that id's newest.
func TestRunsKeepsIDsApart(t *testing.T) { runBackends(t, testRunsKeepsIDsApart) }

func testRunsKeepsIDsApart(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	echoFSM(t, m, "act")
	echoFSM(t, m, "b#act")
	admin := &adminServer{m: m}

	// The last two have the same key on BoltDB, but for their versions.
	runs := map[string][]ulid.ULID{}
	for _, run := range []struct{ id, action string }{{"a", "act"}, {"a", "b#act"}, {"a#b", "act"}} {
		resp, err := admin.Start(ctx, startReq(t, run.action, run.id, ""))
		if err != nil {
			t.Fatalf("START of %s: %v", run.id, err)
		}
		version := ulid.MustParse(resp.Msg.GetVersion())
		if err := m.Wait(ctx, version); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		runs[run.id] = append(runs[run.id], version)
		time.Sleep(2 * time.Millisecond)
	}

	for id, want := range runs {
		if got, err := m.Runs(ctx, id); err != nil || !slices.Equal(got, want) {
			t.Errorf("Runs(%s) = %v, %v; want %v", id, got, err, want)
		}
		last := want[len(want)-1:]
		if got, err := m.Runs(ctx, id, WithNewest(1)); err != nil || !slices.Equal(got, last) {
			t.Errorf("the newest run of %s = %v, %v; want %v", id, got, err, last)
		}
	}
}

// TestBoltRunsReturnsAKeyItCannotRead: a damaged event key is an error, not a run left out or one that
// never was. Where the key does not say where its id ends, an event of some other run is no answer.
func TestBoltRunsReturnsAKeyItCannotRead(t *testing.T) {
	version, unreadable := ulid.Make().String(), []byte("\xff\xff")
	event := func(id, action string) []byte {
		body, err := proto.Marshal(&fsmv1.StateEvent{Id: id, Action: action})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for name, stored := range map[string]struct {
		key   string
		event []byte
	}{
		"no version":                        {"bad-1#act#" + strings.Repeat("!", 26) + "#" + version, unreadable},
		"no event version":                  {"bad-1#act#" + version + "#" + strings.Repeat("!", 26), event("bad-1", "act")},
		"empty event version":               {"bad-1#act#" + version + "#", event("bad-1", "act")},
		"short event version":               {"bad-1#act#" + version + "#" + version[1:], event("bad-1", "act")},
		"no event version, separator in id": {"bad-1#x#act#" + version + "#" + strings.Repeat("!", 26), event("bad-1#x", "act")},
		"too few parts":                     {"bad-1#" + version + "#" + version, unreadable},
		"unreadable body":                   {"bad-1#x#act#" + version + "#" + version, unreadable},
		"another action's event":            {"bad-1#x#act#" + version + "#" + version, event("bad-1", "act")},
		"another id's event":                {"bad-1#x#act#" + version + "#" + version, event("bad-2", "x#act")},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := New(Config{DBPath: filepath.Join(t.TempDir(), "fsm")})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			t.Cleanup(func() { m.Shutdown(time.Second) })
			s := m.store.(*boltStore)
			if err := s.db.Update(func(tx *bbolt.Tx) error {
				return tx.Bucket(eventsBucket).Put([]byte(stored.key), stored.event)
			}); err != nil {
				t.Fatalf("storing the key: %v", err)
			}
			if got, err := s.Runs(context.Background(), "orderReq", "bad-1", 0); err == nil {
				t.Errorf("Runs = %v and no error", got)
			}
		})
	}
}

// storedEntries seeds n finished runs' entries under one id and returns their versions, oldest
// first.
func storedEntries(t *testing.T, f *fake.S3, s *objectStore, id string, n int) []ulid.ULID {
	t.Helper()
	versions := make([]ulid.ULID, n)
	for i := range versions {
		versions[i] = testULID(t, uint64(1_700_000_000_000+i))
		seed(t, f, s.runEntryKey("orderReq", id, "deploy", versions[i]), nil)
	}
	return versions
}

// TestRunsNewestRequests: a limit costs the pages its entries fill and no more, and is still met
// when storage's pages are shorter than what was asked for.
func TestRunsNewestRequests(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		entries, pageSize, newest int

		maxKeys string
		lists   int
	}{
		{entries: 1002, newest: 1, maxKeys: " max-keys=1", lists: 1},
		{entries: 1002, newest: 1000, maxKeys: " max-keys=1000", lists: 1},
		{entries: 1002, newest: 1001, maxKeys: " max-keys=1000", lists: 2},
		{entries: 1002, newest: 0, lists: 2},
		{entries: 5, pageSize: 2, newest: 3, maxKeys: " max-keys=3", lists: 2},
		{entries: 5, newest: 9, maxKeys: " max-keys=9", lists: 1},
		{entries: 0, newest: 9, maxKeys: " max-keys=9", lists: 1},
	} {
		t.Run(fmt.Sprintf("%d of %d in pages of %d", tc.newest, tc.entries, tc.pageSize), func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			h.s3.PageSize = tc.pageSize
			s, wire := h.wiredStore("node-a")
			versions := storedEntries(t, h.s3, s, "many-1", tc.entries)
			m := &Manager{store: s, fsms: map[fsmKey]*fsm{deployKey: {typeName: deployKey.typeName, action: deployKey.action}}}
			want := versions
			var opts []RunsOptionsFn
			if tc.newest > 0 {
				opts = append(opts, WithNewest(tc.newest))
				want = versions[max(0, len(versions)-tc.newest):]
			}

			sent := len(wire.requests())
			got, err := m.Runs(context.Background(), "many-1", opts...)
			if err != nil || !slices.Equal(got, want) {
				t.Errorf("Runs returned %d versions, %v; want the newest %d", len(got), err, len(want))
			}
			requests := append([]string{"LIST " + s.lockResourcePrefix("orderReq", "many-1")},
				slices.Repeat([]string{"LIST " + s.runEntryPrefix("orderReq", "many-1") + tc.maxKeys}, tc.lists)...)
			if got := wire.since(sent); !slices.Equal(got, requests) {
				t.Errorf("sent %q, want %q", got, requests)
			}
		})
	}
}

// TestNewestRunFinishesBetweenListings: a run that is only a lock at the first listing and only an
// entry by the second is the newest, ahead of runs that finished before it.
func TestNewestRunFinishesBetweenListings(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	owner := h.store("owner", 10*time.Second)
	s, wire := h.wiredStore("reader")
	storedEntries(t, h.s3, s, "between-1", 3)
	run := startRun(t, owner, "between-1")

	wire.on("LIST "+s.lockResourcePrefix(run.TypeName, run.ID), 1, func(req *http.Request, send sender) (*http.Response, error) {
		resp, err := send(req)
		finishRun(t, owner, run)
		return resp, err
	})
	got, err := s.Runs(context.Background(), run.TypeName, run.ID, 1)
	if err != nil || !slices.Equal(got, []ulid.ULID{run.StartVersion}) {
		t.Errorf("the newest run = %v, %v; want %v", got, err, run.StartVersion)
	}
}

// TestRunsNewestUnusableAnswers: entries out of order, or a page that fails after another gave some
// of what was asked for, are an error rather than a shorter or an older answer.
func TestRunsNewestUnusableAnswers(t *testing.T) {
	t.Parallel()
	page := func(token string, keys ...string) string {
		body := fmt.Sprintf("<ListBucketResult><IsTruncated>%t</IsTruncated><KeyCount>%d</KeyCount>", token != "", len(keys))
		if token != "" {
			body += "<NextContinuationToken>" + token + "</NextContinuationToken>"
		}
		for _, key := range keys {
			body += "<Contents><Key>" + key + "</Key></Contents>"
		}
		return body + "</ListBucketResult>"
	}
	names := newLeaseHarness(t).store("names", 10*time.Second)
	older := names.runEntryKey("orderReq", "odd-1", "deploy", testULID(t, 1_700_000_000_000))
	newer := names.runEntryKey("orderReq", "odd-1", "deploy", testULID(t, 1_700_000_000_001))
	newest := names.runEntryKey("orderReq", "odd-1", "deploy", testULID(t, 1_700_000_000_002))

	for _, tc := range []struct {
		name  string
		pages []func(*http.Request, sender) (*http.Response, error)
		// stored is whether a stored record is at fault, rather than the answer.
		stored bool
	}{
		{"out of order on a page", []func(*http.Request, sender) (*http.Response, error){answers(http.StatusOK, page("", older, newer))}, false},
		{"out of order across pages", []func(*http.Request, sender) (*http.Response, error){answers(http.StatusOK, page("next", older)), answers(http.StatusOK, page("", newer))}, false},
		{"out of order past the limit", []func(*http.Request, sender) (*http.Response, error){answers(http.StatusOK, page("next", newest)), answers(http.StatusOK, page("", older, newer))}, false},
		{"malformed past the limit", []func(*http.Request, sender) (*http.Response, error){answers(http.StatusOK, page("next", newest)), answers(http.StatusOK, page("", older, older+"/x"))}, true},
		{"one key twice", []func(*http.Request, sender) (*http.Response, error){answers(http.StatusOK, page("next", newer)), answers(http.StatusOK, page("", newer))}, false},
		{"second page refused", []func(*http.Request, sender) (*http.Response, error){answers(http.StatusOK, page("next", newer)), answers(http.StatusForbidden, "")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, wire, reader := newLeaseHarness(t).countedStore("node-a")
			list := "LIST " + s.runEntryPrefix("orderReq", "odd-1") + " max-keys=2"
			for i, answer := range tc.pages {
				wire.on(list, i+1, answer)
			}
			if got, err := s.Runs(context.Background(), "orderReq", "odd-1", 2); err == nil {
				t.Errorf("Runs = %v and no error", got)
			}
			if sent := wire.requests(); !slices.Contains(sent, list) {
				t.Errorf("never sent %q: %q", list, sent)
			}
			// A page out of order is storage's answer, and nothing stored is at fault.
			if n := counterValue(t, collect(t, reader), "fsm.object_storage.violations", "fsm.violation", "resource_entry"); (n != 0) != tc.stored {
				t.Errorf("%d violations counted; a stored record is at fault: %t", n, tc.stored)
			}
		})
	}
}

// TestRunsRefusesAnEntryNoRunWrites: a run has one resource entry. Two of one run would each take a
// place in the limit, and one answer would be short by a run that exists, so the query fails, and
// says so to an operator like any stored record the library does not write.
func TestRunsRefusesAnEntryNoRunWrites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// damage is the key stored beside the two runs' own entries.
		damage           func(*objectStore, ulid.ULID) string
		newest, pageSize int
	}{
		{name: "one run under two actions", newest: 2, damage: secondAction},
		{name: "one run under two actions, no limit", damage: secondAction},
		{name: "one run under two actions on two pages", newest: 2, pageSize: 1, damage: secondAction},
		{name: "no run's key", newest: 2, damage: func(s *objectStore, run ulid.ULID) string {
			return s.runEntryKey("orderReq", "twice-1", "deploy", run) + "/x"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			h.s3.PageSize = tc.pageSize
			s, wire, reader := h.countedStore("node-a")
			runs := storedEntries(t, h.s3, s, "twice-1", 2)
			seed(t, h.s3, tc.damage(s, runs[1]), nil)

			sent := len(wire.requests())
			if got, err := s.Runs(context.Background(), "orderReq", "twice-1", tc.newest); !errors.Is(err, errEntryUnusable) {
				t.Errorf("Runs = %v, %v; want the entry refused", got, err)
			}
			if n := countRequests(wire.since(sent)); n.puts+n.deletes != 0 {
				t.Errorf("the query wrote: %q", wire.since(sent))
			}
			if n := counterValue(t, collect(t, reader), "fsm.object_storage.violations", "fsm.violation", "resource_entry"); n != 1 {
				t.Errorf("%d violations counted, want 1", n)
			}
		})
	}
}

func secondAction(s *objectStore, run ulid.ULID) string {
	return s.runEntryKey("orderReq", "twice-1", "destroy", run)
}
