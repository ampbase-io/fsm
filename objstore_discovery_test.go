package fsm

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// wiredStore is a node of the harness whose requests are recorded, and can be faulted, by name.
func (h *leaseHarness) wiredStore(nodeID string) (*objectStore, *formatWire) {
	h.t.Helper()
	wire := newFormatWire(h.s3)
	return h.storeWith(nodeID, 10*time.Second, wire.client()), wire
}

// startChild starts a run of a resource under parent, or under none when parent is zero.
func startChild(t *testing.T, s *objectStore, id string, parent ulid.ULID) Run {
	t.Helper()
	run := Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: parent}
	if err := appendStarted(s, &run); err != nil {
		t.Fatalf("failed to start %s: %v", id, err)
	}
	return run
}

// steal moves the run's lease to another node, so its owner's next append is refused at the CAS.
func steal(t *testing.T, s *objectStore, run Run) {
	t.Helper()
	if _, err := s.casManifest(context.Background(), run.StartVersion, func(m *fsmv1.RunManifest) error {
		m.OwnerNode, m.LeaseEpoch = "thief", m.LeaseEpoch+1
		return nil
	}); err != nil {
		t.Fatalf("failed to steal the lease: %v", err)
	}
}

// since is the requests the wire has sent after the first n.
func (w *formatWire) since(n int) []string { return w.requests()[n:] }

func countRequests(sent []string) (n requests) {
	for _, request := range sent {
		switch method, _, _ := strings.Cut(request, " "); method {
		case http.MethodPut:
			n.puts++
		case http.MethodGet:
			n.gets++
		case http.MethodDelete:
			n.deletes++
		default:
			n.lists++
		}
	}
	return n
}

// query is one read of run state, what it lists, and the objects it then resolves.
type query struct {
	name  string
	lists []string
	gets  []string
	call  func(context.Context) ([]ulid.ULID, error)
}

// queries is every query of the store that lists, asked about the resource and the parent of one
// live run.
func queries(s *objectStore, live Run) []query {
	var (
		locksOf  = "LIST " + s.lockResourcePrefix(live.TypeName, live.ID)
		links    = "LIST " + s.childPrefix(live.Parent)
		entries  = "LIST " + s.runEntryPrefix(live.TypeName, live.ID)
		lock     = "GET " + s.lockKey(live)
		manifest = "GET " + s.manifestKey(live.StartVersion)
		both     = []string{lock, manifest}
	)
	return []query{
		{name: "ActiveRuns", lists: []string{locksOf}, gets: both, call: func(ctx context.Context) (versions []ulid.ULID, err error) {
			active, err := s.ActiveRuns(ctx, live.TypeName, live.ID)
			for key := range active {
				versions = append(versions, key.Version)
			}
			return versions, err
		}},
		{name: "Active", lists: []string{"LIST " + s.lockPrefix(live.TypeName)}, gets: both, call: func(ctx context.Context) (versions []ulid.ULID, err error) {
			active, err := s.Active(ctx, deployKey)
			for _, resource := range active {
				versions = append(versions, resource.version)
			}
			return versions, err
		}},
		{name: "ListActive", lists: []string{"LIST " + s.locksPrefix()}, gets: both, call: func(ctx context.Context) (versions []ulid.ULID, err error) {
			active, err := s.ListActive(ctx)
			for _, snapshot := range active {
				versions = append(versions, snapshot.StartVersion)
			}
			return versions, err
		}},
		{name: "Runs", lists: []string{locksOf, entries}, gets: both, call: func(ctx context.Context) ([]ulid.ULID, error) {
			return s.Runs(ctx, live.TypeName, live.ID, 0)
		}},
		{name: "Runs newest", lists: []string{locksOf, entries + " max-keys=2"}, gets: both, call: func(ctx context.Context) ([]ulid.ULID, error) {
			return s.Runs(ctx, live.TypeName, live.ID, 2)
		}},
		{name: "LatestRun", lists: []string{entries + " max-keys=1"}, call: func(ctx context.Context) ([]ulid.ULID, error) {
			version, err := s.LatestRun(ctx, live.TypeName, live.ID)
			return []ulid.ULID{version}, err
		}},
		{name: "Children", lists: []string{links, "LIST " + s.completionPrefix(live.Parent)}, gets: []string{manifest}, call: func(ctx context.Context) ([]ulid.ULID, error) {
			return s.Children(ctx, live.Parent)
		}},
		{name: "ActiveChildren", lists: []string{links}, gets: []string{manifest}, call: func(ctx context.Context) (versions []ulid.ULID, err error) {
			children, err := s.ActiveChildren(ctx, live.Parent)
			for _, child := range children {
				versions = append(versions, child.StartVersion)
			}
			return versions, err
		}},
	}
}

// TestFinishedRunHasItsEntry: the event, the entry and the archive marker are all stored before the
// write that makes the run finished, and when one is refused that write is not sent and the run stays live.
func TestFinishedRunHasItsEntry(t *testing.T) {
	t.Parallel()

	t.Run("stored before the flip", func(t *testing.T) {
		t.Parallel()
		h := newLeaseHarness(t)
		s, wire := h.wiredStore("node-a")
		observer := h.store("observer", 10*time.Second)
		run := startRun(t, s, "entry-1")
		entry := s.runEntryKey(run.TypeName, run.ID, run.Action, run.StartVersion)

		// A slow entry: a FINISH that waits for the event alone overtakes it.
		wire.on("PUT "+entry, 1, after(func() { time.Sleep(50 * time.Millisecond) }))
		var before bool
		wire.on("PUT "+s.manifestKey(run.StartVersion), 2, after(func() { before = !objectGone(t, observer, entry) }))
		if err := appendFinished(s, run); err != nil {
			t.Fatalf("FINISH: %v", err)
		}
		if !before {
			t.Error("the manifest was flipped before the entry was stored")
		}
	})

	for _, refused := range []string{"entry", "event", "marker"} {
		t.Run(refused+" refused", func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			s, wire := h.wiredStore("node-a")
			run := executingRun(t, s, "entry-1")
			sent := len(wire.requests())

			match := "PUT " + s.runEntryPrefix(run.TypeName, run.ID)
			switch refused {
			case "event":
				match = "PUT " + s.eventPrefix(run.ID, run.Action, run.StartVersion)
			case "marker":
				match = "PUT " + s.archiveDuePrefix()
			}
			wire.refuse(match)
			if err := appendFinished(s, run); !errors.Is(err, ErrLeaseLost) {
				t.Fatalf("FINISH returned %v, want ErrLeaseLost: unconfirmed, and not to be retried in place", err)
			}
			if m := mustManifest(t, s, run.StartVersion); manifestTerminal(m) || m.GetOwnerNode() != "" {
				t.Errorf("the manifest is %v owned by %q, want live and given back", m.GetStatus(), m.GetOwnerNode())
			}
			// The release writes the manifest once. The flip would be another.
			puts := 0
			for _, request := range wire.since(sent) {
				if request == "PUT "+s.manifestKey(run.StartVersion) {
					puts++
				}
			}
			if puts != 1 {
				t.Errorf("the manifest was written %d times, want the release alone", puts)
			}
		})
	}
}

// refuse answers 403 to every request whose name starts with prefix, for as long as the wire lives.
func (w *formatWire) refuse(prefix string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.refused = append(w.refused, prefix)
}

// allow undoes every refuse.
func (w *formatWire) allow() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.refused = nil
}

// TestEntriesListNewestFirst: the entries of a resource list newest first whatever their actions,
// so the newest is one request and a page of one. Runs turns them round.
func TestEntriesListNewestFirst(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s, wire := h.wiredStore("node-a")
	ctx := context.Background()

	var versions []ulid.ULID
	for _, action := range []string{"b/action", "c", "a"} {
		run := Run{ID: "id/with slash", StartVersion: ulid.Make(), Action: action, TypeName: "orderReq"}
		if err := appendStarted(s, &run); err != nil {
			t.Fatalf("START: %v", err)
		}
		finishRun(t, s, run)
		versions = append(versions, run.StartVersion)
	}

	prefix := s.runEntryPrefix("orderReq", "id/with slash")
	keys, err := s.listKeys(ctx, prefix)
	if err != nil {
		t.Fatalf("listing the entries: %v", err)
	}
	var listed []ulid.ULID
	for _, key := range keys {
		version, err := entryVersion(key, prefix)
		if err != nil {
			t.Fatalf("entry: %v", err)
		}
		listed = append(listed, version)
	}
	slices.Reverse(listed)
	if !slices.Equal(listed, versions) {
		t.Errorf("the entries reversed are %v, want start order %v", listed, versions)
	}

	sent := len(wire.requests())
	latest, err := s.LatestRun(ctx, "orderReq", "id/with slash")
	if err != nil || latest != versions[2] {
		t.Errorf("LatestRun = %v, %v; want %v", latest, err, versions[2])
	}
	if got, want := wire.since(sent), []string{"LIST " + prefix + " max-keys=1"}; !slices.Equal(got, want) {
		t.Errorf("LatestRun sent %q, want %q", got, want)
	}
	if runs, err := s.Runs(ctx, "orderReq", "id/with slash", 0); err != nil || !slices.Equal(runs, versions) {
		t.Errorf("Runs = %v, %v; want %v", runs, err, versions)
	}
	if latest, err := s.LatestRun(ctx, "orderReq", "id"); err != nil || latest != (ulid.ULID{}) {
		t.Errorf("LatestRun of an id never run = %v, %v; want none", latest, err)
	}
}

// TestFailedStartIsNotARun: a START whose manifest was refused has left a lock and a link. No
// query takes either for a run, and only ActiveRuns says the resource is held.
func TestFailedStartIsNotARun(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s, wire := h.wiredStore("node-a")
	ctx := context.Background()

	wire.refuse("PUT " + s.runsPrefix())
	run := Run{ID: "failed-1", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: ulid.Make()}
	if err := appendStarted(s, &run); err == nil {
		t.Fatal("the START was not refused")
	}
	wire.allow()
	if objectGone(t, s, s.lockKey(run)) || objectGone(t, s, s.childKey(run.Parent, run.StartVersion)) {
		t.Fatal("the failed START left no lock or no link, so this tests nothing")
	}

	for _, q := range queries(s, run) {
		got, err := q.call(ctx)
		if err != nil {
			t.Errorf("%s: %v", q.name, err)
		}
		if q.name == "ActiveRuns" {
			continue
		}
		if slices.Contains(got, run.StartVersion) {
			t.Errorf("%s reports a run that never existed", q.name)
		}
	}
	active, err := s.ActiveRuns(ctx, run.TypeName, run.ID)
	state, held := active[ActiveKey{Action: run.Action, Version: run.StartVersion}]
	if err != nil || !held || state != fsmv1.RunState_RUN_STATE_UNSPECIFIED {
		t.Errorf("ActiveRuns = %v, %v; want the lock's version in state UNSPECIFIED", active, err)
	}

	m := &Manager{store: s, fsms: map[fsmKey]*fsm{deployKey: {typeName: deployKey.typeName, action: deployKey.action}}}
	if version, err := m.resolveRun(ctx, run.ID); err != nil || version != (ulid.ULID{}) {
		t.Errorf("WaitByID would wait for %v, %v; want no run", version, err)
	}

	// The version ActiveRuns gave answers as any unknown one, at once, and as the run's if the START
	// is sent again and creates it.
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.WaitRun(waitCtx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("WaitRun = %v, want ErrFsmNotFound", err)
	}
	if result, err := s.RunResult(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("RunResult = %q, %v; want ErrFsmNotFound", result, err)
	}
	if err := appendStarted(s, &run); err != nil {
		t.Fatalf("the START sent again: %v", err)
	}
	finishRun(t, s, run)
	if err := s.WaitRun(waitCtx, run.StartVersion); err != nil {
		t.Errorf("WaitRun of the finished run = %v", err)
	}
}

// TestRunFinishingBetweenListings: a run that finishes after a query's first listing and before its
// second is in the answer, whichever records the query meets.
func TestRunFinishingBetweenListings(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Runs", "Runs newest", "Children"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			owner := h.store("owner", 10*time.Second)
			s, wire := h.wiredStore("reader")
			run := startChild(t, owner, "between-1", ulid.Make())

			q := queryNamed(t, s, run, name)
			// Whichever listing is sent first answers, and then the run finishes.
			var once sync.Once
			for _, list := range q.lists {
				wire.on(list, 1, func(req *http.Request, send sender) (*http.Response, error) {
					resp, err := send(req)
					once.Do(func() { finishRun(t, owner, run) })
					return resp, err
				})
			}
			got, err := q.call(context.Background())
			if err != nil || !slices.Equal(got, []ulid.ULID{run.StartVersion}) {
				t.Errorf("%s = %v, %v; want the run once", name, got, err)
			}
		})
	}
}

func queryNamed(t *testing.T, s *objectStore, live Run, name string) query {
	t.Helper()
	all := queries(s, live)
	i := slices.IndexFunc(all, func(q query) bool { return q.name == name })
	if i < 0 {
		t.Fatalf("no query %s", name)
	}
	return all[i]
}

// TestRefusedFinishLeavesTheRunLive: a FINISH fenced at its flip has written the entry of a run
// that is not finished. The run is still active, is listed once, and is no finished child.
func TestRefusedFinishLeavesTheRunLive(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	run := startChild(t, s, "refused-1", ulid.Make())
	steal(t, h.store("observer", 10*time.Second), run)

	if err := appendFinished(s, run); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("FINISH = %v, want ErrLeaseLost", err)
	}
	if objectGone(t, s, s.runEntryKey(run.TypeName, run.ID, run.Action, run.StartVersion)) {
		t.Fatal("the refused FINISH left no entry, so this tests nothing")
	}
	if !objectGone(t, s, s.completionKey(run.Parent, run.StartVersion)) {
		t.Error("a child that is not finished has a completion entry")
	}
	for _, q := range queries(s, run) {
		if got, err := q.call(context.Background()); err != nil || !slices.Equal(got, []ulid.ULID{run.StartVersion}) {
			t.Errorf("%s = %v, %v; want the live run once", q.name, got, err)
		}
	}
}

// TestFinishedChildMovesToItsEntry: a finished child's link goes once its completion entry is
// stored. If the entry cannot be written the link stays, and the child is still found; the archive
// pass then writes the entry before it deletes the manifest, or leaves the run.
func TestFinishedChildMovesToItsEntry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	isChild := func(t *testing.T, s *objectStore, run Run) {
		t.Helper()
		if got, err := s.Children(ctx, run.Parent); err != nil || !slices.Equal(got, []ulid.ULID{run.StartVersion}) {
			t.Errorf("Children = %v, %v; want the child once", got, err)
		}
	}

	t.Run("entry stored", func(t *testing.T) {
		t.Parallel()
		s := newLeaseHarness(t).store("node-a", 10*time.Second)
		run := startChild(t, s, "child-1", ulid.Make())
		finishRun(t, s, run)
		if objectGone(t, s, s.completionKey(run.Parent, run.StartVersion)) {
			t.Error("no completion entry")
		}
		if !objectGone(t, s, s.childKey(run.Parent, run.StartVersion)) {
			t.Error("the link outlived the completion entry")
		}
		isChild(t, s, run)
	})

	t.Run("entry refused", func(t *testing.T) {
		t.Parallel()
		s, wire := newLeaseHarness(t).wiredStore("node-a")
		run := startChild(t, s, "child-1", ulid.Make())
		link := s.childKey(run.Parent, run.StartVersion)
		wire.refuse("PUT " + s.completionPrefix(run.Parent))
		finishRun(t, s, run)
		if objectGone(t, s, link) {
			t.Fatal("the link went without a completion entry to replace it")
		}
		isChild(t, s, run)
		if active, err := s.ActiveChildren(ctx, run.Parent); err != nil || len(active) != 0 {
			t.Errorf("ActiveChildren = %v, %v; want none: the linked child is finished", active, err)
		}

		ageRun(t, s, run.StartVersion, pastRetention)
		s.runArchive(ctx)
		if isArchived(t, s, run.StartVersion) {
			t.Fatal("the run was archived without a completion entry")
		}
		if objectGone(t, s, link) {
			t.Fatal("the pass deleted the link without an entry to replace it")
		}

		wire.allow()
		s.runArchive(ctx)
		if !isArchived(t, s, run.StartVersion) || !objectGone(t, s, link) {
			t.Error("the pass did not archive the run and delete its link")
		}
		isChild(t, s, run)
	})
}

// TestArchivedParentKeepsItsChildren: the archive pass that reaps a parent leaves the records of its
// children, finished or running.
func TestArchivedParentKeepsItsChildren(t *testing.T) {
	t.Parallel()
	s := newLeaseHarness(t).store("node-a", 10*time.Second)
	ctx := context.Background()

	parent := startRun(t, s, "parent-1")
	finished := startChild(t, s, "child-1", parent.StartVersion)
	finishRun(t, s, finished)
	running := startChild(t, s, "child-2", parent.StartVersion)
	finishRun(t, s, parent)
	ageRun(t, s, parent.StartVersion, pastRetention)
	s.runArchive(ctx)
	if !isArchived(t, s, parent.StartVersion) {
		t.Fatal("the parent was not archived, so this tests nothing")
	}

	want := []ulid.ULID{finished.StartVersion, running.StartVersion}
	if got, err := s.Children(ctx, parent.StartVersion); err != nil || !slices.Equal(got, want) {
		t.Errorf("Children = %v, %v; want %v", got, err, want)
	}
	active, err := s.ActiveChildren(ctx, parent.StartVersion)
	if err != nil || len(active) != 1 || active[0].StartVersion != running.StartVersion {
		t.Errorf("ActiveChildren = %v, %v; want the running child", active, err)
	}
}

// truncated is a listing page that holds key and says there are more, at token when it has one.
func truncated(key, token string) string {
	var escaped strings.Builder
	_ = xml.EscapeText(&escaped, []byte(key))
	contents := "<Contents><Key>" + escaped.String() + "</Key></Contents>"
	return strings.Replace(emptyPage(token), "<KeyCount>0</KeyCount>", "<KeyCount>1</KeyCount>"+contents, 1)
}

// history is one parent's two runs of one resource, the first finished and the second live. The
// versions are chosen before anything is stored, so a fault can name the requests they appear in.
type history struct{ finished, live Run }

func newHistory() history {
	parent := ulid.Make()
	run := func() Run {
		return Run{ID: "res-1", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: parent}
	}
	return history{finished: run(), live: run()}
}

func (r *history) store(t *testing.T, s *objectStore) {
	t.Helper()
	if err := appendStarted(s, &r.finished); err != nil {
		t.Fatalf("START: %v", err)
	}
	finishRun(t, s, r.finished)
	if err := appendStarted(s, &r.live); err != nil {
		t.Fatalf("START: %v", err)
	}
}

// TestQueriesReturnEveryStorageError: no answer a query cannot use is taken for "nothing there", in
// any request of any query. What the claim scan does with the same answers is its own tests'.
func TestQueriesReturnEveryStorageError(t *testing.T) {
	t.Parallel()
	runs := newHistory()
	names := newLeaseHarness(t).store("names", 10*time.Second)

	type fault struct {
		name  string
		pages []func(*http.Request, sender) (*http.Response, error)
	}
	answer := func(name string, status int, body string) fault {
		return fault{name, []func(*http.Request, sender) (*http.Response, error){answers(status, body)}}
	}
	// The third page would end the listing, so one that follows the token back succeeds.
	repeated := func(name, body string) fault {
		again, end := answers(http.StatusOK, body), answers(http.StatusOK, "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>")
		return fault{name, []func(*http.Request, sender) (*http.Response, error){again, again, end}}
	}

	other, err := proto.Marshal(&fsmv1.RunManifest{
		RunVersion: []byte(ulid.Make().String()), ResourceType: "orderReq", ResourceId: "res-1", Action: "deploy",
	})
	if err != nil {
		t.Fatal(err)
	}
	refused := answer("refused", http.StatusForbidden, "")
	empty := answer("empty body", http.StatusOK, "")
	lockFaults := []fault{refused, empty, answer("26 characters that are no version", http.StatusOK, strings.Repeat("!", 26))}
	manifestFaults := []fault{refused, empty,
		answer("unparseable", http.StatusOK, "\xff\xff"),
		answer("names another run", http.StatusOK, string(other)),
	}
	listFaults := func(q query, list string) []fault {
		faults := []fault{refused,
			answer("not a page", http.StatusOK, ""),
			answer("empty page, more and not where", http.StatusOK, emptyPage("")),
			repeated("empty page, more where it was read", emptyPage("again")),
		}
		// LatestRun stops at the first key, so it needs no more.
		if q.name == "LatestRun" {
			return faults
		}
		prefix, _, _ := strings.Cut(strings.TrimPrefix(list, "LIST "), " ")
		key := validKeyIn(t, names, runs, prefix)
		return append(faults,
			answer("more and not where", http.StatusOK, truncated(key, "")),
			repeated("more where it was read", truncated(key, "again")),
		)
	}

	check := func(name, request string, f fault) {
		t.Run(strings.Join([]string{name, request, f.name}, "/"), func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			runs := runs
			runs.store(t, h.store("owner", 10*time.Second))
			s, wire := h.wiredStore("reader")
			for i, page := range f.pages {
				wire.on(request, i+1, page)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			got, err := queryNamed(t, s, runs.live, name).call(ctx)
			if err == nil {
				t.Errorf("%s = %v and no error, sent %q", name, got, wire.requests())
			}
			if ctx.Err() != nil {
				t.Errorf("%s did not give up by itself", name)
			}
			if !slices.Contains(wire.requests(), request) {
				t.Errorf("%s never sent the faulted request: %q", name, wire.requests())
			}
		})
	}
	for _, q := range queries(names, runs.live) {
		for _, list := range q.lists {
			for _, f := range listFaults(q, list) {
				check(q.name, list, f)
			}
		}
		for _, get := range q.gets {
			faults := manifestFaults
			if strings.HasPrefix(get, "GET "+names.locksPrefix()) {
				faults = lockFaults
			}
			for _, f := range faults {
				check(q.name, get, f)
			}
		}
	}
}

// validKeyIn is a key the listing under prefix really holds, so a page made of it is wrong only in
// what it says of the pages after it.
func validKeyIn(t *testing.T, s *objectStore, runs history, prefix string) string {
	t.Helper()
	done, live := runs.finished, runs.live
	keys := []string{
		s.lockKey(live),
		s.childKey(live.Parent, live.StartVersion),
		s.runEntryKey(done.TypeName, done.ID, done.Action, done.StartVersion),
		s.completionKey(done.Parent, done.StartVersion),
	}
	i := slices.IndexFunc(keys, func(key string) bool { return strings.HasPrefix(key, prefix) })
	if i < 0 {
		t.Fatalf("no key under %s", prefix)
	}
	return keys[i]
}

// TestRunsWithEmptyNames: a run whose action, id or type is empty is found while it is live and once
// it has finished, and so is every other run of its resource.
func TestRunsWithEmptyNames(t *testing.T) { runBackends(t, testRunsWithEmptyNames) }

func testRunsWithEmptyNames(t *testing.T, b *backend) {
	t.Run("action", func(t *testing.T) { runWithEmptyNames[orderReq](t, b, "empty-1") })
	// A type with no name of its own is registered under an empty one.
	t.Run("action and type", func(t *testing.T) { runWithEmptyNames[struct{ Name string }](t, b, "empty-2") })
	if b.name == "bolt" {
		return // It refuses an empty id at START.
	}
	t.Run("action and id", func(t *testing.T) { runWithEmptyNames[orderReq](t, b, "") })
	t.Run("action, type and id", func(t *testing.T) { runWithEmptyNames[struct{ Name string }](t, b, "") })
}

// runWithEmptyNames runs an FSM of an empty action and one of a named action on the same id, and
// asks each query for them. R names the type, and may leave it empty.
func runWithEmptyNames[R any](t *testing.T, b *backend, id string) {
	on := *b
	on.t = t
	m, _ := on.newManager(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	entered, block := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(block) })
	defer release()
	register := func(action string, body Transition[R, orderResp]) Start[R, orderResp] {
		t.Helper()
		start, _, err := m.Register[R, orderResp](action).Start("created", body).End("done").Build(ctx)
		if err != nil {
			t.Fatalf("failed to build the FSM of action %q: %v", action, err)
		}
		return start
	}
	named := register("named", func(context.Context, *Request[R, orderResp]) (*Response[orderResp], error) { return nil, nil })
	empty := register("", func(context.Context, *Request[R, orderResp]) (*Response[orderResp], error) {
		close(entered)
		<-block
		return nil, nil
	})

	var want []ulid.ULID
	begin := func(start Start[R, orderResp]) ulid.ULID {
		t.Helper()
		version, err := start(ctx, id, NewRequest(new(R), &orderResp{}))
		if err != nil {
			t.Fatalf("START: %v", err)
		}
		want = append(want, version)
		// Versions of one millisecond are in no order.
		time.Sleep(2 * time.Millisecond)
		return version
	}
	if err := m.Wait(ctx, begin(named)); err != nil {
		t.Fatalf("the named action's run: %v", err)
	}
	run := begin(empty)
	<-entered

	if active, err := m.Active(ctx, id); err != nil || active[ActiveKey{Version: run}] != fsmv1.RunState_RUN_STATE_RUNNING {
		t.Errorf("Active = %v, %v; want run %v of the empty action running", active, err, run)
	}
	if runs, err := m.Runs(ctx, id); err != nil || !slices.Equal(runs, want) {
		t.Errorf("Runs while it is live = %v, %v; want %v", runs, err, want)
	}

	release()
	if err := m.Wait(ctx, run); err != nil {
		t.Fatalf("the empty action's run: %v", err)
	}
	// A run is active until its finish is cleaned up, a moment after its waiters are released.
	eventually(t, 5*time.Second, func() bool {
		active, err := m.Active(ctx, id)
		return err == nil && len(active) == 0
	}, "the finished run stayed active")
	if runs, err := m.Runs(ctx, id); err != nil || !slices.Equal(runs, want) {
		t.Errorf("Runs once it has finished = %v, %v; want %v", runs, err, want)
	}
	if latest, err := m.resolveRun(ctx, id); err != nil || latest != run {
		t.Errorf("the id resolves to %v, %v; want its newest run %v", latest, err, run)
	}
	if err := m.WaitByID(ctx, id); err != nil {
		t.Errorf("WaitByID = %v", err)
	}
}

// oddNames are names START accepts for a type, an id or an action, and that a key could confuse with
// its own structure.
var oddNames = []string{"", ".", "..", "/", "a/", "%2F", "#", "é"}

// TestEveryNameRoundTrips: for every type, id and action START accepts, the entry FINISH writes reads
// back as its run, and the queries of the resource answer with its own runs and no other's.
func TestEveryNameRoundTrips(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", time.Minute)

	// All of them are in one bucket and finished before any is asked for, so a resource that took
	// another's run would show.
	type resource struct{ typeName, id string }
	var (
		mu       sync.Mutex
		finished = map[resource][]ulid.ULID{}
	)
	t.Run("finish", func(t *testing.T) {
		for _, typeName := range oddNames {
			t.Run(fmt.Sprintf("type %q", typeName), func(t *testing.T) {
				t.Parallel()
				for _, id := range oddNames {
					versions := finishEveryAction(t, s, typeName, id)
					mu.Lock()
					finished[resource{typeName, id}] = versions
					mu.Unlock()
				}
			})
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for of, want := range finished {
		m := &Manager{logger: s.logger, store: s, fsms: map[fsmKey]*fsm{{typeName: of.typeName}: {typeName: of.typeName}}}
		newest := want[len(want)-1]
		if got, err := m.Runs(ctx, of.id); err != nil || !slices.Equal(got, want) {
			t.Errorf("Runs of %q = %v, %v; want %v", of, got, err, want)
		}
		if got, err := s.LatestRun(ctx, of.typeName, of.id); err != nil || got != newest {
			t.Errorf("LatestRun of %q = %v, %v; want %v", of, got, err, newest)
		}
		if got, err := m.resolveRun(ctx, of.id); err != nil || got != newest {
			t.Errorf("WaitByID of %q waits for %v, %v; want %v", of, got, err, newest)
		}
		if err := m.WaitByID(ctx, of.id); err != nil {
			t.Errorf("WaitByID of %q = %v", of, err)
		}
	}
}

// finishEveryAction runs one run of each odd action on the resource to its FINISH, checks the entry
// it left, and returns the versions, oldest first.
func finishEveryAction(t *testing.T, s *objectStore, typeName, id string) []ulid.ULID {
	t.Helper()
	var versions []ulid.ULID
	for _, action := range oddNames {
		run := Run{ID: id, StartVersion: ulid.Make(), Action: action, TypeName: typeName}
		if err := appendStarted(s, &run); err != nil {
			t.Fatalf("START of id %q and action %q: %v", id, action, err)
		}
		finishRun(t, s, run)

		key := s.runEntryKey(typeName, id, action, run.StartVersion)
		if objectGone(t, s, key) {
			t.Errorf("FINISH of id %q and action %q wrote no entry at %s", id, action, key)
		}
		if got, err := entryVersion(key, s.runEntryPrefix(typeName, id)); err != nil || got != run.StartVersion {
			t.Errorf("%s reads as %v, %v; want %v", key, got, err, run.StartVersion)
		}
		versions = append(versions, run.StartVersion)
	}
	slices.SortFunc(versions, ulid.ULID.Compare)
	return versions
}

// TestQueriesRefuseRecordsThatContradict: a listed key that does not parse, or a lock or link that
// names a run which is not its own, fails every query that lists it and no other. The claim scan
// carries on past them, and still finds the live run.
func TestQueriesRefuseRecordsThatContradict(t *testing.T) {
	t.Parallel()
	runs := newHistory()
	names := newLeaseHarness(t).store("names", 10*time.Second)
	live := runs.live
	badVersion := strings.Repeat("!", 26)
	lockReaders := []string{"ActiveRuns", "Active", "ListActive", "Runs", "Runs newest"}

	for _, tc := range []struct {
		name  string
		key   string
		body  string
		fails []string
	}{
		{"a lock key with too many parts", names.lockKey(live) + "/a/b", live.StartVersion.String(), lockReaders},
		{"a lock on another action", names.lockResourcePrefix(live.TypeName, live.ID) + "other", live.StartVersion.String(), lockReaders},
		{"a link that is no version", names.childPrefix(live.Parent) + badVersion, "", []string{"Children", "ActiveChildren"}},
		{"a completion entry that is no version", names.completionPrefix(live.Parent) + badVersion, "", []string{"Children"}},
		{"a resource entry that is no version", names.runEntryPrefix(live.TypeName, live.ID) + badVersion + "/deploy", "", []string{"Runs", "Runs newest", "LatestRun"}},
		{"a resource entry with a segment too many", names.runEntryKey(live.TypeName, live.ID, "deploy", ulid.Make()) + "/x", "", []string{"Runs", "Runs newest", "LatestRun"}},
		{"a resource entry with no action segment", names.runEntryPrefix(live.TypeName, live.ID) + strings.Repeat("0", 26), "", []string{"Runs", "Runs newest", "LatestRun"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			ctx := context.Background()
			runs := runs
			s := h.store("node-a", 10*time.Second)
			runs.store(t, s)
			seed(t, h.s3, tc.key, []byte(tc.body))

			for _, q := range queries(s, runs.live) {
				_, err := q.call(ctx)
				if want := slices.Contains(tc.fails, q.name); (err != nil) != want {
					t.Errorf("%s returned %v, want an error: %t", q.name, err, want)
				}
			}
			entries, err := s.scanLocks(ctx, s.locksPrefix())
			if err != nil || !slices.ContainsFunc(entries, func(e lockEntry) bool { return e.version == runs.live.StartVersion }) {
				t.Errorf("the claim scan = %v, %v; want the live run found", entries, err)
			}
		})
	}

	t.Run("a link to another parent's child", func(t *testing.T) {
		t.Parallel()
		h := newLeaseHarness(t)
		runs := runs
		s := h.store("node-a", 10*time.Second)
		runs.store(t, s)
		stranger := startRun(t, s, "stranger")
		seed(t, h.s3, s.childKey(live.Parent, stranger.StartVersion), nil)
		for _, name := range []string{"Children", "ActiveChildren"} {
			if got, err := queryNamed(t, s, runs.live, name).call(context.Background()); err == nil {
				t.Errorf("%s = %v and no error", name, got)
			}
		}
	})
}

// TestClaimScanPassesAnUnusableManifest: a manifest that names no run is an error to a query, and
// costs the claim scan that run alone.
func TestClaimScanPassesAnUnusableManifest(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	good := startQueuedRun(t, s, "good-1", "") // no queue: only unowned
	bad := Run{ID: "bad-1", Action: "deploy", TypeName: "orderReq", StartVersion: ulid.Make()}
	putLock(t, s, s.lockKey(bad), bad.StartVersion)
	seed(t, h.s3, s.manifestKey(bad.StartVersion), nil)

	claimed, err := s.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 || claimed[0].resource.version != good.StartVersion {
		t.Errorf("claimRuns = %v, %v; want the good run alone", claimed, err)
	}
	if objectGone(t, s, s.lockKey(bad)) {
		t.Error("the claim scan freed the resource of a run it could not read")
	}
	if active, err := s.ListActive(ctx); err == nil {
		t.Errorf("ListActive = %v and no error", active)
	}
}

// TestQueriesWriteNothing: over a finished run's lock, a stale lock with no run and a recent one,
// no query sends a write or a delete. The claim scan still deletes the first two.
func TestQueriesWriteNothing(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	s, wire := h.wiredStore("node-a")
	ctx := context.Background()
	runs := newHistory()
	runs.store(t, s)

	finished := startRun(t, s, "finished-1")
	finishRun(t, s, finished)
	putLock(t, s, s.lockKey(finished), finished.StartVersion)
	stale := Run{ID: "stale-1", Action: "deploy", TypeName: "orderReq", StartVersion: testULID(t, uint64(time.Now().Add(-time.Hour).UnixMilli()))}
	putLock(t, s, s.lockKey(stale), stale.StartVersion)
	recent := Run{ID: "recent-1", Action: "deploy", TypeName: "orderReq", StartVersion: ulid.Make()}
	putLock(t, s, s.lockKey(recent), recent.StartVersion)

	sent := len(wire.requests())
	for _, about := range []Run{runs.live, finished, stale, recent} {
		for _, q := range queries(s, about) {
			if _, err := q.call(ctx); err != nil {
				t.Errorf("%s of %s: %v", q.name, about.ID, err)
			}
		}
	}
	if n := countRequests(wire.since(sent)); n.puts != 0 || n.deletes != 0 {
		t.Errorf("the queries sent %d writes and %d deletes", n.puts, n.deletes)
	}
	for _, name := range []string{"Active", "ListActive"} {
		if got, err := queryNamed(t, s, runs.live, name).call(ctx); err != nil || !slices.Equal(got, []ulid.ULID{runs.live.StartVersion}) {
			t.Errorf("%s = %v, %v; want the live run alone", name, got, err)
		}
	}

	if _, err := s.scanLocks(ctx, s.locksPrefix()); err != nil {
		t.Fatalf("claim scan: %v", err)
	}
	for _, reaped := range []Run{finished, stale} {
		if !objectGone(t, s, s.lockKey(reaped)) {
			t.Errorf("the claim scan left the lock of %s", reaped.ID)
		}
	}
	if objectGone(t, s, s.lockKey(recent)) {
		t.Error("the claim scan reaped a lock a START may still be behind")
	}
}

// TestWaitByIDResolvesAcrossTypes: an active run of any type is waited on before a finished run of
// another, and with none active the newest finished run is, whatever order the types come in.
func TestWaitByIDResolvesAcrossTypes(t *testing.T) { runBackends(t, testWaitByIDResolvesAcrossTypes) }

func testWaitByIDResolvesAcrossTypes(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	entered, block := make(chan struct{}, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(block) })
	defer release()
	startOrder := blockingFSM(t, m, "order", entered, block)
	startGadget, _, err := m.Register[gadgetReq, gadgetResp]("gadget").
		Start("created", func(context.Context, *Request[gadgetReq, gadgetResp]) (*Response[gadgetResp], error) {
			return nil, nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	order, err := startOrder(ctx, "shared-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("START: %v", err)
	}
	<-entered
	gadget, err := startGadget(ctx, "shared-1", NewRequest(&gadgetReq{}, &gadgetResp{}))
	if err != nil {
		t.Fatalf("START: %v", err)
	}
	if err := m.Wait(ctx, gadget); err != nil {
		t.Fatalf("the gadget run: %v", err)
	}

	// The types come out of a map, and two of them in one order far more often than the other.
	resolves := func(when string, want ulid.ULID) {
		t.Helper()
		for range 200 {
			if got, err := m.resolveRun(ctx, "shared-1"); err != nil || got != want {
				t.Fatalf("%s: resolved to %v, %v; want %v", when, got, err, want)
			}
		}
	}
	resolves("one type active, the other finished later", order)
	release()
	if err := m.Wait(ctx, order); err != nil {
		t.Fatalf("the order run: %v", err)
	}
	if err := m.WaitByID(ctx, "shared-1"); err != nil {
		t.Errorf("WaitByID with both finished: %v", err)
	}
	// A run is active until its finish is cleaned up, a moment after its waiters are released.
	eventually(t, 5*time.Second, func() bool {
		active, err := m.Active(ctx, "shared-1")
		return err == nil && len(active) == 0
	}, "the finished run stayed active")
	resolves("both finished", gadget)
}

// TestWaitByIDListsLocksOnce: resolving an id costs one listing of its locks per type and, with
// nothing active, one listing of one entry.
func TestWaitByIDListsLocksOnce(t *testing.T) {
	t.Parallel()
	s, wire := newLeaseHarness(t).wiredStore("node-a")
	run := startRun(t, s, "once-1")
	finishRun(t, s, run)
	m := &Manager{store: s, fsms: map[fsmKey]*fsm{deployKey: {typeName: deployKey.typeName, action: deployKey.action}}}

	sent := len(wire.requests())
	if got, err := m.resolveRun(context.Background(), run.ID); err != nil || got != run.StartVersion {
		t.Fatalf("resolved to %v, %v; want %v", got, err, run.StartVersion)
	}
	want := []string{
		"LIST " + s.lockResourcePrefix(run.TypeName, run.ID),
		"LIST " + s.runEntryPrefix(run.TypeName, run.ID) + " max-keys=1",
	}
	if got := wire.since(sent); !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
}

// TestStartRefusesAnIDItCannotFinish: an id whose resource entry would be over storage's key limit
// is refused before anything is sent, because only the run's FINISH would meet the limit. The
// longest that fits runs to its end.
func TestStartRefusesAnIDItCannotFinish(t *testing.T) {
	t.Parallel()
	s, wire := newLeaseHarness(t).wiredStore("node-a")

	run := Run{StartVersion: ulid.Make(), Action: "deploy", TypeName: "a/resource/type/whose/name/is/longer/than/the/rest"}
	room := maxKeyBytes - len(s.runEntryKey(run.TypeName, "", run.Action, run.StartVersion))
	// A slash is three bytes of key.
	run.ID = "/" + strings.Repeat("x", room-len("%2F"))
	if key := s.runEntryKey(run.TypeName, run.ID, run.Action, run.StartVersion); len(key) != maxKeyBytes {
		t.Fatalf("the entry key is %d bytes, want the limit", len(key))
	}
	if err := appendStarted(s, &run); err != nil {
		t.Fatalf("START of the longest id that fits: %v", err)
	}
	finishRun(t, s, run)

	long := run
	long.ID, long.StartVersion, long.token = run.ID+"x", ulid.Make(), nil
	sent := len(wire.requests())
	if err := appendStarted(s, &long); !errors.Is(err, ErrIDTooLong) {
		t.Errorf("START = %v, want ErrIDTooLong", err)
	}
	if got := wire.since(sent); len(got) != 0 {
		t.Errorf("the refused START sent %q", got)
	}
}

// TestControlStartRefusesTooLongID: over RPC the refusal is the client's to correct.
func TestControlStartRefusesTooLongID(t *testing.T) {
	m, _ := newObjectBackend(t).newManager(nil)
	echoFSM(t, m, "long-id")
	_, err := (&adminServer{m: m}).Start(context.Background(), connect.NewRequest(&fsmv1.StartRequest{
		TypeName: "orderReq",
		Action:   "long-id",
		Id:       strings.Repeat("x", maxKeyBytes),
		Resource: []byte("{}"),
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("got %v, want CodeInvalidArgument", err)
	}
}

// TestStartAndFinishRequests holds what a run costs to start and to finish. Latency is not
// measured here: that takes a real bucket.
func TestStartAndFinishRequests(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		parent        ulid.ULID
		start, finish requests
	}{
		{name: "a run", start: requests{puts: 3}, finish: requests{puts: 5, gets: 2, deletes: 1}},
		{name: "a child", parent: ulid.Make(), start: requests{puts: 4}, finish: requests{puts: 6, gets: 2, deletes: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, wire := newLeaseHarness(t).wiredStore("node-a")
			sent := len(wire.requests())
			run := startChild(t, s, "cost-1", tc.parent)
			if got := countRequests(wire.since(sent)); got != tc.start {
				t.Errorf("START sent %+v, want %+v: %q", got, tc.start, wire.since(sent))
			}
			if err := appendComplete(s, run); err != nil {
				t.Fatalf("COMPLETE: %v", err)
			}
			sent = len(wire.requests())
			if err := appendFinished(s, run); err != nil {
				t.Fatalf("FINISH: %v", err)
			}
			if got := countRequests(wire.since(sent)); got != tc.finish {
				t.Errorf("FINISH sent %+v, want %+v: %q", got, tc.finish, wire.since(sent))
			}
			if plain := wire.unrouted(); len(plain) != 0 {
				t.Errorf("not leader-routed: %q", plain)
			}
		})
	}
}
