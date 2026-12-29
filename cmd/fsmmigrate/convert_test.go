package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm"
	"github.com/ampbase-io/fsm/fsmtest/fake"
	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const testMigration = "01MB0000000000000000000000"

// convertible is the fixtures nothing stops. Every lease in them has expired.
var convertible = []string{"archived", "complete_lost", "finish_stopped", "finished", "owned", "start_stopped", "unfinished"}

// convertWith runs the command over client.
func convertWith(t *testing.T, stored *fake.S3, client *s3.Client, extra ...string) error {
	t.Helper()
	args := append([]string{"convert", "-bucket", stored.Bucket(), "-migration", testMigration, "-development"}, extra...)
	if slices.Contains(extra, "-apply") && !slices.Contains(extra, "-resume") && !slices.Contains(extra, "-inventory") {
		args = append(args, "-inventory", inventoryOf(t, stored))
	}
	return run(t.Context(), args, io.Discard, func(context.Context, string) (*s3.Client, error) { return client, nil })
}

// inventoryOf writes the inventory of a store, whatever is wrong with it, and returns where.
func inventoryOf(t *testing.T, stored *fake.S3) string {
	t.Helper()
	b := readerOf(stored)
	src, err := scan(t.Context(), b, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "inventory")
	if err := writeNew(path, src.inventory(b, testMigration).write); err != nil {
		t.Fatal(err)
	}
	return path
}

func converted(t *testing.T, f *fixture) *fake.S3 {
	t.Helper()
	stored := f.store(t)
	if err := convertWith(t, stored, stored.Client(), "-apply"); err != nil {
		t.Fatal(err)
	}
	return stored
}

// TestConvertedStoreRuns has the library open what a conversion left, as if it had been verified and
// activated: unfinished runs finish, finished ones answer as v0.1.1 recorded them, and the archive pass
// archives all of it. Whatever the library finds wrong it logs at Error.
func TestConvertedStoreRuns(t *testing.T) {
	t.Parallel()
	for _, name := range convertible {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, name)
			stored := converted(t, f)
			activate(t, stored)

			var logged lockedBuffer
			m, stop := openLibrary(t, stored, &logged)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			for run, version := range f.Runs {
				v := ulid.MustParse(version)
				if name == "start_stopped" {
					if run == "parent" {
						continue // named by a link, and never a run
					}
					if err := m.Wait(ctx, v); !errors.Is(err, fsm.ErrStartExcluded) {
						t.Errorf("Wait(%s) = %v, want it excluded", run, err)
					}
					continue
				}
				err := m.Wait(ctx, v)
				if halted := run == "halted" || run == "canceled" || name == "archived" && run == "parent"; (err != nil) != halted {
					t.Errorf("Wait(%s) = %v, want a halt: %t", run, err, halted)
				}
				f.checkAnswers(t, m, run, v)
			}
			f.checkFamily(t, m, name)

			deadline := time.Now().Add(20 * time.Second)
			for left := 1; left > 0; time.Sleep(10 * time.Millisecond) {
				left = 0
				keys, err := readerOf(stored).list(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				for _, key := range keys {
					if strings.HasPrefix(key, "archive-due/") || strings.HasPrefix(key, "locks/") {
						left++
					}
				}
				if time.Now().After(deadline) {
					t.Fatalf("%d markers and locks were left\n%s", left, logged.String())
				}
			}
			// The same once archived.
			for run, version := range f.Runs {
				if name != "start_stopped" {
					f.checkAnswers(t, m, run, ulid.MustParse(version))
				}
			}
			stop()
			for line := range strings.Lines(logged.String()) {
				// A lock may go between a scan's listing and its read, and the end cuts requests off.
				expected := strings.Contains(line, "context canceled") || strings.Contains(line, "is held but unreadable: FSM not found")
				if strings.Contains(line, "level=ERROR") && !expected {
					t.Errorf("the library logged %s", line)
				}
			}
		})
	}
}

// checkAnswers holds what the library answers of a run that was over in the fixture to the record v0.1.1 left.
func (f *fixture) checkAnswers(t *testing.T, m *fsm.Manager, run string, v ulid.ULID) {
	t.Helper()
	h, err := m.History(t.Context(), v)
	if err != nil {
		t.Errorf("History(%s): %v", run, err)
		return
	}
	response, err := m.RunResult(t.Context(), v)
	if err != nil || !bytes.Equal(response, h.GetLastEvent().GetResponse()) {
		t.Errorf("RunResult(%s) = %q, %v; its history has %q", run, response, err, h.GetLastEvent().GetResponse())
	}
	for key, body := range f.Objects {
		if !strings.HasPrefix(key, "fsm/history/") || !strings.HasSuffix(key, "/"+v.String()) {
			continue
		}
		var was fsmv1.HistoryEvent
		if err := proto.Unmarshal(body, &was); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(h, &was) {
			t.Errorf("History(%s) = %v, and v0.1.1 recorded %v", run, h, &was)
		}
	}
	id := h.GetActiveEvent().GetResourceId()
	if runs, err := m.Runs(t.Context(), id); err != nil || !slices.Contains(runs, v) {
		t.Errorf("Runs(%q) = %v, %v; want %s there", id, runs, err, run)
	}
}

func (f *fixture) checkFamily(t *testing.T, m *fsm.Manager, fixture string) {
	t.Helper()
	parent, children := "", []string{"child"}
	switch fixture {
	case "finished":
		parent = "parent"
	case "archived":
		parent, children = "parent", []string{"child", "escaped_child", "orphan"}
	case "unfinished", "owned":
		parent = "running"
	default:
		return
	}
	var want []ulid.ULID
	for _, child := range children {
		want = append(want, ulid.MustParse(f.Runs[child]))
	}
	slices.SortFunc(want, ulid.ULID.Compare)
	if got, err := m.Children(t.Context(), ulid.MustParse(f.Runs[parent])); err != nil || !slices.Equal(got, want) {
		t.Errorf("Children(%s) = %v, %v; want %v", parent, got, err, want)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// activate marks the store as the activation to come will.
func activate(t *testing.T, stored *fake.S3) {
	t.Helper()
	w := &bucketWriter{bucketReader: readerOf(stored)}
	_, etag, err := w.fetch(t.Context(), formatKey)
	if err != nil {
		t.Fatal(err)
	}
	body, err := proto.Marshal(&fsmv1.StorageFormat{Generation: targetGeneration, State: fsmv1.StorageFormat_STATE_ACTIVE, Migration: testMigration})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.replace(t.Context(), formatKey, body, etag); err != nil {
		t.Fatal(err)
	}
}

// The FSMs of testdata/generate, whose type names are in what it stored. Here nothing blocks.
type (
	req  struct{ Mode string }
	resp struct{ Step string }
	note struct{ Text string }
)

func openLibrary(t *testing.T, stored *fake.S3, logs io.Writer) (m *fsm.Manager, stop func()) {
	t.Helper()
	m, err := fsm.New(fsm.Config{
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
		NodeID: "upgraded",
		Queues: map[string]int{"line": 1, "sole": 1},
		ObjectStorage: &fsm.ObjectStorageConfig{
			Bucket: stored.Bucket(), Client: stored.Client(),
			HeartbeatPeriod: 200 * time.Millisecond, ClaimInterval: 10 * time.Millisecond,
			WaitPollInterval: time.Millisecond, WaitPollMaxInterval: 5 * time.Millisecond,
			ArchiveInterval: 50 * time.Millisecond, ArchiveRetention: time.Nanosecond,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stop = sync.OnceFunc(func() { m.Shutdown(5 * time.Second) })
	t.Cleanup(stop)
	step := func(name string) fsm.Transition[req, resp] {
		return func(context.Context, *fsm.Request[req, resp]) (*fsm.Response[resp], error) {
			return fsm.NewResponse(&resp{Step: name}), nil
		}
	}
	again := func(_ context.Context, r *fsm.Request[req, resp]) (fsm.Repeat, error) {
		if r.Run().Iteration == 3 {
			return fsm.RepeatDone(), nil
		}
		return fsm.RepeatAgain(), nil
	}
	_, _, jobErr := m.Register[req, resp]("job").Start("first", step("first")).To("second", step("second")).
		End("done", fsm.WithSignals[req, resp](fsm.NewSignal[note]("note"))).Build(t.Context())
	_, _, loopErr := m.Register[req, resp]("loop").Start("first", step("first")).To("each", step("each"), fsm.RepeatWhile(again)).
		End("done").Build(t.Context())
	_, _, soleErr := m.Register[req, resp]("sole").Start("first", step("first")).To("second", step("second")).
		End("done", fsm.RunsExclusively[req, resp]("sole")).Build(t.Context())
	if err := errors.Join(jobErr, loopErr, soleErr); err != nil {
		t.Fatal(err)
	}
	return m, stop
}

func isWrite(r *http.Request) bool { return r.Method != http.MethodGet && r.Method != http.MethodHead }

// How a write goes wrong.
const (
	diesBefore = "the process dies before it"
	diesAfter  = "the process dies after it"
	unanswered = "its answer is lost"
)

// failing is a client whose nth write, from 0, goes wrong. Nothing more is sent by a process that died.
func failing(stored *fake.S3, nth int, how string) *s3.Client {
	var (
		mu   sync.Mutex
		sent int
		dead bool
	)
	return transport(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		if dead {
			return nil, errors.New("the process is dead")
		}
		if !isWrite(r) {
			return http.DefaultClient.Do(r)
		}
		sent++
		if sent != nth+1 {
			return http.DefaultClient.Do(r)
		}
		dead = how != unanswered
		if how != diesBefore {
			answer, err := http.DefaultClient.Do(r)
			if err != nil {
				return nil, err
			}
			answer.Body.Close()
		}
		return nil, errors.New("no answer")
	}).client(stored.Client())
}

// TestConversionStoppedAnywhere stops a conversion at each of its writes, in each way, and goes on with it.
// The store has to end up the same, key for key and byte for byte, as from one that was not stopped.
func TestConversionStoppedAnywhere(t *testing.T) {
	t.Parallel()
	// The other fixtures take the same writes.
	for _, name := range []string{"archived", "finish_stopped", "start_stopped", "unfinished"} {
		f := load(t, name)
		if name == "archived" {
			move("child", 1)(t, f) // for a history copy to be stopped at
		}
		want := dump(t, converted(t, f))
		writes := 0
		counting := f.store(t)
		if err := convertWith(t, counting, transport(func(r *http.Request) (*http.Response, error) {
			if isWrite(r) {
				writesMu.Lock()
				writes++
				writesMu.Unlock()
			}
			return http.DefaultClient.Do(r)
		}).client(counting.Client()), "-apply"); err != nil {
			t.Fatal(err)
		}
		if writes < 4 {
			t.Fatalf("%s took %d writes", name, writes)
		}
		for nth := range writes {
			for _, how := range []string{diesBefore, diesAfter, unanswered} {
				t.Run(fmt.Sprintf("%s/%d/%s", name, nth, how), func(t *testing.T) {
					t.Parallel()
					stored := f.store(t)
					err := convertWith(t, stored, failing(stored, nth, how), "-apply")
					// Only a lost answer can be got over, and not that of the first write, which claims the store.
					if (err != nil) != (how != unanswered || nth == 0) {
						t.Fatalf("the conversion that met it = %v", err)
					}
					if err != nil {
						if nth == 0 && how == diesBefore {
							err = convertWith(t, stored, stored.Client(), "-apply")
						} else {
							if err := convertWith(t, stored, stored.Client(), "-apply"); err == nil {
								t.Fatal("a second conversion began over the first")
							}
							err = convertWith(t, stored, stored.Client(), "-apply", "-resume")
						}
					}
					if err != nil {
						t.Fatal(err)
					}
					got := dump(t, stored)
					for key := range maps.Keys(want) {
						if body, ok := got[key]; !ok || !bytes.Equal(body, want[key]) {
							t.Errorf("%s is there: %t, and is not what an unbroken conversion leaves", key, ok)
						}
					}
					for key := range got {
						if _, ok := want[key]; !ok {
							t.Errorf("%s is left", key)
						}
					}
				})
			}
		}
	}
}

var writesMu sync.Mutex

// TestConversionLeavesWhatInventoryForetold counts what is under each prefix afterwards, against what the
// inventory worked out from the source by itself.
func TestConversionLeavesWhatInventoryForetold(t *testing.T) {
	t.Parallel()
	for _, name := range convertible {
		f := load(t, name)
		want := f.report(t, 2*time.Hour).Destination
		got := map[string]int{}
		for prefix := range want {
			got[prefix] = 0
		}
		for key := range dump(t, converted(t, f)) {
			prefix, _, _ := strings.Cut(key, "/")
			if _, counted := want[prefix+"/"]; counted {
				got[prefix+"/"]++
			}
		}
		if !maps.Equal(got, want) {
			t.Errorf("%s: %v is left, and the inventory foretold %v", name, got, want)
		}
	}
}

// TestExclusionSaysWhatIsKnown: the record of a START that left no run names its resource, by its lock or its
// event, and its parent, by its link.
func TestExclusionSaysWhatIsKnown(t *testing.T) {
	t.Parallel()
	f := load(t, "start_stopped")
	delete(f.Objects, "fsm/locks/req/event/job")
	stored := dump(t, converted(t, f))
	for _, run := range []string{"lock", "event", "index", "link"} {
		var m fsmv1.RunManifest
		if err := proto.Unmarshal(stored["runs/"+f.Runs[run]], &m); err != nil {
			t.Fatal(err)
		}
		parent := ""
		if run == "link" {
			parent = "01E5VRJ4G000000000000000A2"
		}
		if m.GetResourceType() != "req" || m.GetResourceId() != run || m.GetAction() != "job" || string(m.GetParent()) != parent {
			t.Errorf("the exclusion of %s is %v", run, &m)
		}
	}
}

// TestWriteOverSomethingElse: a write that finds another object under its key is never taken for done.
func TestWriteOverSomethingElse(t *testing.T) {
	t.Parallel()
	f := &fixture{Objects: map[string][]byte{"fsm/a": []byte("theirs")}}
	stored := f.store(t)
	w := &bucketWriter{bucketReader: readerOf(stored)}
	for name, write := range map[string]func() error{
		"create":  func() error { return w.create(t.Context(), "a", []byte("ours")) },
		"replace": func() error { return w.replace(t.Context(), "a", []byte("ours"), `"old"`) },
		"delete":  func() error { return w.remove(t.Context(), "a", `"old"`) },
	} {
		if err := write(); err == nil || string(dump(t, stored)["a"]) != "theirs" {
			t.Errorf("%s over another's object = %v", name, err)
		}
	}
}

// TestLocksGoLast: until every run version of the store has its key filled, no lock or link is touched.
// That is what a late START of the old fleet is refused by.
func TestLocksGoLast(t *testing.T) {
	t.Parallel()
	for _, name := range convertible {
		stored := load(t, name).store(t)
		var (
			mu     sync.Mutex
			locked bool
		)
		client := transport(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			switch path := r.URL.Path; {
			case !isWrite(r):
			case strings.Contains(path, "/fsm/locks/"), r.Method == http.MethodDelete:
				locked = true
			case locked && strings.Contains(path, "/fsm/runs/"):
				t.Errorf("%s: %s %s after a lock or a link", name, r.Method, path)
			}
			return http.DefaultClient.Do(r)
		}).client(stored.Client())
		if err := convertWith(t, stored, client, "-apply"); err != nil {
			t.Fatal(err)
		}
	}
}

// TestLateFormat1Writes sends again, after a conversion, what the old fleet may have had on its way: every
// manifest as a create, and every manifest, lock and roster over the one it had read.
func TestLateFormat1Writes(t *testing.T) {
	t.Parallel()
	for _, name := range convertible {
		f := load(t, name)
		stored := f.store(t)
		etags := map[string]string{}
		b := readerOf(stored)
		for key := range f.Objects {
			var err error
			if _, etags[key], err = b.fetch(t.Context(), strings.TrimPrefix(key, "fsm/")); err != nil {
				t.Fatal(err)
			}
		}
		if err := convertWith(t, stored, stored.Client(), "-apply"); err != nil {
			t.Fatal(err)
		}
		before := dump(t, stored)
		send := func(key string, condition func(*s3.PutObjectInput)) {
			in := &s3.PutObjectInput{Bucket: aws.String(stored.Bucket()), Key: &key, Body: strings.NewReader("late")}
			condition(in)
			if _, err := stored.Client().PutObject(t.Context(), in); err == nil {
				t.Errorf("%s: a late write of %s landed", name, key)
			}
		}
		for key, etag := range etags {
			switch strings.Split(key, "/")[1] {
			case "runs", "locks", "queues":
				send(key, func(in *s3.PutObjectInput) { in.IfMatch = &etag })
			}
		}
		for run, version := range f.Runs {
			if run == "parent" && name == "start_stopped" {
				continue
			}
			send("fsm/runs/"+version, ifAbsent)
		}
		if !maps.EqualFunc(before, dump(t, stored), bytes.Equal) {
			t.Errorf("%s: late writes changed the store", name)
		}
	}
}

// TestConvertRefuses: whatever is refused leaves the store as it was.
func TestConvertRefuses(t *testing.T) {
	t.Parallel()
	mark := func(state fsmv1.StorageFormat_State, generation int32, migration string) func(*testing.T, *fixture) {
		return func(t *testing.T, f *fixture) {
			body, err := proto.Marshal(&fsmv1.StorageFormat{State: state, Generation: generation, Migration: migration})
			if err != nil {
				t.Fatal(err)
			}
			f.Objects["fsm/format"] = body
		}
	}
	const migrating, active = fsmv1.StorageFormat_STATE_MIGRATING, fsmv1.StorageFormat_STATE_ACTIVE
	for name, tc := range map[string]struct {
		of     string
		change func(*testing.T, *fixture)
		extra  []string
	}{
		"two unfinished runs":       {"conflict", all(), []string{"-apply"}},
		"the same, dry":             {"conflict", all(), nil},
		"a migration under way":     {"finished", mark(migrating, targetGeneration, testMigration), []string{"-apply"}},
		"another's migration":       {"finished", mark(migrating, targetGeneration, "01MB0000000000000000000001"), []string{"-apply", "-resume"}},
		"another generation's":      {"finished", mark(migrating, targetGeneration-1, testMigration), []string{"-apply", "-resume"}},
		"a store that is active":    {"finished", mark(active, targetGeneration, testMigration), []string{"-apply", "-resume"}},
		"nothing to resume":         {"finished", all(), []string{"-apply", "-resume"}},
		"an empty format record":    {"finished", put("format", ""), []string{"-apply", "-resume"}},
		"an identifier that is not": {"finished", all(), []string{"-apply", "-migration", "today"}},
		"a development format":      {"finished", all(), []string{"-apply", "-development=false"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, tc.of)
			tc.change(t, f)
			stored := f.store(t)
			before := dump(t, stored)
			if err := convertWith(t, stored, stored.Client(), tc.extra...); err == nil {
				t.Error("it was not refused")
			}
			if !maps.EqualFunc(before, dump(t, stored), bytes.Equal) {
				t.Error("the store was changed")
			}
		})
	}
}

// TestLockHeldByADeadStart: an unfinished run without its lock, which a START that then died took, gets it
// back. An operator who ends one of two unfinished runs can leave a store like this.
func TestLockHeldByADeadStart(t *testing.T) {
	t.Parallel()
	const dead = "01E5VRJ4G000000000000000A1"
	f := load(t, "unfinished")
	f.Objects["fsm/locks/req/loop/loop"] = []byte(dead)
	stored := dump(t, converted(t, f))
	var lock fsmv1.ResourceLock
	if err := proto.Unmarshal(stored["locks/req/loop/loop"], &lock); err != nil || string(lock.GetRunVersion()) != f.Runs["loop"] {
		t.Errorf("the lock is %q (%v), want run %s's", stored["locks/req/loop/loop"], err, f.Runs["loop"])
	}
	if stored["runs/"+dead] == nil {
		t.Error("the dead START's version is free")
	}
}

// TestResumeOverTwoLiveRuns: a manifest that landed late can make a second unfinished run on a resource after
// the scan. A resume must say so, whichever of the two it meets first, and touch no lock.
func TestResumeOverTwoLiveRuns(t *testing.T) {
	t.Parallel()
	f := load(t, "conflict")
	body, err := proto.Marshal(&fsmv1.StorageFormat{State: fsmv1.StorageFormat_STATE_MIGRATING, Generation: targetGeneration, Migration: testMigration})
	if err != nil {
		t.Fatal(err)
	}
	f.Objects["fsm/format"] = body
	// Nor is a lock taken from an unfinished run that should not have it.
	mistaken := load(t, "unfinished")
	mistaken.Objects["fsm/format"] = body
	mistaken.Objects["fsm/locks/req/loop/loop"] = []byte(mistaken.Runs["running"])
	stored := mistaken.store(t)
	if err := convertWith(t, stored, stored.Client(), "-apply", "-resume"); err == nil || string(dump(t, stored)["locks/req/loop/loop"]) != mistaken.Runs["running"] {
		t.Errorf("the resume over a mistaken lock = %v", err)
	}
	for range 10 {
		stored := f.store(t)
		if err := convertWith(t, stored, stored.Client(), "-apply", "-resume"); err == nil || !strings.Contains(err.Error(), f.Runs["holder"]) || !strings.Contains(err.Error(), f.Runs["lockless"]) {
			t.Fatalf("the resume = %v, want both runs named", err)
		}
		if lock := dump(t, stored)["locks/req/contended/job"]; string(lock) != f.Runs["holder"] {
			t.Fatalf("the lock was changed to %q", lock)
		}
	}
}

// TestResumeRepairs: whatever a converted store has lost of what the conversion made, a resume puts back.
// But for an exclusion, whose evidence may have gone with the lock: verification finds that one missing.
func TestResumeRepairs(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"archived", "finished", "unfinished"} {
		f := load(t, name)
		stored := converted(t, f)
		want := dump(t, stored)
		for key := range want {
			if _, source := f.Objects["fsm/"+key]; source && !strings.HasPrefix(key, "locks/") && !strings.HasPrefix(key, "children/") || key == formatKey {
				continue
			}
			if _, err := stored.Client().DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(stored.Bucket()), Key: aws.String("fsm/" + key)}); err != nil {
				t.Fatal(err)
			}
			if err := convertWith(t, stored, stored.Client(), "-apply", "-resume"); err != nil {
				t.Fatal(err)
			}
			if got := dump(t, stored); !maps.EqualFunc(got, want, bytes.Equal) {
				t.Errorf("%s: %s was lost, and a resume leaves %d keys of %d", name, key, len(got), len(want))
				stored = converted(t, f)
			}
		}
	}
}

// TestResumeKeepsARunThatLostItsRecord: a converted lock says that its run was an unfinished one. If its record
// is gone, a resume must not take the run for a START that left none, and close its version.
func TestResumeKeepsARunThatLostItsRecord(t *testing.T) {
	t.Parallel()
	f := load(t, "unfinished")
	stored := converted(t, f)
	if _, err := stored.Client().DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(stored.Bucket()), Key: aws.String("fsm/runs/" + f.Runs["child"])}); err != nil {
		t.Fatal(err)
	}
	before := dump(t, stored)
	if err := convertWith(t, stored, stored.Client(), "-apply", "-resume"); err == nil || !strings.Contains(err.Error(), f.Runs["child"]) {
		t.Errorf("the resume = %v, want the run named", err)
	}
	if !maps.EqualFunc(before, dump(t, stored), bytes.Equal) {
		t.Error("the resume changed the store")
	}
}

// TestHistoryIsFoundByUTCDate: a record filed under another day than the one in UTC gets a copy there, of a
// retained run and an archived one, and stays where it was.
func TestHistoryIsFoundByUTCDate(t *testing.T) {
	t.Parallel()
	for of, run := range map[string]string{"finished": "parent", "archived": "child"} {
		for _, days := range []int{-1, 1} {
			f := load(t, of)
			utc := strings.TrimPrefix(f.key(t, "history/", run), "fsm/")
			record := f.Objects["fsm/"+utc]
			move(run, days)(t, f)
			elsewhere := strings.TrimPrefix(f.key(t, "history/", run), "fsm/")
			stored := dump(t, converted(t, f))
			if !bytes.Equal(stored[utc], record) || !bytes.Equal(stored[elsewhere], record) {
				t.Errorf("%s of %s: %s has %d bytes and %s has %d, want %d in both", run, of, utc, len(stored[utc]), elsewhere, len(stored[elsewhere]), len(record))
			}
		}
	}
}

// TestDryRunIsTheConversion: without -apply nothing is sent, and what is listed is what -apply writes.
func TestDryRunIsTheConversion(t *testing.T) {
	t.Parallel()
	for _, name := range convertible {
		f := load(t, name)
		stored := f.store(t)
		before := dump(t, stored)
		var out strings.Builder
		if err := run(t.Context(), []string{"convert", "-bucket", stored.Bucket(), "-migration", testMigration}, &out,
			func(context.Context, string) (*s3.Client, error) { return stored.Client(), nil }); err != nil {
			t.Fatal(err)
		}
		if !maps.EqualFunc(before, dump(t, stored), bytes.Equal) {
			t.Fatalf("%s: a dry run changed the store", name)
		}

		after := dump(t, converted(t, f))
		var want []string
		for key, body := range after {
			switch was, ok := before[key]; {
			case !ok:
				want = append(want, "create "+key)
			case !bytes.Equal(was, body):
				want = append(want, "replace "+key)
			}
		}
		for key := range before {
			if _, ok := after[key]; !ok {
				want = append(want, "delete "+key)
			}
		}
		var listed []string
		for line := range strings.Lines(out.String()) {
			verb, key, _ := strings.Cut(strings.TrimSpace(line), " ")
			// A create of what is there already is listed too: a link that survived.
			if _, ok := before[key]; verb == "create" && ok {
				continue
			}
			if verb == "create" || verb == "replace" || verb == "delete" {
				listed = append(listed, verb+" "+key)
			}
		}
		slices.Sort(want)
		slices.Sort(listed)
		if !slices.Equal(listed, want) {
			t.Errorf("%s: listed\n%s\nand -apply does\n%s", name, strings.Join(listed, "\n"), strings.Join(want, "\n"))
		}
	}
}

// TestEveryFormat1FieldIsConverted fills each field of a format 1 manifest, by descriptor, and finds it in the
// converted one under the same number and name, but for those format 2 has another way to say.
func TestEveryFormat1FieldIsConverted(t *testing.T) {
	t.Parallel()
	dropped := []protoreflect.Name{"owner_node", "lease_expiry", "completed_at"}
	fields := (&format1v1.RunManifest{}).ProtoReflect().Descriptor().Fields()
	target := (&fsmv1.RunManifest{}).ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		same := target.ByNumber(field.Number())
		if slices.Contains(dropped, field.Name()) {
			continue
		}
		if same == nil || same.Name() != field.Name() || same.Kind() != field.Kind() || same.Cardinality() != field.Cardinality() || same.HasPresence() != field.HasPresence() {
			t.Errorf("format 2 does not have %s as format 1 does: %v", field.Name(), same)
		}
	}

	f := load(t, "unfinished")
	key := f.key(t, "runs/", "queued")
	alter(t, f, key, &format1v1.RunManifest{}, func(m *format1v1.RunManifest) {
		m.OwnerNode, m.LeaseExpiry, m.LeaseEpoch, m.RetryCount = "node-1", 1, 7, 3
		m.ConsumedSignals, m.LatestResponse, m.TraceContext = []string{"s"}, []byte{}, map[string]string{"a": "1", "b": "2"}
	})
	var old format1v1.RunManifest
	var got fsmv1.RunManifest
	if err := errors.Join(proto.Unmarshal(f.Objects[key], &old), proto.Unmarshal(dump(t, converted(t, f))[strings.TrimPrefix(key, "fsm/")], &got)); err != nil {
		t.Fatal(err)
	}
	old.OwnerNode, old.LeaseExpiry = "", 0
	body, err := proto.Marshal(&old)
	if err != nil {
		t.Fatal(err)
	}
	var want fsmv1.RunManifest
	if err := proto.Unmarshal(body, &want); err != nil {
		t.Fatal(err)
	}
	want.Generation = targetGeneration
	if !proto.Equal(&got, &want) {
		t.Errorf("converted to %v, want %v", &got, &want)
	}
}

// TestTargetIsTheLibrarys holds the generation convert writes to the one the library runs.
func TestTargetIsTheLibrarys(t *testing.T) {
	t.Parallel()
	source, err := os.ReadFile("../../objstore_format.go")
	if err != nil {
		t.Fatal(err)
	}
	stated := regexp.MustCompile(`(?m)^const storageGeneration int32 = (\d+)$`).FindSubmatch(source)
	if stated == nil || string(stated[1]) != strconv.Itoa(int(targetGeneration)) {
		t.Errorf("the library runs generation %s and convert writes %d: look at what the new layout asks of a converted store", stated, targetGeneration)
	}
}

// TestNoCompletionTime: a finished run that does not say when it ended is due as of the migration.
func TestNoCompletionTime(t *testing.T) {
	t.Parallel()
	f := load(t, "finished")
	alterManifest("parent", func(m *format1v1.RunManifest) { m.CompletedAt = 0 })(t, f)
	key := fmt.Sprintf("archive-due/%010d/%s", ulid.Time(ulid.MustParse(testMigration).Time()).Unix(), f.Runs["parent"])
	if _, ok := dump(t, converted(t, f))[key]; !ok {
		t.Errorf("there is no marker %s", key)
	}
}
