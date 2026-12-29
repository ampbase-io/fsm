package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// convertedFrom converts a fixture and returns the store with the path of its source inventory.
func convertedFrom(t *testing.T, f *fixture) (*fake.S3, string) {
	t.Helper()
	stored := f.store(t)
	path := inventoryOf(t, stored)
	if err := convertWith(t, stored, stored.Client(), "-apply", "-inventory", path); err != nil {
		t.Fatal(err)
	}
	return stored, path
}

// TestConvertedStoresVerify: what a conversion leaves of each fixture passes, every check having examined all it
// had to, and is not changed by it.
func TestConvertedStoresVerify(t *testing.T) {
	t.Parallel()
	examined := map[check]int{}
	for _, name := range append([]string{"moved"}, convertible...) {
		f := &fixture{}
		if name == "moved" { // a history record under another day
			f = load(t, "archived")
			move("child", 1)(t, f)
		} else {
			f = load(t, name)
		}
		stored, inventory := convertedFrom(t, f)
		before := dump(t, stored)
		path := filepath.Join(t.TempDir(), "report")
		if out, err := command(t, stored, "verify", "-inventory", inventory, "-report", path); err != nil {
			t.Errorf("%s: %v\n%s", name, err, out)
		}
		if after := dump(t, stored); len(after) != len(before) {
			t.Errorf("%s: verify changed the store", name)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var r verifyReport
		if err := json.Unmarshal(body, &r); err != nil || r.Result != resultVerified || len(r.Checks) != len(allChecks) {
			t.Fatalf("%s: the report is %s (%v)", name, body, err)
		}
		if want := map[string]int{"start_stopped": 4}[name]; r.Excluded != want {
			t.Errorf("%s: %d versions excluded, want %d", name, r.Excluded, want)
		}
		total := 0
		for _, c := range r.Checks {
			examined[c.Check] += c.Examined
			total += c.Examined
		}
		if total != len(before) {
			t.Errorf("%s: %d keys examined of %d", name, total, len(before))
		}
	}
	for _, c := range allChecks {
		if examined[c] == 0 {
			t.Errorf("no fixture has anything for %q", c)
		}
	}
}

// broken changes the converted store of a fixture, by the fixture's names.
type broken func(t *testing.T, f *fixture, stored *fake.S3)

// overwrite writes a key whatever is under it, by a conditional write as the fake asks for one.
func overwrite(t *testing.T, stored *fake.S3, key string, body []byte) {
	t.Helper()
	w := &bucketWriter{bucketReader: readerOf(stored)}
	_, etag, err := w.fetch(t.Context(), key)
	if errors.Is(err, errGone) {
		err = w.create(t.Context(), key, body)
	} else if err == nil {
		err = w.replace(t.Context(), key, body, etag)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// at is the one key under a prefix that holds the named run's version, or the prefix itself for no run.
func at(t *testing.T, f *fixture, stored *fake.S3, prefix, run string) string {
	t.Helper()
	if run == "" {
		return prefix
	}
	version := ulid.MustParse(f.Runs[run])
	inverted := version
	for i := range inverted {
		inverted[i] = ^inverted[i]
	}
	var found []string
	for key := range dump(t, stored) {
		if strings.HasPrefix(key, prefix) && (strings.Contains(key, version.String()) || strings.Contains(key, inverted.String())) {
			found = append(found, key)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d keys under %s of run %s: %q", len(found), prefix, run, found)
	}
	return found[0]
}

func gone(prefix, run string) broken {
	return func(t *testing.T, f *fixture, stored *fake.S3) {
		key := "fsm/" + at(t, f, stored, prefix, run)
		if _, err := stored.Client().DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(stored.Bucket()), Key: &key}); err != nil {
			t.Fatal(err)
		}
	}
}

func extra(key, body string) broken {
	return func(t *testing.T, _ *fixture, stored *fake.S3) { overwrite(t, stored, key, []byte(body)) }
}

func holding(prefix, run, body string) broken {
	return func(t *testing.T, f *fixture, stored *fake.S3) {
		overwrite(t, stored, at(t, f, stored, prefix, run), []byte(body))
	}
}

func changedTo[M proto.Message](prefix, run string, m M, change func(M)) broken {
	return func(t *testing.T, f *fixture, stored *fake.S3) {
		key := at(t, f, stored, prefix, run)
		m := proto.Clone(m).(M)
		if err := proto.Unmarshal(dump(t, stored)[key], m); err != nil {
			t.Fatal(err)
		}
		change(m)
		body, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		overwrite(t, stored, key, body)
	}
}

func record(run string, change func(*fsmv1.RunManifest)) broken {
	return changedTo("runs/", run, &fsmv1.RunManifest{}, change)
}

// TestVerifyFindsOneThingWrong breaks one thing in a store that verifies, for every check there is, and
// expects a refusal that names it.
func TestVerifyFindsOneThingWrong(t *testing.T) {
	t.Parallel()
	const stray = "01E5VRJ4G000000000000000A1"
	field := func(n protowire.Number) func(*fsmv1.RunManifest) {
		return func(m *fsmv1.RunManifest) {
			m.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, n, protowire.VarintType), 1900000000))
		}
	}
	type m = fsmv1.RunManifest
	for name, tc := range map[string]struct {
		of    string
		wrong broken
		check check // that finds it, or none for a key nothing owes
	}{
		"no format record":           {"finished", gone("format", ""), checkFormat},
		"an active store":            {"finished", changedTo("format", "", &fsmv1.StorageFormat{}, func(r *fsmv1.StorageFormat) { r.State = fsmv1.StorageFormat_STATE_ACTIVE }), checkFormat},
		"another migration's":        {"finished", changedTo("format", "", &fsmv1.StorageFormat{}, func(r *fsmv1.StorageFormat) { r.Migration = stray }), checkFormat},
		"another generation":         {"finished", changedTo("format", "", &fsmv1.StorageFormat{}, func(r *fsmv1.StorageFormat) { r.Generation++ }), checkFormat},
		"a finished run lost":        {"finished", gone("runs/", "loop"), checkFinished},
		"an unfinished run lost":     {"unfinished", gone("runs/", "loop"), checkUnfinished},
		"an empty manifest":          {"finished", holding("runs/", "loop", ""), checkFinished},
		"an unconverted manifest":    {"unfinished", record("loop", func(m *m) { m.Generation = 0 }), checkUnfinished},
		"an owner":                   {"unfinished", record("loop", func(m *m) { m.OwnerNode = "node-1" }), checkUnfinished},
		"an owner's epoch":           {"finished", record("loop", func(m *m) { m.OwnerEpoch = 1 }), checkFinished},
		"a token reset":              {"unfinished", record("loop", func(m *m) { m.LeaseEpoch = 0 }), checkUnfinished},
		"a field of format 1 left":   {"unfinished", record("loop", field(23)), checkUnfinished},
		"format 1's completion time": {"finished", record("loop", field(27)), checkFinished},
		"a field of neither format":  {"finished", record("loop", field(99)), checkFinished},
		"transitions lost":           {"unfinished", record("loop", func(m *m) { m.CompletedStates = nil }), checkUnfinished},
		"iterations lost":            {"unfinished", record("loop", func(m *m) { m.Iterations = nil }), checkUnfinished},
		"an unfinished run's answer": {"unfinished", record("loop", func(m *m) { m.LatestResponse = nil }), checkUnfinished},
		"a run that went back":       {"finished", record("loop", func(m *m) { m.Status = fsmv1.RunState_RUN_STATE_RUNNING }), checkFinished},
		"no final state":             {"finished", record("loop", func(m *m) { m.FinalState = "" }), checkFinished},
		"a halted run's response":    {"finished", record("halted", func(m *m) { m.LatestResponse = []byte("x") }), checkFinished},
		"another outcome":            {"finished", record("halted", func(m *m) { m.Error = "" }), checkFinished},
		"another stamp":              {"finished", record("loop", func(m *m) { m.CompletionStamp++ }), checkFinished},
		"an abort cause":             {"finished", record("loop", func(m *m) { m.AbortCause = 1 }), checkFinished},
		"no resource entry":          {"finished", gone("runs-by-resource/", "loop"), checkEntry},
		"an entry with a body":       {"finished", holding("runs-by-resource/", "loop", "x"), checkEntry},
		"no completion entry":        {"finished", gone("runs-by-parent/", "child"), checkCompletion},
		"no marker":                  {"finished", gone("archive-due/", "loop"), checkMarker},
		"no compact record":          {"archived", gone("runs/", "child"), checkArchived},
		"a compact record's parent":  {"archived", record("child", func(m *m) { m.Parent = nil }), checkArchived},
		"a compact record's outcome": {"archived", record("halted", func(m *m) { m.Error = "" }), checkArchived},
		"a compact record's stamp":   {"archived", record("child", func(m *m) { m.CompletionStamp++ }), checkArchived},
		"a free excluded version":    {"start_stopped", gone("runs/", "event"), checkExcluded},
		"an exclusion called abort":  {"start_stopped", record("event", func(m *m) { m.AbortCause = 2 }), checkExcluded},
		"an exclusion with a run's":  {"start_stopped", record("event", func(m *m) { m.StartEventKey = []byte("x") }), checkExcluded},
		"no lock":                    {"unfinished", gone("locks/req/loop/loop", ""), checkLock},
		"a format 1 lock": {"unfinished", func(t *testing.T, f *fixture, stored *fake.S3) {
			overwrite(t, stored, "locks/req/loop/loop", []byte(f.Runs["loop"]))
		}, checkLock},
		"a lock with no parent":       {"unfinished", changedTo("locks/req/child/job", "", &fsmv1.ResourceLock{}, func(l *fsmv1.ResourceLock) { l.Parent = nil }), checkLock},
		"no link":                     {"unfinished", gone("children/", "child"), checkLink},
		"another link":                {"unfinished", holding("children/", "child", "x"), checkLink},
		"another capacity":            {"unfinished", changedTo("queues/line", "", &fsmv1.QueueFile{}, func(q *fsmv1.QueueFile) { q.Capacity = 9 }), checkRoster},
		"an admission":                {"unfinished", changedTo("queues/line", "", &fsmv1.QueueFile{}, func(q *fsmv1.QueueFile) { q.Jobs = []*fsmv1.QueueJob{{}} }), checkRoster},
		"a roster that may come back": {"unfinished", changedTo("queues/line", "", &fsmv1.QueueFile{}, func(q *fsmv1.QueueFile) { q.Revision = 0 }), checkRoster},
		"a lost cancel":               {"unfinished", gone("cancel/", "canceled"), checkUnchanged},
		"another cancel":              {"unfinished", holding("cancel/", "canceled", "operatoR"), checkUnchanged},
		"a lost signal":               {"unfinished", gone("signals/", "signaled"), checkUnchanged},
		"a lost history":              {"finished", gone("history/", "loop"), checkUnchanged},
		"a second marker":             {"finished", extra("archive-due/0000000001/"+stray, ""), ""},
		"a format 1 lock landed":      {"finished", extra("locks/a/b/c", stray), ""},
		"a link of a finished child": {"finished", func(t *testing.T, f *fixture, stored *fake.S3) {
			overwrite(t, stored, "children/"+f.Runs["parent"]+"/"+f.Runs["child"], []byte(f.Runs["child"]))
		}, ""},
		"a run nobody inventoried": {"finished", extra("runs/"+stray, "x"), ""},
		"a node's registration":    {"finished", extra("nodes/n", "x"), ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, tc.of)
			stored, inventory := convertedFrom(t, f)
			tc.wrong(t, f, stored)
			out, err := command(t, stored, "verify", "-inventory", inventory, "-report", filepath.Join(t.TempDir(), "report"))
			if !errors.Is(err, errRefused) {
				t.Fatalf("got %v, want a refusal\n%s", err, out)
			}
			if want := cmp.Or(string(tc.check), "nothing in the source asks for it"); !slices.ContainsFunc(strings.Split(out, "\n"), func(line string) bool {
				found := strings.Contains(line, "  missing ") || strings.Contains(line, "  not_as_owed ") || strings.Contains(line, "  surplus ")
				return found && strings.Contains(line, want)
			}) {
				t.Errorf("%q does not find it:\n%s", want, out)
			}
		})
	}
}

// TestVerifyCopiedHistory: the copy under the UTC date is held to the original.
func TestVerifyCopiedHistory(t *testing.T) {
	t.Parallel()
	// One of each date is what a finish and an archive pass in two time zones leave.
	for _, of := range []string{"archived", "finished"} {
		f := load(t, of)
		key := f.key(t, "history/", "child")
		body := f.Objects[key]
		move("child", -1)(t, f)
		f.Objects[key] = body
		stored, inventory := convertedFrom(t, f)
		if out, err := command(t, stored, "verify", "-inventory", inventory, "-report", filepath.Join(t.TempDir(), "r")); err != nil {
			t.Errorf("%s with two histories of a run: %v\n%s", of, err, out)
		}
	}
	for name, body := range map[string][]byte{"missing": nil, "another": []byte("x")} {
		f := load(t, "archived")
		utc := strings.TrimPrefix(f.key(t, "history/", "child"), "fsm/")
		move("child", 1)(t, f)
		stored, inventory := convertedFrom(t, f)
		if body == nil {
			gone(utc, "")(t, f, stored)
		} else {
			overwrite(t, stored, utc, body)
		}
		if out, err := command(t, stored, "verify", "-inventory", inventory, "-report", filepath.Join(t.TempDir(), "r")); !errors.Is(err, errRefused) || !strings.Contains(out, string(checkCopy)) {
			t.Errorf("a copy that is %s: %v\n%s", name, err, out)
		}
	}
}

// TestVerifyCannotPassUnread: whatever keeps verification from seeing the store whole, or from knowing the
// source, is no pass.
func TestVerifyCannotPassUnread(t *testing.T) {
	t.Parallel()
	f := load(t, "archived")
	stored, inventory := convertedFrom(t, f)
	inv, err := readInventory(inventory)
	if err != nil {
		t.Fatal(err)
	}
	result := func(b *bucketReader, inv *inventoryFile) *verifyReport { return verify(t.Context(), b, inv) }
	if r := result(readerOf(stored), inv); r.Result != resultVerified {
		t.Fatalf("the store does not verify: %+v", r)
	}

	for name, path := range map[string]string{"the listing": "", "a record": "/runs/", "a history a record is held to": "/history/"} {
		b := readerOf(stored)
		b.client = transport(func(r *http.Request) (*http.Response, error) {
			if listing := r.URL.Query().Has("list-type"); path == "" && listing || path != "" && !listing && strings.Contains(r.URL.Path, path) {
				return answer(r, http.StatusForbidden, ""), nil
			}
			return http.DefaultClient.Do(r)
		}).client(b.client)
		if r := result(b, inv); r.Result != resultIncomplete || r.Error == "" {
			t.Errorf("%s was not read, and the result is %s", name, r.Result)
		}
	}

	// A key that comes or goes once the store has been listed.
	for name, change := range map[string]func(){
		"a late lock":    func() { extra("locks/a/b/c", "01E5VRJ4G000000000000000A1")(t, f, stored) },
		"an entry taken": func() { gone("runs-by-resource/", "child")(t, f, stored) },
	} {
		b := readerOf(stored)
		var once sync.Once
		b.client = transport(func(r *http.Request) (*http.Response, error) {
			if !r.URL.Query().Has("list-type") {
				once.Do(change)
			}
			return http.DefaultClient.Do(r)
		}).client(b.client)
		if r := result(b, inv); r.Result == resultVerified {
			t.Errorf("%s during the verification, and the result is %s", name, r.Result)
		}
		stored, inventory = convertedFrom(t, f)
		if inv, err = readInventory(inventory); err != nil {
			t.Fatal(err)
		}
	}

	for name, change := range map[string]func(*inventoryFile){
		"an archived run left out": func(i *inventoryFile) {
			i.lines[slices.IndexFunc(i.lines, func(l inventoryLine) bool { return l.Kind == kindHistory && l.Run != nil })].Run = nil
		},
		"another prefix": func(i *inventoryFile) { i.header.Prefix = "other/" },
		"another bucket": func(i *inventoryFile) { i.header.Bucket = "other" },
		"no migration":   func(i *inventoryFile) { i.header.Migration = "" },
		"a run left out": func(i *inventoryFile) {
			i.lines[slices.IndexFunc(i.lines, func(l inventoryLine) bool { return l.Kind == kindManifest })].Run = nil
		},
		"a holder left out": func(i *inventoryFile) {
			i.lines[slices.IndexFunc(i.lines, func(l inventoryLine) bool { return l.Kind == kindLock })].Holder = ""
		},
		"an unknown class": func(i *inventoryFile) {
			i.lines[slices.IndexFunc(i.lines, func(l inventoryLine) bool { return l.Run != nil })].Run.Class = "lost"
		},
		"nothing in it":      func(i *inventoryFile) { i.lines = nil },
		"another's identity": func(i *inventoryFile) { i.header.Migration = "01MB0000000000000000000001" },
	} {
		copied, err := readInventory(inventory)
		if err != nil {
			t.Fatal(err)
		}
		change(copied)
		if r := result(readerOf(stored), copied); r.Result == resultVerified {
			t.Errorf("an inventory with %s verified the store", name)
		}
	}
	if _, err := command(t, stored, "verify", "-report", filepath.Join(t.TempDir(), "r")); err == nil {
		t.Error("a store was verified without an inventory")
	}
}

type inventoryFile = inventory

// TestChecksAreAllReported: a check that is owed and not in the list of them would go unseen.
func TestChecksAreAllReported(t *testing.T) {
	t.Parallel()
	source, err := os.ReadFile("verify.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := bytes.Count(source, []byte(" check = \""))
	if declared != len(allChecks) || declared == 0 {
		t.Errorf("%d checks are declared and %d reported", declared, len(allChecks))
	}
}
