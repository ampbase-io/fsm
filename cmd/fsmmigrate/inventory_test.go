package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// fixture is a bucket v0.1.1 wrote: see testdata/generate.
type fixture struct {
	Library string            `json:"library"`
	Sum     string            `json:"sum"`
	Taken   int64             `json:"taken"`
	Runs    map[string]string `json:"runs"`
	Objects map[string][]byte `json:"objects"`
}

func load(t *testing.T, name string) *fixture {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", "format1", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(body, &f); err != nil {
		t.Fatal(err)
	}
	return &f
}

// store puts the fixture's objects in a fake.
func (f *fixture) store(t *testing.T) *fake.S3 {
	t.Helper()
	stored := fake.NewS3(t)
	for key, body := range f.Objects {
		if _, err := stored.Client().PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(stored.Bucket()), Key: &key, Body: bytes.NewReader(body), IfNoneMatch: aws.String("*"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	return stored
}

func readerOf(stored *fake.S3) *bucketReader {
	return &bucketReader{client: stored.Client(), name: stored.Bucket(), prefix: "fsm/"}
}

// report scans the fixture as of a time after it was taken.
func (f *fixture) report(t *testing.T, after time.Duration) *report {
	t.Helper()
	b := readerOf(f.store(t))
	now := time.UnixMilli(f.Taken).Add(after)
	src, err := scan(t.Context(), b, now)
	if err != nil {
		t.Fatal(err)
	}
	return newReport(b, src, now, now, nil)
}

// brief is each finding as "problem key", with the versions in it replaced by the names of their runs.
func (f *fixture) brief(r *report) []string {
	var names []string
	for name, version := range f.Runs {
		names = append(names, version, "<"+name+">")
	}
	named := strings.NewReplacer(names...)
	found := []string{}
	for _, finding := range r.Findings {
		key := named.Replace(finding.Key)
		if last := key[strings.LastIndex(key, "/")+1:]; strings.HasPrefix(key, "events/") {
			key = strings.TrimSuffix(key, last) + "*"
		}
		found = append(found, string(finding.Problem)+" "+key)
	}
	slices.Sort(found)
	return found
}

func TestInventoryOfWhatV011Wrote(t *testing.T) {
	t.Parallel()

	expired := 2 * time.Hour // past every lease in the fixtures
	for name, tc := range map[string]struct {
		after    time.Duration
		result   string
		runs     map[class]int
		dest     map[string]int
		findings []string
	}{
		"finished": {
			result: resultClean,
			runs:   map[class]int{classFinished: 9},
			dest:   map[string]int{"runs/": 9, "runs-by-resource/": 9, "runs-by-parent/": 1, "archive-due/": 9, "locks/": 0, "children/": 0, "queues/": 2},
			findings: []string{
				"response_not_on_finish events/halted/job/<halted>/*",
			},
		},
		"archived": {
			after:  expired,
			result: resultClean,
			runs:   map[class]int{classArchived: 6, classUnfinished: 1},
			dest:   map[string]int{"runs/": 7, "runs-by-resource/": 6, "runs-by-parent/": 2, "archive-due/": 0, "locks/": 1, "children/": 1, "queues/": 1},
		},
		"unfinished": {
			result: resultClean,
			runs:   map[class]int{classUnfinished: 11},
			dest:   map[string]int{"runs/": 11, "runs-by-resource/": 0, "runs-by-parent/": 0, "archive-due/": 0, "locks/": 11, "children/": 1, "queues/": 2},
		},
		"owned": {
			result: resultRefused,
			runs:   map[class]int{classUnfinished: 11},
			dest:   map[string]int{"runs/": 11, "runs-by-resource/": 0, "runs-by-parent/": 0, "archive-due/": 0, "locks/": 11, "children/": 1, "queues/": 2},
			findings: []string{
				"unexpired_lease runs/<after>", "unexpired_lease runs/<canceled>", "unexpired_lease runs/<child>",
				"unexpired_lease runs/<delayed>", "unexpired_lease runs/<loop>", "unexpired_lease runs/<queued>",
				"unexpired_lease runs/<running>", "unexpired_lease runs/<signaled>", "unexpired_lease runs/<sole>",
			},
		},
		"start_stopped": {
			result: resultClean,
			runs:   map[class]int{classExcluded: 4},
			dest:   map[string]int{"runs/": 4, "runs-by-resource/": 0, "runs-by-parent/": 0, "archive-due/": 0, "locks/": 0, "children/": 0, "queues/": 0},
			findings: []string{
				"lock_to_delete locks/req/event/job", "lock_to_delete locks/req/index/job",
				"lock_to_delete locks/req/link/job", "lock_to_delete locks/req/lock/job",
				"to_be_excluded locks/req/event/job", "to_be_excluded locks/req/index/job",
				"to_be_excluded locks/req/link/job", "to_be_excluded locks/req/lock/job",
			},
		},
		"finish_stopped": {
			after:  expired,
			result: resultClean,
			runs:   map[class]int{classFinished: 3, classUnfinished: 1},
			dest:   map[string]int{"runs/": 4, "runs-by-resource/": 3, "runs-by-parent/": 0, "archive-due/": 3, "locks/": 1, "children/": 0, "queues/": 1},
			findings: []string{
				"lock_to_delete locks/req/lock/job",
			},
		},
		"complete_lost": {
			result:   resultClean,
			runs:     map[class]int{classFinished: 1},
			dest:     map[string]int{"runs/": 1, "runs-by-resource/": 1, "runs-by-parent/": 0, "archive-due/": 1, "locks/": 0, "children/": 0, "queues/": 0},
			findings: []string{"response_newer_on_finish events/lost/job/<lost>/*"},
		},
		"conflict": {
			result:   resultRefused,
			runs:     map[class]int{classUnfinished: 2},
			dest:     map[string]int{"runs/": 2, "runs-by-resource/": 0, "runs-by-parent/": 0, "archive-due/": 0, "locks/": 2, "children/": 0, "queues/": 0},
			findings: []string{"two_unfinished_runs locks/req/contended/job"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, name)
			r := f.report(t, tc.after)
			if r.Result != tc.result {
				t.Errorf("result %s, want %s", r.Result, tc.result)
			}
			if !maps.Equal(r.Runs, tc.runs) {
				t.Errorf("runs %v, want %v", r.Runs, tc.runs)
			}
			if !maps.Equal(r.Destination, tc.dest) {
				t.Errorf("destination %v, want %v", r.Destination, tc.dest)
			}
			if got := f.brief(r); !slices.Equal(got, tc.findings) {
				t.Errorf("findings\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.findings, "\n"))
			}
			keys := 0
			for _, n := range r.Keys {
				keys += n
			}
			if keys != len(f.Objects) {
				t.Errorf("%d keys counted of %d", keys, len(f.Objects))
			}
		})
	}
}

// key is the fixture's one key that starts with prefix, and holds the version of the named run if one is.
func (f *fixture) key(t *testing.T, prefix, run string) string {
	t.Helper()
	var found []string
	for key := range f.Objects {
		if strings.HasPrefix(key, "fsm/"+prefix) && strings.Contains(key, f.Runs[run]) {
			found = append(found, key)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d keys under %s of run %q: %q", len(found), prefix, run, found)
	}
	return found[0]
}

// alter rewrites one record of the fixture.
func alter[M proto.Message](t *testing.T, f *fixture, key string, m M, change func(M)) {
	t.Helper()
	if err := proto.Unmarshal(f.Objects[key], m); err != nil {
		t.Fatal(err)
	}
	change(m)
	body, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	f.Objects[key] = body
}

func alterManifest(run string, change func(*format1v1.RunManifest)) func(*testing.T, *fixture) {
	return func(t *testing.T, f *fixture) { alter(t, f, f.key(t, "runs/", run), &format1v1.RunManifest{}, change) }
}

func alterHistory(run string, change func(*format1v1.HistoryEvent)) func(*testing.T, *fixture) {
	return func(t *testing.T, f *fixture) {
		alter(t, f, f.key(t, "history/", run), &format1v1.HistoryEvent{}, change)
	}
}

func put(key, body string) func(*testing.T, *fixture) {
	return func(_ *testing.T, f *fixture) { f.Objects["fsm/"+key] = []byte(body) }
}

func remove(prefix, run string) func(*testing.T, *fixture) {
	return func(t *testing.T, f *fixture) { delete(f.Objects, f.key(t, prefix, run)) }
}

// move files a run's history under another day than the one in UTC.
func move(run string, days int) func(*testing.T, *fixture) {
	return func(t *testing.T, f *fixture) {
		from := f.key(t, "history/", run)
		version := f.Runs[run]
		day := ulid.Time(ulid.MustParse(version).Time()).UTC().AddDate(0, 0, days).Format(time.DateOnly)
		f.Objects["fsm/history/"+day+"/"+version] = f.Objects[from]
		delete(f.Objects, from)
	}
}

// finishKey is the event that ended a run.
func (f *fixture) finishKey(t *testing.T, run string) string {
	t.Helper()
	var m format1v1.RunManifest
	if err := proto.Unmarshal(f.Objects[f.key(t, "runs/", run)], &m); err != nil {
		t.Fatal(err)
	}
	return string(m.GetEndEventKey())
}

func removeFinish(run string) func(*testing.T, *fixture) {
	return func(t *testing.T, f *fixture) { delete(f.Objects, f.finishKey(t, run)) }
}

// strayFinish leaves a run whose FINISH and history are gone another FINISH, as a fenced owner's can be.
func strayFinish(run string) func(*testing.T, *fixture) {
	return func(t *testing.T, f *fixture) {
		key := f.finishKey(t, run)
		f.Objects[key[:strings.LastIndex(key, "/")+1]+"01E5VRJ4G000000000000000A1"] = f.Objects[key]
		all(removeFinish(run), remove("history/", run))(t, f)
	}
}

func all(changes ...func(*testing.T, *fixture)) func(*testing.T, *fixture) {
	return func(t *testing.T, f *fixture) {
		for _, change := range changes {
			change(t, f)
		}
	}
}

// TestOneRecordChanged breaks one thing in a store that has nothing else to find, and expects just that found.
func TestOneRecordChanged(t *testing.T) {
	t.Parallel()

	const stray = "01E5VRJ4G000000000000000A1"
	for name, tc := range map[string]struct {
		of     string
		change func(*testing.T, *fixture)
		want   []problem
	}{
		"a key of no store":         {"unfinished", put("fsm-probe/left", "x"), []problem{unknownKey}},
		"a format record":           {"unfinished", put("format", "x"), []problem{unknownKey}},
		"a node's registration":     {"unfinished", put("nodes/node-1", "x"), []problem{unknownKey}},
		"a lower case version":      {"unfinished", put("cancel/"+strings.ToLower(stray), "x"), []problem{unknownKey}},
		"a lock with extra parts":   {"unfinished", put("locks/a/b/c/"+stray+"/d", stray), []problem{unknownKey}},
		"an id escaped otherwise":   {"unfinished", put("index/a/b%2fc/d/"+stray, ""), []problem{unknownKey}},
		"a history of another day":  {"archived", move("child", 3), []problem{unknownKey}},
		"a history of the next day": {"archived", move("child", 1), []problem{historyZone}},

		"an empty manifest":  {"unfinished", func(t *testing.T, f *fixture) { f.Objects[f.key(t, "runs/", "loop")] = nil }, []problem{unusable}},
		"a garbled manifest": {"unfinished", func(t *testing.T, f *fixture) { f.Objects[f.key(t, "runs/", "loop")] = []byte("\xff") }, []problem{unusable}},
		"an unknown field": {"unfinished", alterManifest("loop", func(m *format1v1.RunManifest) {
			m.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 33, protowire.VarintType), 2))
		}), []problem{unusable}},
		"another run's name":  {"unfinished", alterManifest("loop", func(m *format1v1.RunManifest) { m.RunVersion = []byte(stray) }), []problem{unusable}},
		"an archived state":   {"unfinished", alterManifest("loop", func(m *format1v1.RunManifest) { m.Status = format1v1.RunState_RUN_STATE_ARCHIVED }), []problem{unusable}},
		"an ended live run":   {"unfinished", alterManifest("loop", func(m *format1v1.RunManifest) { m.EndEventKey = m.StartEventKey }), []problem{unusable}},
		"a negative token":    {"unfinished", alterManifest("loop", func(m *format1v1.RunManifest) { m.LeaseEpoch = -1 }), []problem{unusable}},
		"the last token":      {"unfinished", alterManifest("loop", func(m *format1v1.RunManifest) { m.LeaseEpoch = maxLeaseEpoch }), []problem{unusable}},
		"a parent of no kind": {"unfinished", alterManifest("child", func(m *format1v1.RunManifest) { m.Parent = []byte("parent") }), []problem{unusable}},
		"another prefix":      {"unfinished", alterManifest("loop", func(m *format1v1.RunManifest) { m.StartEventKey = append([]byte("other/"), m.StartEventKey...) }), []problem{unusable}},
		"an empty roster":     {"unfinished", put("queues/empty", ""), []problem{unusable}},
		"a lock of no run":    {"unfinished", put("locks/a/b/c", "\n\x1a"+stray), []problem{unusable}},
		"a lock of two":       {"unfinished", put("locks/a/b/c/"+stray, "01E5VRJ4G000000000000000A2"), []problem{unusable}},

		"a missing lock":                {"unfinished", func(_ *testing.T, f *fixture) { delete(f.Objects, "fsm/locks/req/loop/loop") }, []problem{lockMissing}},
		"a lock left to a finished run": {"finish_stopped", func(_ *testing.T, f *fixture) { f.Objects["fsm/locks/req/flip/job"] = []byte(f.Runs["lock"]) }, []problem{contradicts, lockMissing, lockToDelete}},
		"a lock elsewhere":              {"unfinished", alterManifest("sole", func(m *format1v1.RunManifest) { m.Exclusive = false }), []problem{contradicts, lockMissing}},
		"a lock of another":             {"unfinished", func(_ *testing.T, f *fixture) { f.Objects["fsm/locks/req/new/job"] = []byte(f.Runs["loop"]) }, []problem{contradicts}},
		"a lost parent":                 {"unfinished", alterManifest("child", func(m *format1v1.RunManifest) { m.Parent = nil }), []problem{contradicts}},
		"an event of another":           {"unfinished", func(_ *testing.T, f *fixture) { f.Objects["fsm/events/other/loop/"+f.Runs["loop"]+"/"+stray] = nil }, []problem{contradicts}},
		"a lone cancel":                 {"unfinished", put("cancel/"+stray, "x"), []problem{markerOrphaned}},
		"a lone event":                  {"unfinished", put("events/a/b/"+stray+"/"+stray, "x"), []problem{excludedStart}},
		"a lone link":                   {"unfinished", put("children/"+stray+"/"+stray, stray), []problem{excludedStart}},

		"another outcome":  {"finished", alterManifest("parent", func(m *format1v1.RunManifest) { m.Error = "x" }), []problem{contradicts, responseLost}},
		"another response": {"finished", alterManifest("parent", func(m *format1v1.RunManifest) { m.LatestResponse = []byte("x") }), []problem{responseNewer, responseLost}},
		"no response":      {"finished", alterManifest("parent", func(m *format1v1.RunManifest) { m.LatestResponse = nil }), []problem{responseNewer, responseLost}},
		"a success's response gone": {"finished", all(
			alterHistory("parent", func(h *format1v1.HistoryEvent) { h.LastEvent.Response = nil }),
			func(t *testing.T, f *fixture) {
				alter(t, f, f.finishKey(t, "parent"), &format1v1.StateEvent{}, func(e *format1v1.StateEvent) { e.Response = nil })
			}), []problem{contradicts, responseLost}},
		"no completion time":                {"finished", alterManifest("parent", func(m *format1v1.RunManifest) { m.CompletedAt = 0 }), []problem{noCompletion, responseLost}},
		"no finish event":                   {"finished", removeFinish("parent"), []problem{noFinishEvent, responseLost}},
		"nor a history":                     {"finished", all(removeFinish("parent"), remove("history/", "parent")), []problem{noFinishEvent, unrecorded, responseLost}},
		"nor a history, and a stray finish": {"finished", strayFinish("parent"), []problem{strayEnd, noFinishEvent, unrecorded, responseLost}},
		"nor a history, halted":             {"finished", all(removeFinish("halted"), remove("history/", "halted")), []problem{noFinishEvent, unrecorded}},
		"nor a history, halted otherwise": {"finished", all(removeFinish("halted"), remove("history/", "halted"),
			alterManifest("halted", func(m *format1v1.RunManifest) { m.Error = "x" })), []problem{strayEnd, noFinishEvent, unrecorded}},
		"another start":        {"finished", alterHistory("parent", func(h *format1v1.HistoryEvent) { h.ActiveEvent.Resource = nil }), []problem{contradicts, responseLost}},
		"another finish":       {"finished", alterHistory("parent", func(h *format1v1.HistoryEvent) { h.LastEvent.State = "x" }), []problem{contradicts, responseLost}},
		"a history of another": {"archived", alterHistory("child", func(h *format1v1.HistoryEvent) { h.ActiveEvent.StartVersion = []byte(stray) }), []problem{unusable}},
		"an unknown field in a history": {"archived", alterHistory("child", func(h *format1v1.HistoryEvent) {
			h.LastEvent.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 2))
		}), []problem{unusable}},
		"a history of a live run": {"unfinished", func(t *testing.T, f *fixture) {
			day := ulid.Time(ulid.MustParse(f.Runs["loop"]).Time()).UTC().Format(time.DateOnly)
			f.Objects["fsm/history/"+day+"/"+f.Runs["loop"]] = []byte("x")
		}, []problem{contradicts}},
		"a run format 2 has no room for": {"unfinished", func(t *testing.T, f *fixture) {
			// 1,020 bytes as an index key, 1,031 as a resource entry.
			id := strings.Repeat("i", 1020-len("fsm/index/req//job/")-26)
			version := f.Runs["running"]
			event := []byte("fsm/events/" + id + "/job/" + version + "/" + stray)
			alterManifest("running", func(m *format1v1.RunManifest) {
				m.ResourceId, m.StartEventKey, m.LatestEventKey = id, event, event
			})(t, f)
			for key := range f.Objects {
				if strings.HasPrefix(key, "fsm/events/running/") {
					delete(f.Objects, key)
				}
			}
			delete(f.Objects, "fsm/locks/req/running/job")
			f.Objects["fsm/locks/req/"+id+"/job"] = []byte(version)
		}, []problem{keyTooLong}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, tc.of)
			tc.change(t, f)
			r := f.report(t, 2*time.Hour)
			var got []problem
			for _, found := range r.Findings {
				got = append(got, found.Problem)
			}
			slices.Sort(got)
			slices.Sort(tc.want)
			if !slices.Equal(got, tc.want) {
				t.Errorf("found %q, want %q\n%+v", got, tc.want, r.Findings)
			}
			stops := slices.ContainsFunc(tc.want, func(p problem) bool { return !slices.Contains(reportedOnly, p) })
			if (r.Result == resultRefused) != stops {
				t.Errorf("result %s for %q", r.Result, tc.want)
			}
		})
	}
}

// TestHistoriesOfTwoZones: a finish and an archive pass on nodes in different time zones each file one.
func TestHistoriesOfTwoZones(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		state string
		want  []problem
	}{
		"alike":  {"done", []problem{historyZone}},
		"unlike": {"other", []problem{contradicts, historyZone}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, "archived")
			key := f.key(t, "history/", "child")
			body := f.Objects[key]
			move("child", -1)(t, f)
			f.Objects[key] = body
			alter(t, f, key, &format1v1.HistoryEvent{}, func(h *format1v1.HistoryEvent) { h.LastEvent.State = tc.state })
			var got []problem
			for _, found := range f.report(t, 2*time.Hour).Findings {
				got = append(got, found.Problem)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("found %q, want %q", got, tc.want)
			}
		})
	}
}

// transport answers a client's requests in place of the fake, or passes them on.
type transport func(*http.Request) (*http.Response, error)

func (f transport) Do(r *http.Request) (*http.Response, error) { return f(r) }

func (f transport) client(from *s3.Client) *s3.Client {
	options := from.Options()
	options.HTTPClient = f
	options.Retryer = aws.NopRetryer{}
	return s3.New(options)
}

func answer(r *http.Request, status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}
}

// TestCommand runs the whole command: it only ever reads, writes its report once, and says by its error
// whether a migration can go on.
func TestCommand(t *testing.T) {
	t.Parallel()

	stored := load(t, "unfinished").store(t)
	puts, before := stored.Puts(), dump(t, stored)
	var methods []string
	client := func(context.Context, string) (*s3.Client, error) {
		return transport(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodGet {
				methods = append(methods, r.Method) // a write; none is ever sent, so nothing races
			}
			if r.Header.Get("X-Tigris-Consistent") != "true" {
				t.Errorf("%s is not leader-routed", r.URL)
			}
			return http.DefaultClient.Do(r)
		}).client(stored.Client()), nil
	}

	path := filepath.Join(t.TempDir(), "report.json")
	args := []string{"inventory", "-bucket", stored.Bucket(), "-report", path}
	var out strings.Builder
	if err := run(t.Context(), args, &out, client); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var written report
	if err := json.Unmarshal(body, &written); err != nil || written.Result != resultClean || written.Runs[classUnfinished] != 11 {
		t.Errorf("the report is %s (%v)", body, err)
	}
	if len(methods) != 0 || stored.Puts() != puts || stored.Deletes() != 0 || !maps.EqualFunc(before, dump(t, stored), bytes.Equal) {
		t.Errorf("the command wrote to the store: %q", methods)
	}
	if err := run(t.Context(), args, io.Discard, client); !errors.Is(err, os.ErrExist) {
		t.Errorf("a second report over the first: %v", err)
	}

	stored = load(t, "conflict").store(t)
	args[2], args[4] = stored.Bucket(), path+".2"
	if err := run(t.Context(), args, io.Discard, client); !errors.Is(err, errRefused) {
		t.Errorf("got %v, want a refusal", err)
	}
}

func dump(t *testing.T, stored *fake.S3) map[string][]byte {
	t.Helper()
	b := readerOf(stored)
	keys, err := b.list(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	bodies := map[string][]byte{}
	for _, key := range keys {
		if bodies[key], err = b.get(t.Context(), key); err != nil {
			t.Fatal(err)
		}
	}
	return bodies
}

// TestListingInPages: every page is read.
func TestListingInPages(t *testing.T) {
	t.Parallel()
	f := load(t, "finished")
	stored := f.store(t)
	stored.PageSize = 7
	src, err := scan(t.Context(), readerOf(stored), time.UnixMilli(f.Taken))
	if err != nil || len(src.keys) != len(f.Objects) {
		t.Fatalf("read %d of %d keys: %v", len(src.keys), len(f.Objects), err)
	}
}

// TestStoreNotReadWhole: an answer that is not a whole one is never taken for a store with less in it.
func TestStoreNotReadWhole(t *testing.T) {
	t.Parallel()

	const page = `<?xml version="1.0"?><ListBucketResult>%</ListBucketResult>`
	listing := func(r *http.Request) bool { return r.URL.Query().Has("list-type") }
	manifest := func(r *http.Request) bool { return strings.Contains(r.URL.Path, "/runs/") }
	for name, tc := range map[string]struct {
		when   func(*http.Request) bool
		status int
		body   string
	}{
		"an empty listing answer":  {listing, 200, ""},
		"a page with no count":     {listing, 200, strings.Replace(page, "%", `<IsTruncated>false</IsTruncated>`, 1)},
		"a page that miscounts":    {listing, 200, strings.Replace(page, "%", `<KeyCount>1</KeyCount><IsTruncated>false</IsTruncated>`, 1)},
		"more, and no token":       {listing, 200, strings.Replace(page, "%", `<KeyCount>0</KeyCount><IsTruncated>true</IsTruncated>`, 1)},
		"a key of another prefix":  {listing, 200, strings.Replace(page, "%", `<KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><Contents><Key>x/y</Key><Size>1</Size><ETag>e</ETag></Contents>`, 1)},
		"a refused listing":        {listing, 403, ""},
		"a manifest that fails":    {manifest, 500, ""},
		"a manifest's bucket gone": {manifest, 404, `<Error><Code>NoSuchBucket</Code></Error>`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, "unfinished")
			b := readerOf(f.store(t))
			b.client = transport(func(r *http.Request) (*http.Response, error) {
				if tc.when(r) {
					return answer(r, tc.status, tc.body), nil
				}
				return http.DefaultClient.Do(r)
			}).client(b.client)
			src, err := scan(t.Context(), b, time.UnixMilli(f.Taken))
			if err == nil {
				t.Fatal("the store was taken as read")
			}
			if r := newReport(b, src, time.Now(), time.Now(), err); r.Result != resultIncomplete {
				t.Errorf("the report says %s", r.Result)
			}
		})
	}
}

// TestKeyDeletedMeanwhile: a key that is gone when it is read says that a process is still writing.
func TestKeyDeletedMeanwhile(t *testing.T) {
	t.Parallel()
	const key = "fsm/locks/req/loop/loop"
	f := load(t, "unfinished")
	stored := f.store(t)
	b := readerOf(stored)
	b.client = transport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, key) {
			if _, err := stored.Client().DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String(stored.Bucket()), Key: aws.String(key)}); err != nil {
				t.Error(err)
			}
		}
		return http.DefaultClient.Do(r)
	}).client(b.client)
	src, err := scan(t.Context(), b, time.UnixMilli(f.Taken))
	if err != nil {
		t.Fatal(err)
	}
	if got := f.brief(newReport(b, src, time.Now(), time.Now(), nil)); !slices.Equal(got, []string{"deleted_while_read locks/req/loop/loop"}) {
		t.Errorf("found %q", got)
	}
}

// TestNothingUnderThePrefix: a prefix mistyped is not a store with nothing in the way.
func TestNothingUnderThePrefix(t *testing.T) {
	t.Parallel()
	b := readerOf(load(t, "conflict").store(t))
	b.prefix = "fms/"
	if _, err := scan(t.Context(), b, time.Now()); err == nil {
		t.Fatal("an empty prefix was taken for a store")
	}
}

// TestRunFinishesMeanwhile: beside a live fleet, the event a manifest names may have been written since the listing.
func TestRunFinishesMeanwhile(t *testing.T) {
	t.Parallel()
	f := load(t, "complete_lost")
	event := f.finishKey(t, "lost")
	body, history := f.Objects[event], f.key(t, "history/", "lost")
	delete(f.Objects, event)
	delete(f.Objects, history)
	stored := f.store(t)
	b := readerOf(stored)
	b.client = transport(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Path, "/runs/") {
			if _, err := stored.Client().PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String(stored.Bucket()), Key: &event, Body: bytes.NewReader(body)}); err != nil {
				t.Error(err)
			}
		}
		return http.DefaultClient.Do(r)
	}).client(b.client)
	src, err := scan(t.Context(), b, time.UnixMilli(f.Taken))
	if err != nil {
		t.Fatal(err)
	}
	if got := f.brief(newReport(b, src, time.Now(), time.Now(), nil)); !slices.Equal(got, []string{"response_newer_on_finish events/lost/job/<lost>/*"}) {
		t.Errorf("found %q", got)
	}
}

// TestFixturesAreV011s: every fixture says it was written by the library the generator is pinned to.
func TestFixturesAreV011s(t *testing.T) {
	t.Parallel()
	sums, err := os.ReadFile("testdata/generate/go.sum")
	if err != nil {
		t.Fatal(err)
	}
	paths, err := filepath.Glob("testdata/format1/*.json")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, path := range paths {
		f := load(t, strings.TrimSuffix(filepath.Base(path), ".json"))
		if f.Library != "v0.1.1" || !strings.Contains(string(sums), "github.com/ampbase-io/fsm "+f.Library+" "+f.Sum+"\n") {
			t.Errorf("%s was written by %s %s", path, f.Library, f.Sum)
		}
	}
}
