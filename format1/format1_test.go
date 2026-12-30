package format1_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm"
	"github.com/ampbase-io/fsm/format1"
	"github.com/ampbase-io/fsm/fsmtest/fake"
	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"
	"github.com/ampbase-io/fsm/internal/inventory"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/protobuf/proto"
)

// objects is a store v0.1.1 wrote, by key: one of the command's fixtures.
func objects(t *testing.T, fixture string) map[string][]byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "cmd", "fsmmigrate", "testdata", "format1", fixture+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Objects map[string][]byte `json:"objects"`
	}
	if err := json.Unmarshal(body, &f); err != nil || len(f.Objects) == 0 {
		t.Fatalf("%d objects in %s: %v", len(f.Objects), fixture, err)
	}
	return f.Objects
}

func store(t *testing.T, objects map[string][]byte) *fake.S3 {
	t.Helper()
	stored := fake.NewS3(t)
	for key, body := range objects {
		if _, err := stored.Client().PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(stored.Bucket()), Key: &key, Body: bytes.NewReader(body), IfNoneMatch: aws.String("*"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	return stored
}

// reported is what the command lists under left, in the report it writes of the store.
func reported(t *testing.T, stored *fake.S3) []string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "report.json")
	// Its error is a conversion's verdict too. Without a report there is no answer, and that is fatal here.
	_ = inventory.Run(t.Context(), []string{"inventory", "-bucket", stored.Bucket(), "-report", path}, io.Discard,
		func(context.Context, string) (*s3.Client, error) { return stored.Client(), nil })
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var r struct {
		Result  string   `json:"result"`
		Drained bool     `json:"drained"`
		Left    []string `json:"left"`
	}
	if err := json.Unmarshal(body, &r); err != nil || r.Result == "INCOMPLETE" || r.Drained != (len(r.Left) == 0) {
		t.Fatalf("the report is %s (%v)", body, err)
	}
	return r.Left
}

// TestLeft asks what is left of stores v0.1.1 wrote, and of a drained one with a single thing added, and holds
// each answer to the command's.
func TestLeft(t *testing.T) {
	t.Parallel()
	const run = "01MB02SR08F822227K7GE8RNFD"
	entry, err := proto.Marshal(&format1v1.QueueFile{Capacity: 1, Jobs: []*format1v1.QueueJob{{RunVersion: []byte(run)}}})
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		key  string // added under the prefix, if any
		body string
		want []string
	}{
		"finished":         {},
		"a lock":           {key: "locks/req/queued/job", body: run, want: []string{"locks/req/queued/job with run " + run}},
		"a queue entry":    {key: "queues/other", body: string(entry), want: []string{"queues/other with run " + run}},
		"an unusable lock": {key: "locks/req/a/job", body: "x", want: []string{"locks/req/a/job, which cannot be read"}},
		"an unusable run":  {key: "runs/" + run, body: "x", want: []string{"runs/" + run + ", which cannot be read"}},
		"an unknown key":   {key: "runs/x", body: "x", want: []string{"runs/x, which cannot be read"}},
		"a format record":  {key: "format", body: "x", want: []string{"format, which cannot be read"}},
		"a store under it": {key: "v2/format", body: "x", want: []string{"v2/format, which cannot be read"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o := objects(t, "finished")
			if tc.key != "" {
				o["fsm/"+tc.key] = []byte(tc.body)
			}
			stored := store(t, o)
			for _, prefix := range []string{"fsm/", "fsm"} {
				if got, err := format1.Left(t.Context(), stored.Client(), stored.Bucket(), prefix); err != nil || !slices.Equal(got, tc.want) {
					t.Errorf("under %q: left %q, %v; want %q", prefix, got, err, tc.want)
				}
			}
			if r := reported(t, stored); !slices.Equal(r, tc.want) {
				t.Errorf("the command reports %q, want %q", r, tc.want)
			}
		})
	}

	for _, fixture := range []string{"archived", "conflict", "finish_stopped", "owned", "start_stopped", "unfinished"} {
		t.Run(fixture, func(t *testing.T) {
			t.Parallel()
			o := objects(t, fixture)
			stored := store(t, o)
			got, err := format1.Left(t.Context(), stored.Client(), stored.Bucket(), "fsm/")
			if err != nil || len(got) == 0 {
				t.Fatalf("left %q, %v; want something", got, err)
			}
			if r := reported(t, stored); !slices.Equal(got, r) {
				t.Errorf("left %q, and the command reports %q", got, r)
			}
			if !slices.Contains([]string{"conflict", "owned", "unfinished"}, fixture) {
				return
			}
			// No run in these has finished.
			for key := range o {
				if run := strings.TrimPrefix(key, "fsm/"); strings.HasPrefix(run, "runs/") && !slices.Contains(got, run) {
					t.Errorf("%s has not finished and is not in %q", run, got)
				}
			}
		})
	}
}

// TestNothingStored: a store created after the move has an old prefix nothing was ever written to.
func TestNothingStored(t *testing.T) {
	t.Parallel()
	stored := store(t, objects(t, "unfinished"))
	if left, err := format1.Left(t.Context(), stored.Client(), stored.Bucket(), "other/"); err != nil || len(left) != 0 {
		t.Errorf("left %q, %v; want nothing", left, err)
	}
}

// TestFormat2Store: the new store's prefix, given in place of the old one, does not pass for drained, though no
// run was ever started there.
func TestFormat2Store(t *testing.T) {
	t.Parallel()
	stored := fake.NewS3(t)
	m, err := fsm.New(fsm.Config{ObjectStorage: &fsm.ObjectStorageConfig{Bucket: stored.Bucket(), Client: stored.Client()}})
	if err != nil {
		t.Fatal(err)
	}
	m.Shutdown(10 * time.Second)
	left, err := format1.Left(t.Context(), stored.Client(), stored.Bucket(), "fsm/")
	if err != nil || !slices.Contains(left, "format, which cannot be read") {
		t.Errorf("left %q, %v; want the format record", left, err)
	}
}

// transport is the HTTP client of an S3 client of the caller's own.
type transport func(*http.Request) (*http.Response, error)

func (f transport) Do(r *http.Request) (*http.Response, error) { return f(r) }

func (f transport) client(stored *fake.S3) *s3.Client {
	options := stored.Client().Options()
	options.HTTPClient, options.Retryer = f, aws.NopRetryer{}
	return s3.New(options)
}

// TestOnlyReads: whatever reaches storage came through the caller's client, and is a leader-routed ListObjectsV2
// or GetObject.
func TestOnlyReads(t *testing.T) {
	t.Parallel()
	o := objects(t, "finished")
	stored := store(t, o)
	puts, reads := stored.Puts(), stored.ConsistentReads()+stored.NonConsistentReads()
	var sent, lists atomic.Int64
	client := transport(func(r *http.Request) (*http.Response, error) {
		sent.Add(1)
		query := r.URL.Query()
		if query.Get("list-type") == "2" {
			lists.Add(1)
		} else if query.Get("x-id") != "GetObject" {
			t.Errorf("%s %s is neither read", r.Method, r.URL)
		}
		if r.Method != http.MethodGet || r.Header.Get("X-Tigris-Consistent") != "true" {
			t.Errorf("%s %s is not a leader-routed read", r.Method, r.URL)
		}
		return http.DefaultClient.Do(r)
	}).client(stored)
	if left, err := format1.Left(t.Context(), client, stored.Bucket(), "fsm/"); err != nil || len(left) != 0 {
		t.Fatalf("left %q, %v", left, err)
	}
	if got := stored.ConsistentReads() + stored.NonConsistentReads() - reads; int64(got) != sent.Load() || lists.Load() == 0 || lists.Load() == sent.Load() {
		t.Errorf("storage was read %d times, %d through the client given, %d of them listings", got, sent.Load(), lists.Load())
	}
	if stored.Puts() != puts || stored.Deletes() != 0 {
		t.Error("the store was written to")
	}
}

// TestNotReadWhole: a drained store that could not be read whole is an error, and so is a call that names none.
func TestNotReadWhole(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		when   func(*http.Request) bool
		status int
	}{
		"a refused listing":       {func(r *http.Request) bool { return r.URL.Query().Has("list-type") }, http.StatusForbidden},
		"a later page that fails": {func(r *http.Request) bool { return r.URL.Query().Has("continuation-token") }, http.StatusInternalServerError},
		"a page with no body":     {func(r *http.Request) bool { return r.URL.Query().Has("continuation-token") }, http.StatusOK},
		"a manifest that fails":   {func(r *http.Request) bool { return strings.Contains(r.URL.Path, "/runs/") }, http.StatusInternalServerError},
		"a roster that fails":     {func(r *http.Request) bool { return strings.Contains(r.URL.Path, "/queues/") }, http.StatusInternalServerError},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stored := store(t, objects(t, "finished"))
			stored.PageSize = 7
			client := transport(func(r *http.Request) (*http.Response, error) {
				if tc.when(r) {
					return &http.Response{StatusCode: tc.status, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
				}
				return http.DefaultClient.Do(r)
			}).client(stored)
			if left, err := format1.Left(t.Context(), client, stored.Bucket(), "fsm/"); err == nil || left != nil {
				t.Errorf("left %q, %v; want an error alone", left, err)
			}
		})
	}

	stored := fake.NewS3(t)
	for name, call := range map[string]func() ([]string, error){
		"no client": func() ([]string, error) { return format1.Left(t.Context(), nil, stored.Bucket(), "fsm/") },
		"no bucket": func() ([]string, error) { return format1.Left(t.Context(), stored.Client(), "", "fsm/") },
		"no prefix": func() ([]string, error) { return format1.Left(t.Context(), stored.Client(), stored.Bucket(), "") },
		"a slash":   func() ([]string, error) { return format1.Left(t.Context(), stored.Client(), stored.Bucket(), "/") },
		"canceled": func() ([]string, error) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			return format1.Left(ctx, stored.Client(), stored.Bucket(), "fsm/")
		},
	} {
		if left, err := call(); err == nil || left != nil {
			t.Errorf("%s: left %q, %v; want an error alone", name, left, err)
		}
	}
}
