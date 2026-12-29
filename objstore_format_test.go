package fsm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsretry "github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The requests the format check sends, as formatWire names them.
const (
	getFormat  = "GET fsm/format"
	listPrefix = "LIST fsm/"
	putFormat  = "PUT fsm/format"
)

const (
	formatActive    = fsmv1.StorageFormat_STATE_ACTIVE
	formatMigrating = fsmv1.StorageFormat_STATE_MIGRATING
)

// formatWire carries one store's requests to the fake, in process, and records each by name. A
// fault is placed on one request by its method, its key and which send of it is meant ("GET
// fsm/format #2" is the check's second read), never on whichever request comes next.
type formatWire struct {
	fake *fake.S3

	mu    sync.Mutex
	sent  []string
	sends map[string]int
	plain []string
	// refused is the starts of the names of requests answered 403 however often they are sent.
	refused []string
	// before is called ahead of each request, but not of those it sends itself.
	before func(name string)
	inside bool
	// stopsAt is asked of each request as it is recorded, one at a time (stopWhen).
	stopsAt func(name string) bool
	faults  map[string]func(*http.Request, sender) (*http.Response, error)
}

// sender delivers a request to the fake.
type sender func(*http.Request) (*http.Response, error)

func newFormatWire(f *fake.S3) *formatWire {
	return &formatWire{
		fake:   f,
		sends:  map[string]int{},
		faults: map[string]func(*http.Request, sender) (*http.Response, error){},
	}
}

// on places a fault on the nth send of the named request.
func (w *formatWire) on(name string, nth int, fault func(*http.Request, sender) (*http.Response, error)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.faults[nthSend(name, nth)] = fault
}

// each has do called with the name of every request before it is delivered, until it is called with nil.
// What do sends is not reported to it.
func (w *formatWire) each(do func(name string)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.before = do
}

// stopWhen has the first request that at is true of answered 403, and every one after it. at is called with the name
// of each request, one at a time, until stopWhen is called with nil. Unlike what is given to each it misses none of
// those sent at once, and it must send none itself.
func (w *formatWire) stopWhen(at func(name string) bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopsAt = at
}

func (w *formatWire) announce(name string) {
	w.mu.Lock()
	do := w.before
	if do == nil || w.inside {
		w.mu.Unlock()
		return
	}
	w.inside = true
	w.mu.Unlock()
	do(name)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.inside = false
}

func nthSend(name string, nth int) string { return fmt.Sprintf("%s #%d", name, nth) }

func requestName(req *http.Request, bucket string) string {
	if query := req.URL.Query(); query.Get("list-type") == "2" {
		name := "LIST " + query.Get("prefix")
		if query.Has("max-keys") {
			name += " max-keys=" + query.Get("max-keys")
		}
		return name
	}
	return req.Method + " " + strings.TrimPrefix(req.URL.Path, "/"+bucket+"/")
}

func (w *formatWire) do(req *http.Request) (*http.Response, error) {
	name := requestName(req, w.fake.Bucket())
	w.announce(name)
	w.mu.Lock()
	w.sent = append(w.sent, name)
	w.sends[name]++
	if req.Header.Get("X-Tigris-Consistent") != "true" {
		w.plain = append(w.plain, name)
	}
	if w.stopsAt != nil && w.stopsAt(name) {
		w.refused = []string{""}
	}
	fault := w.faults[nthSend(name, w.sends[name])]
	if slices.ContainsFunc(w.refused, func(prefix string) bool { return strings.HasPrefix(name, prefix) }) {
		fault = answers(http.StatusForbidden, "")
	}
	w.mu.Unlock()

	if fault == nil {
		return w.deliver(req)
	}
	return fault(req, w.deliver)
}

func (w *formatWire) deliver(req *http.Request) (*http.Response, error) {
	if req.Body == nil {
		req.Body = http.NoBody
	}
	recorder := httptest.NewRecorder()
	w.fake.Handler(w.fake.Bucket()).ServeHTTP(recorder, req)
	return recorder.Result(), nil
}

// requests is everything sent but the node's registration, which follows the format check.
func (w *formatWire) requests() []string {
	return slices.DeleteFunc(w.all(), aboutNodes)
}

func aboutNodes(request string) bool { return strings.Contains(request, "fsm/nodes") }

func (w *formatWire) all() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.sent)
}

// unrouted is the requests that did not ask for the leader.
func (w *formatWire) unrouted() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.plain)
}

// client re-sends what the SDK's standard retryer would, but at once.
func (w *formatWire) client() *s3.Client {
	return s3.New(w.fake.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = smithyhttp.ClientDoFunc(w.do)
		o.Retryer = awsretry.NewStandard(func(so *awsretry.StandardOptions) {
			so.Backoff = awsretry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
		})
	})
}

func (w *formatWire) config() *ObjectStorageConfig {
	return &ObjectStorageConfig{Bucket: w.fake.Bucket(), Client: w.client(), ArchiveDisabled: true}
}

// open builds a store over the wire, and closes it at cleanup when it started.
func (w *formatWire) open(t *testing.T) error {
	t.Helper()
	return w.openWith(t, slog.New(slog.DiscardHandler), w.config())
}

func (w *formatWire) openWith(t *testing.T, logger *slog.Logger, cfg *ObjectStorageConfig) error {
	t.Helper()
	store, err := newObjectStore(context.Background(), logger, testInstruments(t), cfg, "node", nil, nil, defaultDrainTimeout)
	if err != nil {
		return err
	}
	t.Cleanup(func() { store.Close() })
	return nil
}

// answers is a fault that never reaches the fake.
func answers(status int, body string) func(*http.Request, sender) (*http.Response, error) {
	return func(req *http.Request, _ sender) (*http.Response, error) { return reply(req, status, body), nil }
}

// losesAnswer is a fault on a write that lands while the caller is told status.
func losesAnswer(status int) func(*http.Request, sender) (*http.Response, error) {
	return func(req *http.Request, send sender) (*http.Response, error) {
		if _, err := send(req); err != nil {
			return nil, err
		}
		return reply(req, status, ""), nil
	}
}

// after is a fault that does something first and then lets the request through.
func after(do func()) func(*http.Request, sender) (*http.Response, error) {
	return func(req *http.Request, send sender) (*http.Response, error) {
		do()
		return send(req)
	}
}

// emptyPage is a listing page that holds no key and says there are more, at token when it has one.
func emptyPage(token string) string {
	if token != "" {
		token = "<NextContinuationToken>" + token + "</NextContinuationToken>"
	}
	return "<ListBucketResult><IsTruncated>true</IsTruncated><KeyCount>0</KeyCount>" + token + "</ListBucketResult>"
}

func neverAnswers(req *http.Request, _ sender) (*http.Response, error) {
	<-req.Context().Done()
	return nil, req.Context().Err()
}

func reply(req *http.Request, status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}
}

// seed creates an object past the store, as whatever else can write to the bucket would.
func seed(t *testing.T, f *fake.S3, key string, body []byte) {
	t.Helper()
	_, err := f.Client().PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:      aws.String(f.Bucket()),
		Key:         &key,
		Body:        bytes.NewReader(body),
		IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		t.Errorf("failed to seed %s: %v", key, err)
	}
}

func formatRecord(t *testing.T, generation int32, state fsmv1.StorageFormat_State) []byte {
	t.Helper()
	body, err := proto.Marshal(&fsmv1.StorageFormat{Generation: generation, State: state, Migration: "move-1"})
	if err != nil {
		t.Fatalf("failed to marshal a format record: %v", err)
	}
	return body
}

// objects is everything in the fake's bucket, which nothing may be writing to.
func objects(t *testing.T, f *fake.S3) map[string][]byte {
	t.Helper()
	page, err := f.Client().ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String(f.Bucket())})
	if err != nil {
		t.Fatalf("failed to list the bucket: %v", err)
	}
	held := map[string][]byte{}
	for _, object := range page.Contents {
		held[*object.Key] = objectAt(t, f, *object.Key)
	}
	return held
}

// objectAt is one object's bytes, for a bucket something is still writing to.
func objectAt(t *testing.T, f *fake.S3, key string) []byte {
	t.Helper()
	got, err := f.Client().GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(f.Bucket()), Key: &key})
	if err != nil {
		t.Fatalf("failed to read %s: %v", key, err)
	}
	defer got.Body.Close()
	body, err := io.ReadAll(got.Body)
	if err != nil {
		t.Fatalf("failed to read %s: %v", key, err)
	}
	return body
}

func sameObjects(a, b map[string][]byte) bool { return maps.EqualFunc(a, b, bytes.Equal) }

// wantInitialized fails unless the bucket holds exactly the record a fresh prefix is given, besides
// what registering the node wrote.
func wantInitialized(t *testing.T, f *fake.S3) {
	t.Helper()
	held := objects(t, f)
	maps.DeleteFunc(held, func(key string, _ []byte) bool { return aboutNodes(key) })
	if len(held) != 1 {
		t.Fatalf("the bucket holds %q, want only the format record", slices.Sorted(maps.Keys(held)))
	}
	var record fsmv1.StorageFormat
	if err := proto.Unmarshal(held["fsm/format"], &record); err != nil {
		t.Fatalf("the format record does not parse: %v", err)
	}
	if want := (&fsmv1.StorageFormat{Generation: storageGeneration, State: formatActive}); !proto.Equal(&record, want) {
		t.Fatalf("the format record is %v, want %v", &record, want)
	}
}

// TestStorageFormatAtStart covers the start-up table: what a store does with each state of its
// prefix, whether its refusal is permanent, that a refusal writes nothing, and the exact requests
// each answer costs.
func TestStorageFormatAtStart(t *testing.T) {
	t.Parallel()

	record := func(generation int32, state fsmv1.StorageFormat_State) func(*testing.T, *fake.S3) {
		return func(t *testing.T, f *fake.S3) { seed(t, f, "fsm/format", formatRecord(t, generation, state)) }
	}
	body := func(body string) func(*testing.T, *fake.S3) {
		return func(t *testing.T, f *fake.S3) { seed(t, f, "fsm/format", []byte(body)) }
	}
	for _, tc := range []struct {
		name string
		held func(*testing.T, *fake.S3)
		// refusal is what the error says; empty when the store starts.
		refusal string
		sent    []string
	}{
		{
			name: "an empty prefix",
			held: func(*testing.T, *fake.S3) {},
			sent: []string{getFormat, listPrefix, putFormat},
		},
		{
			name:    "an object and no record",
			held:    func(t *testing.T, f *fake.S3) { seed(t, f, "fsm/locks/a", []byte("v")) },
			refusal: "holds objects (first: fsm/locks/a) and no format record",
			sent:    []string{getFormat, listPrefix, getFormat},
		},
		{
			// What a console leaves when someone creates the folder.
			name:    "a folder marker and no record",
			held:    func(t *testing.T, f *fake.S3) { seed(t, f, "fsm/", nil) },
			refusal: "holds objects (first: fsm/) and no format record",
			sent:    []string{getFormat, listPrefix, getFormat},
		},
		{
			name: "active",
			held: record(storageGeneration, formatActive),
			sent: []string{getFormat},
		},
		{
			name:    "migrating",
			held:    record(storageGeneration, formatMigrating),
			refusal: `being converted by migration "move-1"`,
			sent:    []string{getFormat},
		},
		{
			name:    "no state",
			held:    record(storageGeneration, fsmv1.StorageFormat_STATE_UNSPECIFIED),
			refusal: "is in state STATE_UNSPECIFIED",
			sent:    []string{getFormat},
		},
		{
			name:    "a state this version does not know",
			held:    record(storageGeneration, 7),
			refusal: "is in state 7",
			sent:    []string{getFormat},
		},
		{
			name:    "generation 1",
			held:    record(1, formatActive),
			refusal: "is generation 1,",
			sent:    []string{getFormat},
		},
		{
			// 2 is the release's: a development build must refuse a released store's bucket.
			name:    "the released generation",
			held:    record(2, formatActive),
			refusal: "is generation 2,",
			sent:    []string{getFormat},
		},
		{
			name:    "an earlier development generation",
			held:    record(storageGeneration-1, formatActive),
			refusal: fmt.Sprintf("is generation %d,", storageGeneration-1),
			sent:    []string{getFormat},
		},
		{
			name:    "a later development generation",
			held:    record(storageGeneration+1, formatActive),
			refusal: fmt.Sprintf("is generation %d,", storageGeneration+1),
			sent:    []string{getFormat},
		},
		{
			// It parses and names no generation, so it is a record, and not this version's.
			name:    "a record of nothing this version knows",
			held:    body("\x78\x01"),
			refusal: "is generation 0,",
			sent:    []string{getFormat},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			tc.held(t, f)
			before := objects(t, f)
			wire := newFormatWire(f)

			err := wire.open(t)
			if got := wire.requests(); !slices.Equal(got, tc.sent) {
				t.Errorf("sent %q, want %q", got, tc.sent)
			}
			if tc.refusal == "" {
				if err != nil {
					t.Fatalf("the store did not start: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrStorageFormat) || !strings.Contains(err.Error(), tc.refusal) {
				t.Fatalf("got %v, want an ErrStorageFormat saying %q", err, tc.refusal)
			}
			if !strings.Contains(err.Error(), "test-bucket/fsm/ ") {
				t.Errorf("the refusal does not name the prefix: %v", err)
			}
			if !sameObjects(before, objects(t, f)) {
				t.Error("a refused store changed the bucket")
			}
		})
	}
}

// TestStorageFormatUnreachable covers a check storage does not let finish. It is refused, but not
// as a format this version cannot run: the caller may try again. Nothing is written over an answer
// that was not had.
func TestStorageFormatUnreachable(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		place func(*formatWire)
		says  string
		sent  []string
	}{
		{
			name:  "the record cannot be read",
			place: func(w *formatWire) { w.on(getFormat, 1, answers(http.StatusForbidden, "")) },
			says:  "get object fsm/format",
			sent:  []string{getFormat},
		},
		{
			name:  "the prefix cannot be listed",
			place: func(w *formatWire) { w.on(listPrefix, 1, answers(http.StatusForbidden, "")) },
			says:  "list objects with prefix fsm/",
			sent:  []string{getFormat, listPrefix},
		},
		{
			// Its 404 is not of the record, so it does not say that the prefix has none.
			name: "the bucket does not exist",
			place: func(w *formatWire) {
				w.on(getFormat, 1, answers(http.StatusNotFound, "<Error><Code>NoSuchBucket</Code></Error>"))
			},
			says: "get object fsm/format",
			sent: []string{getFormat},
		},
		{
			name:  "a page with no key says there are more and not where",
			place: func(w *formatWire) { w.on(listPrefix, 1, answers(http.StatusOK, emptyPage(""))) },
			says:  "it says there are more: true, and names where they start: false",
			sent:  []string{getFormat, listPrefix},
		},
		{
			name: "a page says there are more where it started",
			place: func(w *formatWire) {
				w.on(listPrefix, 1, answers(http.StatusOK, emptyPage("a")))
				w.on(listPrefix, 2, answers(http.StatusOK, emptyPage("a")))
				w.on(listPrefix, 3, answers(http.StatusForbidden, ""))
			},
			says: "it says there are more where it started",
			sent: []string{getFormat, listPrefix, listPrefix},
		},
		{
			name: "a later page cannot be listed",
			place: func(w *formatWire) {
				w.on(listPrefix, 1, answers(http.StatusOK, emptyPage("a")))
				w.on(listPrefix, 2, answers(http.StatusForbidden, ""))
			},
			says: "list objects with prefix fsm/",
			sent: []string{getFormat, listPrefix, listPrefix},
		},
		{
			name:  "the create fails and there is no record",
			place: func(w *formatWire) { w.on(putFormat, 1, answers(http.StatusForbidden, "")) },
			says:  "put object fsm/format",
			sent:  []string{getFormat, listPrefix, putFormat, getFormat},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			wire := newFormatWire(f)
			tc.place(wire)

			err := wire.open(t)
			if err == nil || !strings.Contains(err.Error(), tc.says) {
				t.Fatalf("got %v, want an error saying %q", err, tc.says)
			}
			if errors.Is(err, ErrStorageFormat) {
				t.Errorf("a failure of storage reads as a permanent refusal: %v", err)
			}
			if errors.Is(err, ErrFsmNotFound) {
				t.Errorf("the error reads as a run that was not found: %v", err)
			}
			if got := wire.requests(); !slices.Equal(got, tc.sent) {
				t.Errorf("sent %q, want %q", got, tc.sent)
			}
			if held := objects(t, f); len(held) != 0 {
				t.Errorf("the bucket holds %q after a start that failed", slices.Sorted(maps.Keys(held)))
			}
		})
	}
}

// TestStorageFormatDeadline verifies New ends when storage never answers, whichever of the check's
// requests it leaves hanging: New has no context of the caller's to end it.
func TestStorageFormatDeadline(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	for silent, place := range map[string]func(*formatWire){
		"the read":   func(w *formatWire) { w.on(getFormat, 1, neverAnswers) },
		"the list":   func(w *formatWire) { w.on(listPrefix, 1, neverAnswers) },
		"the create": func(w *formatWire) { w.on(putFormat, 1, neverAnswers) },
		"a later page": func(w *formatWire) {
			w.on(listPrefix, 1, answers(http.StatusOK, emptyPage("a")))
			w.on(listPrefix, 2, neverAnswers)
		},
	} {
		t.Run(silent, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wire := newFormatWire(f)
				place(wire)
				began := time.Now()
				opened := make(chan error, 1)
				go func() {
					_, err := New(Config{ObjectStorage: wire.config(), NodeID: "node", Logger: slog.New(slog.DiscardHandler)})
					opened <- err
				}()

				err := within(t, opened, time.Hour, "New to give up on silent storage")
				if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrStorageFormat) {
					t.Fatalf("got %v, want the deadline and not a permanent refusal", err)
				}
				if took := time.Since(began); took != 30*time.Second {
					t.Fatalf("New took %s to give up, want the default lease timeout", took)
				}
			})
		})
	}
}

// TestConcurrentInitialization holds two workers at the create, both having seen an empty prefix.
// One creates the record; the other is refused, reads it, and starts as well.
func TestConcurrentInitialization(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	wires := []*formatWire{newFormatWire(f), newFormatWire(f)}
	arrived := make(chan struct{}, len(wires))
	both := make(chan struct{})
	release := sync.OnceFunc(func() { close(both) })
	defer release()

	opened := make(chan error, len(wires))
	for _, wire := range wires {
		wire.on(putFormat, 1, after(func() {
			arrived <- struct{}{}
			<-both
		}))
		go func() { opened <- wire.open(t) }()
	}
	for range wires {
		within(t, arrived, 5*time.Second, "both workers to reach the create")
	}
	release()

	for range wires {
		if err := within(t, opened, 5*time.Second, "both workers to start"); err != nil {
			t.Errorf("a worker did not start: %v", err)
		}
	}
	wantInitialized(t, f)

	won, lost := []string{getFormat, listPrefix, putFormat}, []string{getFormat, listPrefix, putFormat, getFormat}
	a, b := wires[0].requests(), wires[1].requests()
	if len(a) > len(b) {
		a, b = b, a
	}
	if !slices.Equal(a, won) || !slices.Equal(b, lost) {
		t.Errorf("the winner sent %q and the loser %q, want %q and %q", a, b, won, lost)
	}
}

// TestPeerInitializesBeforeTheListing: a peer gives the prefix its record between this worker's
// read and its listing, which then holds the peer's record. That is not a format 1 store.
func TestPeerInitializesBeforeTheListing(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	wire := newFormatWire(f)
	wire.on(listPrefix, 1, after(func() {
		if err := newFormatWire(f).open(t); err != nil {
			t.Errorf("the peer did not start: %v", err)
		}
	}))

	if err := wire.open(t); err != nil {
		t.Fatalf("a worker refused the store its peer had just initialized: %v", err)
	}
	if want, got := []string{getFormat, listPrefix, getFormat}, wire.requests(); !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	wantInitialized(t, f)
}

// TestEmptyPagesAreFollowed: a versioned prefix that was emptied answers with pages that hold no
// key and say there are more. Only the last page, or a key, says what the prefix holds.
func TestEmptyPagesAreFollowed(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		held    func(*testing.T, *fake.S3)
		refusal string
		sent    []string
	}{
		{
			name: "to an empty end",
			held: func(*testing.T, *fake.S3) {},
			sent: []string{getFormat, listPrefix, listPrefix, listPrefix, putFormat},
		},
		{
			name:    "to a key",
			held:    func(t *testing.T, f *fake.S3) { seed(t, f, "fsm/runs/v", []byte("v")) },
			refusal: "first: fsm/runs/v)",
			sent:    []string{getFormat, listPrefix, listPrefix, listPrefix, getFormat},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			tc.held(t, f)
			wire := newFormatWire(f)
			var tokens []string
			resumed := func(req *http.Request) url.Values {
				query := req.URL.Query()
				tokens = append(tokens, query.Get("continuation-token"))
				return query
			}
			wire.on(listPrefix, 1, answers(http.StatusOK, emptyPage("a")))
			wire.on(listPrefix, 2, func(req *http.Request, _ sender) (*http.Response, error) {
				resumed(req)
				return reply(req, http.StatusOK, emptyPage("b")), nil
			})
			// The fake did not issue the token, so the last page is its answer without one.
			wire.on(listPrefix, 3, func(req *http.Request, send sender) (*http.Response, error) {
				query := resumed(req)
				query.Del("continuation-token")
				req.URL.RawQuery = query.Encode()
				return send(req)
			})

			err := wire.open(t)
			if got := wire.requests(); !slices.Equal(got, tc.sent) {
				t.Errorf("sent %q, want %q", got, tc.sent)
			}
			if want := []string{"a", "b"}; !slices.Equal(tokens, want) {
				t.Errorf("the later pages were asked for at %q, want %q", tokens, want)
			}
			if plain := wire.unrouted(); len(plain) != 0 {
				t.Errorf("not leader-routed: %q", plain)
			}
			if tc.refusal == "" {
				if err != nil {
					t.Fatalf("an emptied prefix was refused: %v", err)
				}
				wantInitialized(t, f)
				return
			}
			if !errors.Is(err, ErrStorageFormat) || !strings.Contains(err.Error(), tc.refusal) {
				t.Fatalf("got %v, want an ErrStorageFormat saying %q", err, tc.refusal)
			}
		})
	}
}

// TestUnusableListing: a 200 that is not a complete page of this prefix's listing is a failure of
// storage. It is never an empty prefix, on the first page or a later one, and never a refusal of
// what the prefix holds.
func TestUnusableListing(t *testing.T) {
	t.Parallel()

	page := func(fields string) string { return "<ListBucketResult>" + fields + "</ListBucketResult>" }
	const empty = "<IsTruncated>false</IsTruncated><KeyCount>0</KeyCount>"
	for name, body := range map[string]string{
		"no body":                 "",
		"another document":        "<html>unavailable</html>",
		"an error":                "<Error><Code>SlowDown</Code></Error>",
		"no fields":               page(""),
		"no count":                page("<IsTruncated>false</IsTruncated>"),
		"no word on more":         page("<KeyCount>0</KeyCount>"),
		"cut short":               "<ListBucketResult>" + empty,
		"a key uncounted":         page("<IsTruncated>false</IsTruncated><Contents><Size>1</Size></Contents>"),
		"a count without a key":   page("<IsTruncated>false</IsTruncated><KeyCount>1</KeyCount>"),
		"an entry without a key":  page("<IsTruncated>false</IsTruncated><KeyCount>1</KeyCount><Contents><Size>1</Size></Contents>"),
		"a count of none":         page(empty + "<Contents><Key>fsm/runs/v</Key></Contents>"),
		"a key of another prefix": page("<IsTruncated>false</IsTruncated><KeyCount>1</KeyCount><Contents><Key>other/v</Key></Contents>"),
		"common prefixes":         page(empty + "<CommonPrefixes><Prefix>fsm/runs/</Prefix></CommonPrefixes>"),
		"a token at the end":      page(empty + "<NextContinuationToken>a</NextContinuationToken>"),
		"another bucket":          page(empty + "<Name>other</Name>"),
		"another prefix":          page(empty + "<Prefix>other/</Prefix>"),
		"no prefix asked for":     page(empty + "<Prefix></Prefix>"),
	} {
		for nth, sent := range map[int][]string{
			1: {getFormat, listPrefix},
			2: {getFormat, listPrefix, listPrefix},
		} {
			t.Run(fmt.Sprintf("%s on page %d", name, nth), func(t *testing.T) {
				t.Parallel()
				f := fake.NewS3(t)
				seed(t, f, "fsm/runs/legacy", []byte("old"))
				before := objects(t, f)
				wire := newFormatWire(f)
				if nth > 1 {
					wire.on(listPrefix, 1, answers(http.StatusOK, emptyPage("a")))
				}
				wire.on(listPrefix, nth, answers(http.StatusOK, body))

				err := wire.open(t)
				if err == nil || errors.Is(err, ErrStorageFormat) {
					t.Errorf("got %v, want a failure of storage", err)
				}
				if got := wire.requests(); !slices.Equal(got, sent) {
					t.Errorf("sent %q, want %q", got, sent)
				}
				if !sameObjects(before, objects(t, f)) {
					t.Error("an unusable listing changed the bucket")
				}
			})
		}
	}
}

// TestUnusableRecord: a 200 for the record whose body is no record is a failure of storage. It is
// neither a missing record, which would go on to list and create, nor one to start on, nor a
// refusal of what the prefix is on. A record cut where it still parses is refused as what it says.
func TestUnusableRecord(t *testing.T) {
	t.Parallel()

	bodies := map[string]string{
		"another document": "<html>unavailable</html>",
		"an error":         "<Error><Code>NoSuchKey</Code></Error>",
		"json":             `{"generation":1001,"state":2}`,
	}
	whole := string(formatRecord(t, storageGeneration, formatMigrating))
	for cut := range len(whole) {
		bodies[fmt.Sprintf("the first %d bytes of a record", cut)] = whole[:cut]
	}
	// Cut after its generation, and after its state.
	parses := []string{whole[:3], whole[:5]}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			wire := newFormatWire(f)
			wire.on(getFormat, 1, answers(http.StatusOK, body))

			err := wire.open(t)
			if want := slices.Contains(parses, body); err == nil || errors.Is(err, ErrStorageFormat) != want {
				t.Errorf("got %v, want an error that is a refusal of the format: %t", err, want)
			}
			if held := objects(t, f); len(held) != 0 {
				t.Errorf("the bucket holds %q after a start that failed", slices.Sorted(maps.Keys(held)))
			}
			if want, got := []string{getFormat}, wire.requests(); !slices.Equal(got, want) {
				t.Errorf("sent %q, want %q", got, want)
			}
		})
	}
}

// TestStoreKeepsTheConfigItChecked: the caller's config is its own to change once New returns. The
// store goes on using the bucket and prefix it checked, and never one it did not.
func TestStoreKeepsTheConfigItChecked(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*ObjectStorageConfig){
		"prefix": func(cfg *ObjectStorageConfig) { cfg.Prefix = "other/" },
		"bucket": func(cfg *ObjectStorageConfig) { cfg.Bucket = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			seed(t, f, "other/format", formatRecord(t, storageGeneration, formatMigrating))
			wire := newFormatWire(f)
			cfg := wire.config()
			quietLeases(cfg)
			m, err := New(Config{ObjectStorage: cfg, NodeID: "node", Logger: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatalf("the manager did not start: %v", err)
			}
			defer m.Shutdown(5 * time.Second)

			change(cfg)
			run := startRun(t, m.store.(*objectStore), "id")
			if _, ok := objects(t, f)["fsm/runs/"+run.StartVersion.String()]; !ok {
				t.Error("the run was not stored under the prefix that was checked")
			}
			for _, request := range wire.requests() {
				if _, target, _ := strings.Cut(request, " "); !strings.HasPrefix(target, "fsm/") {
					t.Errorf("sent %q, outside the prefix that was checked", request)
				}
			}
		})
	}
}

// TestInitializationLosesToAMigration: the create is refused because a migration's record is
// there. A refused create is not a start.
func TestInitializationLosesToAMigration(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	wire := newFormatWire(f)
	wire.on(putFormat, 1, after(func() {
		seed(t, f, "fsm/format", formatRecord(t, storageGeneration, formatMigrating))
	}))

	if err := wire.open(t); !errors.Is(err, ErrStorageFormat) || !strings.Contains(err.Error(), "being converted") {
		t.Fatalf("got %v, want a refusal of the migration", err)
	}
}

// TestInitializationLosesItsAnswer: the create lands and its answer does not. The record is there,
// so the store starts, whatever it was told.
func TestInitializationLosesItsAnswer(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		place func(*formatWire)
		sent  []string
	}{
		"a conflict, sent again by the store": {
			place: func(w *formatWire) { w.on(putFormat, 1, losesAnswer(http.StatusConflict)) },
			sent:  []string{getFormat, listPrefix, putFormat, putFormat, getFormat},
		},
		"a server error, sent again by the client": {
			place: func(w *formatWire) { w.on(putFormat, 1, losesAnswer(http.StatusInternalServerError)) },
			sent:  []string{getFormat, listPrefix, putFormat, putFormat, getFormat},
		},
		"an answer nothing sends again": {
			place: func(w *formatWire) { w.on(putFormat, 1, losesAnswer(http.StatusForbidden)) },
			sent:  []string{getFormat, listPrefix, putFormat, getFormat},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			wire := newFormatWire(f)
			tc.place(wire)

			if err := wire.open(t); err != nil {
				t.Fatalf("the store did not start on its own record: %v", err)
			}
			if got := wire.requests(); !slices.Equal(got, tc.sent) {
				t.Errorf("sent %q, want %q", got, tc.sent)
			}
			wantInitialized(t, f)
		})
	}
}

// TestPrefixHoldingOneObjectIsNeverInitialized: any one object under the prefix refuses it, one
// fsm did not write included, and the refusal names it.
func TestPrefixHoldingOneObjectIsNeverInitialized(t *testing.T) {
	t.Parallel()

	for _, key := range []string{
		"fsm/archive-due/1/v", "fsm/cancel/v", "fsm/children/p/c", "fsm/events/id/action/v/e",
		"fsm/history/2026-01-01/v", "fsm/index/type/id/action/v", "fsm/locks/type/id/action",
		"fsm/nodes-epoch", "fsm/nodes/a", "fsm/queues/q", "fsm/runs/v", "fsm/runs-by-parent/p/c",
		"fsm/runs-by-resource/type/id/v/action", "fsm/signals/v/s",
		// What storageprobe leaves when it is killed, a second store nested in this one, and
		// names on either side of every one of fsm's.
		"fsm/fsm-probe/id/worker-control-here", "fsm/staging/format", "fsm/!", "fsm/~",
	} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			seed(t, f, key, []byte("v"))
			before := objects(t, f)

			err := newFormatWire(f).open(t)
			if !errors.Is(err, ErrStorageFormat) || !strings.Contains(err.Error(), "first: "+key+")") {
				t.Fatalf("got %v, want a refusal naming %s", err, key)
			}
			for _, cause := range []string{"a v0.1.x or v0.2.0-alpha.0 store", "lost its record", "control objects (fsm/fsm-probe/)", "folder marker (fsm/)"} {
				if !strings.Contains(err.Error(), cause) {
					t.Errorf("the refusal does not name %q as a possibility: %v", cause, err)
				}
			}
			if !sameObjects(before, objects(t, f)) {
				t.Error("a refused store changed the bucket")
			}
		})
	}
}

// TestNeighbouringPrefixesAreNotTheStores: a prefix that only starts with the same letters is
// another's, however the store's own was spelled.
func TestNeighbouringPrefixesAreNotTheStores(t *testing.T) {
	t.Parallel()

	for _, prefix := range []string{"", "fsm", "fsm/"} {
		t.Run(fmt.Sprintf("%q", prefix), func(t *testing.T) {
			t.Parallel()
			f := fake.NewS3(t)
			seed(t, f, "fsm-bench/a/runs/v", []byte("v"))
			seed(t, f, "fsm-probe/a/ping", []byte("v"))
			wire := newFormatWire(f)
			cfg := wire.config()
			cfg.Prefix = prefix

			if err := wire.openWith(t, slog.New(slog.DiscardHandler), cfg); err != nil {
				t.Fatalf("another prefix's objects refused an empty one: %v", err)
			}
			if _, ok := objects(t, f)["fsm/format"]; !ok {
				t.Error("the prefix has no format record")
			}
		})
	}
}

// TestRefusedStoreRunsNothing: a refused store leaves no archive loop behind. One would list the
// run manifests of a bucket it was told not to touch, and then delete from it.
func TestRefusedStoreRunsNothing(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	seed(t, f, "fsm/runs/v", []byte("v"))
	wire := newFormatWire(f)
	cfg := wire.config()
	cfg.ArchiveDisabled = false
	cfg.ArchiveInterval = time.Millisecond

	if err := wire.openWith(t, slog.New(slog.DiscardHandler), cfg); !errors.Is(err, ErrStorageFormat) {
		t.Fatalf("got %v, want a refusal", err)
	}
	time.Sleep(50 * time.Millisecond)
	if want, got := []string{getFormat, listPrefix, getFormat}, wire.requests(); !slices.Equal(got, want) {
		t.Errorf("sent %q, want only the check's %q", got, want)
	}
}

// TestInitializationRequests: the record is only ever created, never written over, and every
// request of the check, on each of its paths, goes to the leader.
func TestInitializationRequests(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	wire := newFormatWire(f)
	var condition string
	wire.on(putFormat, 1, func(req *http.Request, send sender) (*http.Response, error) {
		condition = req.Header.Get("If-None-Match")
		if _, err := send(req); err != nil {
			return nil, err
		}
		return reply(req, http.StatusForbidden, ""), nil
	})

	if err := wire.open(t); err != nil {
		t.Fatalf("the store did not start: %v", err)
	}
	if condition != "*" {
		t.Errorf("the record was written under If-None-Match %q, want *", condition)
	}
	if want, got := []string{getFormat, listPrefix, putFormat, getFormat}, wire.requests(); !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	if plain := wire.unrouted(); len(plain) != 0 {
		t.Errorf("not leader-routed: %q", plain)
	}
}

// TestFormat1StoreIsRefused starts a manager on what a format 1 build stored: a finished run and
// one that was still running. testdata/format1.json was written by the library as of v0.1.0, whose
// object store keeps no format record.
func TestFormat1StoreIsRefused(t *testing.T) {
	t.Parallel()

	dump, err := os.ReadFile("testdata/format1.json")
	if err != nil {
		t.Fatal(err)
	}
	var stored map[string][]byte
	if err := json.Unmarshal(dump, &stored); err != nil {
		t.Fatalf("failed to parse the fixture: %v", err)
	}
	f := fake.NewS3(t)
	for key, body := range stored {
		seed(t, f, key, body)
	}

	m, err := New(Config{ObjectStorage: newFormatWire(f).config(), NodeID: "node", Logger: slog.New(slog.DiscardHandler)})
	if err == nil {
		m.Shutdown(5 * time.Second)
	}
	if !errors.Is(err, ErrStorageFormat) || !strings.Contains(err.Error(), "it may be a v0.1.x or v0.2.0-alpha.0 store") {
		t.Fatalf("got %v, want a refusal of the format 1 store", err)
	}
	if !sameObjects(stored, objects(t, f)) {
		t.Error("the refused manager changed the format 1 store")
	}
}

// TestFormat1CompletionTimeSurvivesDecoding: the number and name of format 1's completed_at are
// reserved, and a manifest v0.1.0 wrote still gives its value up, for a migration to read.
func TestFormat1CompletionTimeSurvivesDecoding(t *testing.T) {
	t.Parallel()

	dump, err := os.ReadFile("testdata/format1.json")
	if err != nil {
		t.Fatal(err)
	}
	var stored map[string][]byte
	if err := json.Unmarshal(dump, &stored); err != nil {
		t.Fatalf("failed to parse the fixture: %v", err)
	}
	finished := 0
	for key, body := range stored {
		var m fsmv1.RunManifest
		if !strings.HasPrefix(key, "fsm/runs/") {
			continue
		}
		if err := proto.Unmarshal(body, &m); err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		if m.GetStatus() != fsmv1.RunState_RUN_STATE_COMPLETE {
			continue
		}
		finished++

		var completedAt uint64
		for unknown := m.ProtoReflect().GetUnknown(); len(unknown) > 0; {
			num, typ, n := protowire.ConsumeTag(unknown)
			if n < 0 {
				t.Fatalf("%s: %v", key, protowire.ParseError(n))
			}
			if num == 27 && typ == protowire.VarintType {
				completedAt, _ = protowire.ConsumeVarint(unknown[n:])
			}
			size := protowire.ConsumeFieldValue(num, typ, unknown[n:])
			if size < 0 {
				t.Fatalf("%s: %v", key, protowire.ParseError(size))
			}
			unknown = unknown[n+size:]
		}
		if created := m.GetCreatedAt(); completedAt < uint64(created) || created == 0 {
			t.Errorf("%s was created at %d and reads as completed at %d", key, created, completedAt)
		}
	}
	if finished == 0 {
		t.Error("the fixture holds no finished run")
	}
}

// TestObjectLandingAfterTheListing pins a known gap: the create tests that there is no record, not
// that the prefix is still empty, so an object that lands between the listing and the create is
// not seen. A prefix is safe to initialize only when no format 1 process can write to it.
func TestObjectLandingAfterTheListing(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	wire := newFormatWire(f)
	wire.on(putFormat, 1, after(func() { seed(t, f, "fsm/locks/late", []byte("v")) }))
	if err := wire.open(t); err != nil {
		t.Fatalf("the store did not start: %v", err)
	}
	if err := newFormatWire(f).open(t); err != nil {
		t.Fatalf("a second store did not start: %v", err)
	}
}

// TestSecondManagerStartsOnTheRecord: a later manager starts on the record the first one made,
// leaves it as it was, and resumes the first one's run.
func TestSecondManagerStartsOnTheRecord(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	manager := func(node string) (*Manager, *formatWire) {
		wire := newFormatWire(f)
		cfg := wire.config()
		claimsFast(cfg)
		cfg.WaitPollInterval, cfg.WaitPollMaxInterval = time.Millisecond, 10*time.Millisecond
		m, err := New(Config{ObjectStorage: cfg, NodeID: node, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatalf("%s did not start: %v", node, err)
		}
		return m, wire
	}

	first, _ := manager("first")
	entered := make(chan struct{}, 1)
	start := blockingFSM(t, first, "resumed", entered, nil)
	version, err := start(t.Context(), "id", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		first.Shutdown(5 * time.Second)
		t.Fatalf("failed to start the run: %v", err)
	}
	within(t, entered, 5*time.Second, "the run to execute")
	first.Shutdown(5 * time.Second)
	record := objectAt(t, f, "fsm/format")

	second, wire := manager("second")
	defer second.Shutdown(5 * time.Second)
	completingFSM(t, second, "resumed")
	waitRun(t, second, version)

	if got := objectAt(t, f, "fsm/format"); !bytes.Equal(got, record) {
		t.Errorf("the format record went from %q to %q", record, got)
	}
	if slices.Contains(wire.requests(), putFormat) {
		t.Error("the second manager wrote the format record")
	}
}

// TestInitializationIsLogged: initializing is logged once, with where, because a mistyped prefix is
// a new and empty store. Every start on an unreleased generation warns.
func TestInitializationIsLogged(t *testing.T) {
	t.Parallel()

	f := fake.NewS3(t)
	logged := func() string {
		logs := &logCapture{}
		wire := newFormatWire(f)
		if err := wire.openWith(t, slog.New(slog.NewTextHandler(logs, nil)), wire.config()); err != nil {
			t.Fatalf("the store did not start: %v", err)
		}
		return strings.Join(logs.lines(), "\n")
	}

	const initialized, unreleased = `level=INFO msg="initialized storage format"`, `level=WARN msg="unreleased storage format`
	first := logged()
	for _, want := range []string{initialized, "bucket=test-bucket prefix=fsm/", unreleased} {
		if !strings.Contains(first, want) {
			t.Errorf("the first start did not log %q:\n%s", want, first)
		}
	}
	second := logged()
	if strings.Contains(second, initialized) {
		t.Errorf("a start on an existing record logged an initialization:\n%s", second)
	}
	if !strings.Contains(second, unreleased) {
		t.Errorf("a later start did not warn:\n%s", second)
	}
}
