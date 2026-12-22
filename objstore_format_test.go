package fsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const getFormat = "GET /test-bucket/fsm/format"

// formatWire carries a store's requests to the fake, in process, and records each by method and
// path. answer, when set, answers the read of the format object in the fake's place.
type formatWire struct {
	fake   *fake.S3
	answer func(*http.Request) (*http.Response, error)

	mu    sync.Mutex
	sent  []string
	plain []string
}

func (w *formatWire) do(req *http.Request) (*http.Response, error) {
	name := req.Method + " " + req.URL.Path
	w.mu.Lock()
	w.sent = append(w.sent, name)
	if req.Header.Get("X-Tigris-Consistent") != "true" {
		w.plain = append(w.plain, name)
	}
	w.mu.Unlock()

	if name == getFormat && w.answer != nil {
		return w.answer(req)
	}
	if req.Body == nil {
		req.Body = http.NoBody
	}
	recorder := httptest.NewRecorder()
	w.fake.Handler(w.fake.Bucket()).ServeHTTP(recorder, req)
	return recorder.Result(), nil
}

func (w *formatWire) requests() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.sent)
}

func (w *formatWire) config() *ObjectStorageConfig {
	client := s3.New(w.fake.Client().Options(), func(o *s3.Options) { o.HTTPClient = smithyhttp.ClientDoFunc(w.do) })
	return &ObjectStorageConfig{
		Bucket:          w.fake.Bucket(),
		Client:          client,
		HeartbeatPeriod: time.Hour,
		ClaimInterval:   time.Hour,
		ArchiveInterval: time.Hour,
	}
}

func answered(status int, body string) func(*http.Request) (*http.Response, error) {
	return func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
	}
}

// openLogged builds a store and returns what it logged.
func openLogged(t *testing.T, cfg *ObjectStorageConfig) (string, error) {
	t.Helper()
	logs := &logCapture{}
	store, err := newObjectStore(context.Background(), slog.New(slog.NewTextHandler(logs, nil)), testInstruments(t), cfg, "node", nil, nil)
	if err == nil {
		store.Close()
	}
	return strings.Join(logs.lines(), "\n"), err
}

func putFormat(t *testing.T, f *fake.S3, key, body string) {
	t.Helper()
	if _, err := f.Client().PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(f.Bucket()), Key: &key, Body: bytes.NewReader([]byte(body)), IfNoneMatch: aws.String("*"),
	}); err != nil {
		t.Fatalf("failed to seed %s: %v", key, err)
	}
}

// TestNewerFormatIsRefused: an object at format refuses the store, whatever it holds, with one
// request and nothing written, and no archive loop left behind.
func TestNewerFormatIsRefused(t *testing.T) {
	for name, body := range map[string]string{
		"a record": "\x08\xe9\x07\x10\x02",
		"empty":    "",
		"junk":     "junk",
	} {
		t.Run(name, func(t *testing.T) {
			f := fake.NewS3(t)
			putFormat(t, f, "fsm/format", body)
			puts := f.Puts()
			wire := &formatWire{fake: f}
			cfg := wire.config()
			cfg.ArchiveInterval = time.Millisecond

			_, err := openLogged(t, cfg)
			if err == nil || !strings.Contains(err.Error(), "test-bucket/fsm/ holds an object at fsm/format,") {
				t.Fatalf("got %v, want a refusal naming the record", err)
			}
			time.Sleep(20 * time.Millisecond)
			if got := wire.requests(); !slices.Equal(got, []string{getFormat}) {
				t.Errorf("sent %q, want only the read of the record", got)
			}
			if len(wire.plain) != 0 {
				t.Errorf("not leader-routed: %q", wire.plain)
			}
			if got := f.Puts() - puts; got != 0 {
				t.Errorf("a refused store wrote %d objects", got)
			}
		})
	}
}

// TestUnusableFormatAnswerRefuses: a 200 this version cannot make sense of, or whose body does not
// arrive, is never taken as no record.
func TestUnusableFormatAnswerRefuses(t *testing.T) {
	broken := func(req *http.Request) (*http.Response, error) {
		body := io.MultiReader(strings.NewReader("\x08"), failingReader{})
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(body), Request: req}, nil
	}
	for name, answer := range map[string]func(*http.Request) (*http.Response, error){
		"another document": answered(http.StatusOK, "<html>unavailable</html>"),
		"an error":         answered(http.StatusOK, "<Error><Code>NoSuchKey</Code></Error>"),
		"no body":          answered(http.StatusOK, ""),
		"a body cut short": broken,
	} {
		t.Run(name, func(t *testing.T) {
			wire := &formatWire{fake: fake.NewS3(t), answer: answer}
			if _, err := openLogged(t, wire.config()); err == nil {
				t.Fatal("the store started on an answer that is not an absent record")
			}
		})
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

// TestStoreStartsWithoutAFormatObject: a prefix with none is v0.1's own, empty or not. A read that
// failed starts too, and says so.
func TestStoreStartsWithoutAFormatObject(t *testing.T) {
	const warning = "cannot tell whether a newer version uses this prefix"
	for name, tc := range map[string]struct {
		answer func(*http.Request) (*http.Response, error)
		seed   string
		warns  bool
	}{
		"empty":                      {},
		"holding a run":              {seed: "fsm/runs/v"},
		"another prefix's record":    {seed: "fsm-other/format"},
		"a nested store's record":    {seed: "fsm/staging/format"},
		"the read is refused":        {answer: answered(http.StatusForbidden, ""), warns: true},
		"the read fails every retry": {answer: answered(http.StatusInternalServerError, ""), warns: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := fake.NewS3(t)
			if tc.seed != "" {
				putFormat(t, f, tc.seed, "v")
			}
			puts := f.Puts()
			wire := &formatWire{fake: f, answer: tc.answer}
			logs, err := openLogged(t, wire.config())
			if err != nil {
				t.Fatalf("the store did not start: %v", err)
			}
			if got := strings.Contains(logs, warning); got != tc.warns {
				t.Errorf("warned: %t, want %t:\n%s", got, tc.warns, logs)
			}
			if !tc.warns && !slices.Equal(wire.requests(), []string{getFormat}) {
				t.Errorf("sent %q, want one read", wire.requests())
			}
			if got := f.Puts() - puts; got != 0 {
				t.Errorf("starting wrote %d objects, want none", got)
			}
		})
	}
}

// TestSilentStorageDoesNotHoldUpStart: storage that never answers delays the start by the read's
// deadline and no more.
func TestSilentStorageDoesNotHoldUpStart(t *testing.T) {
	f := fake.NewS3(t)
	synctest.Test(t, func(t *testing.T) {
		wire := &formatWire{fake: f, answer: func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}}
		began := time.Now()
		opened := make(chan error, 1)
		go func() {
			_, err := openLogged(t, wire.config())
			opened <- err
		}()
		if err := within(t, opened, time.Hour, "the store to start"); err != nil {
			t.Fatalf("the store did not start: %v", err)
		}
		if took := time.Since(began); took != leaseReleaseTimeout {
			t.Fatalf("the start took %s, want %s", took, leaseReleaseTimeout)
		}
	})
}

// TestStoreKeepsTheConfigItChecked: a caller that changes its config after New does not move the
// store to a prefix or bucket that was not checked.
func TestStoreKeepsTheConfigItChecked(t *testing.T) {
	for name, change := range map[string]func(*ObjectStorageConfig){
		"prefix": func(cfg *ObjectStorageConfig) { cfg.Prefix = "other/" },
		"bucket": func(cfg *ObjectStorageConfig) { cfg.Bucket = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			wire := &formatWire{fake: fake.NewS3(t)}
			cfg := wire.config()
			m, err := New(Config{ObjectStorage: cfg, NodeID: "node", Logger: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatalf("the manager did not start: %v", err)
			}
			defer m.Shutdown(5 * time.Second)

			change(cfg)
			startRun(t, m.store.(*objectStore), "id")
			for _, request := range wire.requests() {
				if !strings.Contains(request, " /test-bucket/fsm/") {
					t.Errorf("sent %q, outside the prefix that was checked", request)
				}
			}
			if got := len(wire.requests()); got < 2 {
				t.Errorf("%d requests were sent, want the run stored", got)
			}
		})
	}
}
