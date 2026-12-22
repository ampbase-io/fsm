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
	"sync/atomic"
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

// openStoreOn builds a store over wire, and closes it if it started.
func openStoreOn(t *testing.T, wire *formatWire) error {
	t.Helper()
	return openStoreWith(t, wire.config(), io.Discard)
}

func openStoreWith(t *testing.T, cfg *ObjectStorageConfig, logs io.Writer) error {
	t.Helper()
	store, err := newObjectStore(context.Background(), slog.New(slog.NewTextHandler(logs, nil)), testInstruments(t), cfg, "node", nil, nil)
	if err != nil {
		return err
	}
	return store.Close()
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

			err := openStoreWith(t, cfg, io.Discard)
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
			if err := openStoreOn(t, wire); err == nil || !strings.Contains(err.Error(), "holds an object at") {
				t.Fatalf("got %v, want a refusal", err)
			}
		})
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

// TestStoreStartsWithoutAFormatObject: a prefix with none is v0.1's own, empty or not.
func TestStoreStartsWithoutAFormatObject(t *testing.T) {
	for name, seed := range map[string]string{
		"empty":                   "",
		"holding a run":           "fsm/runs/v",
		"another prefix's record": "fsm-other/format",
		"a nested store's record": "fsm/staging/format",
	} {
		t.Run(name, func(t *testing.T) {
			f := fake.NewS3(t)
			if seed != "" {
				putFormat(t, f, seed, "v")
			}
			puts := f.Puts()
			wire := &formatWire{fake: f}
			if err := openStoreOn(t, wire); err != nil {
				t.Fatalf("the store did not start: %v", err)
			}
			if !slices.Equal(wire.requests(), []string{getFormat}) {
				t.Errorf("sent %q, want one read", wire.requests())
			}
			if got := f.Puts() - puts; got != 0 {
				t.Errorf("starting wrote %d objects, want none", got)
			}
		})
	}
}

// TestStoreStartsOnAnUnreadableFormat: storage that cannot say whether there is a record is asked
// until the deadline and no longer, and then the store starts, with a warning of what storage did.
func TestStoreStartsOnAnUnreadableFormat(t *testing.T) {
	silent := func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	refused := answered(http.StatusForbidden, "")
	for name, tc := range map[string]struct {
		answer func(*http.Request) (*http.Response, error)
		says   string
		once   bool
	}{
		"not permitted":        {answer: refused, says: "StatusCode: 403"},
		"failing":              {answer: answered(http.StatusInternalServerError, ""), says: "StatusCode: 500"},
		"silent":               {answer: silent, says: "deadline exceeded", once: true},
		"failing, then silent": {answer: inTurn(refused, silent), says: "StatusCode: 403"},
	} {
		t.Run(name, func(t *testing.T) {
			f := fake.NewS3(t)
			synctest.Test(t, func(t *testing.T) {
				wire := &formatWire{fake: f, answer: tc.answer}
				logs := &logCapture{}
				began := time.Now()
				opened := make(chan error, 1)
				go func() { opened <- openStoreWith(t, wire.config(), logs) }()
				if err := within(t, opened, time.Hour, "the store to start"); err != nil {
					t.Errorf("the store did not start: %v", err)
				}
				logged := strings.Join(logs.lines(), "\n")
				if !strings.Contains(logged, "level=WARN") || !strings.Contains(logged, "cannot tell whether") || !strings.Contains(logged, tc.says) {
					t.Errorf("logged %q, want a warning that it cannot tell, saying %q", logged, tc.says)
				}
				if took := time.Since(began); took > leaseReleaseTimeout {
					t.Errorf("the start took %s, want at most %s", took, leaseReleaseTimeout)
				}
				if got := len(wire.requests()); !tc.once && got < 2 {
					t.Errorf("the read was sent %d times, want it tried again", got)
				}
			})
			if got := f.Puts(); got != 0 {
				t.Errorf("starting wrote %d objects, want none", got)
			}
		})
	}
}

// TestFormatIsReadAgainAfterAFailure: a failure that passes within the deadline costs the start
// nothing but time, and what is read then decides.
func TestFormatIsReadAgainAfterAFailure(t *testing.T) {
	refused := answered(http.StatusForbidden, "")
	for name, tc := range map[string]struct {
		then   func(*http.Request) (*http.Response, error)
		starts bool
	}{
		"to find none":     {then: answered(http.StatusNotFound, "<Error><Code>NoSuchKey</Code></Error>"), starts: true},
		"to find a record": {then: answered(http.StatusOK, "")},
	} {
		t.Run(name, func(t *testing.T) {
			f := fake.NewS3(t)
			synctest.Test(t, func(t *testing.T) {
				wire := &formatWire{fake: f, answer: inTurn(refused, refused, tc.then)}
				err := openStoreOn(t, wire)
				if tc.starts && err != nil {
					t.Errorf("the store did not start: %v", err)
				}
				if !tc.starts && (err == nil || !strings.Contains(err.Error(), "holds an object at")) {
					t.Errorf("got %v, want a refusal", err)
				}
				if got := wire.requests(); !slices.Equal(got, []string{getFormat, getFormat, getFormat}) {
					t.Errorf("sent %q, want three reads", got)
				}
			})
		})
	}
}

// TestFormatIsReadWithAWrongClock: storage refuses a request signed far from its own time. The
// worker still learns that the prefix holds a record.
func TestFormatIsReadWithAWrongClock(t *testing.T) {
	const ahead = 20 * time.Minute
	f := fake.NewS3(t)
	synctest.Test(t, func(t *testing.T) {
		wire := &formatWire{fake: f, answer: func(req *http.Request) (*http.Response, error) {
			now := time.Now().Add(-ahead)
			signed, err := time.Parse("20060102T150405Z", req.Header.Get("X-Amz-Date"))
			if err != nil {
				return nil, err
			}
			answer := answered(http.StatusOK, "")
			if signed.Sub(now).Abs() > 15*time.Minute {
				answer = answered(http.StatusForbidden, "<Error><Code>RequestTimeTooSkewed</Code></Error>")
			}
			resp, err := answer(req)
			resp.Header.Set("Date", now.UTC().Format(http.TimeFormat))
			return resp, err
		}}
		if err := openStoreOn(t, wire); err == nil || !strings.Contains(err.Error(), "holds an object at") {
			t.Errorf("got %v, want a refusal", err)
		}
	})
}

// inTurn answers each request with the next of answers, and with the last from then on.
func inTurn(answers ...func(*http.Request) (*http.Response, error)) func(*http.Request) (*http.Response, error) {
	var n atomic.Int32
	return func(req *http.Request) (*http.Response, error) {
		return answers[min(int(n.Add(1)), len(answers))-1](req)
	}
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
