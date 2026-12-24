package fsm

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// The interview is what the fake is held by, so these tests are of the interview: each has it ask through a
// transport with one fault, which it has to see.

// trial stands in for the test of an interview that may fail.
type trial struct {
	testing.TB

	mu       sync.Mutex
	failures []string
	cleanups []func()
}

// try runs do as a test of its own, its cleanups included, and returns what it failed with.
func try(t *testing.T, do func(testing.TB)) []string {
	t.Helper()
	tr, done := &trial{TB: t}, make(chan struct{})
	go func() { // Fatalf ends it
		defer close(done)
		do(tr)
	}()
	<-done
	for _, cleanup := range slices.Backward(tr.cleanups) {
		cleanup()
	}
	return tr.failures
}

func (t *trial) Errorf(format string, args ...any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failures = append(t.failures, fmt.Sprintf(format, args...))
}

func (t *trial) Fatalf(format string, args ...any) {
	t.Errorf(format, args...)
	runtime.Goexit()
}

func (t *trial) Failed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.failures) > 0
}

func (t *trial) Cleanup(f func())    { t.cleanups = append(t.cleanups, f) }
func (t *trial) Log(...any)          {}
func (t *trial) Logf(string, ...any) {}

// fault is a transport that does something else with a request than to send it.
type fault func(req *http.Request, next s3.HTTPClient) (*http.Response, error)

type faulty struct {
	next  s3.HTTPClient
	fault fault
}

func (f faulty) Do(req *http.Request) (*http.Response, error) { return f.fault(req, f.next) }

func withFault(client *s3.Client, f fault) *s3.Client {
	return s3.New(client.Options(), func(o *s3.Options) { o.HTTPClient = faulty{next: o.HTTPClient, fault: f} })
}

// operation names a request as the routing tests do, which tell a LIST from a GET of an object.
func operation(req *http.Request) string {
	if req.URL.Query().Get("list-type") == "2" {
		return "LIST"
	}
	return req.Method
}

// ofObject reports whether a request is the GET of an object, and not of a listing or a setting.
func ofObject(req *http.Request) bool {
	return req.Method == http.MethodGet && req.URL.Query().Get("x-id") == "GetObject"
}

func failedWith(failures []string, what string) bool {
	return slices.ContainsFunc(failures, func(f string) bool { return strings.Contains(f, what) })
}

// interviewThrough runs the whole interview of a fake through a fault and returns what it failed with.
func interviewThrough(t *testing.T, f fault) []string {
	t.Helper()
	bucket := fake.NewS3(t)
	return try(t, func(tb testing.TB) {
		i := shortInterview(tb, withFault(bucket.Client(), f), bucket.Bucket())
		i.run()
	})
}

// shortInterview asks every question, and each once.
func shortInterview(t testing.TB, client *s3.Client, bucket string) *interview {
	i := newInterview(t, client, bucket)
	i.repeats, i.rounds = 1, 1
	return i
}

// TestRoutingIsReadOffTheWire has a client below the SDK take the routing header off, or put it on, for one
// operation. The options say what was meant, and only the request that left says what was sent.
func TestRoutingIsReadOffTheWire(t *testing.T) {
	t.Parallel()
	for _, op := range []string{http.MethodPut, http.MethodDelete, http.MethodGet, "LIST"} {
		for name, change := range map[string]func(http.Header){
			"stripped": func(h http.Header) { h.Del(routingHeader) },
			"added":    func(h http.Header) { h.Set(routingHeader, "true") },
			"altered":  func(h http.Header) { h.Set(routingHeader, "false") },
		} {
			t.Run(op+"/"+name, func(t *testing.T) {
				t.Parallel()
				failures := interviewThrough(t, func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
					if operation(req) == op {
						req = req.Clone(req.Context())
						change(req.Header)
					}
					return next.Do(req)
				})
				if !failedWith(failures, "sent with "+routingHeader) {
					t.Errorf("the interview failed with %q, want the header missed", failures)
				}
			})
		}
	}
}

// TestVerifyingReadsAreRouted covers the read of what an accepted write left, which is leader-routed in the
// unrouted half too.
func TestVerifyingReadsAreRouted(t *testing.T) {
	t.Parallel()
	bucket := fake.NewS3(t)
	for _, stripped := range []bool{false, true} {
		failures := try(t, func(tb testing.TB) {
			i := newInterview(tb, withFault(bucket.Client(), func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
				if stripped && ofObject(req) {
					req = req.Clone(req.Context())
					req.Header.Del(routingHeader)
				}
				return next.Do(req)
			}), bucket.Bucket())
			i.routing = "unrouted"
			etag := i.mustPut("written", []byte("written"))
			i.left("GET after a PUT", "written", []byte("written"), etag)
		})
		if got := failedWith(failures, "sent with "+routingHeader); got != stripped {
			t.Errorf("header stripped: %t, and the read failed with %q", stripped, failures)
		}
	}
}

// answerOf sends the request and has edit change its answer.
func answerOf(req *http.Request, next s3.HTTPClient, edit func(*http.Response, []byte) []byte) (*http.Response, error) {
	resp, err := next.Do(req)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	body = edit(resp, body)
	resp.Body, resp.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	resp.Header.Del("Content-Length")
	return resp, nil
}

// TestDeliveredBodyIsTheSDKs covers a GET whose bytes are right and whose checksum is not: the backend never
// gets those bytes, so neither may the interview take them off the wire and be content.
func TestDeliveredBodyIsTheSDKs(t *testing.T) {
	t.Parallel()
	wrongChecksum := func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
		return answerOf(req, next, func(resp *http.Response, body []byte) []byte {
			if ofObject(req) && resp.StatusCode == http.StatusOK {
				resp.Header.Set("X-Amz-Checksum-Crc32", "AAAAAA==")
			}
			return body
		})
	}
	if failures := interviewThrough(t, wrongChecksum); !failedWith(failures, "checksum did not match") {
		t.Errorf("the interview failed with %q, want the checksum", failures)
	}

	bucket := fake.NewS3(t)
	i := newInterview(t, withFault(bucket.Client(), wrongChecksum), bucket.Bucket())
	i.mustPut("read", []byte("payload"))
	switch read := i.get("read", false); {
	case read.err == nil || read.answered():
		t.Errorf("the read is taken for answered (err=%v)", read.err)
	case read.status != http.StatusOK || string(read.body) != "payload":
		t.Errorf("the wire is kept as %d with %q, want what was sent", read.status, read.body)
	}

	i = newInterview(t, bucket.Client(), bucket.Bucket())
	i.mustPut("read", []byte("payload"))
	if read := i.get("read", false); read.err != nil || string(read.delivered) != "payload" || string(read.body) != "payload" {
		t.Errorf("a good read delivers %q of %q on the wire (err=%v)", read.delivered, read.body, read.err)
	}
}

// TestWalkRefusesForeignKeys covers a listing that gives a key other than in full. Taken off the prefix it was
// asked for, each of the first two leaves just what is expected of the listing.
func TestWalkRefusesForeignKeys(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, key, says string }{
		{"relative", "<Key>a</Key>", `it holds "a"`},
		{"its own prefix twice", "<Key>PREFIXPREFIXa</Key>", "want"},
		{"another prefix", "<Key>elsewhere/a</Key>", `holds "elsewhere/a"`},
		{"none", "", "an object with no key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			bucket := fake.NewS3(t)
			failures := try(t, func(tb testing.TB) {
				i := newInterview(tb, withFault(bucket.Client(), func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
					prefix := req.URL.Query().Get("prefix")
					if !strings.HasSuffix(prefix, "/dir/") {
						return next.Do(req)
					}
					return answerOf(req, next, func(_ *http.Response, body []byte) []byte {
						said := strings.ReplaceAll(tc.key, "PREFIX", prefix)
						return bytes.ReplaceAll(body, []byte("<Key>"+prefix+"a</Key>"), []byte(said))
					})
				}), bucket.Bucket())
				i.mustPut("dir/a", []byte("a"))
				i.walk(askedListing{question: "one key", under: "dir/", want: []string{"a"}})
			})
			if !failedWith(failures, tc.says) {
				t.Errorf("the walk failed with %q, want %q", failures, tc.says)
			}
		})
	}
}

// refusing sends a request to a server that answers all alike, so that it leaves as any other does, and what is
// wrong with it is its answer alone.
func refusing(t *testing.T, status int, code string) fault {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
	}))
	t.Cleanup(server.Close)
	return func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
		req = req.Clone(req.Context())
		req.URL.Host = server.Listener.Addr().String()
		return next.Do(req)
	}
}

// ofSweep reports whether a listing is that of an interview's whole prefix, which only its cleanup asks for.
func ofSweep(req *http.Request) bool {
	return operation(req) == "LIST" && strings.Count(req.URL.Query().Get("prefix"), "/") == 2
}

// unusablePages are answers to a listing that say nothing certain of what is there, and that hold no key of the
// prefix, so that whoever goes by the keys alone finds it empty. PREFIX is the prefix that was asked for.
var unusablePages = map[string]string{
	"with more to come, and no token": "<KeyCount>0</KeyCount><IsTruncated>true</IsTruncated>",
	"with a token, and no more":       "<KeyCount>0</KeyCount><IsTruncated>false</IsTruncated><NextContinuationToken>t</NextContinuationToken>",
	"from the same token for ever":    "<KeyCount>0</KeyCount><IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken>",
	"without IsTruncated":             "<KeyCount>0</KeyCount>",
	"with an empty IsTruncated":       "<KeyCount>0</KeyCount><IsTruncated></IsTruncated>",
	"without KeyCount":                "<IsTruncated>false</IsTruncated>",
	"with an empty KeyCount":          "<KeyCount></KeyCount><IsTruncated>false</IsTruncated>",
	"with keys counted and not given": "<KeyCount>3</KeyCount><IsTruncated>false</IsTruncated>",
	"with nothing in it":              "",
	"for another prefix":              "<Prefix>elsewhere/</Prefix><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated>",
	"for another bucket":              "<Name>elsewhere</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated>",
	"with common prefixes":            "<KeyCount>0</KeyCount><IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>PREFIXdir/</Prefix></CommonPrefixes>",
	"with another's key":              "<KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><Contents><Key>elsewhere/a</Key></Contents>",
	"with a relative key":             "<KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><Contents><Key>a</Key></Contents>",
	"with an object without a key":    "<KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><Contents></Contents>",
}

// listedAs answers the listings of a cleanup with this page.
func listedAs(page string) fault {
	return func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
		if !ofSweep(req) {
			return next.Do(req)
		}
		return answerOf(req, next, func(resp *http.Response, _ []byte) []byte {
			resp.StatusCode = http.StatusOK // the fake knows no token of ours
			said := strings.ReplaceAll(page, "PREFIX", req.URL.Query().Get("prefix"))
			return []byte("<ListBucketResult>" + said + "</ListBucketResult>")
		})
	}
}

// TestRecordingOutlivesAFailedRun has one thing go wrong in an interview that is to be recorded.
func TestRecordingOutlivesAFailedRun(t *testing.T) {
	t.Parallel()
	// once fails the first request that is matched.
	once := func(match func(*http.Request) bool, fail fault) func() fault {
		return func() fault {
			var failed atomic.Bool
			return func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
				if match(req) && failed.CompareAndSwap(false, true) {
					return fail(req, next)
				}
				return next.Do(req)
			}
		}
	}
	says := func(status int, code string) fault { return refusing(t, status, code) }
	cut := func(*http.Request, s3.HTTPClient) (*http.Response, error) { return nil, errors.New("connection reset") }
	to := func(method, name, header string) func(*http.Request) bool {
		return func(req *http.Request) bool {
			return req.Method == method && strings.Contains(req.URL.Path, name) && (header == "" || req.Header.Get(header) != "")
		}
	}

	setting := func(req *http.Request) bool { return req.URL.Query().Has("location") }

	broken := map[string]func() fault{
		"the cleanup's listing fails": once(ofSweep, says(http.StatusInternalServerError, "InternalError")),
		"the cleanup's deletes fail": func() fault {
			var sweeping atomic.Bool
			denied := says(http.StatusForbidden, "AccessDenied")
			return func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
				if ofSweep(req) {
					sweeping.Store(true)
				}
				if sweeping.Load() && req.Method == http.MethodDelete {
					return denied(req, next)
				}
				return next.Do(req)
			}
		},
		"a GET is cut off":                      once(to(http.MethodGet, "existing-routed", ""), cut),
		"a HEAD is cut off":                     once(to(http.MethodHead, "existing-routed", ""), cut),
		"a read of the settings is cut off":     once(setting, cut),
		"a 429 to a read of the settings":       once(setting, says(http.StatusTooManyRequests, "TooManyRequests")),
		"a 409 to a read of the settings":       once(setting, says(http.StatusConflict, "OperationAborted")),
		"a 500 to a read of the settings":       once(setting, says(http.StatusInternalServerError, "InternalError")),
		"a 500 where nothing is wanted, a HEAD": once(to(http.MethodHead, "existing-routed", ""), says(http.StatusInternalServerError, "")),
		"a 500 where nothing is wanted, a PUT":  once(to(http.MethodPut, "rewritten-routed", "If-Match"), says(http.StatusInternalServerError, "InternalError")),
		"a 503 where nothing is wanted":         once(to(http.MethodDelete, "rewritten-routed", "If-Match"), says(http.StatusServiceUnavailable, "SlowDown")),
		"a 429 where nothing is wanted":         once(to(http.MethodPut, "rewritten-routed", "If-Match"), says(http.StatusTooManyRequests, "TooManyRequests")),
		"a 409 where nothing races":             once(to(http.MethodPut, "rewritten-routed", "If-Match"), says(http.StatusConflict, "ConditionalRequestConflict")),
		"a 500 in the unrouted half":            once(to(http.MethodHead, "existing-unrouted", ""), says(http.StatusInternalServerError, "")),
		"a 500 to a create":                     once(to(http.MethodPut, "manifest-routed", "If-None-Match"), says(http.StatusInternalServerError, "InternalError")),
		"a 500 in a race":                       once(to(http.MethodPut, "race-swaps-routed", "If-Match"), says(http.StatusInternalServerError, "InternalError")),
	}
	for name, broken := range broken {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			failures := keepsRecording(t, broken(), (*interview).run)
			// One fault is one thing gone wrong, and what is said of it is about that.
			if len(failures) == 0 || failedWith(failures, routingHeader) {
				t.Errorf("the interview failed with %q, want the fault", failures)
			}
		})
	}
}

// TestRecordingOutlivesAnUnusableCleanup has the listing that is to show the prefix empty say nothing certain,
// each time it is asked for, and only the first, with good ones after it.
func TestRecordingOutlivesAnUnusableCleanup(t *testing.T) {
	t.Parallel()
	for name, page := range unusablePages {
		for _, times := range []int32{1, math.MaxInt32} {
			t.Run(fmt.Sprintf("%s/times=%d", name, times), func(t *testing.T) {
				t.Parallel()
				var asked atomic.Int32
				bent := listedAs(page)
				failures := keepsRecording(t, func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
					if ofSweep(req) && asked.Add(1) > times {
						return next.Do(req)
					}
					return bent(req, next)
				}, func(i *interview) {
					i.routing, i.routed = "routed", true
					i.ask("PUT", i.put("written", []byte("written")), "200")
				})
				if len(failures) != 1 || !strings.Contains(failures[0], "cleaning up after") {
					t.Errorf("the interview failed with %q, want its cleanup alone", failures)
				}
			})
		}
	}
}

// keepsRecording asks a fake through a fault, publishes, and verifies the recording that was there is there still,
// to the byte, with nothing beside it. It returns what the interview failed with.
func keepsRecording(t *testing.T, f fault, ask func(*interview)) []string {
	t.Helper()
	const before = "{\n  \"what was\": []\n}\n"
	path := filepath.Join(t.TempDir(), "answers.json")
	if err := os.WriteFile(path, []byte(before), 0o600); err != nil {
		t.Fatal(err)
	}
	bucket := fake.NewS3(t)
	failures := try(t, func(tb testing.TB) {
		i := shortInterview(tb, withFault(bucket.Client(), f), bucket.Bucket())
		ask(i)
		i.publish(path)
	})
	if got, err := os.ReadFile(path); err != nil || string(got) != before {
		t.Errorf("the recording is now %.120q (%v)", got, err)
	}
	if files, err := os.ReadDir(filepath.Dir(path)); err != nil || len(files) != 1 {
		t.Errorf("beside the recording are %v (%v)", files, err)
	}
	return failures
}

// TestSettingsMayBeForbidden covers a key that may not read the bucket's settings, which is how the bucket is
// set up and no failure of a request.
func TestSettingsMayBeForbidden(t *testing.T) {
	t.Parallel()
	denied := refusing(t, http.StatusForbidden, "AccessDenied")
	failures := interviewThrough(t, func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
		if req.URL.Query().Has("lifecycle") || req.URL.Query().Has("location") {
			return denied(req, next)
		}
		return next.Do(req)
	})
	if len(failures) != 0 {
		t.Errorf("the interview failed with %q", failures)
	}
}

// TestRecordingIsReplacedWhole verifies a good interview replaces the recording, with the prefix emptied first,
// by another file: whoever has the old one open reads the old one to its end.
func TestRecordingIsReplacedWhole(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "answers.json")
	if err := os.WriteFile(path, []byte("before"), 0o600); err != nil {
		t.Fatal(err)
	}
	old, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()

	bucket := fake.NewS3(t)
	i := shortInterview(t, bucket.Client(), bucket.Bucket())
	i.run()
	i.publish(path)
	if left := everyKey(t, bucket); len(left) != 0 {
		t.Errorf("the recording is published with %q left in the bucket", left)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(answersRecording)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the fake's answers are recorded as\n%s\nand Tigris's are\n%s", got, want)
	}
	if was, err := io.ReadAll(old); err != nil || string(was) != "before" {
		t.Errorf("the file that was open now reads %.40q (%v)", was, err)
	}
	if files, err := os.ReadDir(filepath.Dir(path)); err != nil || len(files) != 1 {
		t.Errorf("beside the recording are %v (%v)", files, err)
	}
}

// TestRaceIsWonByEither has the fake hold one kind of request until the other has won, so that each outcome of
// swaps against deletes is seen, and not only the one that the scheduler gives. The object is then read as after
// any race.
func TestRaceIsWonByEither(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		wins, held string
		lost       string
	}{
		{http.MethodPut, http.MethodDelete, "412 PreconditionFailed"},
		{http.MethodDelete, http.MethodPut, "404 NoSuchKey"},
	} {
		t.Run(tc.wins, func(t *testing.T) {
			t.Parallel()
			bucket := fake.NewS3(t)
			i := newInterview(t, bucket.Client(), bucket.Bucket())
			i.routing, i.routed = "routed", true
			etag := i.mustPut("contended", []byte("contended"))
			held := bucket.Hold(func(req *http.Request) bool {
				return req.Method == tc.held && req.Header.Get("If-Match") != ""
			})
			go func() {
				defer held.Release()
				for range answersRacers / 2 {
					select {
					case <-held.Arrived():
					case <-time.After(5 * time.Second):
						t.Error("not every request of the losing kind came")
						return
					}
				}
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					now, err := bucket.Client().HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: &i.bucket, Key: i.key("contended")})
					if err != nil || aws.ToString(now.ETag) != etag {
						return // one of the others has won
					}
					time.Sleep(time.Millisecond)
				}
				t.Error("none of the others won")
			}()

			racers := i.race("held race", "contended", etag, swaps, removes)
			i.raced("held race", "contended", racers)
			won, err := winners(racers)
			if err != nil || len(won) != 1 || (won[0].mine == nil) != (tc.wins == http.MethodDelete) {
				t.Fatalf("%d requests won (%v), want one %s", len(won), err, tc.wins)
			}
			for n, r := range racers {
				if r.err != nil && r.String() != tc.lost {
					t.Errorf("request %d lost by %s, want %s", n, r, tc.lost)
				}
			}
		})
	}
}

// TestRacersStartTogether verifies no request of a race is sent before all are ready, and that a race in which
// none met another is no race.
func TestRacersStartTogether(t *testing.T) {
	t.Parallel()
	bucket := fake.NewS3(t)
	var early atomic.Int32
	i := newInterview(t, withFault(bucket.Client(), func(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
		if w, asked := req.Context().Value(wireKey{}).(*wire); asked && w.start != nil {
			select {
			case <-w.start.all:
			default:
				early.Add(1)
			}
		}
		return next.Do(req)
	}), bucket.Bucket())
	i.race("creates", "together", "", creates)
	if n := early.Load(); n != 0 {
		t.Errorf("%d requests were sent before all were ready", n)
	}

	alone := newStart(1, time.Minute)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://fake.invalid", nil)
	if err != nil {
		t.Fatal(err)
	}
	answered := faulty{fault: func(*http.Request, s3.HTTPClient) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}}
	if _, err := alone.send(req, answered); err != nil {
		t.Fatal(err)
	}
	if peak, err := alone.overlapped(); err == nil {
		t.Errorf("a race of %d passes for one", peak)
	}
	if _, err := newStart(2, time.Millisecond).send(req, answered); err == nil {
		t.Error("a request went although the other never came")
	}
}
