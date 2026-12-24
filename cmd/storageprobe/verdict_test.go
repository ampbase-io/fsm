package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// wire answers the requests picked, counted from zero over every client of a store, with status.
// When applied is set storage carries each one out first, so only the acknowledgement is wrong.
type wire struct {
	next    http.RoundTripper
	status  int
	body    string
	applied bool
	real    bool // the answer keeps storage's own headers, so only its body is wrong
	picked  func(n int64, req *http.Request) bool
	asked   atomic.Int64
	changed atomic.Bool // an answer was in fact replaced
}

func (w *wire) RoundTrip(req *http.Request) (*http.Response, error) {
	if isAmbiguousCreate(req) {
		time.Sleep(200 * time.Millisecond) // the write after it is given half as long to answer
	}
	if !w.picked(w.asked.Add(1)-1, req) {
		return w.next.RoundTrip(req)
	}
	if w.applied {
		resp, err := w.next.RoundTrip(req)
		if err != nil {
			return nil, err
		}
		if w.real && resp.StatusCode != w.status {
			return resp, nil // a refusal is not a success, garbled or otherwise
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if w.real {
			w.changed.Store(true)
			resp.Body, resp.ContentLength = io.NopCloser(strings.NewReader(w.body)), int64(len(w.body))
			resp.Header.Del("Content-Length")
			return resp, nil
		}
	}
	w.changed.Store(true)
	got := answered(w.status, "")
	got.Body = io.NopCloser(strings.NewReader(w.body))
	return got, nil
}

func checkNames() []string {
	var names []string
	for name := range everyCheck(&driver{}) {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// atLeast guards a walk over a check's requests, which ends at the first one the check did not
// make: one that ended at once would have tried nothing. The shortest check makes two.
func atLeast(t *testing.T, tried, want int64) {
	t.Helper()
	if tried < want {
		t.Fatalf("only %d requests were tried", tried)
	}
}

// checkOver runs one check over s, briefly. abort is what the counter's own aborts fire after.
func checkOver(t *testing.T, s *store, name string, abort time.Duration) outcome {
	t.Helper()
	d, here, there := probeOver(t, s)
	d.cfg.lead, d.cfg.rounds, d.abort = time.Millisecond, 1, abort
	everyCheck(d)[name](here, there)
	return d.last(t)
}

// TestLostAcknowledgementIsNeverAFailure answers one HTTP request of a check with a 500 after
// storage has carried it out, for each request in turn. A client that sent a conditional write
// again by itself would be refused by its own first attempt, and the check would read that 412 as
// the provider's fault.
func TestLostAcknowledgementIsNeverAFailure(t *testing.T) {
	t.Parallel()

	for _, name := range checkNames() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for n := int64(0); ; n++ {
				w := &wire{next: network(t), status: http.StatusInternalServerError, applied: true, picked: func(i int64, _ *http.Request) bool { return i == n }}
				got := checkOver(t, storeWith(t, w), name, abortFloor)
				if w.asked.Load() <= n {
					atLeast(t, n, 2)
					return
				}
				// A counter's own loop may ride over it and lose nothing. Nothing else sends twice.
				rode := strings.HasPrefix(name, "counter") && got.verdict == passes
				if got.verdict != unclear && !rode {
					t.Errorf("request %d applied and answered 500 gives %s: %s %v", n, got.verdict, got.detail, got.notes)
				}
			}
		})
	}
}

// TestRefusedRequestIsAlwaysAFailure answers one HTTP request of a check with a 501, for each
// request in turn: storage saying it does not do this is an answer, and the check fails on it
// whichever request it was.
func TestRefusedRequestIsAlwaysAFailure(t *testing.T) {
	t.Parallel()

	for _, name := range checkNames() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for n := int64(0); ; n++ {
				w := &wire{next: network(t), status: http.StatusNotImplemented, picked: func(i int64, _ *http.Request) bool { return i == n }}
				got := checkOver(t, storeWith(t, w), name, time.Minute) // or an abort could beat the 501
				if w.asked.Load() <= n {
					atLeast(t, n, 2)
					return
				}
				if got.verdict != fails {
					t.Errorf("request %d answered 501 gives %s: %s %v", n, got.verdict, got.detail, got.notes)
				}
			}
		})
	}
}

// TestUnreadableCounterDoesNotHideAGap: two uninterrupted increments acknowledging 1 and 3 prove
// a value was skipped, whatever became of the read that follows them.
func TestUnreadableCounterDoesNotHideAGap(t *testing.T) {
	t.Parallel()

	ran := func(silent int, values ...int64) answer {
		return answer{OK: true, Status: http.StatusOK, Silent: silent, Values: values}
	}
	lost := answer{Status: http.StatusInternalServerError}
	for _, tc := range []struct {
		name    string
		a, b    answer
		aborted bool
		want    verdict
	}{
		{name: "a gap", a: ran(0, 1), b: ran(0, 3), want: fails},
		{name: "a gap a silent write explains", a: unseen(1, 1), b: ran(0, 3), want: unclear},
		{name: "a gap an aborted write explains", a: unseen(1, 1), b: ran(0, 3), aborted: true, want: unclear},
		{name: "a gap under aborts that no write explains", a: ran(0, 1), b: ran(0, 3), aborted: true, want: fails},
		{name: "no gap", a: ran(0, 1), b: ran(0, 2), want: unclear},
		{name: "a value twice", a: ran(1, 1), b: ran(0, 1), want: fails},
	} {
		f, detail := judgeCounter(tc.a, tc.b, 1, tc.aborted, lost)
		if got := f.verdict(); got != tc.want {
			t.Errorf("%s: %s, want %s (%s; %v)", tc.name, got, tc.want, detail, f.notes())
		}
		if len(f.unanswered) == 0 {
			t.Errorf("%s: the read nobody answered is not recorded beside the verdict: %v", tc.name, f.notes())
		}
	}
}

// TestCounterThatNothingReachedIsJudged: no increment acknowledged is silence only where a request
// was silent. Every one of them refused is an answer.
func TestCounterThatNothingReachedIsJudged(t *testing.T) {
	t.Parallel()

	for _, aborted := range []bool{false, true} {
		for status, want := range map[int]verdict{http.StatusNotImplemented: fails, http.StatusInternalServerError: unclear} {
			s := storeWith(t, &wire{next: network(t), status: status, picked: func(_ int64, req *http.Request) bool { return req.Method == http.MethodPut }})
			d, here, there := probeOver(t, s)
			d.cfg.lead = time.Millisecond
			d.counter(here, there, true, aborted)
			if got := d.last(t); got.verdict != want {
				t.Errorf("every write answered %d (aborts %t): %s, want %s: %s %v", status, aborted, got.verdict, want, got.detail, got.notes)
			}
		}
	}
}

// TestSilentPageDoesNotHideAFault: pages already read prove what they prove. Each listing is given
// a fault on its first page and no answer for its second.
func TestSilentPageDoesNotHideAFault(t *testing.T) {
	t.Parallel()

	drop := func(suffix string) func(*listingPage) {
		return func(page *listingPage) {
			page.Keys = slices.DeleteFunc(page.Keys, func(key string) bool { return strings.HasSuffix(key, suffix) })
		}
	}
	for _, tc := range []struct {
		check, keys string
		bend        func(prefix string) func(*listingPage)
	}{
		{check: "list after create", keys: "lac-", bend: func(string) func(*listingPage) { return drop("/000") }},
		{check: "list after delete", keys: "lad-", bend: func(prefix string) func(*listingPage) {
			return func(page *listingPage) { page.Keys = append([]string{prefix + "000"}, page.Keys...) }
		}},
		{check: "list order", keys: "order-", bend: func(string) func(*listingPage) {
			return func(page *listingPage) { slices.Reverse(page.Keys) }
		}},
		{check: "list pagination", keys: "page-", bend: func(string) func(*listingPage) { return drop("/001") }},
	} {
		t.Run(tc.check, func(t *testing.T) {
			t.Parallel()

			s := storeWith(t, &rewrite{
				next: network(t),
				intercept: func(req *http.Request) *http.Response {
					query := req.URL.Query()
					if !isList(req, tc.keys) {
						return nil
					}
					if query.Get("continuation-token") != "" {
						return answered(http.StatusServiceUnavailable, "")
					}
					if query.Get("max-keys") == "" {
						query.Set("max-keys", "3") // so that every whole listing has a second page
						req.URL.RawQuery = query.Encode()
					}
					return nil
				},
				bend: func(req *http.Request, resp *http.Response) *http.Response {
					if !isList(req, tc.keys) {
						return resp
					}
					return relisted(t, resp, tc.bend(req.URL.Query().Get("prefix")))
				},
			})
			d, here, there := probeOver(t, s)
			d.cfg.rounds, d.cfg.lead = 6, time.Millisecond
			everyCheck(d)[tc.check](here, there)
			if got := d.last(t); got.verdict != fails || len(got.found.unanswered) == 0 {
				t.Errorf("%s, want %s with the silent page beside it: %v", got.verdict, fails, got.notes)
			}
		})
	}
}

// TestEmptyPageBeforeASilentOneIsAFault: only the last page may be empty, and one that says more
// follow is not the last because the next was never answered.
func TestEmptyPageBeforeASilentOneIsAFault(t *testing.T) {
	t.Parallel()

	single := func(req *http.Request) bool { return isList(req, "order-") && req.URL.Query().Get("max-keys") == "1" }
	s := storeWith(t, &rewrite{
		next: network(t),
		intercept: func(req *http.Request) *http.Response {
			if single(req) && req.URL.Query().Get("continuation-token") != "" {
				return answered(http.StatusServiceUnavailable, "")
			}
			return nil
		},
		bend: func(req *http.Request, resp *http.Response) *http.Response {
			if !single(req) {
				return resp
			}
			return relisted(t, resp, func(page *listingPage) { page.Keys = nil })
		},
	})
	d, here, there := probeOver(t, s)
	d.listOrder(here, there, true)
	assertFound(t, d.last(t), found{broken: []string{singleSize}, unanswered: []string{"two"}})
}

// TestRefusedRequestsAreCountedForWhatTheyAre: the detail beside a verdict agrees with it.
func TestRefusedRequestsAreCountedForWhatTheyAre(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		check, method, says string
	}{
		{check: "exclusive update", method: http.MethodPut, says: "0 exclusive, 1 not, 0 inconclusive"},
		{check: "visible", method: http.MethodGet, says: "0 first reads missed the write"},
	} {
		w := &wire{next: network(t), status: http.StatusNotImplemented, picked: func(_ int64, req *http.Request) bool { return req.Method == tc.method }}
		if got := checkOver(t, storeWith(t, w), tc.check, abortFloor); got.verdict != fails || !strings.Contains(got.detail, tc.says) {
			t.Errorf("%s: %s, %q, want %s and %q", tc.check, got.verdict, got.detail, fails, tc.says)
		}
	}
}

// TestLocationReadFromOneSide: an ineligible type is ineligible whoever read it.
func TestLocationReadFromOneSide(t *testing.T) {
	t.Parallel()

	lost := answer{Status: http.StatusInternalServerError}
	for location, want := range map[string]verdict{"global": misconfigured, "iad,fra": misconfigured, "iad": unclear, "": unclear} {
		read := answer{OK: true, Location: location}
		for _, sides := range [][2]answer{{read, lost}, {lost, read}} {
			d, _, _ := probeOver(t, storeWith(t, network(t)))
			says := func(name string, a answer) side {
				return side{name: name, do: func(request) answer { return a }}
			}
			d.checkLocation(says("one", sides[0]), says("two", sides[1]))
			if got := d.eligibility.verdict; got != want {
				t.Errorf("%q read from one side only: %s, want %s (%s)", location, got, want, fmt.Sprint(d.eligibility.detail))
			}
		}
	}
}

// TestEveryClientSendsARequestOnce asks each client a store holds for something storage answers
// with a 500, under a configuration that asks for five attempts.
func TestEveryClientSendsARequestOnce(t *testing.T) {
	t.Parallel()

	w := &wire{next: network(t), status: http.StatusInternalServerError, picked: func(int64, *http.Request) bool { return true }}
	s3 := fake.NewS3(t)
	s := storeFrom(t.Context(), aws.Config{
		Region:           "auto",
		BaseEndpoint:     s3.Client().Options().BaseEndpoint,
		HTTPClient:       &http.Client{Transport: w},
		Credentials:      s3.Client().Options().Credentials,
		RetryMaxAttempts: 5,
	}, s3.Bucket(), map[string]keyPair{workerKey: {id: "w", secret: "w"}, revokedKey: {id: "r", secret: "r"}})

	for _, who := range []string{"", workerKey, revokedKey} {
		before := w.asked.Load()
		if got := s.do(t.Context(), request{Op: "put-if-absent", Key: "k", As: who}); !got.unanswered() {
			t.Errorf("as %q: %+v, want silence", who, got)
		}
		if sent := w.asked.Load() - before; sent != 1 {
			t.Errorf("as %q: the request was sent %d times, want once", who, sent)
		}
	}
}

// TestAnAnswerIsNotCutOff: an answer that arrives as the injected deadline expires is still one.
func TestAnAnswerIsNotCutOff(t *testing.T) {
	t.Parallel()

	expired, stop := context.WithDeadline(t.Context(), time.Now())
	defer stop()
	<-expired.Done()
	for _, tc := range []struct {
		got  answer
		want bool
	}{
		{got: answer{Err: "context deadline exceeded"}, want: true},
		{got: answer{Status: http.StatusNotImplemented}},
		{got: answer{OK: true}},
	} {
		if got := cutOff(expired, tc.got).Aborted; got != tc.want {
			t.Errorf("%+v: aborted is %t, want %t", tc.got, got, tc.want)
		}
	}
}
