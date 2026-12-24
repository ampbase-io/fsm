package main

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// garbled is one way a success can be unusable.
type garbled struct {
	name    string
	body    string
	applied bool   // storage carried the request out and answered with its own headers
	only    string // the one method it is tried on, when the others owe no content
}

func garbage() []garbled {
	return []garbled{
		{name: "not carried out, and unreadable", body: "garbage"},
		{name: "not carried out, and empty"},
		{name: "carried out, with the body unreadable", body: "garbage", applied: true, only: http.MethodGet},
	}
}

// at is the garbled answer given to the request numbered n and to no other.
func (g garbled) at(t *testing.T, n int64) *wire {
	return &wire{next: network(t), status: http.StatusOK, body: g.body, applied: g.applied, real: g.applied,
		picked: func(i int64, req *http.Request) bool { return i == n && (g.only == "" || g.only == req.Method) }}
}

// TestGarbledSuccessIsAlwaysAFailure answers one HTTP request of a check with a 200 that holds
// nothing it should, for each request in turn. Storage said it did something and did not, or
// said something that is not so: the check fails, whichever request it was.
func TestGarbledSuccessIsAlwaysAFailure(t *testing.T) {
	t.Parallel()

	for _, name := range checkNames() {
		for _, g := range garbage() {
			t.Run(name+"/"+g.name, func(t *testing.T) {
				t.Parallel()

				for n := int64(0); ; n++ {
					w := g.at(t, n)
					got := checkOver(t, storeWith(t, w), name, time.Minute)
					if w.asked.Load() <= n {
						atLeast(t, n, 2)
						return
					}
					if w.changed.Load() && got.verdict != fails {
						t.Errorf("request %d gives %s: %s %v", n, got.verdict, got.detail, got.notes)
					}
				}
			})
		}
	}
}

// TestGarbledSuccessNeverProvesAProtection does the same to the protection checks, on a bucket
// set up as format 2 needs. What a garbled answer shows about a key or a rule varies; that it is
// never a pass does not.
func TestGarbledSuccessNeverProvesAProtection(t *testing.T) {
	t.Parallel()

	for _, p := range protections() {
		for _, g := range garbage() {
			t.Run(p.name+"/"+g.name, func(t *testing.T) {
				t.Parallel()

				for n := int64(0); ; n++ {
					s3 := fake.NewS3(t)
					protect(s3)
					s3.SetLifecycle(fake.LifecycleRule{ID: "events", Prefix: "fsm/other/", ExpireDays: 1})
					w, proving := g.at(t, n), true
					picked := w.picked
					w.picked = func(i int64, req *http.Request) bool { return !proving && picked(i, req) }
					d, here, there := probeOver(t, storeOn(s3, w))
					d.cfg.rounds = 1
					d.conditionalDelete(here, there, true)
					w.asked.Store(0)
					proving = false
					d.protect(p, here)

					got := d.last(t)
					if w.asked.Load() <= n {
						if got.verdict != passes {
							t.Fatalf("with every answer good it is %s, so this shows nothing: %v", got.verdict, got.notes)
						}
						atLeast(t, n, 1)
						return
					}
					if w.changed.Load() && got.verdict == passes {
						t.Errorf("request %d gives %s: %s", n, got.verdict, got.detail)
					}
				}
			})
		}
	}
}

// numberless answers the reads picked with a counter that is not a number.
func numberless(t *testing.T, picked func(req *http.Request) bool) *store {
	return storeWith(t, &rewrite{next: network(t), intercept: func(req *http.Request) *http.Response {
		if !picked(req) {
			return nil
		}
		got := answered(http.StatusOK, "bad")
		got.Body, got.ContentLength = io.NopCloser(strings.NewReader("garbage")), 7
		return got
	}})
}

// TestMalformedCounterFailsUnderAborts: an abort explains a missing value, and not a counter that
// is no number.
func TestMalformedCounterFailsUnderAborts(t *testing.T) {
	t.Parallel()

	var injected atomic.Bool
	s := numberless(t, func(req *http.Request) bool {
		return req.Method == http.MethodGet && injected.CompareAndSwap(false, true)
	})
	r := request{Op: "burst", Key: "counter", N: 2, Abort: 1000, Routed: true}
	a, b := s.do(t.Context(), r), s.do(t.Context(), r)
	if f, detail := judgeCounter(a, b, 2, true, s.do(t.Context(), request{Op: "get", Key: r.Key})); f.verdict() != fails {
		t.Fatalf("%s: %s, first burst error: %s", f.verdict(), detail, a.Err)
	}
}

// TestCounterReadsFromOneUp: the counter is created holding 1, so a read of less is no count.
func TestCounterReadsFromOneUp(t *testing.T) {
	t.Parallel()

	for _, body := range []string{"0", "-5"} {
		s := storeWith(t, &wire{next: network(t), real: true, applied: true, status: http.StatusOK, body: body,
			picked: func(_ int64, req *http.Request) bool { return req.Method == http.MethodGet }})
		s.do(t.Context(), request{Op: "put-if-absent", Key: "counter", Body: "1"})
		if got := s.do(t.Context(), request{Op: "burst", Key: "counter", N: 1}); got.Wrong != 1 {
			t.Errorf("a counter that reads %q: %+v, want one wrong answer", body, got)
		}
	}
}

// TestMalformedCounterFailsBesideSilence: nor does the other side's silence explain it.
func TestMalformedCounterFailsBesideSilence(t *testing.T) {
	t.Parallel()

	s := numberless(t, func(*http.Request) bool { return true })
	a := s.do(t.Context(), request{Op: "burst", Key: "counter", N: 1, Routed: true})
	silent := answer{Status: http.StatusInternalServerError}
	if f, _ := judgeCounter(a, silent, 1, false, answer{Status: http.StatusNotFound}); f.verdict() != fails {
		t.Fatalf("%s: %s", f.verdict(), a.Err)
	}
}

// TestAnUnusableSuccessIsNotASuccess pins what each operation needs of its answer. The status
// stays with it where the status itself is the wrong answer, and not for a multi-object delete,
// which is answered in its body alone.
func TestAnUnusableSuccessIsNotASuccess(t *testing.T) {
	t.Parallel()

	const noRules = `<LifecycleConfiguration></LifecycleConfiguration>`
	const keyless = `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Size>1</Size></Contents></ListBucketResult>`
	for _, tc := range []struct {
		op, body string
		status   int
	}{
		{op: "get", body: "7", status: http.StatusOK},
		{op: "put", status: http.StatusOK},
		{op: "put-if-match", status: http.StatusOK},
		{op: "put-if-absent", status: http.StatusOK},
		{op: "list", body: "garbage", status: http.StatusOK},
		{op: "list", body: keyless, status: http.StatusOK},
		{op: "lifecycle", body: "garbage", status: http.StatusOK},
		{op: "lifecycle", body: noRules, status: http.StatusOK},
		{op: "delete-batch", body: "garbage"},
	} {
		s := storeWith(t, &wire{next: network(t), status: http.StatusOK, body: tc.body, picked: func(int64, *http.Request) bool { return true }})
		if got := s.do(t.Context(), request{Op: tc.op, Key: "k", ETag: `"e"`}); got.OK || got.Status != tc.status || got.Err == "" {
			t.Errorf("%s answered 200 and %q: %+v, want an error with status %d", tc.op, tc.body, got, tc.status)
		}
	}
}

// TestAConditionIsNeverSentEmpty: storage may read an empty If-Match as no condition at all.
func TestAConditionIsNeverSentEmpty(t *testing.T) {
	t.Parallel()

	w := &wire{next: network(t), picked: func(int64, *http.Request) bool { return false }}
	s := storeWith(t, w)
	for _, op := range []string{"put-if-match", "delete-if-match"} {
		if got := s.do(t.Context(), request{Op: op, Key: "k"}); !got.unanswered() || w.asked.Load() != 0 {
			t.Errorf("%s with no ETag: %+v, and %d requests were sent", op, got, w.asked.Load())
		}
	}
}

// TestAnUnknownRuleStatusIsReadAsOn: a rule may only be passed over when it is known to be off.
func TestAnUnknownRuleStatusIsReadAsOn(t *testing.T) {
	t.Parallel()

	for status, want := range map[string]bool{"Enabled": true, "Disabled": false, "garbage": true, "": true} {
		body := `<LifecycleConfiguration><Rule><ID>r</ID><Prefix>fsm/runs/</Prefix><Status>` + status + `</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>`
		s := storeWith(t, &wire{next: network(t), status: http.StatusOK, body: body, picked: func(int64, *http.Request) bool { return true }})
		got := s.do(t.Context(), request{Op: "lifecycle"})
		if !got.OK || len(got.Rules) != 1 || got.Rules[0].deletes() != want {
			t.Errorf("a rule that is %q: %+v, want it to delete: %t", status, got, want)
		}
	}
}

// TestClocksNeverComparedWithholdApproval: without the skew, two requests meant for one instant
// may have been sent minutes apart, and the exclusivity checks would pass having raced nothing.
func TestClocksNeverComparedWithholdApproval(t *testing.T) {
	t.Parallel()

	d, _, there := probeOver(t, storeWith(t, network(t)))
	d.eligibility.verdict, d.cfg.protections = passes, "skip"
	for _, silent := range []bool{false, true} {
		d.measureSkew(side{name: there.name, do: func(r request) answer {
			if silent {
				return answer{Err: "connection refused"}
			}
			return there.do(r)
		}})
		if why := d.refusals(); (len(why) == 1) != silent {
			t.Errorf("every ping silent: %t, and the run is refused for %q", silent, why)
		}
	}
}

// TestNoCounterPassesOverAnError holds the counter's verdict to one rule over every combination
// of what can go wrong: an error a burst returned, or a final read that failed, is never beside a
// PASS, unless the error is an increment that the check's own abort cut off.
func TestNoCounterPassesOverAnError(t *testing.T) {
	t.Parallel()

	var bursts []answer
	for _, values := range [][]int64{nil, {1}, {1, 2}, {3, 4}, {3}} {
		for bits := range 8 {
			burst := answer{Status: http.StatusOK, Values: values, Silent: bits & 1, Wrong: bits >> 1 & 1, Unfinished: bits >> 2 & 1}
			burst.OK = len(values) == 2 && burst.Wrong+burst.Unfinished == 0
			bursts = append(bursts, burst)
		}
	}
	bursts = append(bursts, answer{Err: "connection refused"}, answer{Status: http.StatusNotImplemented})
	finals := []answer{
		{OK: true, Body: "4"}, {OK: true, Body: "garbage"}, {OK: true}, unusable("no ETag"),
		{Err: "reset"}, {Status: http.StatusNotFound}, {Status: http.StatusNotImplemented}, {Status: http.StatusInternalServerError},
	}
	passed := 0
	for _, a := range bursts {
		for _, b := range bursts {
			for _, final := range finals {
				for _, aborted := range []bool{false, true} {
					f, _ := judgeCounter(a, b, 2, aborted, final)
					if f.verdict() != passes {
						continue
					}
					passed++
					cutOff := func(got answer) bool {
						return aborted && got.Status == http.StatusOK && got.Wrong+got.Unfinished == 0
					}
					if !final.OK || !a.OK && !cutOff(a) || !b.OK && !cutOff(b) {
						t.Errorf("aborts %t passes over %+v, %+v and a final read of %+v", aborted, a, b, final)
					}
				}
			}
		}
	}
	if passed == 0 {
		t.Fatal("nothing passed, so this shows nothing")
	}
}

// TestUninvitedErrorIsNotTakenForAnAbort answers one request of a counter under aborts with a 500
// where no abort ever fires: an increment that ends for it leaves the check short of a pass.
func TestUninvitedErrorIsNotTakenForAnAbort(t *testing.T) {
	t.Parallel()

	first := &wire{next: network(t), status: http.StatusInternalServerError, picked: func(n int64, req *http.Request) bool { return n == 0 }}
	if got := checkOver(t, storeWith(t, first), "counter under aborts", time.Minute); got.verdict != unclear {
		t.Fatalf("%s, want %s: %s %v", got.verdict, unclear, got.detail, got.notes)
	}
}

// TestImpossibleCounterFailsUnderAborts corrupts one read of the counter into another number, so
// the increments acknowledged are 1, 100, 101 and 102. Every request was answered and no abort
// fired, so nothing can have consumed the values between.
func TestImpossibleCounterFailsUnderAborts(t *testing.T) {
	t.Parallel()

	var changed atomic.Bool
	s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
		if req.Method == http.MethodGet && resp.StatusCode == http.StatusOK && changed.CompareAndSwap(false, true) {
			resp.Body.Close()
			resp.Body, resp.ContentLength = io.NopCloser(strings.NewReader("99")), 2
			resp.Header.Set("Content-Length", "2")
		}
		return resp
	})
	r := request{Op: "burst", Key: "counter", N: 2, Abort: 1000, Routed: true}
	a, b := s.do(t.Context(), r), s.do(t.Context(), r)
	f, detail := judgeCounter(a, b, r.N, true, s.do(t.Context(), request{Op: "get", Key: r.Key}))
	if f.verdict() != fails {
		t.Fatalf("%s: %s %v %v", f.verdict(), detail, a.Values, b.Values)
	}
}
