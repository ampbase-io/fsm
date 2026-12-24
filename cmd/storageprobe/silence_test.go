package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// everyCheck is each check a run makes of storage's behaviour, from a writer and a reader.
func everyCheck(d *driver) map[string]func(writer, reader side) {
	routed := func(check func(writer, reader side, routed bool)) func(writer, reader side) {
		return func(writer, reader side) { check(writer, reader, true) }
	}
	return map[string]func(writer, reader side){
		"read-after-write":     routed(d.readAfterWrite),
		"read-after-create":    routed(d.readAfterCreate),
		"etag stable":          routed(d.etagStable),
		"discarded ack":        routed(d.discardedAck),
		"ambiguous write":      routed(d.ambiguousWrite),
		"stale etag":           routed(d.staleETag),
		"visible":              routed(d.visible),
		"delete visible":       routed(d.deleteVisible),
		"conditional delete":   routed(d.conditionalDelete),
		"delete then recreate": routed(d.deleteThenRecreate),
		"list after create":    routed(d.listAfterCreate),
		"list after delete":    routed(d.listAfterDelete),
		"list order":           routed(d.listOrder),
		"list pagination":      routed(d.listPagination),
		"exclusive update":     routed(d.exclusiveUpdate),
		"exclusive create":     routed(d.exclusiveCreate),
		"counter":              func(a, b side) { d.counter(a, b, true, false) },
		"counter under aborts": func(a, b side) { d.counter(a, b, true, true) },
	}
}

// quiet is one way a request goes unanswered.
type quiet struct {
	name    string
	applied bool // storage carried it out all the same
	answer  answer
}

// silencing wraps a side so that the requests picked, counted from zero, are not answered.
func silencing(s side, how quiet, picked func(n int64) bool) (side, *atomic.Int64) {
	var asked atomic.Int64
	return side{name: s.name, do: func(r request) answer {
		if !picked(asked.Add(1) - 1) {
			return s.do(r)
		}
		if how.applied {
			s.do(r)
		}
		return how.answer
	}}, &asked
}

// TestSilenceIsNeverAFailure takes every check, either side of it, and every request that side
// makes, and leaves that request unanswered: lost on the way there, lost on the way back, or met
// with a 500; and then that request and every one after it. Storage behaves throughout, so FAIL,
// "the provider does not do it", is never the verdict, and a side that says nothing at all leaves
// the check inconclusive.
func TestSilenceIsNeverAFailure(t *testing.T) {
	t.Parallel()

	ways := []quiet{
		{name: "never arrived", answer: answer{Err: "connection refused"}},
		{name: "applied, answer lost", applied: true, answer: answer{Err: "connection reset"}},
		{name: "met a 500", answer: answer{Status: http.StatusInternalServerError}},
	}
	names := []string{}
	for name := range everyCheck(&driver{}) {
		names = append(names, name)
	}
	for _, name := range names {
		for _, silentWriter := range []bool{true, false} {
			for _, how := range ways {
				t.Run(fmt.Sprintf("%s/writer=%t/%s", name, silentWriter, how.name), func(t *testing.T) {
					t.Parallel()

					// ask runs the check with those requests silenced, and says how many were made.
					s := storeWith(t, network(t))
					ask := func(picked func(n int64) bool) (outcome, int64) {
						d, here, there := probeOver(t, s)
						d.cfg.lead = time.Millisecond
						if name == "list pagination" {
							d.cfg.rounds = 1 // a round is a hundred requests, and trials are independent
						}
						writer, reader := here, there
						var asked *atomic.Int64
						if silentWriter {
							writer, asked = silencing(here, how, picked)
						} else {
							reader, asked = silencing(there, how, picked)
						}
						everyCheck(d)[name](writer, reader)
						return d.last(t), asked.Load()
					}

					all, _ := ask(func(int64) bool { return true })
					if all.verdict != unclear {
						t.Errorf("a side that never answered gives %s, want %s: %s %v", all.verdict, unclear, all.detail, all.notes)
					}
					for n, made := int64(0), int64(1); n < made; n++ {
						for _, onward := range []bool{false, true} {
							got, asked := ask(func(i int64) bool { return i == n || onward && i > n })
							if !onward {
								made = asked
							}
							if got.verdict != passes && got.verdict != unclear {
								t.Errorf("request %d (and every later one: %t) unanswered gives %s: %s %v", n, onward, got.verdict, got.detail, got.notes)
							}
						}
					}
				})
			}
		}
	}
}

// TestUnanswered pins which answers say nothing. A refusal is an answer, and so is a 501: the
// provider saying it does not do this.
func TestUnanswered(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		got  answer
		want bool
	}{
		{got: answer{OK: true, Status: http.StatusOK}},
		{got: answer{OK: true}},
		{got: answer{Err: "connection refused"}, want: true},
		{got: answer{Status: http.StatusInternalServerError}, want: true},
		{got: answer{Status: http.StatusServiceUnavailable}, want: true},
		{got: answer{Status: http.StatusTooManyRequests}, want: true},
		{got: answer{Status: http.StatusRequestTimeout}, want: true},
		{got: answer{Status: http.StatusNotImplemented}},
		{got: answer{Status: http.StatusNotFound}},
		{got: answer{Status: http.StatusPreconditionFailed}},
		{got: answer{Status: http.StatusConflict}},
		{got: answer{Status: http.StatusForbidden}},
	} {
		if got := tc.got.unanswered(); got != tc.want {
			t.Errorf("%+v: unanswered is %t, want %t", tc.got, got, tc.want)
		}
	}
}

// TestARefusalIsStillAFailure is the other half: storage that answers, and answers wrongly, is
// broken, however much silence there is beside it.
func TestARefusalIsStillAFailure(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		answer answer
	}{
		{name: "not found", answer: answer{Status: http.StatusNotFound}},
		{name: "not implemented", answer: answer{Status: http.StatusNotImplemented}},
	} {
		d, here, there := probeOver(t, storeWith(t, network(t)))
		reads := 0
		bent := side{name: there.name, do: func(r request) answer {
			reads++
			if reads == 1 {
				return tc.answer
			}
			return answer{Err: "connection refused"}
		}}
		d.readAfterCreate(here, bent, true)
		if got := d.last(t); got.verdict != fails || len(got.found.broken) != 1 || len(got.found.unanswered) != 1 {
			t.Errorf("%s: %s, broken %v, unanswered %v", tc.name, got.verdict, got.found.broken, got.found.unanswered)
		}
	}
}

// TestVisibilityStopsWaitingOnSilence: neither a first read that is not answered nor one that
// stops being answered while a missed write is waited for costs the wait's cap.
func TestVisibilityStopsWaitingOnSilence(t *testing.T) {
	t.Parallel()

	for name, first := range map[string]answer{
		"silent from the start": {Err: "connection refused"},
		"stale, then silent":    {Status: http.StatusNotFound},
	} {
		d, here, there := probeOver(t, storeWith(t, network(t)))
		reads := 0
		bent := side{name: there.name, do: func(request) answer {
			reads++
			if reads == 1 {
				return first
			}
			return answer{Err: "connection refused"}
		}}
		began := time.Now()
		d.visible(here, bent, true)
		if took := time.Since(began); took > visibleCap/4 {
			t.Errorf("%s: the check took %s", name, took)
		}
		want := unclear
		if first.Status == http.StatusNotFound {
			want = fails
		}
		if got := d.last(t).verdict; got != want {
			t.Errorf("%s: %s, want %s", name, got, want)
		}
	}
}

// TestCounterJudgesOnlyWhatWasAnswered: an unanswered request may have consumed a value, so the
// gaps it leaves are not the provider's. What was acknowledged is judged regardless.
func TestCounterJudgesOnlyWhatWasAnswered(t *testing.T) {
	t.Parallel()

	ran := func(silent int, err string, values ...int64) answer {
		return answer{OK: err == "", Status: http.StatusOK, Err: err, Silent: silent, Values: values}
	}
	read := func(body string) answer { return answer{OK: true, Body: body} }
	gone := answer{Err: "connection refused"}

	for _, tc := range []struct {
		name    string
		a, b    answer
		aborted bool
		final   answer
		want    verdict
	}{
		{name: "a silent request that cost nothing", a: ran(1, "", 1, 2, 3), b: ran(0, "", 4, 5, 6), final: read("6"), want: passes},
		{name: "a silent write consumed a value", a: unseen(1, 1, 2, 3), b: ran(0, "", 4, 6, 7), final: read("7"), want: unclear},
		{name: "a silent read consumed none", a: ran(1, "", 1, 2, 3), b: ran(0, "", 4, 6, 7), final: read("7"), want: fails},
		{name: "a side never heard from leaves its writes uncounted", a: ran(0, "", 1, 9), b: gone, aborted: true, final: read("9"), want: unclear},
		{name: "a silent increment did not finish", a: ran(1, "read counter: reset", 1, 2), b: ran(0, "", 3, 4, 5), final: read("5"), want: unclear},
		{name: "a side was never heard from", a: ran(0, "", 1, 2, 3), b: gone, final: read("3"), want: unclear},
		{name: "a side was never heard from under aborts", a: ran(0, "", 1, 2, 3), b: gone, aborted: true, final: read("3"), want: unclear},
		{name: "a side got nowhere though answered", a: ran(0, "", 1, 2, 3), b: ran(0, "attempts exhausted"), aborted: true, final: read("3"), want: fails},
		{name: "the counter could not be read", a: ran(0, "", 1, 2, 3), b: ran(0, "", 4, 5, 6), final: gone, want: unclear},
		{name: "the counter is gone", a: ran(0, "", 1, 2, 3), b: ran(0, "", 4, 5, 6), final: answer{Status: http.StatusNotFound}, want: fails},
		{name: "a value twice, silence or not", a: ran(2, "reset", 1, 2), b: ran(0, "", 2, 3), final: read("3"), want: fails},
		{name: "below the highest, silence or not", a: ran(2, "reset", 1, 2), b: ran(0, "", 3, 4), final: read("2"), want: fails},
		{name: "unfinished with every request answered", a: ran(0, "attempts exhausted", 1, 2), b: ran(0, "", 3, 4, 5), final: read("5"), want: fails},
	} {
		f, detail := judgeCounter(tc.a, tc.b, 3, tc.aborted, tc.final)
		if got := f.verdict(); got != tc.want {
			t.Errorf("%s: %s, want %s (%s; %v)", tc.name, got, tc.want, detail, f.notes())
		}
	}
}

// TestAbortedWritesThatLandExplainTheirGaps runs the counter under aborts that really fire on
// writes storage has carried out: every third one is answered only once its increment has given
// up. The values they took are skipped, there are as many of them as such writes, and that is no
// fault.
func TestAbortedWritesThatLandExplainTheirGaps(t *testing.T) {
	t.Parallel()

	next := network(t)
	var writes, landed atomic.Int64
	s := storeWith(t, roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodPut || writes.Add(1)%3 != 0 {
			return next.RoundTrip(req)
		}
		resp, err := next.RoundTrip(req.Clone(context.WithoutCancel(req.Context())))
		if err != nil || resp.StatusCode != http.StatusOK {
			return resp, err
		}
		resp.Body.Close()
		landed.Add(1)
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-time.After(2 * time.Second): // an increment no abort was given to
			return nil, errors.New("connection reset")
		}
	}))
	burst := request{Op: "burst", Key: "counter", N: 6, Abort: 300, Routed: true}
	a, b := s.do(t.Context(), burst), s.do(t.Context(), burst)
	f, detail := judgeCounter(a, b, burst.N, true, s.do(t.Context(), request{Op: "get", Key: burst.Key}))
	if landed.Load() == 0 || a.Unseen+b.Unseen < int(landed.Load()) {
		t.Fatalf("%d writes landed unseen and the bursts counted %d and %d", landed.Load(), a.Unseen, b.Unseen)
	}
	if f.verdict() != passes {
		t.Fatalf("%s: %s %v", f.verdict(), detail, f.notes())
	}
}

// TestBurstCountsItsSilence: a burst reports the requests in it that nobody answered.
func TestBurstCountsItsSilence(t *testing.T) {
	t.Parallel()

	s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
		if req.Method == http.MethodPut {
			return answered(http.StatusNotImplemented, "")
		}
		return answered(http.StatusBadRequest, "")
	})
	if got := s.do(t.Context(), request{Op: "burst", Key: "k", N: 2}); got.OK || got.unanswered() || got.Silent != 0 {
		t.Errorf("a burst refused outright is %+v, want answered and with no silence", got)
	}
	s = storeWith(t, refused{})
	if got := s.do(t.Context(), request{Op: "burst", Key: "k", N: 2}); got.OK || got.unanswered() || got.Silent != 2 || got.Unseen != 0 {
		t.Errorf("a burst storage never answered is %+v, want two silent requests and no write among them", got)
	}
}

// refused is a network where nothing can be reached.
type refused struct{}

func (refused) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, fmt.Errorf("connection refused")
}

// TestSkewIgnoresAPingNobodyAnswered: a refused ping is the fastest of all, and has no clock.
func TestSkewIgnoresAPingNobodyAnswered(t *testing.T) {
	t.Parallel()

	d, _, there := probeOver(t, storeWith(t, network(t)))
	pings := 0
	d.measureSkew(side{name: there.name, do: func(r request) answer {
		pings++
		if pings%2 == 1 {
			return answer{Err: "connection refused"}
		}
		return there.do(r)
	}})
	if d.skew.Abs() > time.Minute {
		t.Fatalf("the skew between a clock and itself is %s", d.skew)
	}
}

// TestDeadPeerEndsTheRun drives a whole run whose far side dies part-way, at once and after some
// checks: it ends soon after in a refusal that names the peer, as inconclusive, and blames
// neither the provider nor the bucket.
func TestDeadPeerEndsTheRun(t *testing.T) {
	t.Parallel()

	for _, answers := range []int64{3, 60} {
		t.Run(fmt.Sprintf("after %d answers", answers), func(t *testing.T) {
			t.Parallel()

			near := storeWith(t, network(t))
			serve := handler(near)
			var asked atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if asked.Add(1) > answers {
					panic(http.ErrAbortHandler)
				}
				serve.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)

			began := time.Now()
			d := newDriver(t.Context(), near, settings{
				region: "one", peerRegion: "two", peer: strings.TrimPrefix(server.URL, "http://"),
				mode: "compare", rounds: 10, burst: 3, lead: time.Millisecond, protections: protectionsRequired,
				keyPrefix: "fsm/", permanent: permanentPrefixes(), reportPath: filepath.Join(t.TempDir(), "report.json"),
			})
			d.out = io.Discard
			err := d.drive()
			if err == nil || !strings.Contains(err.Error(), "stopped answering") || !strings.Contains(err.Error(), unclear.meaning()) {
				t.Fatalf("the run returned %v, want an inconclusive refusal naming the peer", err)
			}
			for _, blamed := range []verdict{fails, misconfigured} {
				if strings.Contains(err.Error(), blamed.meaning()) {
					t.Errorf("a dead peer is reported as %s: %v", blamed, err)
				}
			}
			if took := time.Since(began); took > visibleCap/2 {
				t.Errorf("the run took %s to end", took)
			}
			if made := asked.Load() - answers; made > 10 {
				t.Errorf("the dead peer was asked %d more times", made)
			}
		})
	}
}

// TestPeerThatDropsOneRequestIsNotGivenUp: one dropped connection is a silent request, not a dead
// peer, and neither is a peer that has yet to be seen ready.
func TestPeerThatDropsOneRequestIsNotGivenUp(t *testing.T) {
	t.Parallel()

	d, _, there := probeOver(t, storeWith(t, network(t)))
	drop := true
	next := d.peer.client.Transport
	d.peer.client.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		if drop {
			drop = false
			return nil, fmt.Errorf("connection reset")
		}
		return next.RoundTrip(req)
	})
	d.peer.expected, d.peer.patience = true, time.Second

	ping := request{Op: "get", Key: d.prefix + "ping"}
	if got := there.do(ping); !got.unanswered() {
		t.Fatalf("the dropped request was answered: %+v", got)
	}
	if got := there.do(ping); got.Status != http.StatusNotFound || d.peer.gone() != "" {
		t.Fatalf("after one dropped request: %+v, given up on as %q", got, d.peer.gone())
	}

	booting := &peer{addr: "127.0.0.1:1", client: &http.Client{Transport: refused{}}}
	booting.do(t.Context(), ping)
	if why := booting.gone(); why != "" {
		t.Fatalf("a peer nobody has seen ready was given up on: %s", why)
	}
}

// TestPeerThatHangsIsGivenUp: a machine that vanished refuses nothing, so a request to it is given
// up on once nothing there answers — and one that is only slow is left to finish.
func TestPeerThatHangsIsGivenUp(t *testing.T) {
	t.Parallel()

	const patience = 50 * time.Millisecond
	var asked atomic.Int64
	hang := func(req *http.Request) (*http.Response, error) {
		asked.Add(1)
		<-req.Context().Done()
		return nil, req.Context().Err()
	}

	vanished := &peer{addr: "far", client: &http.Client{Transport: roundTrip(hang)}, expected: true, patience: patience}
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	if got := vanished.do(ctx, request{Op: "get"}); !got.unanswered() || vanished.gone() == "" || ctx.Err() != nil {
		t.Fatalf("a request to a vanished peer: %+v, given up on as %q, the test's own deadline %v", got, vanished.gone(), ctx.Err())
	}

	before := asked.Load()
	if got := vanished.do(ctx, request{Op: "get"}); !got.unanswered() || asked.Load() != before {
		t.Fatalf("a peer already given up on was asked again: %+v", got)
	}

	slow := &peer{addr: "far", expected: true, patience: patience, client: &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			return answered(http.StatusNotFound, ""), nil
		}
		select {
		case <-time.After(6 * patience):
			resp := answered(http.StatusOK, "")
			resp.Body = io.NopCloser(strings.NewReader(`{"ok":true}`))
			return resp, nil
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	})}}
	if got := slow.do(t.Context(), request{Op: "burst"}); !got.OK || slow.gone() != "" {
		t.Fatalf("a slow request to a live peer: %+v, given up on as %q", got, slow.gone())
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
