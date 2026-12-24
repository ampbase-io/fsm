package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/oklog/ulid/v2"
)

// rewrite lets a test bend what storage answers, so the harness can be shown to notice a store
// that is not exclusive — which no honest store will demonstrate on request.
type rewrite struct {
	next  http.RoundTripper
	bend  func(*http.Request, *http.Response) *http.Response
	delay func(*http.Request) time.Duration

	// intercept sees a request before storage does. It may change it, or answer it so that storage
	// never sees it: an acknowledgement of something that did not happen.
	intercept func(*http.Request) *http.Response
}

func (w *rewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	if w.intercept != nil {
		if resp := w.intercept(req); resp != nil {
			return resp, nil
		}
	}
	if w.delay != nil {
		select {
		case <-time.After(w.delay(req)):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	resp, err := w.next.RoundTrip(req)
	if err != nil || w.bend == nil {
		return resp, err
	}
	return w.bend(req, resp), nil
}

// network is a connection to storage that is this test's alone. http.DefaultTransport is not:
// every httptest.Server that closes, in any parallel test, closes its idle connections, and a
// request that has just been written to one loses its answer though storage carried it out.
func network(t *testing.T) http.RoundTripper {
	t.Helper()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(transport.CloseIdleConnections)
	return transport
}

// TestNetworkOutlivesAnotherTestsServer pins what network is for: another server closing leaves a
// test's idle connection open to be used again.
func TestNetworkOutlivesAnotherTestsServer(t *testing.T) {
	t.Parallel()

	s := storeWith(t, network(t))
	var reused bool
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
	})
	s.do(ctx, request{Op: "get", Key: "k"})
	httptest.NewServer(http.NotFoundHandler()).Close()
	s.do(ctx, request{Op: "get", Key: "k"})
	if !reused {
		t.Fatal("another server closing closed this test's connection")
	}
}

func answered(status int, etag string) *http.Response {
	header := http.Header{}
	if etag != "" {
		header.Set("ETag", etag)
	}
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Header:     header,
		Body:       io.NopCloser(strings.NewReader("")),
	}
}

func bentStore(t *testing.T, bend func(*http.Request, *http.Response) *http.Response) *store {
	t.Helper()
	return storeWith(t, &rewrite{next: network(t), bend: bend})
}

func storeWith(t *testing.T, transport http.RoundTripper) *store {
	t.Helper()
	return storeOn(fake.NewS3(t), transport)
}

// The access keys the fake knows the probe's other credentials by.
const (
	fakeWorker  = "worker-key"
	fakeRevoked = "revoked-key"
)

// storeOn reaches s3 through transport with all three of the probe's credentials, for a test that
// also sets what the fake allows each.
func storeOn(s3 *fake.S3, transport http.RoundTripper) *store {
	given := s3.Client().Options()
	return storeFrom(context.Background(), aws.Config{
		Region:       given.Region,
		BaseEndpoint: given.BaseEndpoint,
		Credentials:  given.Credentials,
		HTTPClient:   &http.Client{Transport: transport},
	}, s3.Bucket(), map[string]keyPair{
		workerKey:  {id: fakeWorker, secret: "test"},
		revokedKey: {id: fakeRevoked, secret: "test"},
	})
}

// protect configures s3 as a bucket ready for format 2: the worker key is scoped to the store's
// key prefix and refused deletes under each permanent prefix and of each permanent key, and the
// revoked key is refused everything. What is permanent is spelt out, not taken from the probe.
func protect(s3 *fake.S3) {
	s3.Confine(fakeWorker, "fsm/")
	s3.DenyDeletes(fakeWorker, spelledPrefixes()...)
	s3.DenyDeletes(fakeWorker, spelledKeys()...)
	s3.Revoke(fakeRevoked)
}

// proveConditionalDelete runs, from both sides, the storage check a delete at a permanent key
// waits on.
func (d *driver) proveConditionalDelete(here, there side) {
	d.conditionalDelete(here, there, true)
	d.conditionalDelete(there, here, true)
}

// probeOver builds a driver whose two sides are one store reached two ways. The fake is one
// region, so nothing here says anything about a bucket; these tests are about the harness.
func probeOver(t *testing.T, s *store) (*driver, side, side) {
	t.Helper()
	return probeBetween(t, s, s)
}

// probeBetween is probeOver with each side reaching storage its own way, so a test can bend what
// one side is answered and leave the other alone — the nearest the fake comes to two regions.
func probeBetween(t *testing.T, s, far *store) (*driver, side, side) {
	t.Helper()

	server := httptest.NewServer(handler(far))
	t.Cleanup(server.Close)

	id := ulid.Make().String()
	d := &driver{
		ctx:   context.Background(),
		store: s,
		peer:  &peer{addr: strings.TrimPrefix(server.URL, "http://"), client: server.Client()},
		cfg: settings{
			region:      "one",
			peerRegion:  "two",
			mode:        "verify",
			rounds:      2,
			burst:       3,
			lead:        20 * time.Millisecond,
			protections: "require",
			keyPrefix:   "fsm/",
			permanent:   permanentPrefixes(),
		},
		id:      id,
		prefix:  "fsm-probe/" + id + "/",
		abort:   abortFloor,
		sides:   knownSides(),
		now:     fixedFinish,
		started: fixedStart(),
		out:     io.Discard,
	}
	here := side{name: d.cfg.region, do: func(r request) answer { return s.do(d.ctx, r) }}
	there := side{name: d.cfg.peerRegion, do: func(r request) answer { return d.peer.do(d.ctx, r) }}
	return d, here, there
}

func (d *driver) last(t *testing.T) outcome {
	t.Helper()

	if len(d.outcomes) == 0 {
		t.Fatal("the check recorded no outcome")
	}
	return d.outcomes[len(d.outcomes)-1]
}

// TestProbeAgainstFake runs every check at both routing modes against the in-process fake. The
// fake is one region, so the verdicts say nothing about a bucket; what this pins is that each
// check runs, reaches a verdict it can justify, and that the run deletes every key it wrote.
func TestProbeAgainstFake(t *testing.T) {
	s3 := fake.NewS3(t)
	protect(s3)
	s := storeOn(s3, network(t))

	d, here, there := probeOver(t, s)
	d.allChecks(here, there, true)
	d.allChecks(here, there, false)
	d.checkProtections(here, there)

	for _, o := range d.outcomes {
		// The fake answers in microseconds, so no write of its own can be interrupted in flight
		// and the ambiguity check has nothing to exercise. It says so rather than passing.
		if o.verdict == unclear && strings.HasPrefix(o.check, "ambiguous write") {
			continue
		}
		if o.verdict != passes {
			t.Errorf("%s (routed=%t): %s — %s %v", o.check, o.routed, o.verdict, o.detail, o.notes)
		}
	}

	d.cleanUp(here)
	// Everything: the protection checks name keys inside the store's own prefix, and must have
	// written none of them but the control.
	left, err := s.client.ListObjectsV2(context.Background(), &awss3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
	})
	if err != nil {
		t.Fatalf("failed to list what the probe left: %v", err)
	}
	if n := len(left.Contents); n > 0 {
		t.Fatalf("the probe left %d objects behind, first %s", n, aws.ToString(left.Contents[0].Key))
	}
}

// TestApprovalNeedsBothRequirements pins that a deployment is approved only when the bucket's
// location type is eligible and the leader-routed checks passed. The case that prompted it: a
// Global bucket passes every leader-routed check and is still not a bucket to deploy across
// regions. The converse separation also holds — a deliberately unrouted check failing is the
// expected finding on a bucket that needs routing, and must not fail the run.
func TestApprovalNeedsBothRequirements(t *testing.T) {
	eligible := outcome{check: "bucket location type", routed: true, verdict: passes}
	ineligible := outcome{check: "bucket location type", routed: true, verdict: fails}

	for _, tc := range []struct {
		name        string
		eligibility outcome
		outcomes    []outcome
		wantErr     bool
	}{
		{
			name:        "eligible and verified is approved",
			eligibility: eligible,
			outcomes:    []outcome{{check: "a", routed: true, verdict: passes}},
		},
		{
			name:        "a plain check failing does not fail the run",
			eligibility: eligible,
			outcomes:    []outcome{{check: "a", routed: true, verdict: passes}, {check: "a", verdict: fails}},
		},
		{
			name:        "verified but not eligible is not approved",
			eligibility: ineligible,
			outcomes:    []outcome{{check: "a", routed: true, verdict: passes}},
			wantErr:     true,
		},
		{
			name:        "an unjudged location type is not approved",
			eligibility: outcome{check: "bucket location type", routed: true, verdict: unclear},
			outcomes:    []outcome{{check: "a", routed: true, verdict: passes}},
			wantErr:     true,
		},
		{
			name:        "a routed check failing fails the run",
			eligibility: eligible,
			outcomes:    []outcome{{check: "a", routed: true, verdict: fails}, {check: "a", verdict: fails}},
			wantErr:     true,
		},
		{
			name:        "a routed check that is inconclusive fails the run",
			eligibility: eligible,
			outcomes:    []outcome{{check: "a", routed: true, verdict: unclear}},
			wantErr:     true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &driver{peer: &peer{}, cfg: settings{mode: "compare"}, outcomes: tc.outcomes, eligibility: tc.eligibility, sides: knownSides(), out: io.Discard}
			switch err := d.summarize(); {
			case err == nil && tc.wantErr:
				t.Fatal("the deployment was approved")
			case err != nil && !tc.wantErr:
				t.Fatalf("the deployment was not approved: %v", err)
			}
		})
	}
}

func TestLocationVerdict(t *testing.T) {
	for _, tc := range []struct {
		name        string
		here, there string
		want        verdict
		says        string
	}{
		{name: "a multi-region geography", here: "usa", there: "usa", want: passes, says: "a multi-region bucket"},
		{name: "the other multi-region geography", here: "eur", there: "eur", want: passes, says: "a multi-region bucket"},
		{name: "a single region", here: "iad", there: "iad", want: passes, says: "a single region"},
		{name: "the tigris global default", here: "global", there: "global", want: misconfigured},
		{name: "global by its other name", here: "auto", there: "auto", want: misconfigured},
		{name: "a dual-region pair", here: "iad,sjc", there: "iad,sjc", want: misconfigured},
		{name: "no constraint at all", here: "", there: "", want: unclear},
		{name: "a region of S3's", here: "eu-west-1", there: "eu-west-1", want: passes, says: "a single region"},
		{name: "S3's old name for a region", here: "EU", there: "EU", want: passes, says: "a single region"},
		{name: "a location nobody documents", here: "apac", there: "apac", want: unclear, says: "not a location this probe knows"},
		{name: "a region mistyped", here: "iadd", there: "iadd", want: unclear, says: "not a location this probe knows"},
		{name: "a region in capitals", here: "IAD", there: "IAD", want: unclear, says: "not a location this probe knows"},
		{name: "a region with a space", here: "iad ", there: "iad ", want: unclear, says: "not a location this probe knows"},
		{name: "a geography mistyped", here: "us", there: "us", want: unclear, says: "not a location this probe knows"},
		{name: "a blank", here: " ", there: " ", want: unclear, says: "not a location this probe knows"},
		{name: "an unknown location against a known one", here: "iad", there: "iadd", want: fails},
		{name: "the two regions disagree", here: "usa", there: "global", want: fails},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, detail := locationVerdict(tc.here, tc.there)
			if got != tc.want {
				t.Fatalf("verdict %s for %q/%q, want %s (%s)", got, tc.here, tc.there, tc.want, detail)
			}
			if detail == "" {
				t.Fatal("the verdict came with no reason")
			}
			if !strings.Contains(detail, tc.says) {
				t.Errorf("%q is described as %q, want %q in it", tc.here, detail, tc.says)
			}
		})
	}
}

// TestUnknownLocationIsNotApproved gives a run on which every measurement passed a location
// the probe does not know, and none at all: neither may be approved.
func TestUnknownLocationIsNotApproved(t *testing.T) {
	t.Parallel()

	for _, location := range []string{"apac", "iadd", ""} {
		d := approvable(t)
		d.eligibility = locationType(locationVerdict(location, location))
		if why := d.refusals(); !slices.ContainsFunc(why, func(why string) bool {
			return strings.Contains(why, "location type is "+string(unclear))
		}) {
			t.Errorf("a run on a bucket whose location is %q is refused for %q", location, why)
		}
	}
	d := approvable(t)
	d.eligibility = locationType(locationVerdict("iad", "iad"))
	if why := d.refusals(); len(why) != 0 {
		t.Errorf("the same run on a single-region bucket is refused for %q", why)
	}
}

// isAmbiguousWrite picks out the one write the check puts under an abort — the conditional update,
// not the create that sets the round up, whose failure is a different finding.
func isAmbiguousWrite(req *http.Request) bool {
	return req.Method == http.MethodPut && strings.Contains(req.URL.Path, "ambig-") && req.Header.Get("If-Match") != ""
}

// isAmbiguousCreate picks out the write that sets a round of that check up.
func isAmbiguousCreate(req *http.Request) bool {
	return req.Method == http.MethodPut && strings.Contains(req.URL.Path, "ambig-") && req.Header.Get("If-None-Match") != ""
}

// TestAmbiguousWriteNeedsAnInterruption pins the distinction the review asked for: only a write
// the injected deadline cut off is ambiguous, and a write that was answered — however it was
// answered — says nothing about what an interruption leaves behind.
func TestAmbiguousWriteNeedsAnInterruption(t *testing.T) {
	t.Run("a cut-off write counts as interrupted", func(t *testing.T) {
		s := storeWith(t, &rewrite{
			next: network(t),
			delay: func(req *http.Request) time.Duration {
				if isAmbiguousWrite(req) {
					return 2 * time.Second
				}
				return 0
			},
		})

		d, here, there := probeOver(t, s)
		d.ambiguousWrite(here, there, true)

		got := d.last(t)
		if got.verdict != passes {
			t.Fatalf("verdict %s when every write was cut off, want %s (detail: %s, notes: %v)", got.verdict, passes, got.detail, got.notes)
		}
		if !strings.Contains(got.detail, fmt.Sprintf("%d interrupted", d.cfg.rounds)) {
			t.Fatalf("the detail does not report every round as interrupted: %s", got.detail)
		}
	})

	// An answer is not an interruption, so neither round below counts as one. A refusal of a
	// write sent on the etag the object has is a fault, and a 500 is silence.
	for status, want := range map[int]verdict{http.StatusPreconditionFailed: fails, http.StatusInternalServerError: unclear} {
		t.Run(fmt.Sprintf("a write answered %d is %s", status, want), func(t *testing.T) {
			// The check scales its abort to the create that precedes it, so slowing the create is
			// how a test gives the write under it room to answer rather than be cut off.
			s := storeWith(t, &rewrite{
				next: network(t),
				delay: func(req *http.Request) time.Duration {
					if isAmbiguousCreate(req) {
						return 200 * time.Millisecond
					}
					return 0
				},
				bend: func(req *http.Request, resp *http.Response) *http.Response {
					if isAmbiguousWrite(req) {
						return answered(status, "")
					}
					return resp
				},
			})

			d, here, there := probeOver(t, s)
			d.ambiguousWrite(here, there, true)

			got := d.last(t)
			if got.verdict != want {
				t.Fatalf("verdict %s, want %s (detail: %s)", got.verdict, want, got.detail)
			}
			if !strings.Contains(got.detail, "0 interrupted") {
				t.Fatalf("an answered write was counted as an interruption: %s", got.detail)
			}
		})
	}
}

// TestExclusivityFailsWhenBothWritesWin is the harness's own negative control: against a store
// that accepts both creates of one key, the check must fail rather than report a winner.
func TestExclusivityFailsWhenBothWritesWin(t *testing.T) {
	s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
		if req.Method == http.MethodPut && resp.StatusCode == http.StatusPreconditionFailed {
			return answered(http.StatusOK, `"both-won"`)
		}
		return resp
	})

	d, here, there := probeOver(t, s)
	d.exclusiveCreate(here, there, true)

	got := d.last(t)
	if got.verdict != fails {
		t.Fatalf("verdict %s against a store that accepted both creates, want %s (detail: %s)", got.verdict, fails, got.detail)
	}
	if !strings.Contains(strings.Join(got.notes, " "), "both writes succeeded") {
		t.Fatalf("the failure was not attributed to both writes winning: %v", got.notes)
	}
}

// TestExclusivityIsInconclusiveOnServerError pins the distinction the review turned on: a race
// neither side won on a precondition proves nothing, and must not read as a pass.
func TestExclusivityIsInconclusiveOnServerError(t *testing.T) {
	s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
		if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "excl-create") {
			return answered(http.StatusInternalServerError, "")
		}
		return resp
	})

	d, here, there := probeOver(t, s)
	d.exclusiveCreate(here, there, true)

	if got := d.last(t); got.verdict != unclear {
		t.Fatalf("verdict %s when both writes met a 500, want %s (detail: %s)", got.verdict, unclear, got.detail)
	}
}

// TestVisibilityFailsOnOneStaleFirstRead pins that a single stale first read fails the check,
// however fast the write turns up afterwards — the median must not absorb it.
func TestVisibilityFailsOnOneStaleFirstRead(t *testing.T) {
	stale := map[string]bool{}
	s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
		if req.Method != http.MethodGet || !strings.Contains(req.URL.Path, "visible-") || stale[req.URL.Path] {
			return resp
		}
		stale[req.URL.Path] = true
		return answered(http.StatusNotFound, "")
	})

	d, here, there := probeOver(t, s)
	d.visible(here, there, true)

	got := d.last(t)
	if got.verdict != fails {
		t.Fatalf("verdict %s when every first read was stale, want %s (detail: %s)", got.verdict, fails, got.detail)
	}
	if !strings.Contains(got.detail, "first reads missed the write") {
		t.Fatalf("the detail does not report the missed first reads: %s", got.detail)
	}
}

func TestRaceVerdict(t *testing.T) {
	a := side{name: "a"}
	b := side{name: "b"}
	won := answer{OK: true, ETag: `"won"`}
	refused := answer{Status: http.StatusPreconditionFailed}

	for _, tc := range []struct {
		name   string
		a, b   answer
		want   verdict
		winner string
	}{
		{name: "a wins, b refused", a: won, b: refused, want: passes, winner: "a"},
		{name: "b wins, a refused", a: refused, b: won, want: passes, winner: "b"},
		{name: "both won", a: won, b: won, want: fails},
		{name: "both refused", a: refused, b: refused, want: fails},
		{name: "a won, b met a 500", a: won, b: answer{Status: http.StatusInternalServerError}, want: unclear},
		{name: "a won, b met a conflict", a: won, b: answer{Status: http.StatusConflict}, want: unclear},
		{name: "a won, b never answered", a: won, b: answer{Err: "context deadline exceeded"}, want: unclear},
		{name: "neither answered", a: answer{Err: "reset"}, b: answer{Err: "reset"}, want: unclear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			winner, got, detail := raceVerdict(attempt{side: a, body: "from-a", got: tc.a}, attempt{side: b, body: "from-b", got: tc.b})
			if got != tc.want {
				t.Fatalf("verdict %s, want %s (%s)", got, tc.want, detail)
			}
			if winner.side.name != tc.winner {
				t.Fatalf("winner %q, want %q", winner.side.name, tc.winner)
			}
		})
	}
}

// unseen is a burst that acknowledged these values and sent n writes nobody answered.
func unseen(n int, values ...int64) answer {
	return answer{OK: true, Status: http.StatusOK, Silent: n, Unseen: n, Values: values}
}

func TestCounterVerdict(t *testing.T) {
	values := func(v ...int64) answer { return answer{OK: true, Values: v} }

	for _, tc := range []struct {
		name    string
		a, b    answer
		aborted bool
		final   string
		want    verdict
	}{
		{name: "dense and unique", a: values(1, 3, 5), b: values(2, 4, 6), final: "6", want: passes},
		{name: "a value allocated twice", a: values(1, 2, 3), b: values(3, 4, 5), final: "5", want: fails},
		{name: "an increment never completed", a: values(1, 2), b: values(3, 4, 5), final: "5", want: fails},
		{name: "not dense without aborts", a: values(1, 2, 3), b: values(4, 5, 7), final: "7", want: fails},
		{name: "as many skipped under aborts as writes went unseen", a: unseen(1, 1, 2), b: unseen(2, 5, 6), aborted: true, final: "7", want: passes},
		{name: "one more skipped than writes went unseen", a: unseen(1, 1, 2), b: unseen(1, 5, 6), aborted: true, final: "7", want: fails},
		{name: "a gap under aborts with every request answered", a: values(1, 2), b: values(5, 6), aborted: true, final: "6", want: fails},
		{name: "one more skipped than writes went unseen, without aborts", a: unseen(1, 1, 2, 3), b: values(4, 5, 8), final: "8", want: fails},
		{name: "one region got nowhere under aborts", a: values(1, 2, 3), b: answer{OK: true}, aborted: true, final: "4", want: fails},
		{name: "the counter is below the highest acknowledged", a: values(1, 2, 3), b: values(4, 5, 6), final: "4", want: fails},
		{name: "the counter is not a number", a: values(1, 2, 3), b: values(4, 5, 6), final: "six", want: fails},
		{name: "nobody got anywhere", a: answer{Err: "reset"}, b: answer{Err: "reset"}, aborted: true, final: "0", want: unclear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, detail := judgeCounter(tc.a, tc.b, 3, tc.aborted, answer{OK: true, Body: tc.final})
			got, notes := f.verdict(), f.notes()
			if got != tc.want {
				t.Fatalf("verdict %s, want %s (%s; %v)", got, tc.want, detail, notes)
			}
		})
	}
}

// TestCounterDetailNamesTheSurplus pins how a counter under aborts is described. The run that
// prompted it acknowledged 13 increments and read 14. The detail must say what was observed — the
// counter, the acknowledged count, the highest acknowledged value and the surplus — and that the
// surplus is consistent with increments applied without acknowledgement. It must not name a cause:
// an injected abort, a timeout and a lost response leave the same surplus, and the probe cannot
// tell them apart.
func TestCounterDetailNamesTheSurplus(t *testing.T) {
	values := func(v ...int64) answer { return answer{OK: true, Values: v} }
	const observed = "the highest acknowledged value is"
	causes := []string{"abort", "inject", "ambigu", "were applied", "was applied"}

	for _, tc := range []struct {
		name    string
		a, b    answer
		aborted bool
		final   string
		want    verdict
		says    []string
		omits   []string
	}{
		{
			name: "thirteen acknowledged and a counter of fourteen",
			a:    unseen(1, 1, 2, 4, 5, 7, 8, 10), b: values(3, 6, 9, 11, 13, 14), aborted: true, final: "14",
			want: passes,
			says: []string{
				"13 acknowledged (7 and 6)", `counter "14"`, "the highest acknowledged value is 14",
				"the counter is 1 above the 13 acknowledged", "consistent with increments applied without being acknowledged",
			},
			omits: causes,
		},
		{
			name: "a surplus of several",
			a:    unseen(1, 1, 2), b: unseen(2, 5, 6), aborted: true, final: "7",
			want:  passes,
			says:  []string{"the highest acknowledged value is 6", "the counter is 3 above the 4 acknowledged", "consistent with"},
			omits: causes,
		},
		{
			name: "no surplus",
			a:    values(1, 3), b: values(2, 4), aborted: true, final: "4",
			want:  passes,
			says:  []string{"the highest acknowledged value is 4", "the counter equals the 4 acknowledged"},
			omits: append([]string{"above the", "consistent with"}, causes...),
		},
		{
			name: "a counter below what was acknowledged still fails",
			a:    values(1, 2, 3), b: values(4, 5, 6), aborted: true, final: "4",
			want:  fails,
			omits: []string{observed, "above the", "equals the"},
		},
		{
			// Above the acknowledged count and below the highest acknowledged value: the check
			// fails on the second, and the detail must not describe the counter as consistent.
			name: "a counter below the highest acknowledged value and above the count",
			a:    values(1), b: values(9), aborted: true, final: "5",
			want:  fails,
			omits: []string{observed, "above the", "equals the", "consistent with"},
		},
		{
			name: "a surplus beyond the writes that went unseen",
			a:    unseen(1, 1, 2), b: values(5, 6), aborted: true, final: "7",
			want:  fails,
			omits: []string{observed, "consistent with"},
		},
		{
			name: "a value allocated twice",
			a:    values(1, 2), b: values(2, 3), aborted: true, final: "5",
			want:  fails,
			omits: []string{observed, "above the", "equals the", "consistent with"},
		},
		{
			name: "with no aborts injected there is no surplus to describe",
			a:    values(1, 3, 5), b: values(2, 4, 6), final: "6",
			want:  passes,
			omits: []string{observed},
		},
		{
			name: "a counter that is not a number",
			a:    values(1, 2), b: values(3, 4), aborted: true, final: "four",
			want:  fails,
			omits: []string{observed},
		},
		{
			name: "nothing acknowledged",
			a:    answer{Err: "reset"}, b: answer{Err: "reset"}, aborted: true, final: "2",
			want:  unclear,
			omits: []string{observed},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, detail := judgeCounter(tc.a, tc.b, 3, tc.aborted, answer{OK: true, Body: tc.final})
			got, notes := f.verdict(), f.notes()
			if got != tc.want {
				t.Fatalf("verdict %s, want %s (%s; %v)", got, tc.want, detail, notes)
			}
			for _, phrase := range tc.says {
				if !strings.Contains(detail, phrase) {
					t.Errorf("the detail does not say %q: %s", phrase, detail)
				}
			}
			for _, phrase := range tc.omits {
				if strings.Contains(detail, phrase) {
					t.Errorf("the detail says %q: %s", phrase, detail)
				}
			}
		})
	}
}

func TestSettingsFallBackToDefaults(t *testing.T) {
	t.Setenv("FSM_PROBE_ROUNDS", "not-a-number")
	t.Setenv("FSM_PROBE_BURST", "0")

	cfg := settingsFromEnv()
	switch {
	case cfg.rounds != 10:
		t.Fatalf("rounds %d, want the default 10 when the value does not parse", cfg.rounds)
	case cfg.burst != 12:
		t.Fatalf("burst %d, want the default 12 when the value is not positive", cfg.burst)
	case cfg.mode != "verify":
		t.Fatalf("mode %q, want verify by default so a deployment gate is the default", cfg.mode)
	case cfg.region != "here" || cfg.peerRegion != "there":
		t.Fatalf("unlabelled sides became %q and %q", cfg.region, cfg.peerRegion)
	}
}

// TestConditionalDeleteChecksCatchAStaleDelete pins both conditional-delete checks to the failure
// they exist for: storage that performs a delete whose If-Match no longer matches. A lock released
// that way removes whichever run holds the resource now, not the one that asked.
func TestConditionalDeleteChecksCatchAStaleDelete(t *testing.T) {
	deletesAnyway := func(req *http.Request, resp *http.Response) *http.Response {
		if req.Method == http.MethodDelete && req.Header.Get("If-Match") != "" && resp.StatusCode == http.StatusPreconditionFailed {
			return answered(http.StatusNoContent, "")
		}
		return resp
	}

	for _, tc := range []struct {
		name string
		run  func(d *driver, here, there side)
	}{
		{name: "conditional delete", run: func(d *driver, here, there side) { d.conditionalDelete(here, there, true) }},
		{name: "delete then recreate", run: func(d *driver, here, there side) { d.deleteThenRecreate(here, there, true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, here, there := probeOver(t, bentStore(t, deletesAnyway))
			tc.run(d, here, there)

			if got := d.last(t); got.verdict != fails {
				t.Fatalf("verdict %s when a stale etag deleted the successor, want %s (detail: %s)", got.verdict, fails, got.detail)
			}
		})
	}
}

// TestSuccessorIsDeletedUnderItsOwnETag: the delete a lock's release makes is of a key an earlier
// run used. One that is acknowledged and not done, and one that is refused, each fail the check,
// and the object it leaves is still gone once the run has cleaned up.
func TestSuccessorIsDeletedUnderItsOwnETag(t *testing.T) {
	t.Parallel()

	for _, status := range []int{0, http.StatusNoContent, http.StatusPreconditionFailed} {
		t.Run(fmt.Sprintf("answered %d without being done", status), func(t *testing.T) {
			t.Parallel()

			var deletes atomic.Int64
			s3 := fake.NewS3(t)
			s := storeOn(s3, &rewrite{next: network(t), intercept: func(req *http.Request) *http.Response {
				// The first removes the first object, the second is the stale one, the third is the
				// successor's own.
				successors := req.Method == http.MethodDelete && strings.Contains(req.URL.Path, "/recreate-") && deletes.Add(1) == 3
				if status == 0 || !successors {
					return nil
				}
				return answered(status, "")
			}})
			d, here, there := probeOver(t, s)
			d.cfg.rounds = 1
			d.deleteThenRecreate(here, there, true)

			// The other key the check uses is left to the cleanup where storage refuses its last delete.
			got, left := d.last(t), 0
			for key := range wholeBucket(t, s3) {
				if strings.Contains(key, "/recreate-") {
					left++
				}
			}
			if status == 0 {
				if got.verdict != passes || left != 0 {
					t.Errorf("%s with %d objects left, want a pass and none: %v", got.verdict, left, got.notes)
				}
				return
			}
			if got.verdict != fails || left == 0 {
				t.Errorf("%s with %d objects left, want a failure and the successor: %v", got.verdict, left, got.notes)
			}
			d.cleanUp(here)
			if after := wholeBucket(t, s3); len(after) != 0 {
				t.Errorf("after cleanup the bucket holds %v", after)
			}
		})
	}
}
