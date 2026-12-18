package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
	next http.RoundTripper
	bend func(*http.Request, *http.Response) *http.Response
}

func (w *rewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := w.next.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	return w.bend(req, resp), nil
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

	s3 := fake.NewS3(t)
	client := awss3.New(s3.Client().Options(), func(o *awss3.Options) {
		o.HTTPClient = &http.Client{Transport: &rewrite{next: http.DefaultTransport, bend: bend}}
	})
	return &store{client: client, bucket: s3.Bucket()}
}

// probeOver builds a driver whose two sides are one store reached two ways. The fake is one
// region, so nothing here says anything about a bucket; these tests are about the harness.
func probeOver(t *testing.T, s *store) (*driver, side, side) {
	t.Helper()

	server := httptest.NewServer(handler(s))
	t.Cleanup(server.Close)

	d := &driver{
		ctx:   context.Background(),
		store: s,
		peer:  &peer{addr: strings.TrimPrefix(server.URL, "http://"), client: server.Client()},
		cfg: settings{
			region:     "one",
			peerRegion: "two",
			mode:       "verify",
			rounds:     2,
			burst:      3,
			lead:       20 * time.Millisecond,
		},
		prefix: "fsm-probe/" + ulid.Make().String() + "/",
		abort:  abortFloor,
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
	s := &store{client: s3.Client(), bucket: s3.Bucket()}

	d, here, there := probeOver(t, s)
	d.allChecks(here, there, true)
	d.allChecks(here, there, false)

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
	left, err := s.client.ListObjectsV2(context.Background(), &awss3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String("fsm-probe/"),
	})
	if err != nil {
		t.Fatalf("failed to list what the probe left: %v", err)
	}
	if n := len(left.Contents); n > 0 {
		t.Fatalf("the probe left %d objects behind, first %s", n, aws.ToString(left.Contents[0].Key))
	}
}

// TestSummarizeCountsOnlyRoutedChecks pins the separation the review asked for: a deliberately
// unrouted check failing is the expected finding on a bucket that needs routing, and must not
// make a successful verification look like a failure. An inconclusive routed check must.
func TestSummarizeCountsOnlyRoutedChecks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		outcomes []outcome
		wantErr  bool
	}{
		{
			name:     "a plain check failing does not fail the run",
			outcomes: []outcome{{check: "a", routed: true, verdict: passes}, {check: "a", verdict: fails}},
		},
		{
			name:     "a routed check failing fails the run",
			outcomes: []outcome{{check: "a", routed: true, verdict: fails}, {check: "a", verdict: fails}},
			wantErr:  true,
		},
		{
			name:     "a routed check that is inconclusive fails the run",
			outcomes: []outcome{{check: "a", routed: true, verdict: unclear}},
			wantErr:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &driver{cfg: settings{mode: "compare"}, outcomes: tc.outcomes}
			switch err := d.summarize(); {
			case err == nil && tc.wantErr:
				t.Fatal("the run was reported as passing")
			case err != nil && !tc.wantErr:
				t.Fatalf("the run was reported as failing: %v", err)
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
		{name: "gaps are fine under aborts", a: values(1, 2), b: values(5, 6), aborted: true, final: "7", want: passes},
		{name: "one region got nowhere under aborts", a: values(1, 2, 3), b: answer{OK: true}, aborted: true, final: "4", want: fails},
		{name: "the counter is below the highest acknowledged", a: values(1, 2, 3), b: values(4, 5, 6), final: "4", want: fails},
		{name: "the counter is not a number", a: values(1, 2, 3), b: values(4, 5, 6), final: "six", want: fails},
		{name: "nobody got anywhere", a: answer{Err: "reset"}, b: answer{Err: "reset"}, aborted: true, final: "0", want: unclear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, notes, detail := counterVerdict(tc.a, tc.b, 3, tc.aborted, tc.final)
			if got != tc.want {
				t.Fatalf("verdict %s, want %s (%s; %v)", got, tc.want, detail, notes)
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
