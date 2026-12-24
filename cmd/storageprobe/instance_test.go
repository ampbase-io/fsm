package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// swapping serves the far side from more than one process: next is asked, a request at a time,
// which of them answers it.
func swapping(t *testing.T, next func(r request) http.Handler) *httptest.Server {
	t.Helper()

	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		var asked request
		if err = errors.Join(err, json.Unmarshal(body, &asked)); err != nil {
			t.Errorf("the driver sent something that is no request: %v", err)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		mu.Lock()
		serving := next(asked)
		mu.Unlock()
		serving.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server
}

// nameless is a peer built before answers named their process: it sends no such field at all.
func nameless(serving http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		kept := httptest.NewRecorder()
		serving.ServeHTTP(kept, r)
		_, _ = w.Write(regexp.MustCompile(`,"instance":"[^"]*"`).ReplaceAll(kept.Body.Bytes(), nil))
	})
}

// driven runs the whole driver against a far side and returns the report it left.
func driven(t *testing.T, near *store, server *httptest.Server) runReport {
	t.Helper()
	report, _ := drivenWith(t, near, server, nil)
	return report
}

// drivenWith is driven under these settings too. It also returns everything the run let out of
// the driver's process: the report's file, what was printed and the error returned.
func drivenWith(t *testing.T, near *store, server *httptest.Server, more map[string]string) (runReport, string) {
	t.Helper()

	given := map[string]string{
		"FSM_PROBE_REGION":      "one",
		"FSM_PROBE_PEER_REGION": "two",
		"FSM_PROBE_PEER":        strings.TrimPrefix(server.URL, "http://"),
		"FSM_PROBE_ROUNDS":      "1",
		"FSM_PROBE_BURST":       "2",
		"FSM_PROBE_REPORT":      filepath.Join(t.TempDir(), "report.json"),
	}
	maps.Copy(given, more)
	cfg := settingsFrom(func(name string) string { return given[name] })
	cfg.secrets = cfg.secrets.with(near.secrets...)

	var out bytes.Buffer
	d := newDriver(t.Context(), near, cfg)
	d.cfg.lead = 10 * time.Millisecond
	d.out = &out
	err := d.drive()

	data, readErr := os.ReadFile(cfg.reportPath)
	if readErr != nil {
		t.Fatalf("the run left no report (it returned %v): %v", err, readErr)
	}
	var report runReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("the report does not parse: %v", err)
	}
	if (err == nil) != report.ApprovesDeployment {
		t.Fatalf("the run returned %v and its report says approves_deployment=%t", err, report.ApprovesDeployment)
	}
	return report, fmt.Sprintf("%s\n%s\n%v", data, out.String(), err)
}

// eligible is a bucket behind next whose location type is eligible and whose writes can be
// interrupted, which with protect is everything a run needs to approve format 2 on the fake.
func eligible(next http.RoundTripper) http.RoundTripper {
	return &rewrite{
		next: next,
		delay: func(req *http.Request) time.Duration {
			if isAmbiguousWrite(req) {
				return 2 * time.Second
			}
			return 0
		},
		intercept: func(req *http.Request) *http.Response {
			if !req.URL.Query().Has("location") {
				return nil
			}
			resp := answered(http.StatusOK, "")
			resp.Body = io.NopCloser(strings.NewReader(`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">iad</LocationConstraint>`))
			return resp
		},
	}
}

// aboutTheProcess is the refusals that concern which process answered.
func aboutTheProcess(report runReport) []string {
	return slices.DeleteFunc(slices.Clone(report.Refusals), func(why string) bool {
		return !strings.Contains(why, "was replaced during") && !strings.Contains(why, "which process answers")
	})
}

// TestReplacedPeerIsRefused: the far side's identity describes the process that gave it. When any
// later answer comes from another, the run is refused once, naming the check it was seen in,
// every check is still reported, and so is what took over. The first row is the control.
func TestReplacedPeerIsRefused(t *testing.T) {
	t.Parallel()

	const during = "list order, max-keys=1 one->two"
	at := func(r request) bool { return strings.Contains(r.Key, "/order-one-true/") }

	for _, tc := range []struct {
		name string
		// next picks who answers, given the two processes and whether the check has been reached.
		next func(first, second http.Handler, reached bool) http.Handler

		refusal  string
		replaced *replacement
	}{
		{
			name: "one process throughout",
			next: func(first, _ http.Handler, _ bool) http.Handler { return first },
		},
		{
			name: "replaced under another build and key",
			next: func(first, second http.Handler, reached bool) http.Handler {
				if reached {
					return second
				}
				return first
			},
			refusal:  "the probe on two was replaced during " + during + ": process first answered before and second after",
			replaced: &replacement{Region: "two", During: during, Before: "first", After: "second"},
		},
		{
			name: "two processes behind one address",
			next: func() func(first, second http.Handler, reached bool) http.Handler {
				turn := 0
				return func(first, second http.Handler, reached bool) http.Handler {
					if !reached {
						return first
					}
					turn++
					if turn%2 == 1 {
						return second
					}
					return first
				}
			}(),
			refusal:  "the probe on two was replaced during " + during,
			replaced: &replacement{Region: "two", During: during, Before: "first", After: "second"},
		},
		{
			name: "replaced by a build that names no process",
			next: func(first, second http.Handler, reached bool) http.Handler {
				if reached {
					return nameless(second)
				}
				return first
			},
			refusal:  "process first answered before and one that does not name itself after",
			replaced: &replacement{Region: "two", During: during, Before: "first"},
		},
		{
			name:    "a build that names no process from the start",
			next:    func(first, _ http.Handler, _ bool) http.Handler { return nameless(first) },
			refusal: "the probe on two does not say which process answers",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			near, first, second := storeOn(s3, network(t)), storeOn(s3, network(t)), storeOn(s3, network(t))
			near.self, first.self, second.self = builtIn("one"), builtIn("two"), builtIn("two")
			first.self.Instance, second.self.Instance = "first", "second"
			second.self.Revision = strings.Repeat("f", 40)
			second.self.Keys[probeKey] = identifyKey("another")
			near.secrets = redactor(nil).with(ownSecret) // so that what arrives is cleaned, as in a real run

			reached := false
			report := driven(t, near, swapping(t, func(r request) http.Handler {
				reached = reached || at(r)
				return tc.next(handler(first), handler(second), reached)
			}))

			got := aboutTheProcess(report)
			if tc.refusal == "" {
				if len(got) != 0 || len(report.Replaced) != 0 {
					t.Fatalf("one process answered and the run says %q, %+v", got, report.Replaced)
				}
				return
			}
			if len(got) != 1 || !strings.Contains(got[0], tc.refusal) || !strings.HasPrefix(got[0], string(unclear)+", "+unclear.meaning()) {
				t.Errorf("the refusals about the process are %q, want one inconclusive one saying %q", got, tc.refusal)
			}
			if !slices.ContainsFunc(report.Checks, func(c reportCheck) bool { return strings.HasPrefix(c.Name, "counter") }) {
				t.Error("the checks after the change were not run and reported")
			}
			if report.Sides[1].Revision != testRevision {
				t.Errorf("the far side is reported as %+v, want the process that answered first", report.Sides[1])
			}
			if tc.replaced == nil {
				if len(report.Replaced) != 0 {
					t.Errorf("a peer that was never replaced is reported as %+v", report.Replaced)
				}
				return
			}
			if len(report.Replaced) != 1 {
				t.Fatalf("the replacements are %+v, want one", report.Replaced)
			}
			by := report.Replaced[0].By
			if !by.Identified || by.Revision != second.self.Revision || by.Keys[probeKey] != second.self.Keys[probeKey] {
				t.Errorf("what took over is reported as %+v", by)
			}
			seen := report.Replaced[0]
			seen.By = identity{}
			if fmt.Sprint(seen) != fmt.Sprint(*tc.replaced) {
				t.Errorf("the replacement is %+v, want %+v", seen, *tc.replaced)
			}
		})
	}
}

// TestPeerThatDiesAndIsReplaced takes a run's far side through both: a process that stops
// answering, and another that answers in its place. Each is a refusal of its own, and neither is
// read as the other. A restart costs the requests it dropped and no more, because the new process
// is there when the driver asks whether anything is.
func TestPeerThatDiesAndIsReplaced(t *testing.T) {
	t.Parallel()

	const stopped, replaced = "the run stopped before its checks were done", "the probe on two was replaced during"
	for _, tc := range []struct {
		name string
		// serving is which process has the address after n requests, or none for a dead one.
		serving func(n int64) string

		says, omits []string
		done        bool
	}{
		{
			name: "dies",
			serving: func(n int64) string {
				if n > 60 {
					return ""
				}
				return "first"
			},
			says: []string{stopped}, omits: []string{replaced},
		},
		{
			name: "drops a request and is replaced",
			serving: func(n int64) string {
				switch {
				case n < 60:
					return "first"
				case n == 60:
					return ""
				default:
					return "second"
				}
			},
			says: []string{replaced}, omits: []string{stopped}, done: true,
		},
		{
			name: "is replaced and then dies",
			serving: func(n int64) string {
				switch {
				case n < 40:
					return "first"
				case n < 60:
					return "second"
				default:
					return ""
				}
			},
			says: []string{replaced, stopped},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			near := storeOn(s3, network(t))
			near.self = builtIn("one")
			far := map[string]http.Handler{}
			for _, instance := range []string{"first", "second"} {
				s := storeOn(s3, network(t))
				s.self = builtIn("two")
				s.self.Instance = instance
				far[instance] = handler(s)
			}
			var asked atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				serving := far[tc.serving(asked.Add(1))]
				if serving == nil {
					panic(http.ErrAbortHandler)
				}
				serving.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)

			report := driven(t, near, server)
			about := func(what string) []string {
				return slices.DeleteFunc(slices.Clone(report.Refusals), func(why string) bool { return !strings.Contains(why, what) })
			}
			for _, what := range tc.says {
				if got := about(what); len(got) != 1 || !strings.HasPrefix(got[0], string(unclear)+", ") {
					t.Errorf("want one inconclusive refusal saying %q: %q", what, report.Refusals)
				}
			}
			for _, what := range tc.omits {
				if got := about(what); len(got) != 0 {
					t.Errorf("the run is refused for what did not happen: %q", got)
				}
			}
			if want := slices.Contains(tc.says, replaced); (len(report.Replaced) == 1) != want {
				t.Errorf("the replacements are %+v, want one: %t", report.Replaced, want)
			}
			if there := report.Sides[1]; !there.Identified || there.Instance != "first" {
				t.Errorf("the far side is reported as %+v, want the process that answered first", there)
			}
			if done := slices.ContainsFunc(report.Checks, func(c reportCheck) bool { return strings.HasPrefix(c.Name, "counter") }); done != tc.done {
				t.Errorf("the last checks ran: %t, want %t", done, tc.done)
			}
			for _, c := range report.Checks {
				if c.Verdict == fails || c.Verdict == misconfigured {
					t.Errorf("%s is %s, which blames the bucket for its peer: %v %v", c.Name, c.Verdict, c.Findings, c.Notes)
				}
			}
		})
	}
}

// answering is a far side that gives the answers it is told to, each by the process named.
func answering(answers ...answer) side {
	i := -1
	return side{name: "two", do: func(request) answer {
		i = min(i+1, len(answers)-1)
		return answers[i]
	}}
}

// TestReplacementAloneWithholdsApproval: with nothing else against a run, a change of process is
// enough to refuse it, and one that only met silence is not a change.
func TestReplacementAloneWithholdsApproval(t *testing.T) {
	t.Parallel()

	by := func(instance string) answer { return answer{Instance: instance, received: true} }
	silence := answer{Err: "connection refused"}

	for _, tc := range []struct {
		name    string
		answers []answer
		refused bool
		by      string // the instance the report says took over
	}{
		{name: "one process", answers: []answer{by("a"), by("a"), by("a")}},
		{name: "one process and a request that got no answer", answers: []answer{by("a"), silence, by("a")}},
		{name: "another process, which then says nothing more", answers: []answer{by("a"), by("b"), silence}, refused: true, by: "b"},
		{name: "another, and then the first again", answers: []answer{by("a"), by("b"), by("a")}, refused: true, by: "b"},
		{name: "an answer that names no process", answers: []answer{by("a"), by("")}, refused: true},
	} {
		d := approvable(t)
		far := d.far.follow(answering(tc.answers...))
		for range tc.answers {
			far.do(request{Op: "get"})
		}
		d.record(outcome{check: "b", routed: true, verdict: passes})
		d.record(outcome{check: "c", routed: true, verdict: passes})

		report := d.document()
		if report.ApprovesDeployment == tc.refused || len(report.Refusals) != len(report.Replaced) {
			t.Errorf("%s: approves_deployment=%t, refusals %q, replaced %+v", tc.name, report.ApprovesDeployment, report.Refusals, report.Replaced)
		}
		if !tc.refused {
			continue
		}
		if len(report.Replaced) != 1 || report.Replaced[0].During != "b" {
			t.Errorf("%s: replaced %+v, want one, during b", tc.name, report.Replaced)
			continue
		}
		if took := report.Replaced[0].By; took.Identified || took.Region != "two" || took.Instance != tc.by || took.Revision != unknown {
			t.Errorf("%s: a process that never said what it is is reported as %+v", tc.name, took)
		}
	}
}

// TestInstanceIsOnEveryAnswer: whatever a process is asked, the answer names it, and no two
// processes share a name.
func TestInstanceIsOnEveryAnswer(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	stores := []*store{storeOn(s3, network(t)), storeOn(s3, network(t))}
	for _, s := range stores {
		s.introduce(t.Context(), settingsFrom(credentialed), "endpoint", build{revision: testRevision})
	}
	if a, b := stores[0].self.Instance, stores[1].self.Instance; a == b || len(a) < 20 {
		t.Fatalf("two processes are named %q and %q", a, b)
	}

	server := httptest.NewServer(handler(stores[0]))
	t.Cleanup(server.Close)
	far := &peer{addr: strings.TrimPrefix(server.URL, "http://"), client: server.Client()}
	for _, op := range []string{"get", "put", "put-if-match", "put-if-absent", "delete", "delete-if-match", "delete-batch", "list", "lifecycle", "versioning", "burst", "where", "no such op"} {
		for _, as := range []string{"", workerKey, "nobody"} {
			if got := far.do(t.Context(), request{Op: op, Key: "k", N: 1, As: as}); !got.received || got.Instance != stores[0].self.Instance {
				t.Errorf("%s as %q is answered by %q, received %t", op, as, got.Instance, got.received)
			}
		}
	}
	server.Close()
	if got := far.do(t.Context(), request{Op: "get", Key: "k"}); got.received || got.Instance != "" {
		t.Errorf("a request nobody answered is put down to %q, received %t", got.Instance, got.received)
	}
}

// rotating is a provider whose key is another one each time it is asked, as a refresh gives.
type rotating struct{ asked atomic.Int64 }

func (r *rotating) Retrieve(context.Context) (aws.Credentials, error) {
	n := r.asked.Add(1)
	return aws.Credentials{
		AccessKeyID:     fmt.Sprintf("tid_rotating%d", n),
		SecretAccessKey: fmt.Sprintf("tsec_rotating%d", n),
		SessionToken:    fmt.Sprintf("token_rotating%d", n),
		CanExpire:       true,
		Expires:         time.Now().Add(-time.Minute), // so a cache in front of it always asks again
	}, nil
}

// signatures is a transport that notes which key and session token each request was signed with.
type signatures struct {
	next http.RoundTripper
	mu   sync.Mutex
	seen map[string]int
}

func (s *signatures) RoundTrip(req *http.Request) (*http.Response, error) {
	_, credential, _ := strings.Cut(req.Header.Get("Authorization"), "Credential=")
	id, _, _ := strings.Cut(credential, "/")
	s.mu.Lock()
	s.seen[id+" "+req.Header.Get("X-Amz-Security-Token")]++
	s.mu.Unlock()
	return s.next.RoundTrip(req)
}

// TestReportedKeySignsEveryRequest: a run that approves storage format 2 was signed throughout,
// on both sides, with the keys its report fingerprints, whatever the provider behind them would
// give if it were asked again.
func TestReportedKeySignsEveryRequest(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	protect(s3)
	signed := [2]*signatures{{next: network(t), seen: map[string]int{}}, {next: network(t), seen: map[string]int{}}}
	var stores [2]*store
	for i, region := range []string{"one", "two"} {
		cfg := settingsFrom(func(name string) string { return map[string]string{"FSM_PROBE_REGION": region}[name] })
		cfg.keys = map[string]keyPair{workerKey: {id: fakeWorker, secret: workerSecret}, revokedKey: {id: fakeRevoked, secret: "tsec_revokedSecret"}}
		stores[i] = storeFrom(t.Context(), aws.Config{
			Region:       "auto",
			BaseEndpoint: s3.Client().Options().BaseEndpoint,
			HTTPClient:   &http.Client{Transport: eligible(signed[i])},
			Credentials:  aws.NewCredentialsCache(&rotating{}),
		}, s3.Bucket(), cfg.keys)
		stores[i].introduce(t.Context(), cfg, "endpoint", build{revision: testRevision})
	}
	server := swapping(t, func(request) http.Handler { return handler(stores[1]) })
	report, _ := drivenWith(t, stores[0], server, map[string]string{"FSM_PROBE_PROTECTIONS": protectionsRequired})

	if !report.ApprovesFormat2 {
		t.Fatalf("the run did not approve format 2, so this shows nothing of an approval: %q", report.Refusals)
	}
	const pinnedID, pinnedToken = "tid_rotating1", "token_rotating1"
	for i, side := range report.Sides {
		if got := side.Keys[probeKey]; got != identifyKey(pinnedID) {
			t.Errorf("%s: the probe's key is reported as %+v, want that of %s", side.Region, got, pinnedID)
		}
		want := map[string]bool{pinnedID + " " + pinnedToken: true, fakeWorker + " ": true, fakeRevoked + " ": true}
		for signer, n := range signed[i].seen {
			if !want[signer] {
				t.Errorf("%s: format 2 was approved with %d requests signed by %q, which the report does not name", side.Region, n, signer)
			}
			delete(want, signer)
		}
		if len(want) != 0 {
			t.Errorf("%s: nothing was signed by %v, so this shows nothing of it", side.Region, want)
		}
		for _, secret := range []string{pinnedID, "tsec_rotating1", pinnedToken} {
			if got := stores[i].secrets.clean("before " + secret + " after"); strings.Contains(got, secret) {
				t.Errorf("%s: the redactor does not hold a pinned credential: %q", side.Region, got)
			}
		}
	}
}

// failingOnce is a provider that gives nothing the first time it is asked, and a key after that.
type failingOnce struct{ rotating }

func (f *failingOnce) Retrieve(ctx context.Context) (aws.Credentials, error) {
	held, err := f.rotating.Retrieve(ctx)
	if held.AccessKeyID == "tid_rotating1" {
		return aws.Credentials{}, errors.New("not yet")
	}
	return held, err
}

// TestNoCredentialsAtTheStartIsNoneThroughout: a provider that had no key when the probe started
// is not asked again, since the key it gave later would be one the report does not name.
func TestNoCredentialsAtTheStartIsNoneThroughout(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	s := storeFrom(t.Context(), aws.Config{Region: "auto", BaseEndpoint: s3.Client().Options().BaseEndpoint, Credentials: &failingOnce{}}, s3.Bucket(), nil)
	s.introduce(t.Context(), settingsFrom(func(string) string { return "" }), "endpoint", build{revision: testRevision})

	if got := s.do(t.Context(), request{Op: "get", Key: "k"}); got.OK || got.Status != 0 || !strings.Contains(got.Err, "no credentials when it started") {
		t.Errorf("a request without credentials got %+v", got)
	}
	if got := s.self.Keys[probeKey]; got.Given {
		t.Errorf("the probe's key is reported as %+v", got)
	}
}

// TestExpiredCredentialIsNoAnswer: pinned credentials may expire, and the refusal that follows is
// about them and not about the operation. Any other refusal keeps its status.
func TestExpiredCredentialIsNoAnswer(t *testing.T) {
	t.Parallel()

	for code, want := range map[string]int{"ExpiredToken": 0, "AccessDenied": http.StatusForbidden} {
		s := bentStore(t, func(*http.Request, *http.Response) *http.Response {
			refused := answered(http.StatusForbidden, "")
			refused.Body = io.NopCloser(strings.NewReader("<Error><Code>" + code + "</Code></Error>"))
			return refused
		})
		if got := s.do(t.Context(), request{Op: "put", Key: "k"}); got.OK || got.Status != want {
			t.Errorf("a %s refusal is status %d, want %d: %s", code, got.Status, want, got.Err)
		}
	}
}
