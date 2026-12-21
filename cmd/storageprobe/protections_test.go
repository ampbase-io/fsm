package main

import (
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// isWorkerDelete picks out a delete of any kind sent under a permanent prefix.
func isWorkerDelete(req *http.Request) bool {
	single := req.Method == http.MethodDelete && strings.Contains(req.URL.Path, "/fsm/runs")
	return single || isBatchDelete(req)
}

func isBatchDelete(req *http.Request) bool {
	return req.Method == http.MethodPost && req.URL.Query().Has("delete")
}

// TestDeleteDenied bends what the bucket allows the worker key, and what it answers, and shows
// each of the three verdicts the check can reach besides a pass.
func TestDeleteDenied(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bucket func(s3 *fake.S3)
		bend   func(*http.Request, *http.Response) *http.Response
		strip  bool
		want   verdict
		note   string
	}{
		{name: "every permanent prefix denies the worker key", bucket: protect, want: passes},
		{
			name:   "no prefix denies it",
			bucket: func(*fake.S3) {},
			want:   misconfigured,
			note:   "delete under fsm/runs/ was not refused",
		},
		{
			name: "one prefix was left out of the policy",
			bucket: func(s3 *fake.S3) {
				s3.DenyDeletes(fakeWorker, "fsm/runs/", "fsm/runs-by-resource/", "fsm/runs-by-parent/")
			},
			want: misconfigured,
			note: "delete under fsm/nodes/ was not refused",
		},
		{
			name:   "the multi-object delete slips past the policy",
			bucket: protect,
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if isBatchDelete(req) {
					return answered(http.StatusOK, "")
				}
				return resp
			},
			want: misconfigured,
			note: "delete-batch under fsm/runs/ was not refused",
		},
		{
			name:   "the conditional delete is judged on its etag instead of refused",
			bucket: protect,
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if req.Method == http.MethodDelete && req.Header.Get("If-Match") != "" {
					return answered(http.StatusPreconditionFailed, "")
				}
				return resp
			},
			want: misconfigured,
			note: "delete-if-match under fsm/runs/ was not refused",
		},
		{
			name:   "the deletes are not answered",
			bucket: protect,
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if isWorkerDelete(req) {
					return answered(http.StatusNotImplemented, "")
				}
				return resp
			},
			want: unclear,
		},
		{
			name: "the worker key is refused everywhere, so its refusals show nothing",
			bucket: func(s3 *fake.S3) {
				protect(s3)
				s3.Revoke(fakeWorker)
			},
			want: unclear,
		},
		{name: "this side was given no worker key", bucket: protect, strip: true, want: unclear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3 := fake.NewS3(t)
			tc.bucket(s3)
			s := storeOn(s3, &rewrite{next: http.DefaultTransport, bend: tc.bend})
			if tc.strip {
				delete(s.keys, workerKey)
			}

			d, here, _ := probeOver(t, s)
			d.deleteDenied(here)

			got := d.last(t)
			if got.verdict != tc.want {
				t.Fatalf("verdict %s, want %s (detail: %s, notes: %v)", got.verdict, tc.want, got.detail, got.notes)
			}
			if !strings.Contains(strings.Join(got.notes, "\n"), tc.note) {
				t.Fatalf("the notes do not say %q: %v", tc.note, got.notes)
			}
		})
	}
}

func TestRevokedKeyRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bucket func(s3 *fake.S3)
		bend   func(*http.Request, *http.Response) *http.Response
		strip  bool
		want   verdict
		note   string
	}{
		{name: "the key was revoked", bucket: protect, want: passes},
		{
			name:   "the key still works",
			bucket: func(*fake.S3) {},
			want:   misconfigured,
			note:   "put-if-absent was authorized",
		},
		{
			name:   "the bucket does not answer",
			bucket: protect,
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				return answered(http.StatusNotImplemented, "")
			},
			want: unclear,
		},
		{name: "this side was given no revoked key", bucket: protect, strip: true, want: unclear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3 := fake.NewS3(t)
			tc.bucket(s3)
			s := storeOn(s3, &rewrite{next: http.DefaultTransport, bend: tc.bend})
			if tc.strip {
				delete(s.keys, revokedKey)
			}

			d, here, _ := probeOver(t, s)
			d.revokedRefused(here)

			got := d.last(t)
			if got.verdict != tc.want {
				t.Fatalf("verdict %s, want %s (detail: %s, notes: %v)", got.verdict, tc.want, got.detail, got.notes)
			}
			if !strings.Contains(strings.Join(got.notes, "\n"), tc.note) {
				t.Fatalf("the notes do not say %q: %v", tc.note, got.notes)
			}
		})
	}
}

func TestLifecycleSpares(t *testing.T) {
	isLifecycle := func(req *http.Request) bool { return req.URL.Query().Has("lifecycle") }

	for _, tc := range []struct {
		name  string
		rules []fake.LifecycleRule
		bend  func(*http.Request, *http.Response) *http.Response
		want  verdict
		note  string
	}{
		{name: "the bucket has no lifecycle configuration", want: passes},
		{
			name:  "history expires, as it is meant to",
			rules: []fake.LifecycleRule{{ID: "history", Prefix: "fsm/history/", ExpireDays: 30}},
			want:  passes,
		},
		{
			name:  "a disabled rule on the event log",
			rules: []fake.LifecycleRule{{ID: "off", Prefix: "fsm/events/", ExpireDays: 30, Disabled: true}},
			want:  passes,
		},
		{
			name:  "a whole-bucket rule that expires nothing",
			rules: []fake.LifecycleRule{{ID: "uploads"}},
			want:  passes,
		},
		{
			name:  "the event log expires",
			rules: []fake.LifecycleRule{{ID: "events", Prefix: "fsm/events/", ExpireDays: 30}},
			want:  misconfigured,
			note:  `rule "events" expires objects under "fsm/events/", which reaches fsm/events/`,
		},
		{
			name:  "a whole-bucket rule expires",
			rules: []fake.LifecycleRule{{ID: "all", ExpireDays: 365}},
			want:  misconfigured,
			note:  "which reaches fsm/runs/",
		},
		{
			name:  "a rule inside a permanent prefix",
			rules: []fake.LifecycleRule{{ID: "old-runs", Prefix: "fsm/runs/01", ExpireDays: 365}},
			want:  misconfigured,
			note:  "which reaches fsm/runs/",
		},
		{
			name:  "a rule on the format record",
			rules: []fake.LifecycleRule{{ID: "format", Prefix: "fsm/format", ExpireDays: 1}},
			want:  misconfigured,
			note:  "which reaches fsm/format",
		},
		{
			name: "the configuration may not be read",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if isLifecycle(req) {
					return answered(http.StatusForbidden, "")
				}
				return resp
			},
			want: unclear,
		},
		{
			// A 404 that is not "no lifecycle configuration" is a bucket or an API that is not
			// there, and must not read as a bucket with no rules.
			name: "a not-found that does not name the configuration",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if isLifecycle(req) {
					return answered(http.StatusNotFound, "")
				}
				return resp
			},
			want: unclear,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3 := fake.NewS3(t)
			s3.SetLifecycle(tc.rules...)

			d, here, _ := probeOver(t, storeOn(s3, &rewrite{next: http.DefaultTransport, bend: tc.bend}))
			d.lifecycleSpares(here)

			got := d.last(t)
			if got.verdict != tc.want {
				t.Fatalf("verdict %s, want %s (detail: %s, notes: %v)", got.verdict, tc.want, got.detail, got.notes)
			}
			if !strings.Contains(strings.Join(got.notes, "\n"), tc.note) {
				t.Fatalf("the notes do not say %q: %v", tc.note, got.notes)
			}
		})
	}
}

func TestReaches(t *testing.T) {
	for _, tc := range []struct {
		name          string
		prefix, guard string
		want          bool
	}{
		{name: "the rule is the guarded prefix", prefix: "fsm/runs/", guard: "fsm/runs/", want: true},
		{name: "the rule is above it", prefix: "fsm/", guard: "fsm/runs/", want: true},
		{name: "the rule has no prefix", prefix: "", guard: "fsm/runs/", want: true},
		{name: "the rule is inside it", prefix: "fsm/runs/01", guard: "fsm/runs/", want: true},
		{name: "the rule stops short of the slash", prefix: "fsm/runs", guard: "fsm/runs/", want: true},
		{name: "a sibling prefix", prefix: "fsm/history/", guard: "fsm/runs/", want: false},
		{name: "the rule names the guarded key", prefix: "fsm/format", guard: "fsm/format", want: true},
		{name: "a key that only starts like the guarded key", prefix: "fsm/format-notes/", guard: "fsm/format", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := reaches(tc.prefix, tc.guard); got != tc.want {
				t.Fatalf("reaches(%q, %q) = %t, want %t", tc.prefix, tc.guard, got, tc.want)
			}
		})
	}
}

// TestProtectionsAreAskedOfBothSides pins that a bucket is not approved on one region's word: the
// far side's answer is its own outcome, and that side needs the keys too.
func TestProtectionsAreAskedOfBothSides(t *testing.T) {
	s3 := fake.NewS3(t)
	protect(s3)

	d, here, there := probeOver(t, storeOn(s3, http.DefaultTransport))
	d.checkProtections(here, there)

	want := []string{
		"worker delete denied one", "revoked key refused one", "lifecycle spares one",
		"worker delete denied two", "revoked key refused two", "lifecycle spares two",
	}
	if len(d.outcomes) != len(want) {
		t.Fatalf("%d outcomes, want %d: %v", len(d.outcomes), len(want), d.outcomes)
	}
	for i, o := range d.outcomes {
		if o.check != want[i] || o.verdict != passes || !o.routed {
			t.Errorf("outcome %d is %q %s routed=%t, want %q %s and counted (detail: %s, notes: %v)", i, o.check, o.verdict, o.routed, want[i], passes, o.detail, o.notes)
		}
	}
}

// TestProtectionsAreSkippedUnlessRequired pins the default: on today's format a worker deletes
// under runs/ as a matter of course, so the checks must not run, and the approval must say so.
func TestProtectionsAreSkippedUnlessRequired(t *testing.T) {
	d, here, there := probeOver(t, storeWith(t, http.DefaultTransport))
	d.cfg.protections = "skip"
	d.eligibility = outcome{verdict: passes}
	d.checkProtections(here, there)

	if len(d.outcomes) != 0 {
		t.Fatalf("the protection checks ran without being required: %v", d.outcomes)
	}
	if err := d.summarize(); err != nil {
		t.Fatalf("a run with the protections skipped was not approved: %v", err)
	}
	if got := d.approval(); !strings.Contains(got, "does not approve activating format 2") {
		t.Fatalf("the approval does not say what it leaves out: %s", got)
	}

	d.cfg.protections = "require"
	if got := d.approval(); strings.Contains(got, "not checked") {
		t.Fatalf("the approval of a full run says something was not checked: %s", got)
	}
}

// TestSummaryKeepsTheThreeFailingVerdictsApart pins that each way of not passing withholds
// approval under its own name: a bucket that only needs configuring must not be reported as one
// the provider cannot serve, nor either of them as something the probe failed to measure.
func TestSummaryKeepsTheThreeFailingVerdictsApart(t *testing.T) {
	// Spelt out, not taken from failing(): a verdict dropped from that list must fail here.
	all := []verdict{fails, misconfigured, unclear}
	for _, v := range all {
		t.Run(string(v), func(t *testing.T) {
			d := &driver{
				cfg:         settings{mode: "verify"},
				eligibility: outcome{verdict: passes},
				outcomes:    []outcome{{check: "a", routed: true, verdict: passes}, {check: "b", routed: true, verdict: v}},
			}
			err := d.summarize()
			if err == nil {
				t.Fatalf("a bucket with a %s check was approved", v)
			}
			for _, other := range all {
				if said := strings.Contains(err.Error(), other.meaning()); said != (other == v) {
					t.Errorf("the refusal for %s mentions %q: %t — %v", v, other.meaning(), said, err)
				}
			}
		})

		t.Run(string(v)+" location type", func(t *testing.T) {
			d := &driver{
				cfg:         settings{mode: "verify"},
				eligibility: outcome{verdict: v, detail: "bent"},
				outcomes:    []outcome{{check: "a", routed: true, verdict: passes}},
			}
			err := d.summarize()
			if err == nil {
				t.Fatalf("a bucket whose location type is %s was approved", v)
			}
			if !strings.Contains(err.Error(), v.meaning()) {
				t.Errorf("the refusal does not say %q: %v", v.meaning(), err)
			}
		})
	}
}

// TestFindingsReportTheWorstTheySaw: a wrong answer outranks a setting, and either outranks an
// answer that never came — an unanswered request must not hide one that was answered wrongly.
func TestFindingsReportTheWorstTheySaw(t *testing.T) {
	note := []string{"seen"}
	for _, tc := range []struct {
		name string
		f    findings
		want verdict
	}{
		{name: "nothing", want: passes},
		{name: "an unanswered request", f: findings{unanswered: note}, want: unclear},
		{name: "a setting", f: findings{misconfigured: note, unanswered: note}, want: misconfigured},
		{name: "a wrong answer", f: findings{broken: note, misconfigured: note, unanswered: note}, want: fails},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.f.verdict(); got != tc.want {
				t.Fatalf("verdict %s, want %s", got, tc.want)
			}
		})
	}
}

// unrouted records every request sent without the leader-routing header.
type unrouted struct {
	next http.RoundTripper

	mu   sync.Mutex
	seen []string
}

func (u *unrouted) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("X-Tigris-Consistent") != "true" {
		u.mu.Lock()
		u.seen = append(u.seen, req.Method+" "+req.URL.RequestURI())
		u.mu.Unlock()
	}
	return u.next.RoundTrip(req)
}

// TestNewChecksSendEveryRequestLeaderRouted covers the listings, the worker key's deletes of all
// three kinds, the revoked key's requests and the lifecycle read.
func TestNewChecksSendEveryRequestLeaderRouted(t *testing.T) {
	s3 := fake.NewS3(t)
	protect(s3)
	s3.SetLifecycle(fake.LifecycleRule{ID: "history", Prefix: "fsm/history/", ExpireDays: 30})
	transport := &unrouted{next: http.DefaultTransport}

	d, here, there := probeOver(t, storeOn(s3, transport))
	for _, tc := range listChecks() {
		tc.run(d, here, there)
	}
	d.checkProtections(here, there)

	for _, o := range d.outcomes {
		if o.verdict != passes {
			t.Errorf("%s: %s — %s %v", o.check, o.verdict, o.detail, o.notes)
		}
	}
	if len(transport.seen) > 0 {
		t.Fatalf("%d requests were not leader-routed, first %s", len(transport.seen), transport.seen[0])
	}
}

func TestSettingsRefuseWhatWouldCheckLess(t *testing.T) {
	valid := settingsFromEnv()
	if err := valid.validate(); err != nil {
		t.Fatalf("the default settings are refused: %v", err)
	}
	if valid.protections != "skip" || valid.keyPrefix != "fsm/" || len(valid.permanent) != 4 {
		t.Fatalf("defaults are protections=%q keyPrefix=%q permanent=%v", valid.protections, valid.keyPrefix, valid.permanent)
	}

	for _, tc := range []struct {
		name string
		bend func(*settings)
	}{
		// A misspelt "require" that ran as "skip" would approve a bucket nobody checked.
		{name: "a protections value that is neither", bend: func(cfg *settings) { cfg.protections = "required" }},
		{name: "a single key among the prefixes", bend: func(cfg *settings) { cfg.permanent = append(cfg.permanent, "format") }},
		{name: "a prefix list written with spaces", bend: func(cfg *settings) { cfg.permanent = append(cfg.permanent, " nodes/") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			cfg.permanent = append([]string(nil), valid.permanent...)
			tc.bend(&cfg)
			if err := cfg.validate(); err == nil {
				t.Fatal("the settings were accepted")
			}
		})
	}
}

func TestKeyPrefixAlwaysEndsInASlash(t *testing.T) {
	t.Setenv("FSM_PROBE_KEY_PREFIX", "tenant")
	if got := settingsFromEnv().keyPrefix; got != "tenant/" {
		t.Fatalf("key prefix %q, want it to end in a slash as the store's own keys do", got)
	}
}

// TestStoreNamesAMissingKey: a side asked to act as a key it was not given must say so rather than
// fall back to the probe's own credentials, which are refused nothing.
func TestStoreNamesAMissingKey(t *testing.T) {
	s3 := fake.NewS3(t)
	s := &store{client: s3.Client(), bucket: s3.Bucket()}

	got := s.do(t.Context(), request{Op: "get", Key: "anything", As: workerKey})
	if got.OK || got.Status != 0 || !strings.Contains(got.Err, "no worker key") {
		t.Fatalf("answer %+v, want no answer naming the missing key", got)
	}
}
