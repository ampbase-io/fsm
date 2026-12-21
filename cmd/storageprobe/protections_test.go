package main

import (
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// isWorkerDelete picks out a delete of any kind the denial check sends under a permanent prefix.
func isWorkerDelete(req *http.Request) bool {
	single := req.Method == http.MethodDelete && strings.HasSuffix(req.URL.Path, "-absent")
	return single || isBatchDelete(req)
}

func isBatchDelete(req *http.Request) bool {
	return req.Method == http.MethodPost && req.URL.Query().Has("delete")
}

// The permanent prefixes as a bucket holds them, and each kind of delete the check sends.
func permanentPrefixes() []string {
	return []string{"fsm/runs/", "fsm/runs-by-resource/", "fsm/runs-by-parent/", "fsm/nodes/"}
}

// deletesUnder is what the denial check's findings are about: each named op under each prefix.
func deletesUnder(prefixes []string, ops ...string) []string {
	var subjects []string
	for _, prefix := range prefixes {
		for _, op := range ops {
			subjects = append(subjects, op+" under "+prefix)
		}
	}
	return subjects
}

func TestAccessOf(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		got  answer
		want access
	}{
		{name: "forbidden", got: answer{Status: http.StatusForbidden}, want: accessRefused},
		{name: "unauthorized, as a key the provider no longer knows", got: answer{Status: http.StatusUnauthorized}, want: accessRefused},
		{name: "performed", got: answer{OK: true}, want: accessGranted},
		{name: "not found, which only an authorized read is told", got: answer{Status: http.StatusNotFound}, want: accessGranted},
		{name: "precondition failed", got: answer{Status: http.StatusPreconditionFailed}, want: accessGranted},
		{name: "conflict", got: answer{Status: http.StatusConflict}, want: accessGranted},
		{name: "a server error", got: answer{Status: http.StatusInternalServerError}, want: accessUnknown},
		{name: "not implemented", got: answer{Status: http.StatusNotImplemented}, want: accessUnknown},
		{name: "no answer", got: answer{Err: "connection reset"}, want: accessUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := accessOf(tc.got); got != tc.want {
				t.Fatalf("accessOf(%+v) = %d, want %d", tc.got, got, tc.want)
			}
		})
	}
}

func TestEntryStatus(t *testing.T) {
	t.Parallel()

	for code, want := range map[string]int{
		"AccessDenied":       http.StatusForbidden,
		"PreconditionFailed": http.StatusPreconditionFailed,
		"InternalError":      0,
		"":                   0,
	} {
		if got := entryStatus(code); got != want {
			t.Errorf("entryStatus(%q) = %d, want %d", code, got, want)
		}
	}
}

// TestDeleteDenied bends what the bucket allows the worker key, and what it answers, and shows
// each of the verdicts the check can reach, by which delete under which prefix it is about.
func TestDeleteDenied(t *testing.T) {
	t.Parallel()

	all := permanentPrefixes()
	for _, tc := range []struct {
		name   string
		bucket func(s3 *fake.S3)
		bend   func(*http.Request, *http.Response) *http.Response
		strip  bool
		want   found
	}{
		{name: "every permanent prefix denies the worker key", bucket: protect},
		{
			name:   "no prefix denies it",
			bucket: func(*fake.S3) {},
			want:   found{misconfigured: deletesUnder(all, "delete", "delete-if-match", "delete-batch")},
		},
		{
			name: "one prefix was left out of the policy",
			bucket: func(s3 *fake.S3) {
				s3.DenyDeletes(fakeWorker, "fsm/runs/", "fsm/runs-by-resource/", "fsm/runs-by-parent/")
			},
			want: found{misconfigured: deletesUnder([]string{"fsm/nodes/"}, "delete", "delete-if-match", "delete-batch")},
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
			want: found{misconfigured: deletesUnder(all, "delete-batch")},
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
			want: found{misconfigured: deletesUnder(all, "delete-if-match")},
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
			want: found{unanswered: deletesUnder(all, "delete", "delete-if-match", "delete-batch")},
		},
		{
			name: "the worker key is refused everywhere, so its refusals show nothing",
			bucket: func(s3 *fake.S3) {
				protect(s3)
				s3.Revoke(fakeWorker)
			},
			want: found{unanswered: []string{workerControl}},
		},
		{name: "this side was given no worker key", bucket: protect, strip: true, want: found{unanswered: []string{workerControl}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			tc.bucket(s3)
			s := storeOn(s3, &rewrite{next: http.DefaultTransport, bend: tc.bend})
			if tc.strip {
				delete(s.keys, workerKey)
			}

			d, here, _ := probeOver(t, s)
			d.deleteDenied(here)

			assertFound(t, d.last(t), tc.want)
		})
	}
}

func TestRevokedKeyRefused(t *testing.T) {
	t.Parallel()

	everyRequest := []string{"get", "list", "put-if-absent", "delete"}
	for _, tc := range []struct {
		name   string
		bucket func(s3 *fake.S3)
		bend   func(*http.Request, *http.Response) *http.Response
		strip  bool
		want   found
	}{
		{name: "the key was revoked", bucket: protect},
		{name: "the key still works", bucket: func(*fake.S3) {}, want: found{misconfigured: everyRequest}},
		{
			name:   "the provider answers a revoked key 401 where another answers 403",
			bucket: protect,
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				return answered(http.StatusUnauthorized, "")
			},
		},
		{
			name:   "the bucket does not answer",
			bucket: protect,
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				return answered(http.StatusNotImplemented, "")
			},
			want: found{unanswered: everyRequest},
		},
		{name: "this side was given no revoked key", bucket: protect, strip: true, want: found{unanswered: everyRequest}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			tc.bucket(s3)
			s := storeOn(s3, &rewrite{next: http.DefaultTransport, bend: tc.bend})
			if tc.strip {
				delete(s.keys, revokedKey)
			}

			d, here, _ := probeOver(t, s)
			d.revokedRefused(here)

			assertFound(t, d.last(t), tc.want)
		})
	}
}

// everythingGuarded is what no lifecycle rule may reach under the default settings, spelt out: a
// prefix dropped from the probe's own list must fail here.
func everythingGuarded() []string {
	return []string{
		"fsm/runs/", "fsm/runs-by-resource/", "fsm/runs-by-parent/", "fsm/nodes/",
		"fsm/events/", "fsm/archive-due/", "fsm/format", "fsm/nodes-epoch",
	}
}

func TestLifecycleSpares(t *testing.T) {
	t.Parallel()

	isLifecycle := func(req *http.Request) bool { return req.URL.Query().Has("lifecycle") }
	for _, tc := range []struct {
		name  string
		rules []fake.LifecycleRule
		bend  func(*http.Request, *http.Response) *http.Response
		want  found
	}{
		{name: "the bucket has no lifecycle configuration"},
		{
			name:  "history expires, as it is meant to",
			rules: []fake.LifecycleRule{{ID: "history", Prefix: "fsm/history/", ExpireDays: 30}},
		},
		{
			name:  "a disabled rule on the event log",
			rules: []fake.LifecycleRule{{ID: "off", Prefix: "fsm/events/", ExpireDays: 30, Disabled: true}},
		},
		{
			name:  "a whole-bucket rule that expires nothing",
			rules: []fake.LifecycleRule{{ID: "uploads"}},
		},
		{
			name:  "the event log expires",
			rules: []fake.LifecycleRule{{ID: "events", Prefix: "fsm/events/", ExpireDays: 30}},
			want:  found{misconfigured: []string{"fsm/events/"}},
		},
		{
			name:  "a whole-bucket rule expires",
			rules: []fake.LifecycleRule{{ID: "all", ExpireDays: 365}},
			want:  found{misconfigured: everythingGuarded()},
		},
		{
			name:  "a rule inside a permanent prefix",
			rules: []fake.LifecycleRule{{ID: "old-runs", Prefix: "fsm/runs/01", ExpireDays: 365}},
			want:  found{misconfigured: []string{"fsm/runs/"}},
		},
		{
			name:  "a rule on the format record",
			rules: []fake.LifecycleRule{{ID: "format", Prefix: "fsm/format", ExpireDays: 1}},
			want:  found{misconfigured: []string{"fsm/format"}},
		},
		{
			name: "the configuration may not be read",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if isLifecycle(req) {
					return answered(http.StatusForbidden, "")
				}
				return resp
			},
			want: found{unanswered: []string{lifecycleRead}},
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
			want: found{unanswered: []string{lifecycleRead}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			s3.SetLifecycle(tc.rules...)

			d, here, _ := probeOver(t, storeOn(s3, &rewrite{next: http.DefaultTransport, bend: tc.bend}))
			d.lifecycleSpares(here)

			assertFound(t, d.last(t), tc.want)
		})
	}
}

func TestGuardedIsThePermanentPrefixesAndWhatOnlyTheArchiveCollects(t *testing.T) {
	t.Parallel()

	d := &driver{cfg: settingsFrom(func(string) string { return "" })}
	if got := d.guarded(); !slices.Equal(got, everythingGuarded()) {
		t.Fatalf("guarded is %q, want %q", got, everythingGuarded())
	}
}

// TestReduce pins what the probe keeps of a rule, in each shape S3 writes one.
func TestReduce(t *testing.T) {
	t.Parallel()

	expires := &types.LifecycleExpiration{Days: aws.Int32(30)}
	for _, tc := range []struct {
		name string
		rule types.LifecycleRule
		want lifecycleRule
	}{
		{
			name: "a prefix filter that expires current objects",
			rule: types.LifecycleRule{
				ID: aws.String("r"), Status: types.ExpirationStatusEnabled, Expiration: expires,
				Filter: &types.LifecycleRuleFilter{Prefix: aws.String("fsm/history/")},
			},
			want: lifecycleRule{ID: "r", Prefix: "fsm/history/", Enabled: true, Expires: true},
		},
		{
			name: "expiring old versions is expiring",
			rule: types.LifecycleRule{
				Status:                      types.ExpirationStatusEnabled,
				NoncurrentVersionExpiration: &types.NoncurrentVersionExpiration{NoncurrentDays: aws.Int32(1)},
				Filter:                      &types.LifecycleRuleFilter{Prefix: aws.String("fsm/runs/")},
			},
			want: lifecycleRule{Prefix: "fsm/runs/", Enabled: true, Expires: true},
		},
		{
			name: "a prefix inside an And filter",
			rule: types.LifecycleRule{
				Status: types.ExpirationStatusEnabled, Expiration: expires,
				Filter: &types.LifecycleRuleFilter{And: &types.LifecycleRuleAndOperator{Prefix: aws.String("fsm/events/")}},
			},
			want: lifecycleRule{Prefix: "fsm/events/", Enabled: true, Expires: true},
		},
		{
			name: "the legacy prefix with no filter",
			rule: types.LifecycleRule{Status: types.ExpirationStatusEnabled, Expiration: expires, Prefix: aws.String("fsm/nodes/")},
			want: lifecycleRule{Prefix: "fsm/nodes/", Enabled: true, Expires: true},
		},
		{
			name: "no prefix anywhere is the whole bucket",
			rule: types.LifecycleRule{Status: types.ExpirationStatusEnabled, Expiration: expires},
			want: lifecycleRule{Enabled: true, Expires: true},
		},
		{
			name: "a disabled rule",
			rule: types.LifecycleRule{Status: types.ExpirationStatusDisabled, Expiration: expires},
			want: lifecycleRule{Expires: true},
		},
		{
			name: "a rule that only transitions and aborts uploads",
			rule: types.LifecycleRule{
				Status:                         types.ExpirationStatusEnabled,
				Transitions:                    []types.Transition{{Days: aws.Int32(30)}},
				AbortIncompleteMultipartUpload: &types.AbortIncompleteMultipartUpload{DaysAfterInitiation: aws.Int32(7)},
			},
			want: lifecycleRule{Enabled: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := reduce(tc.rule); got != tc.want {
				t.Fatalf("reduce = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestExpiringCountsOnlyRulesThatDelete(t *testing.T) {
	t.Parallel()

	guarded := []string{"fsm/runs/", "fsm/format"}
	for _, tc := range []struct {
		name string
		rule lifecycleRule
		want []string
	}{
		{name: "enabled and expiring", rule: lifecycleRule{Prefix: "fsm/", Enabled: true, Expires: true}, want: guarded},
		{name: "disabled", rule: lifecycleRule{Prefix: "fsm/", Expires: true}},
		{name: "expires nothing", rule: lifecycleRule{Prefix: "fsm/", Enabled: true}},
		{name: "elsewhere", rule: lifecycleRule{Prefix: "fsm/history/", Enabled: true, Expires: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := abouts(expiring([]lifecycleRule{tc.rule}, guarded)); !slices.Equal(got, slices.Sorted(slices.Values(tc.want))) {
				t.Fatalf("the rule reaches %q, want %q", got, tc.want)
			}
		})
	}
}

func TestReaches(t *testing.T) {
	t.Parallel()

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
			t.Parallel()

			if got := reaches(tc.prefix, tc.guard); got != tc.want {
				t.Fatalf("reaches(%q, %q) = %t, want %t", tc.prefix, tc.guard, got, tc.want)
			}
		})
	}
}

// TestProtectionsAreAskedOfBothSides pins that a bucket is not approved on one region's word: the
// far side's answer is its own outcome, and that side needs the keys too.
func TestProtectionsAreAskedOfBothSides(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	protect(s3)
	far := storeOn(s3, http.DefaultTransport)
	delete(far.keys, workerKey)

	d, here, there := probeBetween(t, storeOn(s3, http.DefaultTransport), far)
	d.checkProtections(here, there)

	want := []struct {
		check   string
		verdict verdict
	}{
		{"worker delete denied one", passes}, {"revoked key refused one", passes}, {"lifecycle spares one", passes},
		{"worker delete denied two", unclear}, {"revoked key refused two", passes}, {"lifecycle spares two", passes},
	}
	if len(d.outcomes) != len(want) {
		t.Fatalf("%d outcomes, want %d: %v", len(d.outcomes), len(want), d.outcomes)
	}
	for i, o := range d.outcomes {
		if o.check != want[i].check || o.verdict != want[i].verdict || !o.routed {
			t.Errorf("outcome %d is %q %s routed=%t, want %q %s and counted (notes: %v)", i, o.check, o.verdict, o.routed, want[i].check, want[i].verdict, o.notes)
		}
	}
}

// TestProtectionsAreSkippedUnlessRequired pins the default: on today's format a worker deletes
// under runs/ as a matter of course, so the checks must not run, and the approval must say so.
func TestProtectionsAreSkippedUnlessRequired(t *testing.T) {
	t.Parallel()

	d, here, there := probeOver(t, storeWith(t, http.DefaultTransport))
	d.cfg.protections = protectionsSkipped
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

	d.cfg.protections = protectionsRequired
	if got := d.approval(); strings.Contains(got, "not checked") {
		t.Fatalf("the approval of a full run says something was not checked: %s", got)
	}
}

// TestSummaryKeepsTheThreeFailingVerdictsApart pins that each way of not passing withholds
// approval under its own name: a bucket that only needs configuring must not be reported as one
// the provider cannot serve, nor either of them as something the probe failed to measure.
func TestSummaryKeepsTheThreeFailingVerdictsApart(t *testing.T) {
	t.Parallel()

	// Spelt out, not taken from failing(): a verdict dropped from that list must fail here.
	all := []verdict{fails, misconfigured, unclear}
	for _, v := range all {
		t.Run(string(v), func(t *testing.T) {
			t.Parallel()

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
			t.Parallel()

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
	t.Parallel()

	var wrong, set, silent, all findings
	wrong.fault("k", "wrong")
	set.setting("k", "set")
	set.silence("k", "silent")
	silent.silence("k", "silent")
	all.fault("k", "wrong")
	all.setting("k", "set")
	all.silence("k", "silent")

	for _, tc := range []struct {
		name string
		f    findings
		want verdict
	}{
		{name: "nothing", want: passes},
		{name: "an unanswered request", f: silent, want: unclear},
		{name: "a setting and an unanswered request", f: set, want: misconfigured},
		{name: "a wrong answer among the rest", f: all, want: fails},
		{name: "a wrong answer alone", f: wrong, want: fails},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := tc.f.verdict(); got != tc.want {
				t.Fatalf("verdict %s, want %s", got, tc.want)
			}
		})
	}
	if got := all.notes(); !slices.Equal(got, []string{"wrong", "set", "silent"}) {
		t.Fatalf("notes %q, want the wrong answer first and the unanswered request last", got)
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
	t.Parallel()

	s3 := fake.NewS3(t)
	protect(s3)
	s3.SetLifecycle(fake.LifecycleRule{ID: "history", Prefix: "fsm/history/", ExpireDays: 30})
	transport := &unrouted{next: http.DefaultTransport}

	d, here, there := probeOver(t, storeOn(s3, transport))
	d.listAfterCreate(here, there, true)
	d.listAfterDelete(here, there, true)
	d.listOrder(here, there, true)
	d.listPagination(here, there, true)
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

// environment is a set of variables to read settings from, in place of the process's own.
func environment(vars map[string]string) environ {
	return func(name string) string { return vars[name] }
}

func TestSettingsDefaults(t *testing.T) {
	t.Parallel()

	cfg := settingsFrom(environment(nil))
	if err := cfg.validate(); err != nil {
		t.Fatalf("the default settings are refused: %v", err)
	}
	switch {
	case cfg.protections != protectionsSkipped:
		t.Fatalf("protections %q, want them skipped by default: today's format cannot pass them", cfg.protections)
	case cfg.keyPrefix != "fsm/":
		t.Fatalf("key prefix %q, want the store's own default", cfg.keyPrefix)
	case !slices.Equal(cfg.permanent, []string{"runs/", "runs-by-resource/", "runs-by-parent/", "nodes/"}):
		t.Fatalf("permanent prefixes %q", cfg.permanent)
	case !cfg.keys[workerKey].unset() || !cfg.keys[revokedKey].unset():
		t.Fatal("a key is set that the environment did not give")
	}
}

func TestSettingsReadTheKeysAndPrefixes(t *testing.T) {
	t.Parallel()

	cfg := settingsFrom(environment(map[string]string{
		"FSM_PROBE_PROTECTIONS":               "require",
		"FSM_PROBE_KEY_PREFIX":                "tenant",
		"FSM_PROBE_PERMANENT_PREFIXES":        "runs/,nodes/",
		"FSM_PROBE_WORKER_ACCESS_KEY_ID":      "worker-id",
		"FSM_PROBE_WORKER_SECRET_ACCESS_KEY":  "worker-secret",
		"FSM_PROBE_REVOKED_ACCESS_KEY_ID":     "revoked-id",
		"FSM_PROBE_REVOKED_SECRET_ACCESS_KEY": "revoked-secret",
	}))
	if err := cfg.validate(); err != nil {
		t.Fatalf("complete settings are refused: %v", err)
	}
	switch {
	case cfg.protections != protectionsRequired:
		t.Fatalf("protections %q", cfg.protections)
	case cfg.keyPrefix != "tenant/":
		t.Fatalf("key prefix %q, want it to end in a slash as the store's own keys do", cfg.keyPrefix)
	case !slices.Equal(cfg.permanent, []string{"runs/", "nodes/"}):
		t.Fatalf("permanent prefixes %q", cfg.permanent)
	case cfg.keys[workerKey] != keyPair{id: "worker-id", secret: "worker-secret"}:
		t.Fatal("the worker key was not read from its own variables")
	case cfg.keys[revokedKey] != keyPair{id: "revoked-id", secret: "revoked-secret"}:
		t.Fatal("the revoked key was not read from its own variables")
	}
}

func TestSettingsRefuseWhatWouldCheckLess(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		vars map[string]string
		says string
	}{
		{
			// A misspelt "require" that ran as "skip" would approve a bucket nobody checked.
			name: "a protections value that is neither",
			vars: map[string]string{"FSM_PROBE_PROTECTIONS": "required"},
			says: "FSM_PROBE_PROTECTIONS",
		},
		{
			name: "a single key among the prefixes",
			vars: map[string]string{"FSM_PROBE_PERMANENT_PREFIXES": "runs/,format"},
			says: `"format" is a key`,
		},
		{
			name: "a prefix list written with spaces",
			vars: map[string]string{"FSM_PROBE_PERMANENT_PREFIXES": "runs/, nodes/"},
			says: `" nodes/" contains a space`,
		},
		{
			// A key with half its pair would be dropped and surface later as "no key was given".
			name: "a worker key id with no secret",
			vars: map[string]string{"FSM_PROBE_WORKER_ACCESS_KEY_ID": "worker-id"},
			says: "the worker key is half set",
		},
		{
			name: "a revoked key secret with no id",
			vars: map[string]string{"FSM_PROBE_REVOKED_SECRET_ACCESS_KEY": "revoked-secret"},
			says: "the revoked key is half set",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := settingsFrom(environment(tc.vars)).validate()
			if err == nil {
				t.Fatal("the settings were accepted")
			}
			if !strings.Contains(err.Error(), tc.says) {
				t.Fatalf("the refusal does not say %q: %v", tc.says, err)
			}
			for _, value := range tc.vars {
				if strings.Contains(value, "secret") && strings.Contains(err.Error(), value) {
					t.Fatalf("the refusal quotes a credential: %v", err)
				}
			}
		})
	}
}

// TestStoreNamesAMissingKey: a side asked to act as a key it was not given must say so rather than
// fall back to the probe's own credentials, which are refused nothing.
func TestStoreNamesAMissingKey(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	s := &store{client: s3.Client(), bucket: s3.Bucket()}

	got := s.do(t.Context(), request{Op: "get", Key: "anything", As: workerKey})
	if got.OK || got.Status != 0 || !strings.Contains(got.Err, "no worker key") {
		t.Fatalf("answer %+v, want no answer naming the missing key", got)
	}
}
