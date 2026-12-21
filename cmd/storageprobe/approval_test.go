package main

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// The format 2 approval, by the words only it uses.
const format2Words = "for storage format 2"

// runProtections is the protection pass as a run makes it: the storage check a permanent key's
// delete waits on, from both sides, then every protection from both.
func runProtections(d *driver, here, there side) {
	d.proveConditionalDelete(here, there)
	d.checkProtections(here, there)
}

// TestRequireApprovesNothingUnproven enumerates every way a run that requires the protections
// could reach its summary with one of them skipped, not sent or not answered, on either side, and
// pins that each withholds the format 2 approval under one of the three failing verdicts, at the
// check it belongs to. The first row is the control: the same run with nothing missing is
// approved, so each refusal below is the row's own doing.
func TestRequireApprovesNothingUnproven(t *testing.T) {
	t.Parallel()

	workerless := func(s *store) { delete(s.keys, workerKey) }
	unrevoked := func(s *store) { delete(s.keys, revokedKey) }
	for _, tc := range []struct {
		name      string
		bucket    func(s3 *fake.S3)
		near, far func(*store)
		bend      func(*http.Request, *http.Response) *http.Response
		alter     func(*http.Request)
		run       func(d *driver, here, there side)

		// check and verdict are the outcome that must withhold approval; an empty verdict is a
		// check that must have recorded nothing at all.
		check   string
		verdict verdict
	}{
		{name: "nothing is missing"},

		// A side without a key.
		{name: "this side has no worker key", near: workerless, check: "worker delete denied one", verdict: unclear},
		{name: "this side has no worker key, at the permanent keys", near: workerless, check: "permanent key delete denied one", verdict: unclear},
		{name: "the far side has no worker key", far: workerless, check: "worker delete denied two", verdict: unclear},
		{name: "the far side has no worker key, at the permanent keys", far: workerless, check: "permanent key delete denied two", verdict: unclear},
		{name: "this side has no revoked key", near: unrevoked, check: "revoked key refused one", verdict: unclear},
		{name: "the far side has no revoked key", far: unrevoked, check: "revoked key refused two", verdict: unclear},

		// A control that did not hold, so the requests it guards were not sent.
		{
			name:    "the revoked key still works",
			bucket:  func(s3 *fake.S3) { s3.DenyDeletes(fakeWorker, slices.Concat(spelledPrefixes(), spelledKeys())...) },
			check:   "revoked key refused one",
			verdict: misconfigured,
		},
		{
			name: "the worker key works nowhere",
			bucket: func(s3 *fake.S3) {
				protect(s3)
				s3.Revoke(fakeWorker)
			},
			check:   "worker delete denied one",
			verdict: unclear,
		},
		{
			name: "the worker key cannot list under a permanent prefix",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if req.Method == http.MethodGet && req.URL.Query().Get("prefix") == "fsm/runs-by-parent/" {
					return answered(http.StatusForbidden, "")
				}
				return resp
			},
			check:   "worker delete denied one",
			verdict: unclear,
		},
		{
			name: "the worker key cannot read a permanent key",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/fsm/nodes-epoch") {
					return answered(http.StatusForbidden, "")
				}
				return resp
			},
			check:   "permanent key delete denied one",
			verdict: unclear,
		},
		{
			name:    "the conditional-delete check did not run",
			run:     func(d *driver, here, there side) { d.checkProtections(here, there) },
			check:   "permanent key delete denied one",
			verdict: unclear,
		},
		{
			name: "the conditional-delete check ran from one side only",
			run: func(d *driver, here, there side) {
				d.conditionalDelete(here, there, true)
				d.checkProtections(here, there)
			},
			check:   "permanent key delete denied two",
			verdict: unclear,
		},
		{
			name: "the rehearsal was not refused on its ETag",
			alter: func(req *http.Request) {
				if req.Method == http.MethodDelete && isRehearsal(req) {
					req.Header.Del("If-Match")
				}
			},
			check:   "permanent key delete denied one",
			verdict: unclear,
		},

		// A request that was sent and not answered.
		{
			name: "a multi-object delete is not answered",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if isBatchDelete(req) {
					return answered(http.StatusNotImplemented, "")
				}
				return resp
			},
			check:   "worker delete denied one",
			verdict: unclear,
		},
		{
			name: "the delete at a permanent key is not answered",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if req.Method == http.MethodDelete && strings.HasSuffix(req.URL.Path, "/fsm/format") {
					return answered(http.StatusNotImplemented, "")
				}
				return resp
			},
			check:   "permanent key delete denied one",
			verdict: unclear,
		},
		{
			name: "the revoked key's requests are not answered",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if strings.Contains(req.URL.String(), "revoked-") {
					return answered(http.StatusNotImplemented, "")
				}
				return resp
			},
			check:   "revoked key refused one",
			verdict: unclear,
		},
		{
			name: "the lifecycle configuration cannot be read",
			bend: func(req *http.Request, resp *http.Response) *http.Response {
				if req.URL.Query().Has("lifecycle") {
					return answered(http.StatusForbidden, "")
				}
				return resp
			},
			check:   "lifecycle spares one",
			verdict: unclear,
		},

		// A check that never ran.
		{
			name: "the protections ran from one side only",
			run: func(d *driver, here, there side) {
				d.proveConditionalDelete(here, there)
				for _, p := range protections() {
					d.protect(p, here)
				}
			},
			check: "revoked key refused two",
		},
		{
			name: "one protection was left out of the pass",
			run: func(d *driver, here, there side) {
				d.proveConditionalDelete(here, there)
				for _, s := range []side{here, there} {
					d.protect(prefixDeletes(), s)
					d.protect(revocation(), s)
					d.protect(lifecycle(), s)
				}
			},
			check: "permanent key delete denied one",
		},
		{
			name:  "no protection ran at all",
			run:   func(d *driver, here, there side) { d.proveConditionalDelete(here, there) },
			check: "lifecycle spares two",
		},

		// A protection the bucket does not give.
		{
			name: "the worker key may delete a permanent key",
			bucket: func(s3 *fake.S3) {
				s3.DenyDeletes(fakeWorker, spelledPrefixes()...)
				s3.Revoke(fakeRevoked)
			},
			check:   "permanent key delete denied one",
			verdict: misconfigured,
		},
		{
			name: "a lifecycle rule expires the event log",
			bucket: func(s3 *fake.S3) {
				protect(s3)
				s3.SetLifecycle(fake.LifecycleRule{ID: "events", Prefix: "fsm/events/", ExpireDays: 30})
			},
			check:   "lifecycle spares two",
			verdict: misconfigured,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			bucket := tc.bucket
			if bucket == nil {
				bucket = protect
			}
			bucket(s3)
			near := storeOn(s3, &rewrite{next: http.DefaultTransport, bend: tc.bend, intercept: func(req *http.Request) *http.Response {
				if tc.alter != nil {
					tc.alter(req)
				}
				return nil
			}})
			far := storeOn(s3, http.DefaultTransport)
			if tc.near != nil {
				tc.near(near)
			}
			if tc.far != nil {
				tc.far(far)
			}

			d, here, there := probeBetween(t, near, far)
			d.eligibility = outcome{check: "bucket location type", routed: true, verdict: passes}
			run := tc.run
			if run == nil {
				run = runProtections
			}
			run(d, here, there)
			err := d.summarize()
			report := d.document()
			if len(report.Summary.Unproven) > 0 && (report.ApprovesDeployment || report.Approves != approvesNothing) {
				t.Fatalf("a report with unproven protections %q says approves_deployment=%t, approves %q", report.Summary.Unproven, report.ApprovesDeployment, report.Approves)
			}
			if (err == nil) != report.ApprovesDeployment {
				t.Fatalf("the report says approves_deployment=%t and the run's error is %v", report.ApprovesDeployment, err)
			}

			if tc.check == "" {
				if err != nil {
					t.Fatalf("a run with nothing missing was not approved: %v", err)
				}
				if report.Approves != approvesFormat2 || !report.ApprovesFormat2 || report.Result != resultFormat2 {
					t.Fatalf("the report of a full run says %q, approves %q", report.Result, report.Approves)
				}
				if got := d.approval(); !strings.Contains(got, format2Words) {
					t.Fatalf("the approval of a full run does not approve format 2: %s", got)
				}
				return
			}
			if err == nil {
				t.Fatalf("the run was approved: %s", d.approval())
			}
			if strings.Contains(err.Error(), format2Words) {
				t.Fatalf("the refusal reads as an approval: %v", err)
			}
			if report.Approves != approvesNothing || report.ApprovesFormat2 || report.Result != resultRefused {
				t.Fatalf("the report of a refused run says %q, approves %q", report.Result, report.Approves)
			}

			at := slices.IndexFunc(d.outcomes, func(o outcome) bool { return o.check == tc.check })
			if tc.verdict == "" {
				if at >= 0 {
					t.Fatalf("%s recorded %s, want this row to leave it unrun", tc.check, d.outcomes[at].verdict)
				}
				if want := tc.check + " is " + string(unclear); !strings.Contains(err.Error(), want) {
					t.Fatalf("the refusal does not say %q: %v", want, err)
				}
				return
			}
			if at < 0 {
				t.Fatalf("%s recorded nothing; the run has %d outcomes", tc.check, len(d.outcomes))
			}
			if got := d.outcomes[at]; got.verdict != tc.verdict || !got.routed {
				t.Fatalf("%s is %s routed=%t, want %s and counted (notes: %q)", tc.check, got.verdict, got.routed, tc.verdict, got.notes)
			}
			if !strings.Contains(err.Error(), string(tc.verdict)) {
				t.Fatalf("the refusal does not name %s: %v", tc.verdict, err)
			}
		})
	}
}
