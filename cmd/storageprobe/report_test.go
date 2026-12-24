package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// These tests run the probe against fake.S3 and build its reports from made-up outcomes. They
// prove that the report says what the run found and refuses what it must; they prove nothing
// about any bucket.

// fixedStart and fixedFinish are the clock a test's run starts and finishes by.
func fixedStart() time.Time {
	return time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
}

func fixedFinish() time.Time {
	return fixedStart().Add(90 * time.Second)
}

const testRevision = "0123456789abcdef0123456789abcdef01234567"

// builtIn is a side that knows what built it and what it was pointed at.
func builtIn(region string) identity {
	return identity{
		Identified: true,
		Instance:   "instance-" + region,
		Region:     region,
		Bucket:     "bucket",
		Endpoint:   "https://storage.example",
		Location:   "single",
		KeyPrefix:  "fsm/",
		Permanent:  permanentPrefixes(),
		Revision:   testRevision,
		Modified:   new(false),
		Keys: map[string]keyIdentity{
			probeKey:   identifyKey(ownID),
			workerKey:  identifyKey(workerID),
			revokedKey: identifyKey("tid_revokedREVOKEDrevoked"),
		},
	}
}

func knownSides() [2]identity {
	return [2]identity{builtIn("one"), builtIn("two")}
}

// approvable is a run with nothing against it, so that whatever a test then changes is what
// decides its result.
func approvable(t *testing.T) *driver {
	t.Helper()
	return &driver{
		peer:        &peer{},
		cfg:         settings{mode: "verify", region: "one", peerRegion: "two", reportPath: filepath.Join(t.TempDir(), "report.json")},
		id:          "run",
		eligibility: outcome{check: "bucket location type", routed: true, verdict: passes},
		outcomes:    []outcome{{check: "a", routed: true, verdict: passes}},
		sides:       knownSides(),
		now:         fixedFinish,
		started:     fixedStart(),
		out:         io.Discard,
	}
}

// TestUnidentifiedRunIsNotApproved: a result that cannot say what produced it, or that its two
// sides probed one thing, approves nothing. Each reason is its own inconclusive refusal, and the
// checks are still reported in full. The first row is the control.
func TestUnidentifiedRunIsNotApproved(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		alter func(sides *[2]identity)
		want  string
	}{
		{name: "both sides known and alike"},
		{name: "this side built by go run", alter: func(s *[2]identity) { s[0].Revision = unknown }, want: "the probe on one does not know the commit"},
		{name: "the far side built by go run", alter: func(s *[2]identity) { s[1].Revision = unknown }, want: "the probe on two does not know the commit"},
		{name: "a side with no revision at all", alter: func(s *[2]identity) { s[1].Revision = "" }, want: "the probe on two does not know the commit"},
		{name: "this side built from a modified checkout", alter: func(s *[2]identity) { s[0].Modified = new(true) }, want: "the probe on one was built from a checkout with uncommitted changes"},
		{name: "the far side built from a modified checkout", alter: func(s *[2]identity) { s[1].Modified = new(true) }, want: "the probe on two was built from a checkout with uncommitted changes"},
		{name: "two builds", alter: func(s *[2]identity) { s[1].Revision = strings.Repeat("f", 40) }, want: "the two sides are different builds"},
		{name: "two buckets", alter: func(s *[2]identity) { s[1].Bucket = "another" }, want: "the two sides are not pointed at one bucket"},
		{name: "no bucket named", alter: func(s *[2]identity) { s[0].Bucket, s[1].Bucket = "", "" }, want: "the two sides are not pointed at one bucket"},
		{name: "two key prefixes", alter: func(s *[2]identity) { s[1].KeyPrefix = "other/" }, want: "the two sides were given different key prefixes"},
		{name: "two permanent sets", alter: func(s *[2]identity) { s[1].Permanent = append(permanentPrefixes(), "extra/") }, want: "the two sides were given different permanent prefixes"},
		{name: "one region label", alter: func(s *[2]identity) { s[1].Region = "one" }, want: "both sides call themselves"},
		{name: "a side that never identified itself", alter: func(s *[2]identity) { s[1] = unidentifiedSide("two") }, want: "the probe on two never said what it is"},
		{name: "two probe keys", alter: func(s *[2]identity) { s[1].Keys[probeKey] = identifyKey("another") }, want: "the two sides did not use the same probe key"},
		{name: "two worker keys", alter: func(s *[2]identity) { s[1].Keys[workerKey] = identifyKey("another") }, want: "the two sides did not use the same worker key"},
		{name: "two revoked keys", alter: func(s *[2]identity) { s[1].Keys[revokedKey] = identifyKey("another") }, want: "the two sides did not use the same revoked key"},
		{name: "a worker key on one side only", alter: func(s *[2]identity) { s[1].Keys[workerKey] = keyIdentity{} }, want: "the two sides did not use the same worker key"},
		{name: "no probe key known", alter: func(s *[2]identity) { s[0].Keys[probeKey], s[1].Keys[probeKey] = keyIdentity{}, keyIdentity{} }, want: "neither side could say which access key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d := approvable(t)
			if tc.alter != nil {
				tc.alter(&d.sides)
			}
			err := d.summarize()
			report := d.document()
			if len(report.Checks) != len(d.outcomes) || report.Checks[0].Verdict != passes {
				t.Fatalf("the report holds checks %+v, want every outcome as it was", report.Checks)
			}

			if tc.want == "" {
				if err != nil || !report.ApprovesDeployment || report.Approves != approvesDeployment {
					t.Fatalf("the control was not approved: %v, report %q approves %q", err, report.Result, report.Approves)
				}
				return
			}
			if err == nil || report.ApprovesDeployment || report.Approves != approvesNothing || report.Result != resultRefused {
				t.Fatalf("the run was approved: error %v, report %q approves %q", err, report.Result, report.Approves)
			}
			if len(report.Refusals) != 1 {
				t.Fatalf("refusals are %q, want the one reason", report.Refusals)
			}
			refusal := report.Refusals[0]
			if !strings.Contains(refusal, tc.want) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("the refusal does not say %q: %s", tc.want, refusal)
			}
			if !strings.HasPrefix(refusal, string(unclear)+", "+unclear.meaning()) {
				t.Fatalf("the refusal is not inconclusive: %s", refusal)
			}
			for _, other := range []verdict{fails, misconfigured} {
				if strings.Contains(refusal, other.meaning()) {
					t.Fatalf("the refusal reads as %s: %s", other, refusal)
				}
			}
		})
	}
}

// TestEachSideIdentifiesItself: what the report says of a side is what that side said, and a side
// that does not say, or says it is somewhere else, is unknown rather than assumed.
func TestEachSideIdentifiesItself(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		far  func(*store)
		want string
	}{
		{name: "both say"},
		{name: "the far side is a build that does not say", far: func(s *store) { s.self = identity{} }, want: "the probe on two never said what it is"},
		{name: "the far side calls itself something else", far: func(s *store) { s.self.Region = "three" }, want: "the probe on three (expected two) does not know the commit"},
		{name: "the far side has another bucket", far: func(s *store) { s.self.Bucket = "another" }, want: "not pointed at one bucket"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			near, far := storeOn(s3, network(t)), storeOn(s3, network(t))
			near.self, far.self = builtIn("one"), builtIn("two")
			if tc.far != nil {
				tc.far(far)
			}
			d, here, there := probeBetween(t, near, far)
			d.sides = [2]identity{}
			d.checkLocation(here, there)

			got := strings.Join(unidentified(d.sides), "\n")
			if tc.want == "" {
				if got != "" || d.sides[0].Region != "one" || d.sides[1].Region != "two" || d.sides[1].Revision != testRevision {
					t.Fatalf("sides %+v, refusals %q", d.sides, got)
				}
				return
			}
			if !strings.Contains(got, tc.want) {
				t.Fatalf("refusals %q, want one saying %q", got, tc.want)
			}
		})
	}
}

// TestLocatedSidesApprove is the two sides telling the driver what they are when the bucket also
// says where it is, which the fake does not do unasked: the location is bent in, the identities
// are the sides' own, and together they leave nothing to refuse.
func TestLocatedSidesApprove(t *testing.T) {
	t.Parallel()

	located := &rewrite{next: network(t), intercept: func(req *http.Request) *http.Response {
		if !req.URL.Query().Has("location") {
			return nil
		}
		resp := answered(http.StatusOK, "")
		resp.Body = io.NopCloser(strings.NewReader(`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">single</LocationConstraint>`))
		return resp
	}}
	s3 := fake.NewS3(t)
	near, far := storeOn(s3, located), storeOn(s3, located)
	near.self, far.self = builtIn("one"), builtIn("two")
	d, here, there := probeBetween(t, near, far)
	d.sides = [2]identity{}
	d.checkLocation(here, there)

	if d.eligibility.verdict != passes {
		t.Fatalf("the location type is %s: %s", d.eligibility.verdict, d.eligibility.detail)
	}
	if why := unidentified(d.sides); len(why) > 0 || d.sides[1].Region != "two" || d.sides[1].Location != "single" || !d.sides[1].built() {
		t.Fatalf("sides %+v, refusals %q", d.sides, why)
	}
}

// TestSilentSideIsUnknown: a far side that answers without saying what it is, as a build from
// before the report does, is taken for nothing more than its name.
func TestSilentSideIsUnknown(t *testing.T) {
	t.Parallel()

	got := identified(side{name: "two"}, answer{OK: true, Location: "single"})
	if got.Region != "two" || got.Identified || got.built() || got.Bucket != unknown || got.Location != "single" {
		t.Fatalf("a side that did not identify itself is taken for %+v", got)
	}
	why := strings.Join(unidentified([2]identity{builtIn("one"), got}), "\n")
	if !strings.Contains(why, "the probe on two never said what it is") {
		t.Fatalf("refusals %q", why)
	}
}

// TestOnlyARequiredRunApprovesFormatTwo: a run that did not require the protections cannot say
// "storage format 2" as what it approves, however well it went, and says first what it leaves
// unestablished.
func TestOnlyARequiredRunApprovesFormatTwo(t *testing.T) {
	t.Parallel()

	for _, protections := range []string{"", "skip", "off"} {
		d := approvable(t)
		d.cfg.protections = protections
		report := d.document()
		if !report.ApprovesDeployment || report.Approves != approvesDeployment {
			t.Fatalf("protections %q: approves_deployment=%t approves %q", protections, report.ApprovesDeployment, report.Approves)
		}
		if !strings.Contains(report.DoesNotEstablish[0], "storage format 2 may be activated") {
			t.Fatalf("protections %q: the report does not open with what it leaves out: %q", protections, report.DoesNotEstablish)
		}
		var said struct {
			Approves string `json:"approves"`
		}
		if err := json.Unmarshal(marshalled(t, report), &said); err != nil || said.Approves == approvesFormat2 {
			t.Fatalf("protections %q: the written report approves %q (%v)", protections, said.Approves, err)
		}
	}

	// Required, and nothing run: every protection is unproven.
	d := approvable(t)
	d.cfg.protections = protectionsRequired
	report := d.document()
	if report.ApprovesDeployment || report.Approves != approvesNothing || len(report.Summary.Unproven) == 0 {
		t.Fatalf("a required run with no protection checked: approves_deployment=%t approves %q unproven %q", report.ApprovesDeployment, report.Approves, report.Summary.Unproven)
	}
	if !slices.Equal(report.Summary.Unproven, d.unproven()) || !containsAll(report.Refusals, report.Summary.Unproven) {
		t.Fatalf("the report's unproven %q are not the run's refusals %q", report.Summary.Unproven, report.Refusals)
	}
	if !strings.Contains(report.DoesNotEstablish[0], "the run was not approved") {
		t.Fatalf("a refused report does not open by saying so: %q", report.DoesNotEstablish)
	}
}

func containsAll(all, some []string) bool {
	for _, s := range some {
		if !slices.Contains(all, s) {
			return false
		}
	}
	return true
}

func marshalled(t *testing.T, report runReport) []byte {
	t.Helper()
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("failed to marshal the report: %v", err)
	}
	return data
}

// TestReportThatCannotBeWrittenFailsTheRun: an approval with no record is not one to act on.
func TestReportThatCannotBeWrittenFailsTheRun(t *testing.T) {
	t.Parallel()

	d := approvable(t)
	if err := d.conclude(); err != nil {
		t.Fatalf("the control run failed: %v", err)
	}
	var written runReport
	data, err := os.ReadFile(d.cfg.reportPath)
	if err != nil {
		t.Fatalf("the report was not written: %v", err)
	}
	if err := json.Unmarshal(data, &written); err != nil || written.Result != resultDeployment || written.Schema != reportSchema {
		t.Fatalf("the written report is %q schema %q (%v)", written.Result, written.Schema, err)
	}

	d = approvable(t)
	d.cfg.reportPath = filepath.Join(t.TempDir(), "missing", "report.json")
	err = d.conclude()
	if err == nil || !strings.Contains(err.Error(), "not recorded, so it approves nothing") {
		t.Fatalf("a run whose report could not be written returned %v", err)
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the error does not carry why: %v", err)
	}
}

// TestEveryApprovalNamesItsScope: a deployment approval cannot be taken for the activation of
// storage format 2 by any of what a reader or a script looks at first: the result, the booleans
// or the file's name. There is no unscoped "approved" to read.
func TestEveryApprovalNamesItsScope(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name                string
		run                 func(t *testing.T) *driver
		format2, deployment bool
		result, file        string
	}{
		{
			name:       "deployment only",
			run:        approvable,
			deployment: true,
			result:     "APPROVED: cross-region deployment only, not storage format 2",
			file:       "storageprobe-run.approved-deployment-only.json",
		},
		{
			name: "storage format 2",
			run: func(t *testing.T) *driver {
				d := approvable(t)
				d.cfg.protections = protectionsRequired
				for _, p := range protections() {
					for _, region := range []string{"one", "two"} {
						d.outcomes = append(d.outcomes, outcome{check: p.from(region), routed: true, verdict: passes, protection: true})
					}
				}
				return d
			},
			format2:    true,
			deployment: true,
			result:     "APPROVED: storage format 2",
			file:       "storageprobe-run.approved-format-2.json",
		},
		{
			name: "refused",
			run: func(t *testing.T) *driver {
				d := approvable(t)
				d.outcomes = append(d.outcomes, outcome{check: "b", routed: true, verdict: fails})
				return d
			},
			result: "NOT APPROVED",
			file:   "storageprobe-run.not-approved.json",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d := tc.run(t)
			d.cfg.reportPath = ""
			report := d.document()
			if got := d.reportPath(report.Approves); got != tc.file {
				t.Errorf("the report is named %s, want %s", got, tc.file)
			}

			var said map[string]any
			if err := json.Unmarshal(marshalled(t, report), &said); err != nil {
				t.Fatalf("the report does not parse: %v", err)
			}
			if said["result"] != tc.result || said["approves_format_2"] != tc.format2 || said["approves_deployment"] != tc.deployment {
				t.Errorf("result %q, approves_format_2 %v, approves_deployment %v; want %q, %t, %t",
					said["result"], said["approves_format_2"], said["approves_deployment"], tc.result, tc.format2, tc.deployment)
			}
			if unscoped, ok := said["approved"]; ok {
				t.Errorf("the report carries an approval with no scope: approved=%v", unscoped)
			}
		})
	}
}

// The credentials a redaction test configures. They are made up.
const (
	ownID        = "tid_ownOWNownOWNownOWN"
	ownSecret    = "tsec_ownSecret/ownSecret+ownSecret"
	workerID     = "tid_workerWORKERworker"
	workerSecret = "tsec_workerSecret/workerSecret+worker"
)

func credentialed(name string) string {
	return map[string]string{
		"AWS_ACCESS_KEY_ID":                  ownID,
		"AWS_SECRET_ACCESS_KEY":              ownSecret,
		"FSM_PROBE_WORKER_ACCESS_KEY_ID":     workerID,
		"FSM_PROBE_WORKER_SECRET_ACCESS_KEY": workerSecret,
		"FSM_PROBE_LABEL":                    "control with " + workerID + " revoked",
	}[name]
}

// TestNoCredentialReachesTheReport: a key id or secret arriving in an SDK error, a label, a
// detail, a note, a finding or a control is replaced before it is kept, printed or written.
func TestNoCredentialReachesTheReport(t *testing.T) {
	t.Parallel()

	// These settings would be refused for their label. It is redacted all the same.
	cfg := settingsFrom(credentialed)
	if strings.Contains(cfg.label, workerID) || !strings.Contains(cfg.label, redacted) {
		t.Fatalf("the label kept a key id: %q", cfg.label)
	}

	sdk := "operation error S3: PutObject, https response error StatusCode: 403, api error InvalidAccessKeyId: The key " + ownID + " signed with " + ownSecret + " is not valid"
	d := approvable(t)
	d.cfg.label, d.cfg.secrets = cfg.label, cfg.secrets

	var f findings
	f.silence("write", "%s", sdk)
	f.control("the worker key "+workerID+" works", false, "no answer: "+workerSecret)
	d.record(outcome{check: "b", routed: true, verdict: f.verdict(), detail: "saw " + sdk, notes: []string{"note " + workerSecret}, found: f})
	d.eligibility.detail = "location " + ownID

	if err := d.conclude(); err == nil {
		t.Fatal("a run with an unanswered check was approved")
	}
	data, err := os.ReadFile(d.cfg.reportPath)
	if err != nil {
		t.Fatalf("the report was not written: %v", err)
	}
	for _, secret := range []string{ownID, ownSecret, workerID, workerSecret} {
		if strings.Contains(string(data), secret) {
			t.Errorf("the report carries a credential, at %q", around(string(data), secret))
		}
		for _, o := range d.outcomes {
			kept := strings.Join(slices.Concat([]string{o.detail}, o.notes, o.found.notes()), "\n")
			if strings.Contains(kept, secret) {
				t.Errorf("an outcome kept a credential, at %q", around(kept, secret))
			}
		}
	}
	if !strings.Contains(string(data), redacted) {
		t.Error("the report does not show that anything was replaced")
	}

	// What a side answers its peer is cleaned before it leaves.
	failing := &rewrite{next: network(t), intercept: func(*http.Request) *http.Response {
		return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody, Status: ownSecret}
	}}
	s := storeOn(fake.NewS3(t), refusing{failing, errors.New("dial with " + ownSecret)})
	s.secrets = cfg.secrets
	got := s.do(t.Context(), request{Op: "get", Key: "anything"})
	if got.Err == "" || strings.Contains(got.Err, ownSecret) || !strings.Contains(got.Err, redacted) {
		t.Fatalf("a side's answer is %q, want an error with the secret replaced", got.Err)
	}
}

// refusing fails every request with an error of the test's choosing.
type refusing struct {
	http.RoundTripper
	err error
}

func (r refusing) RoundTrip(*http.Request) (*http.Response, error) { return nil, r.err }

// around is where in s a secret sits, without repeating the secret.
func around(s, secret string) string {
	at := strings.Index(s, secret)
	return s[max(0, at-40):at] + "<here>"
}

// TestLabelIsOneBoundedLine: a label names a run; it is not a place to put output.
func TestLabelIsOneBoundedLine(t *testing.T) {
	t.Parallel()

	for label, ok := range map[string]bool{
		"":                                true,
		"negative control: worker key":    true,
		strings.Repeat("a", labelLimit):   true,
		strings.Repeat("a", labelLimit+1): false,
		"two\nlines":                      false,
		"a\x1b[31mcolour":                 false,
	} {
		cfg := settingsFrom(func(name string) string {
			if name == "FSM_PROBE_LABEL" {
				return label
			}
			return ""
		})
		if err := cfg.validate(); (err == nil) != ok {
			t.Errorf("label %q: validate returned %v", label, err)
		}
	}
}

// TestReportOfARunAgainstTheFake runs the protections against the fake and reads the report: its
// times come from the run's one clock, its verdicts are the printed strings, each protection
// carries the controls that held, and an injected failure carries its numbers. It says what the
// harness records, not what any bucket does.
func TestReportOfARunAgainstTheFake(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	protect(s3)
	d, here, there := probeOver(t, storeOn(s3, network(t)))
	d.cfg.label = "against the fake"
	d.eligibility = outcome{check: "bucket location type", routed: true, verdict: passes, detail: "single"}
	d.counter(here, there, true, true)
	d.counter(here, there, false, false)
	runProtections(d, here, there)

	report := d.document()
	if again := d.document(); !reflect.DeepEqual(report, again) {
		t.Fatal("two reports of one run differ")
	}
	if report.Run.Started != "2026-03-04T05:06:07Z" || report.Run.Finished != "2026-03-04T05:07:37Z" {
		t.Errorf("the run is timed %s to %s, not by its clock", report.Run.Started, report.Run.Finished)
	}
	if report.Run.Label != "against the fake" || report.Run.Protections != protectionsRequired || report.Run.Rounds != 2 || report.Run.Burst != 3 || report.Run.KeyPrefix != "fsm/" {
		t.Errorf("the run is described as %+v", report.Run)
	}
	if len(report.Sides) != 2 || report.Sides[0].Revision != testRevision {
		t.Errorf("the sides are %+v", report.Sides)
	}
	if !report.ApprovesDeployment || report.Approves != approvesFormat2 || len(report.Refusals) != 0 || len(report.Summary.Unproven) != 0 {
		t.Fatalf("approves_deployment=%t approves %q refusals %q unproven %q", report.ApprovesDeployment, report.Approves, report.Refusals, report.Summary.Unproven)
	}
	if report.LocationType.Kind != kindEligibility || report.LocationType.Verdict != passes {
		t.Errorf("the location type is reported as %+v", report.LocationType)
	}

	kinds := map[string]int{}
	for _, check := range report.Checks {
		kinds[check.Kind]++
		if check.Counted != (check.Kind != kindControl) {
			t.Errorf("%s is a %s and counted=%t", check.Name, check.Kind, check.Counted)
		}
		if check.Meaning != check.Verdict.meaning() {
			t.Errorf("%s: verdict %s is explained as %q", check.Name, check.Verdict, check.Meaning)
		}
		if check.Kind != kindProtection {
			continue
		}
		// The revocation check has no control to record: nothing here can show that the revoked
		// key ever worked, and the report says so under does_not_establish.
		if revoked := strings.HasPrefix(check.Name, revocation().name); (len(check.Controls) == 0) != revoked {
			t.Errorf("%s records %d controls", check.Name, len(check.Controls))
		}
		for _, c := range check.Controls {
			if !c.Held || c.Name == "" {
				t.Errorf("%s: control %+v did not hold on a protected fake", check.Name, c)
			}
		}
	}
	// Each protection that rests on controls records every one of them, by name.
	for check, controls := range map[string][]string{
		prefixDeletes().name: {"the worker key writes and deletes beside the permanent prefixes", "the worker key lists under fsm/runs/"},
		keyDeletes().name:    {"the worker key reads fsm/format", "conditional-delete check passed from", "a rehearsal on the probe's own object was refused"},
		lifecycle().name:     {"the lifecycle configuration was read"},
	} {
		for _, region := range []string{"one", "two"} {
			at := slices.IndexFunc(report.Checks, func(c reportCheck) bool { return strings.HasPrefix(c.Name, check) && strings.HasSuffix(c.Name, region) })
			if at < 0 {
				t.Errorf("no %s check from %s in %v", check, region, kinds)
				continue
			}
			for _, want := range controls {
				if !slices.ContainsFunc(report.Checks[at].Controls, func(c control) bool { return strings.Contains(c.Name, want) }) {
					t.Errorf("%s records no control %q: %+v", report.Checks[at].Name, want, report.Checks[at].Controls)
				}
			}
		}
	}
	if want := 2 * len(protections()); kinds[kindProtection] != want || kinds[kindControl] != 1 {
		t.Errorf("kinds are %v, want %d protections and 1 control", kinds, want)
	}
	if got := report.Summary.Counted[passes]; got != len(report.Checks)-1 || report.Summary.Uncounted[passes] != 1 {
		t.Errorf("the summary counts %v and %v", report.Summary.Counted, report.Summary.Uncounted)
	}

	aborted := report.Checks[0]
	for _, name := range []string{"increments_sent_each_side", "acknowledged_first_side", "acknowledged_second_side", "abort_ms", "counter"} {
		if _, ok := aborted.Measures[name]; !ok {
			t.Errorf("%s does not record %s: %v", aborted.Name, name, aborted.Measures)
		}
	}
	if aborted.Measures["increments_sent_each_side"] != 3 {
		t.Errorf("%s sent %d increments a side", aborted.Name, aborted.Measures["increments_sent_each_side"])
	}

	var printed map[string]any
	if err := json.Unmarshal(marshalled(t, report), &printed); err != nil {
		t.Fatalf("the report does not parse: %v", err)
	}
	if got := printed["checks"].([]any)[0].(map[string]any)["verdict"]; got != string(passes) {
		t.Errorf("a passing verdict is written %q, not %q as printed", got, passes)
	}
}

// TestReportRecordsAControlThatDidNotHold: the controls are a record of what was tried, so one
// that failed is there beside the finding it produced.
func TestReportRecordsAControlThatDidNotHold(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	protect(s3)
	s3.Revoke(fakeWorker)
	d, here, _ := probeOver(t, storeOn(s3, network(t)))
	d.protect(prefixDeletes(), here)

	check := reported(d.last(t), d.last(t).kind())
	if check.Verdict == passes || len(check.Findings) == 0 {
		t.Fatalf("a revoked worker key passed: %+v", check)
	}
	if len(check.Controls) == 0 || check.Controls[0].Held || check.Controls[0].Saw == "" {
		t.Fatalf("the worker control is recorded as %+v", check.Controls)
	}
	for _, f := range check.Findings {
		if !slices.Contains([]string{classBroken, classMisconfigured, classUnanswered}, f.Class) || f.Text == "" {
			t.Errorf("finding %+v", f)
		}
	}
}

// TestEveryReportFieldIsDocumented holds the reference's schema section to the report: a field
// added here and not described there fails.
func TestEveryReportFieldIsDocumented(t *testing.T) {
	t.Parallel()

	doc, err := os.ReadFile(filepath.Join("..", "..", "docs", "rfc-object-storage-commit-and-discovery-reference.md"))
	if err != nil {
		t.Fatalf("failed to read the reference: %v", err)
	}
	_, section, found := strings.Cut(string(doc), "The probe report")
	if !found {
		t.Fatal("the reference has no section on the probe report")
	}
	// The table and not the prose, which may name a field without saying what it holds.
	var table string
	for line := range strings.Lines(section) {
		if strings.HasPrefix(line, "|") {
			table += line
		}
	}
	for _, field := range jsonFields(reflect.TypeFor[runReport](), map[reflect.Type]bool{}) {
		if !strings.Contains(table, "`"+field+"`") {
			t.Errorf("the reference's table does not describe the report field %q", field)
		}
	}
	for _, said := range []string{reportSchema, resultRefused, resultDeployment, resultFormat2, "approved-format-2", "approved-deployment-only", "not-approved", approvesNothing, approvesDeployment, approvesFormat2} {
		if !strings.Contains(section, said) {
			t.Errorf("the reference does not give the value %q", said)
		}
	}
}

func jsonFields(t reflect.Type, seen map[reflect.Type]bool) []string {
	for t.Kind() == reflect.Slice || t.Kind() == reflect.Pointer || t.Kind() == reflect.Map {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || seen[t] {
		return nil
	}
	seen[t] = true

	var fields []string
	for i := range t.NumField() {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		fields = append(fields, name)
		fields = append(fields, jsonFields(t.Field(i).Type, seen)...)
	}
	return fields
}

// TestDriveWritesTheReport runs the whole driver against the fake, as main does, and reads the
// file it leaves: each side as it described itself, every check, and a result that is the run's
// exit status. The fake cannot have a write interrupted, so the run is refused, and says so.
func TestDriveWritesTheReport(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	near, far := storeOn(s3, network(t)), storeOn(s3, network(t))
	near.self, far.self = builtIn("one"), builtIn("two")
	server := httptest.NewServer(handler(far))
	t.Cleanup(server.Close)

	cfg := settingsFrom(func(name string) string {
		return map[string]string{
			"FSM_PROBE_REGION":      "one",
			"FSM_PROBE_PEER_REGION": "two",
			"FSM_PROBE_PEER":        strings.TrimPrefix(server.URL, "http://"),
			"FSM_PROBE_ROUNDS":      "1",
			"FSM_PROBE_BURST":       "2",
			"FSM_PROBE_LABEL":       "the whole driver",
			"FSM_PROBE_REPORT":      filepath.Join(t.TempDir(), "report.json"),
		}[name]
	})
	if err := cfg.validate(); err != nil {
		t.Fatalf("the settings are refused: %v", err)
	}
	d := newDriver(t.Context(), near, cfg)
	d.out = io.Discard
	err := d.drive()

	data, readErr := os.ReadFile(cfg.reportPath)
	if readErr != nil {
		t.Fatalf("the run left no report (it returned %v): %v", err, readErr)
	}
	var report runReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("the report does not parse: %v", err)
	}
	if (err == nil) != report.ApprovesDeployment || (len(report.Refusals) == 0) != report.ApprovesDeployment {
		t.Fatalf("the run returned %v and its report says approves_deployment=%t with refusals %q", err, report.ApprovesDeployment, report.Refusals)
	}
	if report.ApprovesDeployment || report.Result != resultRefused || report.Approves != approvesNothing {
		t.Fatalf("a run against the fake reports %q, approves %q", report.Result, report.Approves)
	}
	if len(report.Sides) != 2 || report.Sides[0].Region != "one" || report.Sides[1].Region != "two" || report.Sides[1].Revision != testRevision {
		t.Fatalf("the sides are %+v", report.Sides)
	}
	if report.Run.Label != "the whole driver" || report.Run.Rounds != 1 || report.Run.Burst != 2 || report.Run.ID == "" {
		t.Errorf("the run is described as %+v", report.Run)
	}
	if len(report.Checks) < 10 {
		t.Errorf("the report holds %d checks", len(report.Checks))
	}
	started, _ := time.Parse(time.RFC3339, report.Run.Started)
	finished, _ := time.Parse(time.RFC3339, report.Run.Finished)
	if started.IsZero() || finished.Before(started) {
		t.Errorf("the run is timed %q to %q", report.Run.Started, report.Run.Finished)
	}
}

// TestEscapedCredentialIsRedacted: JSON writes some characters of a string as escapes, so a
// credential holding one is not in the written bytes as it was given. It is replaced all the
// same, in a field nothing cleaned on the way in, and what is written still parses.
func TestEscapedCredentialIsRedacted(t *testing.T) {
	t.Parallel()

	for _, secret := range []string{"tsec_a&b", "tsec_<a>", `tsec_a"b`, `tsec_a\b`, `"tsec_edge\`, "tsec_a\tb", "tsec_é\u2028", "bucket"} {
		d := approvable(t)
		d.cfg.secrets = redactor{secret}
		d.cfg.keyPrefix = "before " + secret + " after"
		if err := d.conclude(); err != nil {
			t.Fatalf("secret %q: the run failed: %v", secret, err)
		}
		data, err := os.ReadFile(d.cfg.reportPath)
		if err != nil {
			t.Fatalf("secret %q: the report was not written: %v", secret, err)
		}
		var report runReport
		if err := json.Unmarshal(data, &report); err != nil {
			t.Fatalf("secret %q: the report does not parse: %v", secret, err)
		}
		if want := "before " + redacted + " after"; report.Run.KeyPrefix != want {
			t.Errorf("secret %q: the key prefix is written %q, want %q", secret, report.Run.KeyPrefix, want)
		}
		if len(report.Sides) != 2 || report.Sides[0].Bucket == "" {
			t.Errorf("secret %q: redaction reached a field's name: %+v", secret, report.Sides)
		}
	}
}

// TestReportFingerprintsEachKey: a report says which access key each side used in each role, as
// the start of its id's SHA-256, taken from the credentials the clients sign with. The id is
// nowhere in it, nor is anything derived from a secret.
func TestReportFingerprintsEachKey(t *testing.T) {
	t.Parallel()

	as := func(id, secret string) *awss3.Client {
		return awss3.New(awss3.Options{Region: "auto", Credentials: credentials.NewStaticCredentialsProvider(id, secret, "")})
	}
	s := &store{client: as(ownID, ownSecret), keys: map[string]*awss3.Client{workerKey: as(workerID, workerSecret)}}
	ids := accessKeyIDs(s.credentials(t.Context()))

	cfg := settingsFrom(credentialed)
	d := approvable(t)
	d.cfg.secrets = cfg.secrets
	for i, region := range []string{"one", "two"} {
		cfg.region = region
		d.sides[i] = identityOf(cfg, "instance", "bucket", "endpoint", build{revision: testRevision}, ids)
	}
	if err := d.conclude(); err != nil {
		t.Fatalf("two sides with the same keys were refused: %v", err)
	}
	data, err := os.ReadFile(d.cfg.reportPath)
	if err != nil {
		t.Fatalf("the report was not written: %v", err)
	}
	var report runReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("the report does not parse: %v", err)
	}

	hash := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	}
	for _, side := range report.Sides {
		for role, id := range map[string]string{probeKey: ownID, workerKey: workerID} {
			if got := side.Keys[role]; !got.Given || got.Fingerprint != hash(id)[:16] {
				t.Errorf("%s: the %s key is reported as %+v, want the first 16 of %s", side.Region, role, got, hash(id))
			}
		}
		if got, ok := side.Keys[revokedKey]; !ok || got.Given || got.Fingerprint != "" {
			t.Errorf("%s: a revoked key nobody gave is reported as %+v", side.Region, got)
		}
	}
	for _, raw := range []string{ownID, workerID, ownSecret, workerSecret, hash(ownSecret)[:16], hash(workerSecret)[:16]} {
		if strings.Contains(string(data), raw) {
			t.Errorf("the report carries an id, a secret or a hash of one, at %q", around(string(data), raw))
		}
	}
}

// TestFingerprintMatchesTheDocumentedCommand runs the command the reference gives an operator.
func TestFingerprintMatchesTheDocumentedCommand(t *testing.T) {
	t.Parallel()

	doc, err := os.ReadFile(filepath.Join("..", "..", "docs", "rfc-object-storage-commit-and-discovery-reference.md"))
	if err != nil {
		t.Fatalf("failed to read the reference: %v", err)
	}
	if !strings.Contains(string(doc), fingerprintCommand) {
		t.Fatalf("the reference does not give the command %s", fingerprintCommand)
	}
	// A fixed answer, so the fingerprint cannot drift along with the code that computes it.
	if got := identifyKey("abc").Fingerprint; got != "ba7816bf8f01cfea" {
		t.Fatalf("the fingerprint of abc is %s, want the start of its SHA-256", got)
	}
	if _, err := exec.LookPath("sha256sum"); err != nil {
		t.Skip("sha256sum is not installed here")
	}
	command := exec.Command("sh", "-c", fingerprintCommand)
	command.Env = append(os.Environ(), "ACCESS_KEY_ID="+workerID)
	out, err := command.Output()
	if err != nil {
		t.Fatalf("the documented command failed: %v", err)
	}
	if got, want := strings.TrimSpace(string(out)), identifyKey(workerID).Fingerprint; got != want {
		t.Fatalf("the documented command prints %s, and the report says %s", got, want)
	}
}

// TestRunThatStopsLeavesAReport: a run that has a driver leaves a report however it ends. One
// whose peer never answers, answers something else, or goes away part-way is refused as
// inconclusive, with this side as it is and nothing made up about the other.
func TestRunThatStopsLeavesAReport(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		peer http.HandlerFunc // nil for one that is not there

		refusal string
		stopped bool
	}{
		{name: "nothing listens", refusal: "the run stopped before its checks: the peer in two at ", stopped: true},
		{
			name: "it cannot read the bucket",
			peer: func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(answer{Status: http.StatusForbidden})
			},
			refusal: "status 403",
			stopped: true,
		},
		{
			name: "it goes away once ready",
			peer: func() http.HandlerFunc {
				asked := make(chan struct{}, 1)
				return func(w http.ResponseWriter, _ *http.Request) {
					select {
					case asked <- struct{}{}:
						_ = json.NewEncoder(w).Encode(answer{Status: http.StatusNotFound})
					default:
						panic(http.ErrAbortHandler)
					}
				}
			}(),
			refusal: "the run stopped before its checks were done: the peer at ",
			stopped: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(tc.peer)
			t.Cleanup(server.Close)
			if tc.peer == nil {
				server.Close()
			}

			near := storeOn(fake.NewS3(t), network(t))
			near.self = builtIn("one")
			d := newDriver(t.Context(), near, settings{
				region: "one", peerRegion: "two", peer: strings.TrimPrefix(server.URL, "http://"),
				// No rounds: each would wait out the cap on a write appearing at a peer that is gone.
				mode: "verify", rounds: 0, burst: 1, lead: time.Millisecond, protections: protectionsRequired,
				keyPrefix: "fsm/", permanent: permanentPrefixes(),
				reportPath: filepath.Join(t.TempDir(), "report.json"),
			})
			var out bytes.Buffer
			d.out, d.patience = &out, 10*time.Millisecond

			if err := d.drive(); err == nil || !strings.Contains(err.Error(), tc.refusal) {
				t.Fatalf("the run returned %v, want a refusal saying %q", err, tc.refusal)
			}
			data, err := os.ReadFile(d.cfg.reportPath)
			if err != nil {
				t.Fatalf("the run left no report: %v", err)
			}
			var report runReport
			if err := json.Unmarshal(data, &report); err != nil {
				t.Fatalf("the report does not parse: %v", err)
			}
			if report.Result != resultRefused || report.ApprovesDeployment || report.ApprovesFormat2 {
				t.Errorf("the report says %q", report.Result)
			}
			if !slices.ContainsFunc(report.Refusals, func(why string) bool {
				return strings.Contains(why, tc.refusal) && strings.Contains(why, string(unclear)+", "+unclear.meaning())
			}) {
				t.Errorf("no inconclusive refusal says %q: %q", tc.refusal, report.Refusals)
			}
			if report.LocationType.Verdict != unclear {
				t.Errorf("the location type is %+v", report.LocationType)
			}
			if (len(report.Checks) == 0) != tc.stopped {
				t.Errorf("the report holds %d checks", len(report.Checks))
			}
			if here := report.Sides[0]; !here.Identified || here.Revision != testRevision || here.Bucket != "bucket" {
				t.Errorf("this side is reported as %+v", here)
			}
			want := unidentifiedSide("two")
			if !reflect.DeepEqual(report.Sides[1], want) || want.Bucket != "unknown" || want.Revision != "unknown" {
				t.Errorf("the far side is reported as %+v, want %+v", report.Sides[1], want)
			}
			if !bytes.Contains(data, []byte(`"modified": null`)) {
				t.Error("the far side's checkout is reported as clean or modified, and nobody knows which")
			}
			if strings.Contains(strings.ToLower(out.String()), "approved") && !strings.Contains(out.String(), resultRefused) {
				t.Errorf("the run printed an approval:\n%s", out.String())
			}
		})
	}
}

// watching is an output that notes whether the report existed when a line was printed.
type watching struct {
	bytes.Buffer
	report string
	early  []string
}

func (w *watching) Write(line []byte) (int, error) {
	if _, err := os.Stat(w.report); err != nil {
		w.early = append(w.early, string(line))
	}
	return w.Buffer.Write(line)
}

// TestNothingReadsAsApprovalBeforeTheReportIsStored: whatever is printed of a result that would
// approve comes after its report is on disk, and is never printed when it could not be stored.
func TestNothingReadsAsApprovalBeforeTheReportIsStored(t *testing.T) {
	t.Parallel()

	for _, protections := range []string{protectionsSkipped, protectionsRequired} {
		ready := func(path string) (*driver, *watching) {
			out := &watching{report: path}
			d := approvable(t)
			d.cfg.protections, d.cfg.reportPath, d.out = protections, path, out
			d.outcomes = nil
			d.record(outcome{check: "a", routed: true, verdict: passes, detail: "1/1"})
			for _, p := range protectionsFor(protections) {
				d.record(outcome{check: p.from("one"), routed: true, verdict: passes})
				d.record(outcome{check: p.from("two"), routed: true, verdict: passes})
			}
			return d, out
		}

		d, out := ready(filepath.Join(t.TempDir(), "report.json"))
		if err := d.conclude(); err != nil {
			t.Fatalf("%s: the control was refused: %v", protections, err)
		}
		if !readsAsApproval(out.String()) {
			t.Fatalf("%s: an approved run printed no approval:\n%s", protections, out.String())
		}
		if early := strings.Join(out.early, ""); early == "" || readsAsApproval(early) {
			t.Errorf("%s: before the report was stored the run printed:\n%s", protections, early)
		}

		d, out = ready(filepath.Join(t.TempDir(), "missing", "report.json"))
		if err := d.conclude(); err == nil {
			t.Fatalf("%s: a run whose report could not be written succeeded", protections)
		}
		if readsAsApproval(out.String()) {
			t.Errorf("%s: a run whose report could not be written printed:\n%s", protections, out.String())
		}
	}

	// A refused run whose report also fails gives both reasons.
	d := approvable(t)
	d.outcomes = []outcome{{check: "a", routed: true, verdict: fails}}
	d.cfg.reportPath = filepath.Join(t.TempDir(), "missing", "report.json")
	if err := d.conclude(); err == nil || !strings.Contains(err.Error(), "not recorded") || !strings.Contains(err.Error(), fails.meaning()) {
		t.Errorf("the run returned %v, want the write's failure and the refusal", err)
	}
}

func protectionsFor(setting string) []protection {
	if setting != protectionsRequired {
		return nil
	}
	return protections()
}

// readsAsApproval reports whether output says anything of the run as a whole that a reader could
// act on. A single check's PASS is not that.
func readsAsApproval(out string) bool {
	out = strings.ToLower(out)
	return strings.Contains(out, "approv") || strings.Contains(out, "checks passed") || strings.Contains(out, "report:")
}
