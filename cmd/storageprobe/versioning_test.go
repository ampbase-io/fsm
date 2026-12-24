package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

func readsVersioning(req *http.Request) bool {
	return req.URL.Query().Has("versioning")
}

// TestVersioningVerdict is the check on every answer a bucket may give. Only a document that says
// nothing of versioning passes, and one that could not be had is never taken for it.
func TestVersioningVerdict(t *testing.T) {
	t.Parallel()

	on := found{misconfigured: []string{versioningStatus}}
	unread := found{unanswered: []string{versioningRead}}
	const configured = `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`
	for _, tc := range []struct {
		name string

		// set is the bucket's own status. A code or a body is an answer in place of the bucket's.
		set  string
		code int
		body string

		want    found
		verdict verdict
		says    string
	}{
		{name: "never versioned", verdict: passes},
		{name: "never versioned, on Tigris", code: 200, body: `<VersioningConfiguration></VersioningConfiguration>`, verdict: passes},
		{name: "an empty status", code: 200, body: configured + `<Status></Status></VersioningConfiguration>`, verdict: passes},
		{name: "enabled", set: "Enabled", want: on, verdict: misconfigured, says: "Use a bucket without snapshots"},
		{name: "suspended", set: "Suspended", want: on, verdict: misconfigured, says: "never had versioning"},
		{name: "a status nobody defined", set: "Paused", want: found{unanswered: []string{versioningStatus}}, verdict: unclear, says: `"Paused"`},
		{name: "refused", code: 403, want: unread, verdict: unclear},
		{name: "not found", code: 404, want: unread, verdict: unclear},
		{name: "not implemented", code: 501, want: unread, verdict: unclear},
		{name: "not answered", code: 500, want: unread, verdict: unclear},
		{name: "a success with no body", code: 200, want: unread, verdict: unclear},
		{name: "a success nobody can read", code: 200, body: "garbage", want: unread, verdict: unclear},
		{name: "a success that is cut off", code: 200, body: configured + `<Status>Ena`, want: unread, verdict: unclear},
		{name: "a success that is another document", code: 200, body: `<Error><Code>InternalError</Code></Error>`, want: unread, verdict: unclear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			s3.SetVersioning(tc.set)
			w := &wire{next: network(t), status: tc.code, body: tc.body, picked: func(_ int64, req *http.Request) bool {
				if readsVersioning(req) && req.Header.Get("X-Tigris-Consistent") != "true" {
					t.Error("the versioning configuration was read without leader routing")
				}
				return tc.code != 0 && readsVersioning(req)
			}}
			d, here, there := probeOver(t, storeOn(s3, w))
			d.checkVersioning(here, there)

			if len(d.outcomes) != 2 || d.outcomes[0].check != "versioning off one" || d.outcomes[1].check != "versioning off two" {
				t.Fatalf("the outcomes are %+v, want one from each side", d.outcomes)
			}
			for _, o := range d.outcomes {
				assertFound(t, o, tc.want)
				if o.verdict != tc.verdict || !o.routed {
					t.Errorf("%s is %s routed=%t, want %s and counted", o.check, o.verdict, o.routed, tc.verdict)
				}
				if !strings.Contains(strings.Join(o.notes, "\n"), tc.says) {
					t.Errorf("%s says %q, want it to say %q", o.check, o.notes, tc.says)
				}
			}
		})
	}
}

// TestVersionedBucketIsRefusedInEveryMode takes whole runs over a bucket that passes everything
// else. The unversioned row of each mode is the control: the same run is approved.
func TestVersionedBucketIsRefusedInEveryMode(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"verify", "compare", "control"} {
		for _, tc := range []struct {
			name     string
			set      string
			nearOnly string // what this side is answered in place of the bucket's own document
			one, two verdict
		}{
			{name: "unversioned", one: passes, two: passes},
			{name: "enabled", set: "Enabled", one: misconfigured, two: misconfigured},
			{name: "enabled, and only the far side is told", set: "Enabled", nearOnly: `<VersioningConfiguration/>`, one: passes, two: misconfigured},
			{name: "only the far side can read it", nearOnly: "garbage", one: unclear, two: passes},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				t.Parallel()

				s3 := fake.NewS3(t)
				s3.SetVersioning(tc.set)
				near := storeOn(s3, &wire{next: eligible(network(t)), status: http.StatusOK, body: tc.nearOnly,
					picked: func(_ int64, req *http.Request) bool { return tc.nearOnly != "" && readsVersioning(req) }})
				far := storeOn(s3, eligible(network(t)))
				near.self, far.self = builtIn("one"), builtIn("two")
				server := httptest.NewServer(handler(far))
				t.Cleanup(server.Close)

				report, said := drivenWith(t, near, server, map[string]string{"FSM_PROBE_MODE": mode})

				for name, want := range map[string]verdict{"versioning off one": tc.one, "versioning off two": tc.two} {
					at := slices.IndexFunc(report.Checks, func(c reportCheck) bool { return c.Name == name })
					if at < 0 || report.Checks[at].Verdict != want || !report.Checks[at].Counted {
						t.Errorf("%s is not reported as %s and counted: %+v", name, want, report.Checks)
					}
				}
				if approve := tc.one == passes && tc.two == passes; report.ApprovesDeployment != approve {
					t.Fatalf("approves_deployment=%t, want %t: %q", report.ApprovesDeployment, approve, report.Refusals)
				}
				for _, v := range []verdict{tc.one, tc.two} {
					if v != passes && (len(report.Refusals) != 1 || !strings.Contains(report.Refusals[0], string(v)+", "+v.meaning())) {
						t.Errorf("the refusals are %q, want one, for %s", report.Refusals, v)
					}
				}
				if tc.set == "Enabled" && !strings.Contains(said, "storage never shrinks") {
					t.Error("the run does not say why the bucket is refused")
				}
			})
		}
	}
}
