package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// fill sets every string v holds, however deep, to text, every number and flag to something other
// than its zero, and gives every slice, map and pointer something to hold, so that a field added
// later is filled too.
func fill(v reflect.Value, text string) {
	switch v.Kind() {
	case reflect.String:
		v.SetString(text)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int64:
		v.SetInt(7)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), text)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(v.Index(0), text)
	case reflect.Map:
		value := reflect.New(v.Type().Elem()).Elem()
		fill(value, text)
		v.Set(reflect.MakeMap(v.Type()))
		v.SetMapIndex(reflect.ValueOf("role"), value)
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				fill(v.Field(i), text)
			}
		}
	}
}

// strings of v, each under the path of the field that holds it.
func stringsOf(v reflect.Value, at string, found map[string]string) {
	switch v.Kind() {
	case reflect.String:
		found[at] = v.String()
	case reflect.Pointer:
		stringsOf(v.Elem(), at, found)
	case reflect.Slice:
		for i := range v.Len() {
			stringsOf(v.Index(i), at+"[]", found)
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			stringsOf(v.MapIndex(key), at+"."+key.String(), found)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			stringsOf(v.Field(i), at+"."+v.Type().Field(i).Name, found)
		}
	}
}

// TestEveryFieldOfAnAnswerIsCleaned fills every field an answer has, and one added later, with a
// credential the answering side holds. None leaves with it, and all of it still arrives.
func TestEveryFieldOfAnAnswerIsCleaned(t *testing.T) {
	t.Parallel()

	var filled answer
	fill(reflect.ValueOf(&filled).Elem(), "before "+ownSecret+" after")
	filled.received = true

	cleaned := redactor(nil).with(ownSecret).cleanAnswer(filled)
	found := map[string]string{}
	stringsOf(reflect.ValueOf(cleaned), "answer", found)
	if len(found) < 15 {
		t.Fatalf("only %d fields were looked at: %v", len(found), found)
	}
	for at, got := range found {
		if want := "before " + redacted + " after"; got != want {
			t.Errorf("%s is %q, want %q", at, strings.ReplaceAll(got, ownSecret, "<the secret>"), want)
		}
	}
	var want answer
	fill(reflect.ValueOf(&want).Elem(), "before "+redacted+" after")
	want.received = true
	if !reflect.DeepEqual(cleaned, want) || cleaned.Silent*cleaned.Wrong*cleaned.Unfinished == 0 {
		t.Errorf("cleaning changed what is no text: %+v", cleaned)
	}
}

// TestPeerOnlyCredentialNeverLeaves is a peer whose key prefix holds a secret of its own, which
// the driver does not hold and so cannot recognise. It is in nothing the peer sends and in nothing
// the driver writes, prints or returns, and the run is refused for a field nobody can compare.
func TestPeerOnlyCredentialNeverLeaves(t *testing.T) {
	t.Parallel()

	const peerSecret = "tsec_peerOnly/peer+Only"
	for _, tc := range []struct {
		name  string
		alter func(cfg *settings)
		field string
	}{
		{name: "in its key prefix", alter: func(cfg *settings) { cfg.keyPrefix = "fsm-" + peerSecret + "/" }, field: "key_prefix"},
		{name: "in a permanent prefix", alter: func(cfg *settings) { cfg.permanent = append(cfg.permanent, peerSecret+"/") }, field: "permanent_prefixes"},
		{name: "in its region", alter: func(cfg *settings) { cfg.region = "two" + peerSecret }, field: "region"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			signing := aws.Config{
				Region:       "auto",
				BaseEndpoint: s3.Client().Options().BaseEndpoint,
				HTTPClient:   &http.Client{Transport: eligible(network(t))},
				Credentials:  credentials.NewStaticCredentialsProvider(ownID, ownSecret, ""),
			}
			near, far := storeFrom(t.Context(), signing, s3.Bucket(), nil), storeFrom(t.Context(), signing, s3.Bucket(), nil)
			near.introduce(t.Context(), settingsFrom(func(name string) string { return map[string]string{"FSM_PROBE_REGION": "one"}[name] }), "endpoint", build{revision: testRevision})

			cfg := settingsFrom(func(name string) string { return map[string]string{"FSM_PROBE_REGION": "two"}[name] })
			cfg.secrets = cfg.secrets.with(peerSecret)
			tc.alter(&cfg)
			far.introduce(t.Context(), cfg, "endpoint", build{revision: testRevision})

			// What crosses is looked at as it is sent, before the driver can have cleaned it.
			var crossed strings.Builder
			serving := handler(far)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				kept := httptest.NewRecorder()
				serving.ServeHTTP(kept, r)
				if strings.Contains(kept.Body.String(), `"identity"`) {
					crossed.Write(kept.Body.Bytes())
				}
				_, _ = io.Copy(w, kept.Body)
			}))
			t.Cleanup(server.Close)

			report, let := drivenWith(t, near, server, nil)
			for where, text := range map[string]string{"the peer's answers": crossed.String(), "the report, output or error": let} {
				if text == "" || strings.Contains(text, peerSecret) {
					t.Errorf("%s: the peer's secret is there, or nothing is: %q", where, around(text+peerSecret, peerSecret))
				}
			}
			want := "the probe on " + report.Sides[1].Region + " could not report its " + tc.field
			if report.ApprovesDeployment || !strings.Contains(strings.Join(report.Refusals, "\n"), want) {
				t.Errorf("refusals %q, want one saying %q", report.Refusals, want)
			}
		})
	}
}

// TestDriversCredentialFromThePeerWithholdsApproval is the reverse: the peer sends a credential
// only the driver knows, which only the driver can clean. The endpoint is compared to nothing, so
// the field having been redacted is all there is to refuse by.
func TestDriversCredentialFromThePeerWithholdsApproval(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	near, far := storeOn(s3, network(t)), storeOn(s3, network(t))
	near.self, far.self = builtIn("one"), builtIn("two")
	near.secrets = redactor(nil).with(workerSecret)
	far.self.Endpoint = "https://" + workerSecret

	report, let := drivenWith(t, near, swapping(t, func(request) http.Handler { return handler(far) }), nil)
	if strings.Contains(let, workerSecret) {
		t.Errorf("the driver's secret is in what it let out, at %q", around(let, workerSecret))
	}
	if !strings.Contains(strings.Join(report.Refusals, "\n"), "the probe on two could not report its endpoint") {
		t.Errorf("refusals %q, want one about the endpoint", report.Refusals)
	}
}

// TestRedactedFieldsAreNotAMatch: two sides whose prefixes were both redacted read alike and may
// have been anything.
func TestRedactedFieldsAreNotAMatch(t *testing.T) {
	t.Parallel()

	for field, alter := range map[string]func(*identity){
		"key_prefix":          func(i *identity) { i.KeyPrefix = redacted + "/" },
		"permanent_prefixes":  func(i *identity) { i.Permanent = append(permanentPrefixes(), redacted+"/") },
		"bucket":              func(i *identity) { i.Bucket = redacted },
		"endpoint":            func(i *identity) { i.Endpoint = "https://" + redacted },
		"location_constraint": func(i *identity) { i.Location = redacted },
	} {
		d := approvable(t)
		alter(&d.sides[0])
		alter(&d.sides[1])
		report := d.document()
		if report.ApprovesDeployment || len(report.Refusals) != 2 {
			t.Errorf("%s: approves_deployment=%t, refusals %q, want one for each side", field, report.ApprovesDeployment, report.Refusals)
			continue
		}
		for _, why := range report.Refusals {
			if !strings.Contains(why, "could not report its "+field) || !strings.Contains(why, unclear.meaning()) {
				t.Errorf("%s: refusal %q", field, why)
			}
		}
	}
}

// TestSettingHoldingACredentialIsRefused: every variable the probe reads, the credentials' own
// apart, is refused at the start when it holds one, by name and without its value. The variables
// are the ones that were read, so one added later is tried too.
func TestSettingHoldingACredentialIsRefused(t *testing.T) {
	t.Parallel()

	read := map[string]bool{}
	settingsFrom(func(name string) string { read[name] = true; return "" })
	for _, name := range []string{"FSM_PROBE_KEY_PREFIX", "FSM_PROBE_BUCKET", "FSM_PROBE_LABEL", "FSM_PROBE_REPORT", "FSM_PROBE_PROTECTIONS", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
		if !read[name] {
			t.Errorf("%s was not read, so it is not tried here", name)
		}
	}

	tried := 0
	for name := range read {
		if strings.Contains(name, "ACCESS_KEY") || strings.Contains(name, "TOKEN") {
			continue
		}
		tried++
		for how, value := range map[string]string{"as it is": ownSecret, "in a URL": url.QueryEscape(ownSecret), "worker's": workerSecret} {
			e := func(asked string) string {
				if asked == name {
					return "x" + value
				}
				return credentialed(strings.Replace(asked, "FSM_PROBE_LABEL", "", 1))
			}
			err := settingsFrom(e).validate()
			if err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), value) || strings.Contains(err.Error(), ownSecret) {
				t.Errorf("%s holding a secret (%s): validate returned an error naming it %t, quoting it %t", name, how, err != nil && strings.Contains(err.Error(), name), err != nil && strings.Contains(err.Error(), value))
			}
		}
	}
	if tried < 12 {
		t.Errorf("only %d variables were tried", tried)
	}

	// A credential that is not in the environment is known once its provider gave it.
	cfg := settingsFrom(func(name string) string { return map[string]string{"FSM_PROBE_KEY_PREFIX": "fsm-" + ownSecret}[name] })
	if err := cfg.validate(); err != nil {
		t.Fatalf("a prefix nobody knows to be a secret is refused: %v", err)
	}
	cfg.secrets = cfg.secrets.with(ownSecret)
	if err := cfg.exposed(); err == nil || !strings.Contains(err.Error(), "FSM_PROBE_KEY_PREFIX") || strings.Contains(err.Error(), ownSecret) {
		t.Errorf("once known, the prefix is not refused by name alone")
	}
}

// TestEndpointCarryingUserinfoIsRefused: a user and password in an endpoint are credentials the
// probe holds no copy of to redact by.
func TestEndpointCarryingUserinfoIsRefused(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
		for value, ok := range map[string]bool{
			"https://storage.example":              true,
			"https://someone:hush@storage.example": false,
			"https://someone@storage.example":      false,
			"https://someone:hu%zzsh@storage":      false,
		} {
			err := settingsFrom(func(asked string) string { return map[string]string{name: value}[asked] }).validate()
			if (err == nil) != ok || err != nil && (!strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "hu")) {
				t.Errorf("%s=%q: validate returned %v", name, value, err)
			}
		}
	}
}

// TestRedactorKnowsHowACredentialIsWritten: inside an error a credential may be escaped for the
// URL it was part of, or quoted.
func TestRedactorKnowsHowACredentialIsWritten(t *testing.T) {
	t.Parallel()

	const secret = `ab/cd+ef"gh`
	r := redactor(nil).with(secret)
	quoted, _ := json.Marshal(secret)
	for _, written := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret), (&url.URL{Path: "/" + secret}).EscapedPath(), "ab/cd%2Bef%22gh", string(quoted)} {
		if got := r.clean("x" + written + "x"); strings.Contains(got, "cd") {
			t.Errorf("%q is left as %q", written, got)
		}
	}
}

// TestWhatTheDriverSaysIsCleaned: a line printed and the error returned pass the same redactor as
// the report, whatever they were made from.
func TestWhatTheDriverSaysIsCleaned(t *testing.T) {
	t.Parallel()

	d := approvable(t)
	var out strings.Builder
	d.out, d.cfg.secrets = &out, redactor(nil).with(ownSecret)
	d.eligibility.verdict, d.eligibility.detail = unclear, "saw "+ownSecret
	d.say("a line with %s", ownSecret)
	err := d.conclude()
	if err == nil || strings.Contains(err.Error(), ownSecret) || !strings.Contains(err.Error(), redacted) {
		t.Errorf("the run returned an error carrying the secret, or none: %t", err != nil)
	}
	if strings.Contains(out.String(), ownSecret) || !strings.Contains(out.String(), "a line with "+redacted) {
		t.Errorf("the output carries the secret, at %q", around(out.String()+ownSecret, ownSecret))
	}

	d.cfg.reportPath = t.TempDir() + "/missing-" + ownSecret + "/report.json"
	if err := d.conclude(); err == nil || strings.Contains(err.Error(), ownSecret) {
		t.Error("the error of a report that could not be written carries the secret, or there is none")
	}
}
