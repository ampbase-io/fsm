package main

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"
)

// reportSchema names the report's shape. A change that removes or renames a field changes it.
const reportSchema = "fsm.storageprobe.report/v1"

// What a report's result may be. A report is written for every run, so the first thing it says
// is which of these it is. An approval always names its scope: a bucket approved for deployment
// is not one approved to activate storage format 2, and no reader should need a second field to
// see which they hold.
const (
	resultRefused    = "NOT APPROVED"
	resultDeployment = "APPROVED: cross-region deployment only, not storage format 2"
	resultFormat2    = "APPROVED: storage format 2"
)

// What a run may approve. Only the last is an approval to activate storage format 2: a run that
// did not require the protections, or did not prove every one of them, never says it.
const (
	approvesNothing    = "nothing"
	approvesDeployment = "cross-region deployment on today's storage format"
	approvesFormat2    = "storage format 2"
)

// The kinds of check a report holds. Only a counted check decides the result.
const (
	kindEligibility  = "eligibility"
	kindVerification = "verification"
	kindControl      = "control"
	kindProtection   = "protection"
)

// unknown is what is reported for anything that could not be learned: a build with no recorded
// commit, or whatever a side that never identified itself would have said.
const unknown = "unknown"

// build is what the toolchain recorded about the binary.
type build struct {
	revision string
	at       string
	modified bool
	goes     string
}

// buildInfo reads the commit the binary was built from. `go build` in a checkout records it;
// `go run` and a build with -buildvcs=false record none, and it comes back unknown.
func buildInfo() build {
	b := build{revision: unknown}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return b
	}
	b.goes = info.GoVersion
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			b.revision = setting.Value
		case "vcs.time":
			b.at = setting.Value
		case "vcs.modified":
			b.modified = setting.Value == "true"
		}
	}
	return b
}

// identity is what one side of a run is: where it runs, what it was pointed at and what built it.
// The driver asks the far side for its own, so a report never states for one side what only the
// other knows. Identified is false for a side that never said, and then only its region, which
// the driver was told, is a value. Instance is the one process that said it.
type identity struct {
	Identified   bool                   `json:"identified"`
	Instance     string                 `json:"instance"`
	Region       string                 `json:"region"`
	Bucket       string                 `json:"bucket"`
	Endpoint     string                 `json:"endpoint"`
	Location     string                 `json:"location_constraint"`
	KeyPrefix    string                 `json:"key_prefix"`
	Permanent    []string               `json:"permanent_prefixes"`
	Revision     string                 `json:"revision"`
	RevisionTime string                 `json:"revision_time,omitempty"`
	Modified     *bool                  `json:"modified"`
	Go           string                 `json:"go,omitempty"`
	Keys         map[string]keyIdentity `json:"keys"`
}

// unidentifiedSide is a side known only by the region the driver was told it is in.
func unidentifiedSide(region string) identity {
	return identity{
		Region:    region,
		Bucket:    unknown,
		Endpoint:  unknown,
		Location:  unknown,
		KeyPrefix: unknown,
		Revision:  unknown,
	}
}

// built reports whether the side knows the commit it was built from.
func (i identity) built() bool {
	return i.Revision != "" && i.Revision != unknown
}

// hidden is each field something was redacted from, by its name in the report. What it said is
// gone, and two sides whose fields both lost something read alike whether or not they were.
func (i identity) hidden() []string {
	var fields map[string]any
	document, err := json.Marshal(i)
	if err = errors.Join(err, json.Unmarshal(document, &fields)); err != nil {
		return []string{"identity"}
	}
	var names []string
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if strings.Contains(fmt.Sprint(fields[name]), redacted) {
			names = append(names, name)
		}
	}
	return names
}

// keyIdentity says which access key a side signs with in one role, without giving its id.
type keyIdentity struct {
	Given       bool   `json:"given"`
	Fingerprint string `json:"access_key_id_sha256_prefix,omitempty"`
}

// fingerprintLength is how much of the hash is kept, in hex digits. 64 bits is far more than it
// takes to tell apart every key an operator will ever issue, and short enough to compare by eye.
const fingerprintLength = 16

// fingerprintCommand is how an operator recomputes a fingerprint from an id they hold. The
// reference documents it, and a test runs it.
const fingerprintCommand = `printf %s "$ACCESS_KEY_ID" | sha256sum | cut -c1-16`

// identifyKey fingerprints an access key id, so that a report can be matched to the key a store
// is later given. An id is an identifier and not a secret; nothing is ever derived from a secret.
func identifyKey(id string) keyIdentity {
	if id == "" {
		return keyIdentity{}
	}
	sum := sha256.Sum256([]byte(id))
	return keyIdentity{Given: true, Fingerprint: hex.EncodeToString(sum[:])[:fingerprintLength]}
}

func (k keyIdentity) String() string {
	if !k.Given {
		return "none"
	}
	return k.Fingerprint
}

// keyRoles is every credential a side may hold: the probe's own, and those a request may ask it
// to act as.
func keyRoles() []string {
	return []string{probeKey, workerKey, revokedKey}
}

// identityOf describes this side. ids is the access key id it signs with in each role.
func identityOf(cfg settings, instance, bucket, endpoint string, b build, ids map[string]string) identity {
	keys := map[string]keyIdentity{}
	for _, role := range keyRoles() {
		keys[role] = identifyKey(ids[role])
	}
	return identity{
		Identified:   true,
		Instance:     instance,
		Region:       cfg.region,
		Bucket:       bucket,
		Endpoint:     endpoint,
		KeyPrefix:    cfg.keyPrefix,
		Permanent:    cfg.permanent,
		Revision:     b.revision,
		RevisionTime: b.at,
		Modified:     &b.modified,
		Go:           b.goes,
		Keys:         keys,
	}
}

// unidentified is one reason for each thing about the two sides that leaves a result without
// something it rests on: a build nobody can name, two builds, or two sides that were not pointed
// at the same thing. Each withholds approval as inconclusive. The checks still ran and are
// reported; what cannot be said is what produced them, or that both sides produced them about
// one bucket.
func unidentified(sides [2]identity) []string {
	var why []string
	refuse := func(format string, args ...any) {
		why = append(why, inconclusive(format, args...))
	}
	for _, side := range sides {
		switch {
		case !side.Identified:
			refuse("the probe on %s never said what it is, so its build, bucket and keys are unknown", side.Region)
		case !side.built():
			refuse("the probe on %s does not know the commit it was built from: build it with `go build` in a checkout, since `go run` records none", side.Region)
		case side.Modified == nil || *side.Modified:
			refuse("the probe on %s was built from a checkout with uncommitted changes, so its commit %s does not say what ran", side.Region, side.Revision)
		}
	}
	for _, side := range sides {
		if hidden := side.hidden(); len(hidden) > 0 {
			refuse("the probe on %s could not report its %s: it holds a credential, so nothing can be compared to it", side.Region, strings.Join(hidden, ", "))
		}
	}
	here, there := sides[0], sides[1]
	if !here.Identified || !there.Identified {
		return why // there is nothing to compare
	}
	if here.Region == there.Region {
		refuse("both sides call themselves %q, so the report cannot say which region answered what", here.Region)
	}
	if here.built() && there.built() && here.Revision != there.Revision {
		refuse("the two sides are different builds, %s on %s and %s on %s", here.Revision, here.Region, there.Revision, there.Region)
	}
	if here.Bucket == "" || here.Bucket != there.Bucket {
		refuse("the two sides are not pointed at one bucket: %q on %s and %q on %s", here.Bucket, here.Region, there.Bucket, there.Region)
	}
	if here.KeyPrefix != there.KeyPrefix {
		refuse("the two sides were given different key prefixes, %q on %s and %q on %s", here.KeyPrefix, here.Region, there.KeyPrefix, there.Region)
	}
	if !sameSet(here.Permanent, there.Permanent) {
		refuse("the two sides were given different permanent prefixes, %q on %s and %q on %s", here.Permanent, here.Region, there.Permanent, there.Region)
	}
	for _, role := range keyRoles() {
		if a, b := here.Keys[role], there.Keys[role]; a != b {
			refuse("the two sides did not use the same %s key, %s on %s and %s on %s by fingerprint, so what one was allowed says nothing of the other's", role, a, here.Region, b, there.Region)
		}
	}
	if here.Keys[probeKey] == there.Keys[probeKey] && !here.Keys[probeKey].Given {
		refuse("neither side could say which access key the probe itself signs with")
	}
	return why
}

func sameSet(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// redacted stands in for a credential wherever one would have been printed or written.
const redacted = "[redacted]"

// redactor is every credential this side holds. Nothing the probe prints or writes is meant to
// carry one; this is the guard for a string that arrives carrying one anyway, such as an error
// from the SDK or a label an operator pasted into.
type redactor []string

// secretsFrom gathers every access key id and secret the environment gives: the probe's own, and
// the worker's and the revoked key's.
func secretsFrom(e environ, keys map[string]keyPair) redactor {
	held := []string{e("AWS_ACCESS_KEY_ID"), e("AWS_SECRET_ACCESS_KEY"), e("AWS_SESSION_TOKEN")}
	for _, pair := range keys {
		held = append(held, pair.id, pair.secret)
	}
	return redactor(nil).with(held...)
}

// with is the redactor holding these credentials too, in every way one may be written, longest
// first, so that one containing another is replaced whole.
func (r redactor) with(more ...string) redactor {
	held := slices.Clone(r)
	for _, secret := range more {
		if secret != "" {
			held = append(held, spellings(secret)...)
		}
	}
	slices.SortFunc(held, func(a, b string) int {
		return cmp.Or(len(b)-len(a), strings.Compare(a, b))
	})
	return slices.Compact(held)
}

// spellings is how a credential may appear in text made from it: as it is, escaped for the part of
// a URL it was put in, with or without its slashes, or quoted.
func spellings(secret string) []string {
	spelt := []string{secret, strings.Trim(strconv.Quote(secret), `"`)}
	if quoted, err := json.Marshal(secret); err == nil {
		spelt = append(spelt, strings.Trim(string(quoted), `"`))
	}
	for _, escaped := range []string{url.PathEscape(secret), url.QueryEscape(secret)} {
		spelt = append(spelt, escaped, strings.ReplaceAll(escaped, "%2F", "/"))
	}
	return spelt
}

func (r redactor) clean(s string) string {
	for _, secret := range r {
		s = strings.ReplaceAll(s, secret, redacted)
	}
	return s
}

func (r redactor) cleanAll(lines []string) []string {
	for i, line := range lines {
		lines[i] = r.clean(line)
	}
	return lines
}

// cleanJSON cleans every string value of a document encoding/json wrote. JSON escapes some
// characters, so a credential holding one is not in the bytes as it was given: each value is
// decoded, cleaned and written again. Names are left alone, so a credential that happens to spell
// one cannot change the document's shape.
func (r redactor) cleanJSON(document []byte) []byte {
	stringOrName := regexp.MustCompile(`"(?:[^"\\]|\\.)*":?`)
	return stringOrName.ReplaceAllFunc(document, func(token []byte) []byte {
		var value string
		if err := json.Unmarshal(token, &value); err != nil {
			return token // a name: its colon makes it no value
		}
		cleaned, err := json.Marshal(r.clean(value))
		if err != nil {
			return []byte(`"` + redacted + `"`)
		}
		return cleaned
	})
}

// cleanAnswer cleans every string an answer holds, by way of the document it travels as, so a field
// added to it is covered without being named here.
func (r redactor) cleanAnswer(a answer) answer {
	if len(r) == 0 {
		return a
	}
	document, err := json.Marshal(a)
	if err != nil {
		return answer{Err: "the answer could not be written, so it could not be cleaned"}
	}
	cleaned := answer{received: a.received}
	if err := json.Unmarshal(r.cleanJSON(document), &cleaned); err != nil {
		return answer{Err: "the answer could not be read once cleaned"}
	}
	return cleaned
}

// cleanErr is err as text without a credential, or nil for none.
func (r redactor) cleanErr(err error) error {
	if err == nil || r.clean(err.Error()) == err.Error() {
		return err
	}
	return errors.New(r.clean(err.Error()))
}

// control is something a check established before it trusted an answer: that a key works where it
// should, or that a request is safe to send. One that held is recorded too, because a refusal
// proves a protection only beside the control that shows the key was otherwise allowed.
type control struct {
	Name string `json:"name"`
	Held bool   `json:"held"`
	Saw  string `json:"saw,omitempty"`
}

// runReport is the retained record of one run: what was probed, by what, when, and everything it
// found. It is written whether or not the run approved, and says which first.
type runReport struct {
	Schema             string        `json:"schema"`
	Result             string        `json:"result"`
	ApprovesFormat2    bool          `json:"approves_format_2"`
	ApprovesDeployment bool          `json:"approves_deployment"`
	Approves           string        `json:"approves"`
	Refusals           []string      `json:"refusals"`
	DoesNotEstablish   []string      `json:"does_not_establish"`
	Run                reportRun     `json:"run"`
	Sides              []identity    `json:"sides"`
	Replaced           []replacement `json:"replaced"`
	LocationType       reportCheck   `json:"location_type"`
	Checks             []reportCheck `json:"checks"`
	Summary            reportSummary `json:"summary"`
	LeftBehind         []string      `json:"left_behind"`
}

type reportRun struct {
	ID          string   `json:"id"`
	Label       string   `json:"label,omitempty"`
	Started     string   `json:"started"`
	Finished    string   `json:"finished"`
	Mode        string   `json:"mode"`
	Rounds      int      `json:"rounds"`
	Burst       int      `json:"burst"`
	LeadMs      int64    `json:"lead_ms"`
	AbortMs     int64    `json:"abort_ms"`
	Protections string   `json:"protections"`
	KeyPrefix   string   `json:"key_prefix"`
	Permanent   []string `json:"permanent_prefixes"`
	RunPrefix   string   `json:"run_prefix"`
}

type reportCheck struct {
	Name     string           `json:"name"`
	Kind     string           `json:"kind"`
	Counted  bool             `json:"counted"`
	Verdict  verdict          `json:"verdict"`
	Meaning  string           `json:"meaning"`
	Detail   string           `json:"detail"`
	Findings []reportFinding  `json:"findings,omitempty"`
	Notes    []string         `json:"notes,omitempty"`
	Controls []control        `json:"controls,omitempty"`
	Measures map[string]int64 `json:"measures,omitempty"`
}

// What a finding supports, as a report names it. They map onto the three failing verdicts.
const (
	classBroken        = "broken"
	classMisconfigured = "misconfigured"
	classUnanswered    = "unanswered"
)

type reportFinding struct {
	Class string `json:"class"`
	About string `json:"about"`
	Text  string `json:"text"`
}

type reportSummary struct {
	Counted   map[verdict]int `json:"counted"`
	Uncounted map[verdict]int `json:"uncounted"`
	Unproven  []string        `json:"unproven"`
}

// approves is what a run with these refusals approved. Format 2 needs both no refusal and the
// protections to have been required: nothing else reaches it.
func (d *driver) approves(refusals []string) string {
	switch {
	case len(refusals) > 0:
		return approvesNothing
	case d.cfg.protections == protectionsRequired:
		return approvesFormat2
	default:
		return approvesDeployment
	}
}

// resultOf is the result a report opens with, and the word its file is named by.
func resultOf(approves string) (result, suffix string) {
	switch approves {
	case approvesFormat2:
		return resultFormat2, "approved-format-2"
	case approvesDeployment:
		return resultDeployment, "approved-deployment-only"
	default:
		return resultRefused, "not-approved"
	}
}

// doesNotEstablish is what a reader must not take a report for, by what it approved.
func doesNotEstablish(approved string) []string {
	always := []string{
		"anything about another bucket, or about this bucket after its location type, versioning, keys, key prefix or lifecycle rules change",
		"that a plain or a multi-object delete of format or nodes-epoch is refused: neither is ever sent",
		"how long a key change takes to apply, or that a revoked key had ever worked",
	}
	switch approved {
	case approvesFormat2:
		return always
	case approvesDeployment:
		return append([]string{"that storage format 2 may be activated: the bucket's keys and lifecycle rules were not checked"}, always...)
	default:
		return append([]string{"that this bucket may be deployed across regions or that storage format 2 may be activated: the run was not approved"}, always...)
	}
}

// document is the run as a report. It is built from the same outcomes the summary counts and the
// same refusals the exit status rests on, so the two cannot disagree.
func (d *driver) document() runReport {
	refusals := d.refusals()
	approves := d.approves(refusals)
	result, _ := resultOf(approves)
	routed, plain := d.tallies()

	report := runReport{
		Schema:             reportSchema,
		Result:             result,
		ApprovesFormat2:    approves == approvesFormat2,
		ApprovesDeployment: approves != approvesNothing,
		Approves:           approves,
		Refusals:           append([]string{}, refusals...),
		DoesNotEstablish:   doesNotEstablish(approves),
		Run: reportRun{
			ID:          d.id,
			Label:       d.cfg.label,
			Started:     d.started.UTC().Format(time.RFC3339),
			Finished:    d.now().UTC().Format(time.RFC3339),
			Mode:        d.cfg.mode,
			Rounds:      d.cfg.rounds,
			Burst:       d.cfg.burst,
			LeadMs:      d.cfg.lead.Milliseconds(),
			AbortMs:     d.abort.Milliseconds(),
			Protections: d.cfg.protections,
			KeyPrefix:   d.cfg.keyPrefix,
			Permanent:   d.cfg.permanent,
			RunPrefix:   d.prefix,
		},
		Sides:        d.sides[:],
		Replaced:     d.far.replacements(),
		LocationType: reported(d.eligibility, kindEligibility),
		Checks:       []reportCheck{},
		Summary:      reportSummary{Counted: routed, Uncounted: plain, Unproven: append([]string{}, d.unproven()...)},
		LeftBehind:   append([]string{}, d.left...),
	}
	for _, o := range d.outcomes {
		report.Checks = append(report.Checks, reported(o, o.kind()))
	}
	return report
}

func reported(o outcome, kind string) reportCheck {
	check := reportCheck{
		Name:     o.check,
		Kind:     kind,
		Counted:  o.routed,
		Verdict:  o.verdict,
		Meaning:  o.verdict.meaning(),
		Detail:   o.detail,
		Controls: o.found.controls,
		Measures: o.measures,
	}
	for class, found := range map[string][]finding{
		classBroken: o.found.broken, classMisconfigured: o.found.misconfigured, classUnanswered: o.found.unanswered,
	} {
		for _, f := range found {
			check.Findings = append(check.Findings, reportFinding{Class: class, About: f.about, Text: f.text})
		}
	}
	slices.SortStableFunc(check.Findings, func(a, b reportFinding) int { return strings.Compare(a.Class, b.Class) })
	if len(check.Findings) == 0 {
		check.Notes = o.notes
	}
	return check
}

// reportPath is where the report goes: where the operator said, or beside the run under a name
// that carries its result.
func (d *driver) reportPath(approves string) string {
	if d.cfg.reportPath != "" {
		return d.cfg.reportPath
	}
	_, suffix := resultOf(approves)
	return fmt.Sprintf("storageprobe-%s.%s.json", d.id, suffix)
}

// write stores the report whole or not at all: a reader must never find half of one.
func (r runReport) write(path string, secrets redactor) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	data = append(secrets.cleanJSON(data), '\n')

	tmp, err := os.CreateTemp(filepath.Dir(path), ".storageprobe-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// conclude writes the run's report, then says what it found and decides the exit status. In that
// order: an approval nobody can produce later is not one to act on, so nothing that reads as one
// is printed until the report is stored, and a report that could not be stored fails the run
// whatever it found.
func (d *driver) conclude() error {
	report := d.document()
	path := d.reportPath(report.Approves)
	if err := report.write(path, d.cfg.secrets); err != nil {
		unrecorded := fmt.Errorf("the run's result is not recorded, so it approves nothing: writing the report to %s: %w", path, err)
		return d.cfg.secrets.cleanErr(errors.Join(unrecorded, refusal(report.Refusals)))
	}
	refused := d.summarize()
	d.say("report: %s — %s", path, report.Result)
	return d.cfg.secrets.cleanErr(refused)
}
