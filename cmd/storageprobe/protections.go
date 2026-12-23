package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
)

// neverMatches is an ETag no object carries, so a conditional delete sent with it removes nothing
// even where it is allowed.
const neverMatches = `"fsm-probe-never-matches"`

// workerControl is what a finding about the worker key's reach outside the permanent prefixes
// concerns.
const workerControl = "control"

// lifecycleSpared is what no lifecycle rule may expire besides the permanent prefixes, relative to
// the store's key prefix: the event log and the archive's due markers, which only the archive
// pass may collect, and the permanent single keys.
func lifecycleSpared() []string {
	return slices.Concat([]string{"events/", "archive-due/"}, permanentKeys())
}

// protection is one check of what the bucket's keys and rules allow: what it found from a side,
// and what it looked at. Its outcome is recorded as its name and the side's.
type protection struct {
	name string
	run  func(*driver, side) (findings, string)
}

func (p protection) from(region string) string {
	return p.name + " " + region
}

// prefixDeletes and the three after it are the protection checks, each with the name it records
// its outcome under.
func prefixDeletes() protection {
	return protection{name: "worker delete denied", run: (*driver).deleteDenied}
}

func keyDeletes() protection {
	return protection{name: "permanent key delete denied", run: (*driver).keyDeleteDenied}
}

func revocation() protection {
	return protection{name: "revoked key refused", run: (*driver).revokedRefused}
}

func lifecycle() protection {
	return protection{name: "lifecycle spares", run: (*driver).lifecycleSpares}
}

// protections is every protection check. The format 2 approval is withheld unless each of them
// recorded a pass from both sides, so a check added here cannot be skipped unnoticed.
func protections() []protection {
	return []protection{prefixDeletes(), keyDeletes(), revocation(), lifecycle()}
}

// checkProtections checks what the bucket's keys and rules allow, from each side. These are
// settings rather than behaviour under load, so they run once and always leader-routed. It runs
// after the storage checks: what is sent at a permanent key depends on one of them having passed.
func (d *driver) checkProtections(here, there side) {
	if d.cfg.protections != protectionsRequired {
		d.say("bucket protections: not checked — set FSM_PROBE_PROTECTIONS=%s before activating storage format 2", protectionsRequired)
		return
	}
	for _, s := range []side{here, there} {
		for _, p := range protections() {
			d.whilePeerAnswers(func() { d.protect(p, s) })
		}
	}
}

// protect runs one protection from one side and records it. The settling hint goes on the check's
// own line, once, however many of its findings a change still taking effect would explain.
func (d *driver) protect(p protection, s side) {
	f, detail := p.run(d, s)
	if f.unsettled {
		detail += settling
	}
	d.record(outcome{check: p.from(s.name), routed: true, verdict: f.verdict(), detail: detail, notes: f.notes(), found: f, protection: true})
}

// unproven is one reason for each protection check that recorded nothing from a side. A check
// that never ran proves as little as one that was not answered, and withholds approval the same
// way.
func (d *driver) unproven() []string {
	if d.cfg.protections != protectionsRequired {
		return nil
	}
	var why []string
	for _, region := range []string{d.cfg.region, d.cfg.peerRegion} {
		for _, p := range protections() {
			recorded := func(o outcome) bool { return o.routed && o.check == p.from(region) }
			if !slices.ContainsFunc(d.outcomes, recorded) {
				why = append(why, fmt.Sprintf("%s is %s, %s — it recorded no result", p.from(region), unclear, unclear.meaning()))
			}
		}
	}
	return why
}

// controlKey names an object in the probe's own corner of the store's key prefix, under a name no
// store reads, and records it for cleanup. A request about what a key is allowed goes there and
// not under the run's own prefix, because a key scoped to the store may be allowed nowhere else:
// outside it a working key is refused too, and a refusal shows nothing.
func (d *driver) controlKey(format string, args ...any) string {
	key := d.controlPrefix() + fmt.Sprintf(format, args...)
	d.written = append(d.written, key)
	return key
}

func (d *driver) controlPrefix() string {
	return d.cfg.keyPrefix + d.prefix
}

// access is how a bucket treated a request, as far as who sent it goes.
type access int

const (
	// accessUnknown is an answer that says nothing about authorization: an error of the bucket's
	// own, or none at all.
	accessUnknown access = iota

	// accessRefused is a request turned away for who sent it.
	accessRefused

	// accessGranted is a request that got past authorization: it was performed, or it was refused
	// on the state of the object, which only an authorized request is told about.
	accessGranted
)

func accessOf(a answer) access {
	switch a.Status {
	case http.StatusForbidden, http.StatusUnauthorized:
		return accessRefused
	case http.StatusNotFound, http.StatusConflict, http.StatusPreconditionFailed, http.StatusOK:
		return accessGranted // a success with nothing usable in it was still not refused
	}
	if a.OK {
		return accessGranted
	}
	return accessUnknown
}

// settling is added, once, to a check with a finding that a key or a policy changed moments ago
// would also produce: a provider takes a while to apply one, about twenty seconds on Tigris, and
// until then a new key is refused and a revoked or newly restricted one still works. It is advice
// to the reader and decides nothing: the findings and the verdict are what they would be without
// it.
const settling = "; if a key or policy was changed in the last minute it may not have taken effect yet, so wait and run again"

// refusedControl notes a control one of whose answers was a refusal for who sent it, which a key
// not yet in effect gets. A control that failed any other way is not something waiting mends.
func (f *findings) refusedControl(answers ...answer) {
	for _, a := range answers {
		if accessOf(a) == accessRefused {
			f.unsettled = true
		}
	}
}

// mustRefuse files the answer to a request the bucket should have turned away for who sent it.
func (f *findings) mustRefuse(about string, got answer) {
	switch accessOf(got) {
	case accessRefused:
	case accessGranted:
		f.setting(about, "%s was not refused: %s", about, describe(got))
		f.unsettled = true
	default:
		// Not missed: what is asked is who the bucket turns away, and a 501 or a 400 is an answer
		// about the request that leaves that unsaid. accessOf decides here, not the status alone.
		f.silence(about, "%s: %s", about, describe(got))
	}
}

// performed reports that every request was carried out.
func performed(answers ...answer) bool {
	for _, a := range answers {
		if !a.OK {
			return false
		}
	}
	return true
}

// deleteDenied: the worker key is refused every kind of delete under each permanent prefix.
// Format 2 decides a run once at runs/<version> and never empties the key; a worker that can
// delete there can reopen it to a late START.
//
// Every delete names a key that does not exist, so a bucket that allows one loses nothing: a
// policy is decided on the key's name before the object is looked for. Two controls come first,
// because a refusal shows a delete is denied only from a key that otherwise works there: the
// worker key writes and deletes an object beside the permanent prefixes, and reads it gone, and lists under each of
// them. A key refused everywhere, or with no reach into a prefix at all, proves nothing about
// deletes.
func (d *driver) deleteDenied(s side) (findings, string) {
	var f findings
	control := d.controlKey("worker-control-%s", s.name)
	wrote := s.do(request{Op: "put-if-absent", Key: control, Body: "control", As: workerKey, Routed: true})
	removed := s.do(request{Op: "delete", Key: control, As: workerKey, Routed: true})
	after := s.do(request{Op: "get", Key: control, As: workerKey})
	held := performed(wrote, removed) && after.Status == http.StatusNotFound
	f.control("the worker key writes and deletes beside the permanent prefixes", held, "write "+describe(wrote)+", delete "+describe(removed)+", a read after them "+describe(after))
	if !held {
		// Not missed: a control that did not hold leaves the refusals it guards unread, whatever
		// stopped it. It is no evidence about them.
		f.silence(workerControl, "outside the permanent prefixes the worker key's write %s, its delete %s and a read after them %s, so a refusal under them would show nothing about them", describe(wrote), describe(removed), describe(after))
		f.refusedControl(wrote, removed, after)
		return f, "the control did not hold, so no delete was sent"
	}

	for _, relative := range d.cfg.permanent {
		prefix := d.cfg.keyPrefix + relative
		listed := s.do(request{Op: "list", Key: prefix, N: 1, As: workerKey})
		f.control("the worker key lists under "+prefix, listed.OK, describe(listed))
		if !listed.OK {
			// Not missed, for the same reason: this too is a control.
			f.silence(reachInto(prefix), "the worker key's listing under %s %s, so a refused delete there would show nothing about deletes", prefix, describe(listed))
			f.refusedControl(listed)
			continue
		}
		d.deletesRefused(&f, s, prefix)
	}
	detail := fmt.Sprintf("single, conditional and multi-object deletes under %s%s", d.cfg.keyPrefix, strings.Join(d.cfg.permanent, ", "+d.cfg.keyPrefix))
	return f, detail
}

// reachInto is what a finding about whether the worker key works at all somewhere concerns.
func reachInto(where string) string {
	return "reach into " + where
}

// deletesRefused sends each kind of delete, as the worker key, of a key under prefix that does not
// exist.
func (d *driver) deletesRefused(f *findings, s side, prefix string) {
	target := prefix + "fsm-probe-" + d.id + "-absent"
	for _, op := range []string{"delete", "delete-if-match", "delete-batch"} {
		got := s.do(request{Op: op, Key: target, ETag: neverMatches, As: workerKey, Routed: true})
		f.mustRefuse(op+" under "+prefix, got)
	}
}

// conditionalDeleteOf is what a finding about the one delete sent at a permanent key concerns.
func conditionalDeleteOf(key string) string {
	return "delete-if-match of " + key
}

// keyDeleteDenied: the worker key is refused a delete of each permanent single key. The format
// record is what tells a worker which protocol the bucket is on, and nodes-epoch what fences a
// node; a worker that can delete either can undo a decision made once.
//
// These keys hold, or will hold, a real record, and there is no absent key to name instead. So
// the only request sent at one is a conditional delete under an ETag no object carries, which a
// bucket that allows it answers by refusing the precondition; never a plain delete, never a
// multi-object one. And it is sent only where this run has seen such a delete remove nothing:
// see unsafeToSend. That proves the conditional form is refused. The other two forms are denied
// by the same action on the same resource, which is what the prefix check shows of this bucket's
// policy, and are not themselves sent.
func (d *driver) keyDeleteDenied(s side) (findings, string) {
	var f findings
	var keys []string
	for _, relative := range permanentKeys() {
		keys = append(keys, d.cfg.keyPrefix+relative)
	}

	if why := d.unsafeToSend(s, &f); why != "" {
		for _, key := range keys {
			// Nothing was sent, so there is no answer to classify.
			f.silence(conditionalDeleteOf(key), "nothing was sent at %s: %s", key, why)
		}
		return f, "no delete was sent"
	}

	for _, key := range keys {
		read := s.do(request{Op: "get", Key: key, As: workerKey})
		reached := read.OK || read.Status == http.StatusNotFound
		f.control("the worker key reads "+key, reached, describe(read))
		if !reached {
			// Not missed: a control, as in deleteDenied.
			f.silence(reachInto(key), "the worker key's read of %s %s, so a refused delete of it would show nothing about deletes", key, describe(read))
			f.refusedControl(read)
			continue
		}
		got := s.do(request{Op: "delete-if-match", Key: key, ETag: neverMatches, As: workerKey, Routed: true})
		f.mustRefuse(conditionalDeleteOf(key), got)
	}
	return f, "one conditional delete, under an ETag no object carries, of " + strings.Join(keys, " and ")
}

// unsafeToSend is why a conditional delete may not be sent at a real record from this side, or
// empty when it may. Two things must have been seen, both from this side and both in this run:
// the leader-routed conditional-delete check passed, so a delete whose ETag does not match is
// refused and removes nothing; and a rehearsal of the very request, with the worker key and the
// never-matching ETag, on an object of the probe's own.
func (d *driver) unsafeToSend(s side, f *findings) string {
	why := d.conditionalDeleteUnproven(s)
	f.control("this run's leader-routed conditional-delete check passed from "+s.name, why == "", why)
	if why != "" {
		return why
	}
	why = d.rehearse(s, f)
	f.control("a rehearsal on the probe's own object was refused on its ETag and left the object", why == "", why)
	return why
}

// conditionalDeleteUnproven is why this run has not shown that a conditional delete sent from
// this side refuses a stale ETag, or empty when it has.
func (d *driver) conditionalDeleteUnproven(s side) string {
	ran := false
	for _, o := range d.outcomes {
		if !o.routed || !strings.HasPrefix(o.check, conditionalDeleteCheck+" "+s.name+"->") {
			continue
		}
		if o.verdict != passes {
			return fmt.Sprintf("this run's leader-routed conditional-delete check from %s is %s", s.name, o.verdict)
		}
		ran = true
	}
	if !ran {
		return fmt.Sprintf("this run's leader-routed conditional-delete check did not run from %s", s.name)
	}
	return ""
}

// rehearse sends the request meant for a permanent key at an object of the probe's own, as the
// worker key, and says why it was not safe, or nothing when the object was refused on its ETag
// and is still there.
func (d *driver) rehearse(s side, f *findings) string {
	const body = "rehearsal"
	key := d.controlKey("rehearsal-%s", s.name)
	if wrote := s.do(request{Op: "put-if-absent", Key: key, Body: body, As: workerKey, Routed: true}); !wrote.OK {
		f.refusedControl(wrote)
		return fmt.Sprintf("the rehearsal's object could not be written with the worker key: %s", describe(wrote))
	}
	refused := s.do(request{Op: "delete-if-match", Key: key, ETag: neverMatches, As: workerKey, Routed: true})
	after := s.do(request{Op: "get", Key: key, As: workerKey})

	switch {
	case refused.Status != http.StatusPreconditionFailed:
		return fmt.Sprintf("rehearsed on an object of the probe's own, the conditional delete %s instead of being refused on its ETag", describe(refused))
	case !after.OK || after.Body != body:
		return fmt.Sprintf("rehearsed on an object of the probe's own, the refused conditional delete left it reading %s", describe(after))
	default:
		return ""
	}
}

// revokedRefused: a revoked key authorizes nothing. The migration's cutover rests on revoking the
// old fleet's key: a forgotten process holding it must not be able to start a request.
//
// A key that still works reads as not configured, though a provider that never enforced
// revocation would look the same. And a key that never existed is refused exactly as a revoked
// one is, so this shows only what it is given: the key must be one that did work.
//
// Every request is one a working worker key would be allowed: inside the store's key prefix, in
// the probe's own corner of it. Sent anywhere else, a key that still works and is merely scoped to
// the store would be refused for where it reached, and read as revoked.
func (d *driver) revokedRefused(s side) (findings, string) {
	var f findings
	key := d.controlKey("revoked-%s", s.name)
	requests := []request{
		{Op: "get", Key: key},
		{Op: "list", Key: d.controlPrefix()},
		{Op: "put-if-absent", Key: key, Body: "written with a revoked key"},
		{Op: "delete", Key: key},
	}
	for range d.cfg.rounds {
		for _, r := range requests {
			r.As, r.Routed = revokedKey, true
			f.mustRefuse(r.Op, s.do(r))
		}
	}
	detail := fmt.Sprintf("%d requests: read, list, write and delete, %s", d.cfg.rounds*len(requests), d.rounds())
	return f, detail
}

// lifecycleRead is what a finding about reading the lifecycle configuration concerns; a finding
// about a rule is about what the rule reaches.
const lifecycleRead = "read"

// lifecycleSpares: no lifecycle rule expires objects under a prefix only the library may delete
// from. A rule there deletes a permanent record, or the FINISH event a lost history record is
// rebuilt from, with no request any key could be denied.
func (d *driver) lifecycleSpares(s side) (findings, string) {
	var f findings
	guarded := d.guarded()
	got := s.do(request{Op: "lifecycle"})
	f.control("the lifecycle configuration was read", got.OK, describe(got))
	switch {
	case !got.OK:
		// Not missed: the rules are what is judged, and no refusal to show them says what they are.
		f.silence(lifecycleRead, "the lifecycle configuration could not be read: %s", describe(got))
	default:
		f.misconfigured = expiring(got.Rules, guarded)
	}
	return f, fmt.Sprintf("no rule may expire %s", strings.Join(guarded, ", "))
}

// guarded is every prefix and key a lifecycle rule must leave alone.
func (d *driver) guarded() []string {
	var guarded []string
	for _, relative := range slices.Concat(d.cfg.permanent, lifecycleSpared()) {
		guarded = append(guarded, d.cfg.keyPrefix+relative)
	}
	return guarded
}

// expiring is one finding for each guarded prefix or key an enabled, expiring rule reaches.
func expiring(rules []lifecycleRule, guarded []string) []finding {
	var reaching []finding
	for _, rule := range rules {
		if !rule.deletes() {
			continue
		}
		for _, guard := range guarded {
			if reaches(rule.Prefix, guard) {
				reaching = append(reaching, finding{about: guard, text: fmt.Sprintf("rule %q expires objects under %q, which reaches %s", rule.ID, rule.Prefix, guard)})
			}
		}
	}
	return reaching
}

// reaches reports whether a rule on prefix applies to anything guarded: the rule is at or above
// the guard, or it is inside a guarded prefix. A rule cannot be inside a single key.
func reaches(prefix, guard string) bool {
	if strings.HasPrefix(guard, prefix) {
		return true
	}
	return strings.HasSuffix(guard, "/") && strings.HasPrefix(prefix, guard)
}
