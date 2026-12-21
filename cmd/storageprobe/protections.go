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
// pass may collect, and the two permanent single keys.
func lifecycleSpared() []string {
	return []string{"events/", "archive-due/", "format", "nodes-epoch"}
}

// checkProtections checks what the bucket's keys and rules allow, from each side. These are
// settings rather than behaviour under load, so they run once and always leader-routed.
func (d *driver) checkProtections(here, there side) {
	if d.cfg.protections != protectionsRequired {
		say("bucket protections: not checked — set FSM_PROBE_PROTECTIONS=%s before activating storage format 2", protectionsRequired)
		return
	}
	for _, s := range []side{here, there} {
		d.deleteDenied(s)
		d.revokedRefused(s)
		d.lifecycleSpares(s)
	}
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
	case http.StatusNotFound, http.StatusConflict, http.StatusPreconditionFailed:
		return accessGranted
	}
	if a.OK {
		return accessGranted
	}
	return accessUnknown
}

// mustRefuse files the answer to a request the bucket should have turned away for who sent it.
func (f *findings) mustRefuse(about string, got answer) {
	switch accessOf(got) {
	case accessRefused:
	case accessGranted:
		f.setting(about, "%s was not refused: %s", about, describe(got))
	default:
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
// policy is decided on the key's name before the object is looked for. The control comes first
// because a key that is refused everywhere proves nothing about a prefix; it is written inside
// the store's key prefix, under a name no store reads, because a worker key may be allowed
// nowhere else.
func (d *driver) deleteDenied(s side) {
	var f findings
	control := fmt.Sprintf("%sfsm-probe/%s/worker-control-%s", d.cfg.keyPrefix, d.id, s.name)
	d.written = append(d.written, control)
	wrote := s.do(request{Op: "put-if-absent", Key: control, Body: "control", As: workerKey, Routed: true})
	removed := s.do(request{Op: "delete", Key: control, As: workerKey, Routed: true})
	if !performed(wrote, removed) {
		f.silence(workerControl, "outside the permanent prefixes the worker key's write %s and its delete %s, so a refusal under them would show nothing about them", describe(wrote), describe(removed))
		d.report("worker delete denied "+s.name, true, f, "the control did not hold, so no delete was sent")
		return
	}

	for _, prefix := range d.cfg.permanent {
		d.deletesRefused(&f, s, d.cfg.keyPrefix+prefix)
	}
	detail := fmt.Sprintf("single, conditional and multi-object deletes under %s%s", d.cfg.keyPrefix, strings.Join(d.cfg.permanent, ", "+d.cfg.keyPrefix))
	d.report("worker delete denied "+s.name, true, f, detail)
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

// revokedRefused: a revoked key authorizes nothing. The migration's cutover rests on revoking the
// old fleet's key: a forgotten process holding it must not be able to start a request.
//
// A key that still works reads as not configured, though a provider that never enforced
// revocation would look the same. And a key that never existed is refused exactly as a revoked
// one is, so this shows only what it is given: the key must be one that did work.
func (d *driver) revokedRefused(s side) {
	var f findings
	key := d.key("revoked-%s", s.name)
	requests := []request{
		{Op: "get", Key: key},
		{Op: "list", Key: d.prefix},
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
	d.report("revoked key refused "+s.name, true, f, detail)
}

// lifecycleRead is what a finding about reading the lifecycle configuration concerns; a finding
// about a rule is about what the rule reaches.
const lifecycleRead = "read"

// lifecycleSpares: no lifecycle rule expires objects under a prefix only the library may delete
// from. A rule there deletes a permanent record, or the FINISH event a lost history record is
// rebuilt from, with no request any key could be denied.
func (d *driver) lifecycleSpares(s side) {
	var f findings
	guarded := d.guarded()
	switch got := s.do(request{Op: "lifecycle"}); {
	case !got.OK:
		f.silence(lifecycleRead, "the lifecycle configuration could not be read: %s", describe(got))
	default:
		f.misconfigured = expiring(got.Rules, guarded)
	}
	detail := fmt.Sprintf("no rule may expire %s", strings.Join(guarded, ", "))
	d.report("lifecycle spares "+s.name, true, f, detail)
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
