package main

import (
	"fmt"
	"net/http"
	"strings"
)

// neverMatches is an ETag no object carries, so a conditional delete sent with it removes nothing
// even where it is allowed.
const neverMatches = `"fsm-probe-never-matches"`

// lifecycleSpared is what no lifecycle rule may expire besides the permanent prefixes, relative to
// the store's key prefix: the event log and the archive's due markers, which only the archive
// pass may collect, and the two permanent single keys.
func lifecycleSpared() []string {
	return []string{"events/", "archive-due/", "format", "nodes-epoch"}
}

// checkProtections checks what the bucket's keys and rules allow, from each side. These are
// settings rather than behaviour under load, so they run once and always leader-routed.
func (d *driver) checkProtections(here, there side) {
	if d.cfg.protections != "require" {
		say("bucket protections: not checked — set FSM_PROBE_PROTECTIONS=require before activating storage format 2")
		return
	}
	for _, s := range []side{here, there} {
		d.deleteDenied(s)
		d.revokedRefused(s)
		d.lifecycleSpares(s)
	}
}

// refusedAccess reports a request turned away for who sent it.
func refusedAccess(a answer) bool {
	return a.Status == http.StatusForbidden || a.Status == http.StatusUnauthorized
}

// authorized reports a request that got past authorization: it was performed, or it was refused on
// the state of the object, which only an authorized request is told about.
func authorized(a answer) bool {
	switch a.Status {
	case http.StatusNotFound, http.StatusConflict, http.StatusPreconditionFailed:
		return true
	default:
		return a.OK
	}
}

// deleteDenied: the worker key is refused every kind of delete under each permanent prefix.
// Format 2 decides a run once at runs/<version> and never empties the key; a worker that can
// delete there can reopen it to a late START.
//
// Every delete names a key that does not exist, so a bucket that allows one loses nothing — the
// provider was measured to refuse those like any other. The control comes first because a key
// that is refused everywhere proves nothing about a prefix; it is written inside the store's key
// prefix, under a name no store reads, because a worker key may be allowed nowhere else.
func (d *driver) deleteDenied(s side) {
	var f findings
	control := fmt.Sprintf("%sfsm-probe/%s/worker-control-%s", d.cfg.keyPrefix, d.id, s.name)
	d.written = append(d.written, control)
	wrote := s.do(request{Op: "put-if-absent", Key: control, Body: "control", As: workerKey, Routed: true})
	removed := s.do(request{Op: "delete", Key: control, As: workerKey, Routed: true})
	if !wrote.OK || !removed.OK {
		detail := fmt.Sprintf("outside the permanent prefixes the worker key's write %s and its delete %s, so a refusal under them would show nothing about them", describe(wrote), describe(removed))
		d.record("worker delete denied "+s.name, true, unclear, detail, nil)
		return
	}

	for _, prefix := range d.cfg.permanent {
		target := d.cfg.keyPrefix + prefix + "fsm-probe-" + d.id + "-absent"
		for _, op := range []string{"delete", "delete-if-match", "delete-batch"} {
			got := s.do(request{Op: op, Key: target, ETag: neverMatches, As: workerKey, Routed: true})
			switch {
			case refusedAccess(got):
			case authorized(got):
				f.misconfigured = append(f.misconfigured, fmt.Sprintf("%s under %s%s was not refused: %s", op, d.cfg.keyPrefix, prefix, describe(got)))
			default:
				f.unanswered = append(f.unanswered, fmt.Sprintf("%s under %s%s: %s", op, d.cfg.keyPrefix, prefix, describe(got)))
			}
		}
	}
	detail := fmt.Sprintf("single, conditional and multi-object deletes under %s%s", d.cfg.keyPrefix, strings.Join(d.cfg.permanent, ", "+d.cfg.keyPrefix))
	d.record("worker delete denied "+s.name, true, f.verdict(), detail, f.notes())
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
	for round := range d.cfg.rounds {
		for _, r := range requests {
			r.As, r.Routed = revokedKey, true
			switch got := s.do(r); {
			case refusedAccess(got):
			case authorized(got):
				f.misconfigured = append(f.misconfigured, fmt.Sprintf("round %d: %s was authorized: %s", round, r.Op, describe(got)))
			default:
				f.unanswered = append(f.unanswered, fmt.Sprintf("round %d: %s: %s", round, r.Op, describe(got)))
			}
		}
	}
	detail := fmt.Sprintf("%d requests: read, list, write and delete, %s", d.cfg.rounds*len(requests), d.rounds())
	d.record("revoked key refused "+s.name, true, f.verdict(), detail, f.notes())
}

// lifecycleSpares: no lifecycle rule expires objects under a prefix only the library may delete
// from. A rule there deletes a permanent record, or the FINISH event a lost history record is
// rebuilt from, with no request any key could be denied.
func (d *driver) lifecycleSpares(s side) {
	var f findings
	guarded := d.guarded()
	switch got := s.do(request{Op: "lifecycle"}); {
	case !got.OK:
		f.unanswered = append(f.unanswered, "the lifecycle configuration could not be read: "+describe(got))
	default:
		f.misconfigured = expiring(got.Rules, guarded)
	}
	detail := fmt.Sprintf("no rule may expire %s", strings.Join(guarded, ", "))
	d.record("lifecycle spares "+s.name, true, f.verdict(), detail, f.notes())
}

// guarded is every prefix and key a lifecycle rule must leave alone.
func (d *driver) guarded() []string {
	var guarded []string
	for _, relative := range append(append([]string(nil), d.cfg.permanent...), lifecycleSpared()...) {
		guarded = append(guarded, d.cfg.keyPrefix+relative)
	}
	return guarded
}

// expiring names each enabled, expiring rule that reaches a guarded prefix or key.
func expiring(rules []lifecycleRule, guarded []string) []string {
	var reaching []string
	for _, rule := range rules {
		if !rule.Enabled || !rule.Expires {
			continue
		}
		for _, guard := range guarded {
			if reaches(rule.Prefix, guard) {
				reaching = append(reaching, fmt.Sprintf("rule %q expires objects under %q, which reaches %s", rule.ID, rule.Prefix, guard))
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
