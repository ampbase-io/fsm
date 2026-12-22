package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

const (
	// visibleCap bounds how long a read waits for the other region's write to appear, once the
	// first read has already missed it.
	visibleCap = 20 * time.Second

	// abortFloor is the shortest client-side timeout worth issuing: below it the abort fires
	// before the request is on the wire, which tests the client's own clock and nothing else.
	abortFloor = time.Millisecond

	// counterAbort is the fraction of a round trip the counter's injected aborts fire after, so
	// they land inside an increment rather than before one has begun.
	counterAbort = 2
)

// verdict is what a check concluded. There are three ways not to pass, and they are kept apart
// because each sends its reader somewhere different: to another provider or bucket type, to the
// bucket's settings, or back to the probe. None of them approves a bucket.
//
// A check is inconclusive when the bucket answered in a way that neither proves nor disproves the
// property — a timeout, a 500, a 409 — which must not read as a pass.
type verdict string

const (
	passes        verdict = "PASS"
	fails         verdict = "FAIL"
	misconfigured verdict = "NOT-CONFIGURED"
	unclear       verdict = "INCONCLUSIVE"
)

// meaning is the verdict in words, for a summary read without this file open.
func (v verdict) meaning() string {
	switch v {
	case passes:
		return "it holds"
	case fails:
		return "the provider does not do it"
	case misconfigured:
		return "the bucket is not configured so"
	default:
		return "the probe could not tell"
	}
}

// finding is one thing a check saw that keeps it from passing.
type finding struct {
	// about is what it concerns — a key, an operation under a prefix, a rule — apart from the
	// sentence, so the subject of a finding can be compared and not only read.
	about string
	text  string
}

// findings sorts what a check saw by the failing verdict each observation supports, so a check
// that met both a wrong answer and a missing one reports the wrong answer, and one that met only
// missing answers does not report a property as absent.
type findings struct {
	broken        []finding
	misconfigured []finding
	unanswered    []finding

	// unsettled marks findings a key or policy changed moments ago would also produce. It is
	// advice for whoever reads the check and takes no part in its verdict.
	unsettled bool

	// controls is what the check established before trusting an answer, whether or not it held.
	// A control that did not hold is also a finding; this is the record of each one that was
	// tried.
	controls []control
}

// control records one thing the check established first, and how it came out.
func (f *findings) control(name string, held bool, saw string) {
	f.controls = append(f.controls, control{Name: name, Held: held, Saw: saw})
}

// fault records storage answering wrongly.
func (f *findings) fault(about, format string, args ...any) {
	f.broken = append(f.broken, finding{about: about, text: fmt.Sprintf(format, args...)})
}

// setting records the bucket allowing what its configuration should not.
func (f *findings) setting(about, format string, args ...any) {
	f.misconfigured = append(f.misconfigured, finding{about: about, text: fmt.Sprintf(format, args...)})
}

// silence records a request that was not answered, or not in a way that says anything.
func (f *findings) silence(about, format string, args ...any) {
	f.unanswered = append(f.unanswered, finding{about: about, text: fmt.Sprintf(format, args...)})
}

func (f findings) verdict() verdict {
	switch {
	case len(f.broken) > 0:
		return fails
	case len(f.misconfigured) > 0:
		return misconfigured
	case len(f.unanswered) > 0:
		return unclear
	default:
		return passes
	}
}

func (f findings) notes() []string {
	var notes []string
	for _, found := range slices.Concat(f.broken, f.misconfigured, f.unanswered) {
		notes = append(notes, found.text)
	}
	return notes
}

// outcome is one check's result. Only routed outcomes decide the exit status; an unrouted one is
// a control or an observation, so a bucket that needs leader routing still verifies.
type outcome struct {
	check   string
	routed  bool
	verdict verdict
	detail  string
	notes   []string

	// found is what the notes were written from, for a check that sorts its observations.
	found findings

	// protection marks a check of the bucket's keys and rules rather than of its behaviour.
	protection bool

	// measures is the numbers a detail was written from, for a check that injects a failure.
	measures map[string]int64
}

// kind is what sort of check an outcome is, as a report names it. An unrouted check is a control
// or an observation, and is not counted.
func (o outcome) kind() string {
	switch {
	case o.protection:
		return kindProtection
	case !o.routed:
		return kindControl
	default:
		return kindVerification
	}
}

// name tells an outcome from the same check's at the other routing mode.
func (o outcome) name() string {
	if !o.routed {
		return o.check + " (plain)"
	}
	return o.check
}

// side is one end of the pair, reached the same way whichever end it is.
type side struct {
	name string

	do func(request) answer
}

type driver struct {
	ctx   context.Context
	store *store
	peer  *peer
	cfg   settings

	// id names this run, and is part of every key it writes or names.
	id       string
	prefix   string
	written  []string
	outcomes []outcome

	// skew is the far side's clock minus this one's, so one firing instant can be expressed on
	// each side's own clock.
	skew time.Duration

	// abort is the client-side timeout injected into half the counter's increments, scaled to the
	// round trip so it lands inside an increment rather than before one has begun.
	abort time.Duration

	// sides is what each end of the run said it is, this side first. now is the run's one clock,
	// and started when it began.
	sides   [2]identity
	now     func() time.Time
	started time.Time

	// far follows which process answers for the far side.
	far tenure

	// out is where the run says what it finds.
	out io.Writer

	// patience is how long the far side is given to answer, and stopped is why the run ended
	// before its checks, or empty for one that ran them.
	patience time.Duration
	stopped  string

	// eligibility is the bucket's location type judged on its own. A deployment needs both this
	// and the verification below: measurements say what this bucket did under this load, and the
	// location type says what it is promised to do under any.
	eligibility outcome
}

func newDriver(ctx context.Context, s *store, cfg settings) *driver {
	id := ulid.Make().String()
	d := &driver{
		ctx:      ctx,
		store:    s,
		peer:     &peer{addr: cfg.peer, client: &http.Client{Timeout: 90 * time.Second}},
		cfg:      cfg,
		id:       id,
		prefix:   "fsm-probe/" + id + "/",
		abort:    abortFloor,
		patience: 2 * time.Minute,
		now:      time.Now,
		out:      os.Stdout,
	}
	d.started = d.now()
	d.eligibility = locationType(unclear, "the run stopped before it was read")
	return d
}

// drive runs every check and concludes. Every way out of it is through conclude, so a run that
// had a driver leaves a report, including one that could not begin.
func (d *driver) drive() error {
	here := side{name: d.cfg.region, do: func(r request) answer { return d.store.do(d.ctx, r) }}
	there := d.far.follow(side{name: d.cfg.peerRegion, do: func(r request) answer { return d.cfg.secrets.cleanAnswer(d.peer.do(d.ctx, r)) }})

	d.say("bucket=%s mode=%s rounds=%d burst=%d prefix=%s", d.store.bucket, d.cfg.mode, d.cfg.rounds, d.cfg.burst, d.prefix)
	if err := d.await(there); err != nil {
		d.far.settle("the wait for it to be ready")
		d.stopped = d.cfg.secrets.clean(err.Error())
		d.sides = [2]identity{identified(here, here.do(request{Op: "where"})), unidentifiedSide(there.name)}
		return d.conclude()
	}
	d.checkLocation(here, there)
	d.far.settle("the reading of the location type")
	d.measureSkew(there)
	d.far.settle("the measuring of the clock skew")

	switch d.cfg.mode {
	case "compare", "control":
		d.allChecks(here, there, true)
		d.allChecks(here, there, false)
	default:
		d.allChecks(here, there, true)
	}
	d.checkProtections(here, there)

	d.cleanUp(here)
	return d.conclude()
}

// locationVerdict judges a bucket's location constraint against what the backend needs: that two
// regions cannot each win the same conditional write. Tigris promises that of its Multi-region
// and Single-region types and explicitly not of Global or Dual-region, which are strongly
// consistent only within a region: the provider has an eligible type and this bucket is not one,
// so those are a matter of configuration. A constraint this does not recognise is not approved: an
// unknown promise is not a promise.
func locationVerdict(here, there string) (verdict, string) {
	switch {
	case here != there:
		return fails, fmt.Sprintf("the two regions report different location types, %q and %q", here, there)
	case here == "":
		return unclear, "the bucket reports no location constraint: on Tigris that is the Global default, which is not eligible, and on S3 it is us-east-1, which is — determine which before deploying"
	case here == "global", here == "auto":
		return misconfigured, fmt.Sprintf("%q is strongly consistent only within a region, so two regions can each win one conditional write", here)
	case strings.Contains(here, ","):
		return misconfigured, fmt.Sprintf("%q is a dual-region bucket, strongly consistent only within a region", here)
	default:
		return passes, fmt.Sprintf("%q is a single location, which is promised strongly consistent globally", here)
	}
}

// checkLocation records whether the bucket may be deployed across regions at all, separately from
// whether it behaved under load: a bucket can pass every measurement here and still be a type
// nobody promises will pass the next one.
func (d *driver) checkLocation(here, there side) {
	hereIs, thereIs := here.do(request{Op: "where"}), there.do(request{Op: "where"})
	d.say("%s: %s", here.name, hereIs.Body)
	d.say("%s: %s", there.name, thereIs.Body)

	v, detail := locationVerdict(hereIs.Location, thereIs.Location)
	if !hereIs.OK || !thereIs.OK {
		v, detail = unclear, fmt.Sprintf("the location could not be read: %s, %s", describe(hereIs), describe(thereIs))
	}
	d.sides = [2]identity{identified(here, hereIs), identified(there, thereIs)}
	d.eligibility = locationType(v, d.cfg.secrets.clean(detail))
	d.say("%-14s %-34s %-16s %s", v, d.eligibility.check, "eligibility", d.eligibility.detail)
}

func locationType(v verdict, detail string) outcome {
	return outcome{check: "bucket location type", routed: true, verdict: v, detail: detail}
}

// identified is what a side said it is. A side that did not say is known by its name alone, which
// leaves its build and its bucket unknown and so withholds approval.
func identified(s side, where answer) identity {
	said := unidentifiedSide(s.name)
	if where.Identity != nil && where.Identity.Identified {
		said = *where.Identity
	}
	said.Location = unknown
	if where.OK {
		said.Location = where.Location
	}
	if !said.Identified {
		return said
	}
	if said.Region != s.name {
		// The driver names its checks by the region it was told the peer is in. A peer that calls
		// itself something else is not the side those names describe.
		said.Region = fmt.Sprintf("%s (expected %s)", said.Region, s.name)
		said.Revision = unknown
	}
	return said
}

// allChecks runs every check at one routing mode. Leader-routed runs first in every mode, so no
// verdict can be an artefact of ordering.
func (d *driver) allChecks(here, there side, routed bool) {
	for _, pair := range [][2]side{{here, there}, {there, here}} {
		writer, reader := pair[0], pair[1]
		d.readAfterWrite(writer, reader, routed)
		d.readAfterCreate(writer, reader, routed)
		d.etagStable(writer, reader, routed)
		d.discardedAck(writer, reader, routed)
		d.ambiguousWrite(writer, reader, routed)
		d.staleETag(writer, reader, routed)
		d.visible(writer, reader, routed)
		d.deleteVisible(writer, reader, routed)
		d.conditionalDelete(writer, reader, routed)
		d.deleteThenRecreate(writer, reader, routed)
		d.listAfterCreate(writer, reader, routed)
		d.listAfterDelete(writer, reader, routed)
		d.listOrder(writer, reader, routed)
		d.listPagination(writer, reader, routed)
	}
	d.exclusiveUpdate(here, there, routed)
	d.exclusiveCreate(here, there, routed)
	d.counter(here, there, routed, false)
	d.counter(here, there, routed, true)
}

// key names an object and records it, so cleanup deletes exactly what the run wrote rather than a
// reconstruction of it. Only the driver's own goroutine calls this.
func (d *driver) key(format string, args ...any) string {
	key := d.prefix + fmt.Sprintf(format, args...)
	d.written = append(d.written, key)
	return key
}

// record keeps one check's outcome and prints it. Whatever it carries is cleaned of credentials
// first, so neither the line nor the report can hold one.
func (d *driver) record(o outcome) {
	d.far.settle(o.name())
	o.detail = d.cfg.secrets.clean(o.detail)
	o.notes = d.cfg.secrets.cleanAll(o.notes)
	for _, found := range [][]finding{o.found.broken, o.found.misconfigured, o.found.unanswered} {
		for i := range found {
			found[i].text = d.cfg.secrets.clean(found[i].text)
		}
	}
	for i := range o.found.controls {
		o.found.controls[i].Saw = d.cfg.secrets.clean(o.found.controls[i].Saw)
	}
	d.outcomes = append(d.outcomes, o)

	routing := "leader-routed"
	if !o.routed {
		routing = "plain"
		if d.cfg.mode == "control" {
			routing = "plain (control)"
		}
	}
	d.say("%-14s %-34s %-16s %s", o.verdict, o.check, routing, o.detail)
	for i, note := range o.notes {
		if i == 5 {
			d.say("               ... and %d more", len(o.notes)-5)
			return
		}
		d.say("               %s", note)
	}
}

// worstOf is a failure if anything was wrong, inconclusive if the only trouble was a read that
// never answered, and a pass otherwise: a request the store did not answer proves nothing either
// way, and must not read as either verdict.
func worstOf(notes, unanswered []string) verdict {
	switch {
	case len(notes) > 0:
		return fails
	case len(unanswered) > 0:
		return unclear
	default:
		return passes
	}
}

// verdictOf is passes when nothing was noted, and the given failure otherwise.
func verdictOf(notes []string, onNotes verdict) verdict {
	if len(notes) == 0 {
		return passes
	}
	return onNotes
}

func (d *driver) check(name string, writer, reader side, routed bool, v verdict, detail string, notes []string) {
	d.record(outcome{check: pairName(name, writer, reader), routed: routed, verdict: v, detail: detail, notes: notes})
}

// report records a check by what it found.
func (d *driver) report(check string, routed bool, f findings, detail string) {
	d.record(outcome{check: check, routed: routed, verdict: f.verdict(), detail: detail, notes: f.notes(), found: f})
}

// scope is one check's own corner of the run's prefix: where it lists, and where its keys go.
type scope struct {
	d    *driver
	name string
}

func (d *driver) scope(format string, args ...any) scope {
	return scope{d: d, name: fmt.Sprintf(format, args...)}
}

func (s scope) prefix() string {
	return s.d.prefix + s.name + "/"
}

func (s scope) key(format string, args ...any) string {
	return s.d.key("%s/%s", s.name, fmt.Sprintf(format, args...))
}

// summarize reports the run and decides its exit status. Only leader-routed checks count: a
// deliberately unrouted check failing is the expected finding on a bucket that needs routing, and
// must not make a successful verification look like a failure.
func (d *driver) summarize() error {
	routed, plain := d.tallies()
	if n := checks(plain); n > 0 {
		d.say("plain writes: %d of %d checks did not pass", n-plain[passes], n)
	}
	d.say("bucket location type: %s — %s", d.eligibility.verdict, d.eligibility.detail)
	d.say("leader-routed verification: %d of %d checks passed", routed[passes], checks(routed))
	for _, v := range failing() {
		d.say("  %-14s %d — %s", v, routed[v], v.meaning())
	}

	if err := refusal(d.refusals()); err != nil {
		return err
	}
	d.say("%s", d.approval())
	return nil
}

// refusal is the error a run ends with for these reasons, or nil for none.
func refusal(why []string) error {
	if len(why) == 0 {
		return nil
	}
	return fmt.Errorf("not approved: %s", strings.Join(why, "; "))
}

// tallies counts the outcomes by verdict: those that decide the result, and those that do not.
func (d *driver) tallies() (routed, plain map[verdict]int) {
	routed, plain = map[verdict]int{}, map[verdict]int{}
	for _, o := range d.outcomes {
		if o.routed {
			routed[o.verdict]++
			continue
		}
		plain[o.verdict]++
	}
	return routed, plain
}

// failing is every verdict that withholds approval, in the order a summary names them.
func failing() []verdict {
	return []verdict{fails, misconfigured, unclear}
}

func checks(tally map[verdict]int) int {
	n := 0
	for _, count := range tally {
		n += count
	}
	return n
}

// refusals is every reason the bucket is not approved, one per requirement and per failing
// verdict, so a bucket that is misconfigured is never reported as one the provider cannot serve.
// The location type and the measurements are separate requirements and both must hold: a bucket
// whose type is not eligible is not approved by having passed today's measurements. Nor is a
// result approved that cannot say what produced it, or that its two sides probed one bucket.
func (d *driver) refusals() []string {
	routed, _ := d.tallies()
	var why []string
	if d.stopped != "" {
		why = append(why, inconclusive("the run stopped before its checks: %s", d.stopped))
	}
	if v := d.eligibility.verdict; v != passes {
		why = append(why, fmt.Sprintf("the bucket's location type is %s, %s — %s", v, v.meaning(), d.eligibility.detail))
	}
	for _, v := range failing() {
		if n := routed[v]; n > 0 {
			why = append(why, fmt.Sprintf("%d of %d leader-routed checks are %s, %s", n, checks(routed), v, v.meaning()))
		}
	}
	return slices.Concat(why, d.unproven(), unidentified(d.sides), d.far.refusals())
}

// approval says what a passing run approved. Without the protection checks that is today's format
// only: nothing was learned about what a worker key may delete.
func (d *driver) approval() string {
	if d.cfg.protections == protectionsRequired {
		return "approved for deployment across regions, and its keys and lifecycle rules for storage format 2; on the permanent single keys the worker key was refused a conditional delete, and no other delete of them was sent"
	}
	return "approved for deployment across regions on today's storage format; the bucket's keys and lifecycle rules were not checked (FSM_PROBE_PROTECTIONS=require), so this does not approve activating format 2"
}

// await waits for the far side, so a machine still booting does not fail the run. The far side is
// ready once it reads a key nobody wrote and finds nothing there.
func (d *driver) await(there side) error {
	const between = 2 * time.Second
	deadline := time.Now().Add(d.patience)
	for {
		a := there.do(request{Op: "get", Key: d.prefix + "ping"})
		if a.Status == http.StatusNotFound {
			return nil
		}
		left := time.Until(deadline)
		if left <= 0 {
			return fmt.Errorf("the peer in %s at %s was not ready within %s, %s", there.name, d.peer.addr, d.patience, describe(a))
		}
		time.Sleep(min(between, left))
	}
}

// measureSkew estimates the far side's clock offset from round trips, so the simultaneity the
// exclusivity checks rest on can be stated rather than assumed.
func (d *driver) measureSkew(there side) {
	var best, offset time.Duration
	for i := range 7 {
		sent := time.Now()
		a := there.do(request{Op: "get", Key: d.prefix + "ping"})
		rtt := time.Since(sent)
		if i == 0 || rtt < best {
			best, offset = rtt, time.UnixMilli(a.Now).Sub(sent.Add(rtt/2))
		}
	}
	d.skew = offset
	d.abort = max(abortFloor, counterAbort*best)
	d.say("clock skew %s, best round trip %s, firing lead %s, counter abort %s",
		offset.Round(time.Millisecond), best.Round(time.Millisecond), d.cfg.lead, d.abort.Round(time.Millisecond))
}

// fireTogether runs one operation on each side at the same true instant, each expressed on its
// own clock.
func (d *driver) fireTogether(a, b side, ra, rb request) (answer, answer) {
	at := time.Now().Add(d.cfg.lead)
	ra.At = at.UnixMilli()
	rb.At = at.Add(d.skew).UnixMilli()

	var (
		aa, ab answer
		wg     sync.WaitGroup
	)
	wg.Go(func() { aa = a.do(ra) })
	wg.Go(func() { ab = b.do(rb) })
	wg.Wait()
	return aa, ab
}

// describe names an answer for a failure note, without pretending to know why it failed.
func describe(a answer) string {
	switch {
	case a.OK:
		return "succeeded"
	case a.Status != 0:
		return fmt.Sprintf("status %d", a.Status)
	default:
		return "no answer: " + a.Err
	}
}

// readAfterWrite: a write acknowledged on one side is visible to a consistent read on the other,
// for a key that already exists.
func (d *driver) readAfterWrite(writer, reader side, routed bool) {
	var notes []string
	for round := range d.cfg.rounds {
		key := d.key("raw-%s-%t-%d", writer.name, routed, round)
		if first := writer.do(request{Op: "put", Key: key, Body: "v1", Routed: routed}); !first.OK {
			notes = append(notes, fmt.Sprintf("round %d: first write %s", round, describe(first)))
			continue
		}
		if second := writer.do(request{Op: "put", Key: key, Body: "v2", Routed: routed}); !second.OK {
			notes = append(notes, fmt.Sprintf("round %d: second write %s", round, describe(second)))
			continue
		}
		switch read := reader.do(request{Op: "get", Key: key}); {
		case !read.OK:
			notes = append(notes, fmt.Sprintf("round %d: read %s", round, describe(read)))
		case read.Body != "v2":
			notes = append(notes, fmt.Sprintf("round %d: read %q, want \"v2\"", round, read.Body))
		}
	}
	d.check("read-after-write", writer, reader, routed, verdictOf(notes, fails), d.rounds(), notes)
}

// readAfterCreate: a create acknowledged on one side is never not-found to a consistent read on
// the other. A wrong not-found is worse than a stale body: it reads as "no such run".
func (d *driver) readAfterCreate(writer, reader side, routed bool) {
	var notes []string
	for round := range d.cfg.rounds {
		key := d.key("rac-%s-%t-%d", writer.name, routed, round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}
		switch read := reader.do(request{Op: "get", Key: key}); {
		case read.Status == http.StatusNotFound:
			notes = append(notes, fmt.Sprintf("round %d: not-found for a key just created", round))
		case !read.OK:
			notes = append(notes, fmt.Sprintf("round %d: read %s", round, describe(read)))
		case read.Body != "created":
			notes = append(notes, fmt.Sprintf("round %d: read %q", round, read.Body))
		}
	}
	d.check("read-after-create", writer, reader, routed, verdictOf(notes, fails), d.rounds(), notes)
}

// etagStable: the ETag a conditional write returns is the one a later consistent read returns, on
// both sides. A cached-ETag compare-and-swap rests on this.
func (d *driver) etagStable(writer, reader side, routed bool) {
	var notes []string
	for round := range d.cfg.rounds {
		key := d.key("etag-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "one", Routed: routed})
		if !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}
		if near := writer.do(request{Op: "get", Key: key}); near.ETag != created.ETag {
			notes = append(notes, fmt.Sprintf("round %d: create gave %s, local read %s", round, created.ETag, near.ETag))
		}
		if far := reader.do(request{Op: "get", Key: key}); far.ETag != created.ETag {
			notes = append(notes, fmt.Sprintf("round %d: create gave %s, %s read %s", round, created.ETag, reader.name, far.ETag))
		}

		updated := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "two", Routed: routed})
		if !updated.OK {
			notes = append(notes, fmt.Sprintf("round %d: update %s", round, describe(updated)))
			continue
		}
		if far := reader.do(request{Op: "get", Key: key}); far.ETag != updated.ETag {
			notes = append(notes, fmt.Sprintf("round %d: update gave %s, %s read %s", round, updated.ETag, reader.name, far.ETag))
		}
	}
	d.check("etag stable", writer, reader, routed, verdictOf(notes, fails), d.rounds(), notes)
}

// discardedAck simulates a lost acknowledgement by throwing away an answer the writer did in fact
// receive. It does not create transport-level ambiguity — ambiguousWrite does that — so what it
// exercises is only the recovery a writer performs afterwards: that a re-read shows the write
// landed, body and ETag both, and that re-sending the same conditional write on the spent ETag is
// refused rather than applied a second time.
func (d *driver) discardedAck(writer, reader side, routed bool) {
	var notes []string
	for round := range d.cfg.rounds {
		key := d.key("ack-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "base", Routed: routed})
		if !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}
		landed := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "updated", Routed: routed})
		if !landed.OK {
			notes = append(notes, fmt.Sprintf("round %d: update %s", round, describe(landed)))
			continue
		}

		switch reread := reader.do(request{Op: "get", Key: key}); {
		case !reread.OK:
			notes = append(notes, fmt.Sprintf("round %d: re-read %s", round, describe(reread)))
		case reread.Body != "updated":
			notes = append(notes, fmt.Sprintf("round %d: re-read %q, want \"updated\"", round, reread.Body))
		case reread.ETag != landed.ETag:
			notes = append(notes, fmt.Sprintf("round %d: re-read gave %s, the write gave %s", round, reread.ETag, landed.ETag))
		}

		retry := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "retried", Routed: routed})
		if retry.Status != http.StatusPreconditionFailed {
			notes = append(notes, fmt.Sprintf("round %d: the retry on the spent etag %s, want status 412", round, describe(retry)))
		}
		if after := reader.do(request{Op: "get", Key: key}); after.Body != "updated" {
			notes = append(notes, fmt.Sprintf("round %d: the refused retry left %q", round, after.Body))
		}
	}
	d.check("discarded ack", writer, reader, routed, verdictOf(notes, fails), d.rounds(), notes)
}

// ambiguousWrite aborts a conditional write client-side while it is in flight, so the writer
// genuinely cannot tell whether it landed. What the store owes is that the object is left at
// exactly one of the two values with an ETag that matches it: never a third value, and never the
// old body under a new ETag.
func (d *driver) ambiguousWrite(writer, reader side, routed bool) {
	var notes, unexpected []string
	landed, untouched, finished, interrupted := 0, 0, 0, 0

	// The abort has to fire while the write is still in flight, and how long that is cannot be
	// known in advance: a warm connection to a near region answers in single-digit milliseconds, a
	// far one in hundreds. Start at half the time the create took and halve it after every round
	// the write outran, so the probe converges on a timeout that interrupts rather than assuming
	// one.
	var abort time.Duration
	for round := range d.cfg.rounds {
		key := d.key("ambig-%s-%t-%d", writer.name, routed, round)
		began := time.Now()
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "before", Routed: routed})
		if abort == 0 {
			abort = max(abortFloor, time.Since(began)/2)
		}
		if !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}

		// Only a write the injected deadline cut off was ambiguous. A 500 or a 412 is an answer,
		// and an answer tells the writer what happened — so what the object holds afterwards says
		// nothing about an interrupted write, and the round is set aside rather than counted.
		attempt := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "after", Routed: routed, Abort: int(abort.Milliseconds())})
		switch {
		case attempt.OK:
			finished++
			abort = max(abortFloor, abort/2)
		case attempt.Aborted:
			interrupted++
		default:
			unexpected = append(unexpected, fmt.Sprintf("round %d: the write answered %s instead of being cut off, so the round says nothing about ambiguity", round, describe(attempt)))
			continue
		}

		after := reader.do(request{Op: "get", Key: key})
		switch {
		case !after.OK:
			notes = append(notes, fmt.Sprintf("round %d: re-read after the aborted write %s", round, describe(after)))
		case after.Body == "after" && after.ETag != created.ETag:
			landed++
		case after.Body == "before" && after.ETag == created.ETag:
			untouched++
		case after.Body == "after" || after.Body == "before":
			notes = append(notes, fmt.Sprintf("round %d: body %q under etag %s, which belongs to the other value", round, after.Body, after.ETag))
		default:
			notes = append(notes, fmt.Sprintf("round %d: left %q, which is neither value", round, after.Body))
		}
	}
	// If no write was ever cut off, the check exercised only the ordinary path and has shown
	// nothing about ambiguity, whatever the rounds that did run concluded.
	detail := fmt.Sprintf("%s, %d interrupted (%d landed, %d untouched), %d finished first, final abort %s",
		d.rounds(), interrupted, landed, untouched, finished, abort.Round(time.Millisecond))
	v := worstOf(notes, unexpected)
	if v == passes && interrupted == 0 {
		v, detail = unclear, detail+"; no write was interrupted, so ambiguity was not exercised"
	}
	d.record(outcome{
		check: pairName("ambiguous write", writer, reader), routed: routed, verdict: v, detail: detail,
		notes: append(notes, unexpected...),
		measures: map[string]int64{
			"rounds":         int64(d.cfg.rounds),
			"interrupted":    int64(interrupted),
			"landed":         int64(landed),
			"untouched":      int64(untouched),
			"finished_first": int64(finished),
			"final_abort_ms": abort.Milliseconds(),
		},
	})
}

// staleETag: a conditional write on an ETag several writes out of date is refused and leaves the
// current state alone.
func (d *driver) staleETag(writer, reader side, routed bool) {
	var notes []string
	for round := range d.cfg.rounds {
		key := d.key("stale-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "gen-0", Routed: routed})
		if !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}

		etag, current := created.ETag, "gen-0"
		for gen := 1; gen <= 3; gen++ {
			body := fmt.Sprintf("gen-%d", gen)
			written := writer.do(request{Op: "put-if-match", Key: key, ETag: etag, Body: body, Routed: routed})
			if !written.OK {
				notes = append(notes, fmt.Sprintf("round %d: gen %d %s", round, gen, describe(written)))
				break
			}
			etag, current = written.ETag, body
		}

		if stale := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "clobbered", Routed: routed}); stale.Status != http.StatusPreconditionFailed {
			notes = append(notes, fmt.Sprintf("round %d: the stale write %s, want status 412", round, describe(stale)))
		}
		if after := reader.do(request{Op: "get", Key: key}); after.Body != current {
			notes = append(notes, fmt.Sprintf("round %d: the refused write left %q, want %q", round, after.Body, current))
		}
	}
	d.check("stale etag", writer, reader, routed, verdictOf(notes, fails), "3 intervening writes per round", notes)
}

// visible separates the two things a read owes. The first read after an acknowledged write must
// already see it — that is linearizability, and every miss is a failure however quickly the write
// turns up afterwards. How long a missed write then takes to appear is reported beside it, as the
// size of the window in which two regions disagree, never as the criterion.
func (d *driver) visible(writer, reader side, routed bool) {
	var (
		notes  []string
		delays []time.Duration
		missed int
		never  int
	)
	for round := range d.cfg.rounds {
		key := d.key("visible-%s-%t-%d", writer.name, routed, round)
		written := writer.do(request{Op: "put-if-absent", Key: key, Body: "written", Routed: routed})
		if !written.OK {
			notes = append(notes, fmt.Sprintf("round %d: write %s", round, describe(written)))
			continue
		}

		first := reader.do(request{Op: "get", Key: key})
		if first.OK && first.Body == "written" {
			continue
		}
		missed++
		notes = append(notes, fmt.Sprintf("round %d: the first read after the write %s", round, describe(first)))

		delay, appeared := d.waitVisible(reader, key, "written")
		if !appeared {
			never++
			continue
		}
		delays = append(delays, delay)
	}

	detail := fmt.Sprintf("%s, %d first reads missed the write", d.rounds(), missed)
	if len(delays) > 0 {
		slices.Sort(delays)
		detail += fmt.Sprintf(", appearing after a median %s and up to %s", delays[len(delays)/2].Round(time.Millisecond), delays[len(delays)-1].Round(time.Millisecond))
	}
	if never > 0 {
		detail += fmt.Sprintf(", %d never appeared within %s", never, visibleCap)
	}
	d.check("first-read visibility", writer, reader, routed, verdictOf(notes, fails), detail, notes)
}

func (d *driver) waitVisible(reader side, key, want string) (time.Duration, bool) {
	began := time.Now()
	for time.Since(began) < visibleCap {
		if read := reader.do(request{Op: "get", Key: key}); read.OK && read.Body == want {
			return time.Since(began), true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return 0, false
}

// deleteVisible: a delete acknowledged on one side is not-found to a consistent read on the
// other. A lock release is a delete, and a start that still sees a released lock refuses a
// resource that is free.
func (d *driver) deleteVisible(writer, reader side, routed bool) {
	var notes, unanswered []string
	for round := range d.cfg.rounds {
		key := d.key("del-%s-%t-%d", writer.name, routed, round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "lock", Routed: routed}); !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}
		if gone := writer.do(request{Op: "delete", Key: key, Routed: routed}); !gone.OK {
			notes = append(notes, fmt.Sprintf("round %d: delete %s", round, describe(gone)))
			continue
		}
		switch read := reader.do(request{Op: "get", Key: key}); {
		case read.Status == http.StatusNotFound:
		case read.OK:
			notes = append(notes, fmt.Sprintf("round %d: the deleted key still reads %q", round, read.Body))
		default:
			unanswered = append(unanswered, fmt.Sprintf("round %d: the read after the delete %s, so it says nothing", round, describe(read)))
		}
	}
	d.check("delete visible", writer, reader, routed, worstOf(notes, unanswered), d.rounds(), append(notes, unanswered...))
}

// attempt is one side's write in a race, and what the store answered it.
type attempt struct {
	side side
	body string
	got  answer
}

// raceVerdict judges one pair of conditional writes issued at the same instant. Exclusivity is one
// success and one explicit 412. A success paired with a timeout, a 500 or a 409 says nothing
// about whether the store would have serialized the two, so it is inconclusive — never a pass.
func raceVerdict(a, b attempt) (winner attempt, v verdict, detail string) {
	switch {
	case a.got.OK && b.got.OK:
		return attempt{}, fails, "both writes succeeded"
	case a.got.OK && b.got.Status == http.StatusPreconditionFailed:
		return a, passes, ""
	case b.got.OK && a.got.Status == http.StatusPreconditionFailed:
		return b, passes, ""
	case a.got.Status == http.StatusPreconditionFailed && b.got.Status == http.StatusPreconditionFailed:
		return attempt{}, fails, "neither write won; both were refused"
	default:
		return attempt{}, unclear, fmt.Sprintf("one side %s and the other %s, so neither won on a precondition", describe(a.got), describe(b.got))
	}
}

// exclusiveUpdate: of two If-Match writes on one ETag, issued from both regions at one instant,
// exactly one succeeds and the other is refused on the precondition, and both regions then read
// the winner's body under the winner's ETag. This is what a manifest compare-and-swap is, and the
// property the backend has no recovery from losing.
func (d *driver) exclusiveUpdate(a, b side, routed bool) {
	var notes []string
	tally := map[verdict]int{}
	for round := range d.cfg.rounds {
		key := d.key("excl-update-%t-%d", routed, round)
		created := a.do(request{Op: "put-if-absent", Key: key, Body: "base", Routed: routed})
		if !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			tally[unclear]++
			continue
		}

		fromA, fromB := "from-"+a.name, "from-"+b.name
		ra, rb := d.fireTogether(a, b,
			request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: fromA, Routed: routed},
			request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: fromB, Routed: routed})

		won, v, why := raceVerdict(attempt{side: a, body: fromA, got: ra}, attempt{side: b, body: fromB, got: rb})
		tally[v]++
		if v != passes {
			notes = append(notes, fmt.Sprintf("round %d: %s", round, why))
			continue
		}
		notes = append(notes, d.agreeOnWinner(round, key, a, b, won)...)
	}
	d.record(outcome{check: "if-match exclusivity " + a.name + "|" + b.name, routed: routed, verdict: tallyVerdict(tally, notes), detail: d.pairs(tally), notes: notes})
}

// exclusiveCreate: of two If-None-Match creates of one key, issued from both regions at one
// instant, exactly one succeeds and the other is refused. This is what a lock acquisition is.
func (d *driver) exclusiveCreate(a, b side, routed bool) {
	var notes []string
	tally := map[verdict]int{}
	for round := range d.cfg.rounds {
		key := d.key("excl-create-%t-%d", routed, round)
		fromA, fromB := "from-"+a.name, "from-"+b.name
		ra, rb := d.fireTogether(a, b,
			request{Op: "put-if-absent", Key: key, Body: fromA, Routed: routed},
			request{Op: "put-if-absent", Key: key, Body: fromB, Routed: routed})

		won, v, why := raceVerdict(attempt{side: a, body: fromA, got: ra}, attempt{side: b, body: fromB, got: rb})
		tally[v]++
		if v != passes {
			notes = append(notes, fmt.Sprintf("round %d: %s", round, why))
			continue
		}
		notes = append(notes, d.agreeOnWinner(round, key, a, b, won)...)
	}
	d.record(outcome{check: "create exclusivity " + a.name + "|" + b.name, routed: routed, verdict: tallyVerdict(tally, notes), detail: d.pairs(tally), notes: notes})
}

// agreeOnWinner checks that both regions read the same surviving body under the same ETag, and
// that it is the one the winning write returned. A race the store serialized but then shows
// differently in each region is not a serialized race.
func (d *driver) agreeOnWinner(round int, key string, a, b side, won attempt) []string {
	var notes []string
	for _, reader := range []side{a, b} {
		switch read := reader.do(request{Op: "get", Key: key}); {
		case !read.OK:
			notes = append(notes, fmt.Sprintf("round %d: %s could not read the winner: %s", round, reader.name, describe(read)))
		case read.Body != won.body:
			notes = append(notes, fmt.Sprintf("round %d: %s reads %q, %s won with %q", round, reader.name, read.Body, won.side.name, won.body))
		case read.ETag != won.got.ETag:
			notes = append(notes, fmt.Sprintf("round %d: %s reads etag %s, the winning write returned %s", round, reader.name, read.ETag, won.got.ETag))
		}
	}
	return notes
}

// tallyVerdict is the worst verdict any round reached: one both-won round is a failure however
// many rounds behaved.
func tallyVerdict(tally map[verdict]int, notes []string) verdict {
	switch {
	case tally[fails] > 0:
		return fails
	case tally[unclear] > 0:
		return unclear
	default:
		return verdictOf(notes, fails)
	}
}

// counterVerdict judges one counter race. Every acknowledged value must be unique, and the
// persisted counter must be at least the highest acknowledged one. With no aborts injected every
// increment must complete and the counter must be dense; with aborts, gaps are expected — a write
// that landed unseen consumes a value — but both regions must still have got somewhere, or the
// check has not exercised contention at all.
func counterVerdict(ra, rb answer, burst int, aborted bool, final string) (verdict, []string, string) {
	claimed := slices.Concat(ra.Values, rb.Values)
	slices.Sort(claimed)

	var notes []string
	for i := 1; i < len(claimed); i++ {
		if claimed[i] == claimed[i-1] {
			notes = append(notes, fmt.Sprintf("value %d was allocated twice", claimed[i]))
		}
	}

	last, err := strconv.ParseInt(strings.TrimSpace(final), 10, 64)
	switch {
	case err != nil:
		notes = append(notes, fmt.Sprintf("the counter does not read as a number: %q", final))
	case len(claimed) > 0 && last < claimed[len(claimed)-1]:
		notes = append(notes, fmt.Sprintf("the counter is %d, below the highest acknowledged value %d", last, claimed[len(claimed)-1]))
	}

	detail := fmt.Sprintf("%d increments from each side, %d acknowledged (%d and %d), counter %q", burst, len(claimed), len(ra.Values), len(rb.Values), strings.TrimSpace(final))
	// Only where the counter and the acknowledged values agree so far: a counter that failed
	// either test above must not be described as holding to anything.
	if aborted && err == nil && len(notes) == 0 && len(claimed) > 0 {
		detail += "; " + surplus(last, len(claimed), claimed[len(claimed)-1])
	}
	if !aborted {
		if len(claimed) != 2*burst {
			notes = append(notes, fmt.Sprintf("%d of %d increments completed with no aborts injected: %s %s", len(claimed), 2*burst, ra.Err, rb.Err))
		}
		if err == nil && last != int64(2*burst) {
			notes = append(notes, fmt.Sprintf("the counter is %d after %d increments with no aborts injected, so it is not dense", last, 2*burst))
		}
	}
	if aborted && (len(ra.Values) == 0 || len(rb.Values) == 0) {
		notes = append(notes, "one region acknowledged no increments at all, so contention was not exercised")
	}

	if len(claimed) == 0 {
		return unclear, notes, detail
	}
	return verdictOf(notes, fails), notes, detail
}

// surplus says how a counter under aborts compares with what was acknowledged, for a counter no
// value was allocated twice from and that is not below the highest one acknowledged. It reports
// what was observed and no cause: a counter above the acknowledged count is what an increment
// applied without its side learning so leaves behind, and an injected abort, a timeout and a lost
// response all do that alike. The probe sees the surplus, not which of them it was.
func surplus(counter int64, acknowledged int, highest int64) string {
	beyond := counter - int64(acknowledged)
	if beyond == 0 {
		return fmt.Sprintf("the highest acknowledged value is %d, and the counter equals the %d acknowledged", highest, acknowledged)
	}
	return fmt.Sprintf("the highest acknowledged value is %d, and the counter is %d above the %d acknowledged, which is consistent with increments applied without being acknowledged", highest, beyond, acknowledged)
}

func (d *driver) counter(a, b side, routed, aborted bool) {
	key := d.key("counter-%t-%t", routed, aborted)
	abort := 0
	label := "counter " + a.name + "|" + b.name
	if aborted {
		abort = int(d.abort.Milliseconds())
		label += " under aborts"
	}

	ra, rb := d.fireTogether(a, b,
		request{Op: "burst", Key: key, N: d.cfg.burst, Abort: abort, Routed: routed},
		request{Op: "burst", Key: key, N: d.cfg.burst, Abort: abort, Routed: routed})

	final := a.do(request{Op: "get", Key: key})
	v, notes, detail := counterVerdict(ra, rb, d.cfg.burst, aborted, final.Body)
	d.record(outcome{
		check: label, routed: routed, verdict: v, detail: detail, notes: notes,
		measures: counted(ra, rb, d.cfg.burst, abort, final.Body),
	})
}

// counted is the numbers a counter check's detail is written from. A counter that does not read as
// a number has none to give, and is left out.
func counted(ra, rb answer, burst, abortMs int, final string) map[string]int64 {
	measures := map[string]int64{
		"increments_sent_each_side": int64(burst),
		"acknowledged_first_side":   int64(len(ra.Values)),
		"acknowledged_second_side":  int64(len(rb.Values)),
		"abort_ms":                  int64(abortMs),
	}
	if claimed := slices.Concat(ra.Values, rb.Values); len(claimed) > 0 {
		measures["highest_acknowledged"] = slices.Max(claimed)
	}
	if last, err := strconv.ParseInt(strings.TrimSpace(final), 10, 64); err == nil {
		measures["counter"] = last
	}
	return measures
}

// conditionalDeleteCheck is the name conditionalDelete records under. The protection checks look
// it up: nothing is sent at a permanent key from a side where it did not pass.
const conditionalDeleteCheck = "conditional delete"

// conditionalDelete: a delete under If-Match removes the object its etag was read from and
// refuses one that has changed since. The backend releases a resource lock this way, so a refusal
// that deleted anyway would let a start take a resource another run holds.
func (d *driver) conditionalDelete(writer, reader side, routed bool) {
	var notes []string
	for round := range d.cfg.rounds {
		key := d.key("cdel-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "held", Routed: routed})
		if !created.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}

		// Replacing it makes the etag just read stale, as a lock retaken by another run does.
		replaced := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "retaken", Routed: routed})
		if !replaced.OK {
			notes = append(notes, fmt.Sprintf("round %d: replace %s", round, describe(replaced)))
			continue
		}

		stale := writer.do(request{Op: "delete-if-match", Key: key, ETag: created.ETag, Routed: routed})
		switch {
		case stale.OK:
			notes = append(notes, fmt.Sprintf("round %d: the stale etag deleted the object that replaced it", round))
			continue
		case !refusedDelete(stale):
			notes = append(notes, fmt.Sprintf("round %d: the stale delete %s, which is neither a refusal nor a conflict", round, describe(stale)))
			continue
		}

		switch after := reader.do(request{Op: "get", Key: key}); {
		case !after.OK:
			notes = append(notes, fmt.Sprintf("round %d: reading back after the refused delete %s", round, describe(after)))
			continue
		case after.Body != "retaken":
			notes = append(notes, fmt.Sprintf("round %d: the refused delete left %q", round, after.Body))
			continue
		}

		if matched := writer.do(request{Op: "delete-if-match", Key: key, ETag: replaced.ETag, Routed: routed}); !matched.OK {
			notes = append(notes, fmt.Sprintf("round %d: the matching delete %s", round, describe(matched)))
		}
	}
	d.check(conditionalDeleteCheck, writer, reader, routed, verdictOf(notes, fails), d.rounds(), notes)
}

// deleteThenRecreate asks whether an etag read before a delete can remove the object that takes
// the key afterwards. S3 etags are a hash of content, so a successor holding the same bytes is
// expected to carry the same etag and be deletable under it; that arm is reported, not failed,
// because the backend never recreates a lock with another run's content. A successor holding
// *different* bytes must be safe, and that is what this fails on: it is the case the backend's
// conditional lock release relies on.
func (d *driver) deleteThenRecreate(writer, reader side, routed bool) {
	var notes []string
	sameETag := 0
	for round := range d.cfg.rounds {
		key := d.key("recreate-%s-%t-%d", writer.name, routed, round)
		first := writer.do(request{Op: "put-if-absent", Key: key, Body: "run-one", Routed: routed})
		if !first.OK {
			notes = append(notes, fmt.Sprintf("round %d: create %s", round, describe(first)))
			continue
		}
		if gone := writer.do(request{Op: "delete-if-match", Key: key, ETag: first.ETag, Routed: routed}); !gone.OK {
			notes = append(notes, fmt.Sprintf("round %d: deleting the first object %s", round, describe(gone)))
			continue
		}

		// The successor is another run, so its bytes differ, as two runs' lock bodies do.
		second := writer.do(request{Op: "put-if-absent", Key: key, Body: "run-two", Routed: routed})
		if !second.OK {
			notes = append(notes, fmt.Sprintf("round %d: recreating the key %s", round, describe(second)))
			continue
		}

		stale := writer.do(request{Op: "delete-if-match", Key: key, ETag: first.ETag, Routed: routed})
		if stale.OK {
			notes = append(notes, fmt.Sprintf("round %d: the deleted object's etag removed the run that took the key after it", round))
			continue
		}
		if !refusedDelete(stale) {
			notes = append(notes, fmt.Sprintf("round %d: the stale delete %s, which is neither a refusal nor a conflict", round, describe(stale)))
			continue
		}
		if after := reader.do(request{Op: "get", Key: key}); !after.OK || after.Body != "run-two" {
			notes = append(notes, fmt.Sprintf("round %d: after the refused delete the successor %s", round, describe(after)))
			continue
		}
		writer.do(request{Op: "delete-if-match", Key: key, ETag: second.ETag, Routed: routed})

		// The same bytes again. Where an etag is a hash of content this successor carries the
		// deleted object's etag and is deletable under it, which is reported rather than failed:
		// the backend writes a run's own version into its lock, so two runs never hold the same
		// bytes, and nothing it does relies on this case being safe.
		twin := d.key("twin-%s-%t-%d", writer.name, routed, round)
		once := writer.do(request{Op: "put-if-absent", Key: twin, Body: "same", Routed: routed})
		if !once.OK {
			continue
		}
		writer.do(request{Op: "delete-if-match", Key: twin, ETag: once.ETag, Routed: routed})
		if again := writer.do(request{Op: "put-if-absent", Key: twin, Body: "same", Routed: routed}); !again.OK {
			continue
		}
		if writer.do(request{Op: "delete-if-match", Key: twin, ETag: once.ETag, Routed: routed}).OK {
			sameETag++
		}
	}
	detail := fmt.Sprintf("%s, a successor holding different bytes was always safe; one holding the same bytes was deletable under the old etag in %d of %d",
		d.rounds(), sameETag, d.cfg.rounds)
	d.check("delete then recreate", writer, reader, routed, verdictOf(notes, fails), detail, notes)
}

// refusedDelete reports a conditional delete the storage turned down rather than performed. A 409
// is a concurrent conditional write on the key, which refuses this delete just as a 412 does.
func refusedDelete(a answer) bool {
	return a.Status == http.StatusPreconditionFailed || a.Status == http.StatusConflict
}

func (d *driver) rounds() string { return fmt.Sprintf("%d rounds", d.cfg.rounds) }

func (d *driver) pairs(tally map[verdict]int) string {
	return fmt.Sprintf("%d simultaneous pairs: %d exclusive, %d not, %d inconclusive",
		d.cfg.rounds, tally[passes], tally[fails], tally[unclear])
}

func (d *driver) cleanUp(here side) {
	gone, left := 0, 0
	for _, key := range d.written {
		if here.do(request{Op: "delete", Key: key}).OK {
			gone++
			continue
		}
		left++
	}
	d.say("cleanup: %d objects deleted, %d refused", gone, left)
}
