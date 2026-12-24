package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/cenkalti/backoff/v4"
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
//
// Silence never erases a fault already proven. A check that meets a request nobody answered still
// judges everything it was told before it, and records the silence beside what that shows.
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

// silence records a request that was not answered, or not in a way that says anything. An answer
// goes to missed, which asks whether it was one; a call here says why its status does not decide.
func (f *findings) silence(about, format string, args ...any) {
	f.unanswered = append(f.unanswered, finding{about: about, text: fmt.Sprintf(format, args...)})
}

// missed records a request that did not do what the check needed of it: silence if nobody said
// what became of it, and a fault if storage answered and refused.
func (f *findings) missed(about string, a answer, format string, args ...any) {
	if shortfall(a) == unclear {
		f.silence(about, format, args...)
		return
	}
	f.fault(about, format, args...)
}

// shortfall is what a request that did not do what was needed of it shows.
func shortfall(a answer) verdict {
	if a.unanswered() {
		return unclear
	}
	return fails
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

	// uncompared is set when no answer from the far side carried a clock to take the skew from.
	uncompared bool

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

	// interrupted is set when the run was told to end before its checks were done, and left is
	// every key it wrote that its cleanup could not delete.
	interrupted bool
	left        []string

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
		peer:     &peer{addr: cfg.peer, client: newPeerClient(), patience: peerPatience},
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
	sending, stop := lingering(d.ctx)
	defer stop()
	here := d.untilInterrupted(side{name: d.cfg.region, do: func(r request) answer { return d.store.do(sending, r) }})
	there := d.far.follow(d.untilInterrupted(side{name: d.cfg.peerRegion, do: func(r request) answer { return d.cfg.secrets.cleanAnswer(d.peer.do(sending, r)) }}))

	d.say("bucket=%s mode=%s rounds=%d burst=%d prefix=%s", d.store.bucket, d.cfg.mode, d.cfg.rounds, d.cfg.burst, d.prefix)
	if err := d.await(there); err != nil {
		d.far.settle("the wait for it to be ready")
		d.stopped = d.cfg.secrets.clean(err.Error())
		d.sides = [2]identity{identified(here, here.do(request{Op: "where"})), unidentifiedSide(there.name)}
		return d.conclude()
	}
	d.checkLocation(here, there)
	d.far.settle("the reading of the location type")
	d.checkVersioning(here, there)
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
	d.interrupted = d.ctx.Err() != nil

	// Whatever ended the checks, what they wrote is deleted, on a context an interruption has not
	// ended. An object left under the store's key prefix would make it look in use.
	outlasting := context.WithoutCancel(d.ctx)
	d.cleanUp(side{name: here.name, do: func(r request) answer { return d.store.do(outlasting, r) }})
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
	case slices.Contains(multiRegions(), here):
		return passes, fmt.Sprintf("%q is a multi-region bucket, which is promised strongly consistent globally", here)
	case slices.Contains(singleRegions(), here):
		return passes, fmt.Sprintf("%q is a single region, which is promised strongly consistent globally", here)
	default:
		return unclear, fmt.Sprintf("%q is not a location this probe knows, so it cannot say what the provider promises of it; if the provider documents it as strongly consistent globally, add it to the probe's list", here)
	}
}

// multiRegions is the geographies Tigris documents for its Multi-region type:
// https://www.tigrisdata.com/docs/buckets/locations/, read 2026-12-22. A new one belongs here once
// that page promises the type strong consistency globally.
func multiRegions() []string { return []string{"usa", "eur"} }

// singleRegions is every location that names one region. Tigris's are the codes it documents,
// https://www.tigrisdata.com/docs/concepts/regions/, read 2026-12-22, those it lists only for
// Fly.io included. S3's are the location constraints the SDK enumerates, which a later SDK extends:
// a bucket there is in one region, and S3 is strongly consistent. us-east-1 is not among them,
// because S3 answers it with no constraint, which does not say whose default it is.
func singleRegions() []string {
	regions := []string{"sjc", "ord", "iad", "ams", "fra", "lhr", "sin", "nrt", "syd", "gru", "jnb"}
	for _, constraint := range types.BucketLocationConstraint("").Values() {
		regions = append(regions, string(constraint))
	}
	return regions
}

// judgeLocation judges the bucket's location type as each side read it. One side is enough to show
// an ineligible type and never enough to approve one. A read that was refused, whatever the
// status, says nothing of the type: it is the bucket that is judged here, not the call.
func judgeLocation(here, there answer) (verdict, string) {
	if here.OK && there.OK {
		return locationVerdict(here.Location, there.Location)
	}
	unread := fmt.Sprintf("the location could not be read: %s, %s", describe(here), describe(there))
	for _, read := range []answer{here, there} {
		if !read.OK {
			continue
		}
		if v, detail := locationVerdict(read.Location, read.Location); v == misconfigured {
			return v, detail + "; from one side " + unread
		}
	}
	return unclear, unread
}

// checkLocation records whether the bucket may be deployed across regions at all, separately from
// whether it behaved under load: a bucket can pass every measurement here and still be a type
// nobody promises will pass the next one.
func (d *driver) checkLocation(here, there side) {
	hereIs, thereIs := here.do(request{Op: "where"}), there.do(request{Op: "where"})
	d.say("%s: %s", here.name, hereIs.Body)
	d.say("%s: %s", there.name, thereIs.Body)

	v, detail := judgeLocation(hereIs, thereIs)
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
		for _, check := range []func(writer, reader side, routed bool){
			d.readAfterWrite,
			d.readAfterCreate,
			d.etagStable,
			d.discardedAck,
			d.ambiguousWrite,
			d.staleETag,
			d.visible,
			d.deleteVisible,
			d.conditionalDelete,
			d.deleteThenRecreate,
			d.listAfterCreate,
			d.listAfterDelete,
			d.listOrder,
			d.listPagination,
		} {
			d.unlessOver(func() { check(pair[0], pair[1], routed) })
		}
	}
	d.unlessOver(func() { d.exclusiveUpdate(here, there, routed) })
	d.unlessOver(func() { d.exclusiveCreate(here, there, routed) })
	d.unlessOver(func() { d.counter(here, there, routed, false) })
	d.unlessOver(func() { d.counter(here, there, routed, true) })
}

// lingerCap is how long the requests already out when a run is interrupted are given to finish.
const lingerCap = 2 * time.Second

// lingering is ctx, lasting lingerCap longer. A write cut off on its way may still land, after the
// cleanup has deleted its key, so what is out is waited for.
func lingering(ctx context.Context) (context.Context, context.CancelFunc) {
	longer, stop := context.WithCancel(context.WithoutCancel(ctx))
	unwatch := context.AfterFunc(ctx, func() { time.AfterFunc(lingerCap, stop) })
	return longer, func() { unwatch(); stop() }
}

// untilInterrupted is s, sending nothing more once the run has been told to end.
func (d *driver) untilInterrupted(s side) side {
	return side{name: s.name, do: func(r request) answer {
		if d.ctx.Err() != nil {
			return answer{Err: "the run was interrupted, so this was not sent"}
		}
		return s.do(r)
	}}
}

// unlessOver runs a check unless the far side has gone or the run was told to end. None of them
// can show anything then, and the run is refused for it (refusals).
func (d *driver) unlessOver(check func()) {
	if d.peer.gone() == "" && d.ctx.Err() == nil {
		check()
	}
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

// report records a check by what it found.
func (d *driver) report(check string, routed bool, f findings, detail string) {
	d.reportMeasured(check, routed, f, detail, nil)
}

// reportMeasured is report for a check that injects a failure, with the numbers its detail is
// written from.
func (d *driver) reportMeasured(check string, routed bool, f findings, detail string, measures map[string]int64) {
	d.record(outcome{check: check, routed: routed, verdict: f.verdict(), detail: detail, notes: f.notes(), found: f, measures: measures})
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
	if lost := d.peer.gone(); lost != "" {
		why = append(why, inconclusive("the run stopped before its checks were done: %s", lost))
	}
	if d.interrupted {
		why = append(why, inconclusive("the run was interrupted before its checks were done"))
	}
	if d.uncompared {
		why = append(why, inconclusive("the two sides' clocks were never compared, so no race here was shown to be one"))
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
			d.peer.expected = true
			return nil
		}
		left := time.Until(deadline)
		if left <= 0 {
			return fmt.Errorf("the peer in %s at %s was not ready within %s, %s", there.name, d.peer.addr, d.patience, describe(a))
		}
		select {
		case <-d.ctx.Done():
			return errors.New("the run was interrupted while it waited for the peer")
		case <-time.After(min(between, left)):
		}
	}
}

// measureSkew estimates the far side's clock offset from round trips, so the simultaneity the
// exclusivity checks rest on can be stated rather than assumed.
func (d *driver) measureSkew(there side) {
	var best, offset time.Duration
	for range 7 {
		sent := time.Now()
		a := there.do(request{Op: "get", Key: d.prefix + "ping"})
		rtt := time.Since(sent)
		if a.Now == 0 {
			continue // nothing answered, so there is no clock to compare
		}
		if best == 0 || rtt < best {
			best, offset = rtt, time.UnixMilli(a.Now).Sub(sent.Add(rtt/2))
		}
	}
	d.skew, d.uncompared = offset, best == 0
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
	var f findings
	for round := range d.cfg.rounds {
		key := d.key("raw-%s-%t-%d", writer.name, routed, round)
		if first := writer.do(request{Op: "put", Key: key, Body: "v1", Routed: routed}); !first.OK {
			f.missed(key, first, "round %d: first write %s", round, describe(first))
			continue
		}
		if second := writer.do(request{Op: "put", Key: key, Body: "v2", Routed: routed}); !second.OK {
			f.missed(key, second, "round %d: second write %s", round, describe(second))
			continue
		}
		switch read := reader.do(request{Op: "get", Key: key}); {
		case !read.OK:
			f.missed(key, read, "round %d: read %s", round, describe(read))
		case read.Body != "v2":
			f.fault(key, "round %d: read %q, want \"v2\"", round, read.Body)
		}
	}
	d.report(pairName("read-after-write", writer, reader), routed, f, d.rounds())
}

// readAfterCreate: a create acknowledged on one side is never not-found to a consistent read on
// the other. A wrong not-found is worse than a stale body: it reads as "no such run".
func (d *driver) readAfterCreate(writer, reader side, routed bool) {
	var f findings
	for round := range d.cfg.rounds {
		key := d.key("rac-%s-%t-%d", writer.name, routed, round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			f.missed(key, created, "round %d: create %s", round, describe(created))
			continue
		}
		switch read := reader.do(request{Op: "get", Key: key}); {
		case read.Status == http.StatusNotFound:
			f.fault(key, "round %d: not-found for a key just created", round)
		case !read.OK:
			f.missed(key, read, "round %d: read %s", round, describe(read))
		case read.Body != "created":
			f.fault(key, "round %d: read %q", round, read.Body)
		}
	}
	d.report(pairName("read-after-create", writer, reader), routed, f, d.rounds())
}

// etagStable: the ETag a conditional write returns is the one a later consistent read returns, on
// both sides. A cached-ETag compare-and-swap rests on this.
func (d *driver) etagStable(writer, reader side, routed bool) {
	var f findings
	for round := range d.cfg.rounds {
		key := d.key("etag-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "one", Routed: routed})
		if !created.OK {
			f.missed(key, created, "round %d: create %s", round, describe(created))
			continue
		}
		switch near := writer.do(request{Op: "get", Key: key}); {
		case !near.OK:
			f.missed(key, near, "round %d: local read %s", round, describe(near))
		case near.Body != "one":
			f.fault(key, "round %d: local read %q, want \"one\"", round, near.Body)
		case near.ETag != created.ETag:
			f.fault(key, "round %d: create gave %s, local read %s", round, created.ETag, near.ETag)
		}
		switch far := reader.do(request{Op: "get", Key: key}); {
		case !far.OK:
			f.missed(key, far, "round %d: %s's read %s", round, reader.name, describe(far))
		case far.Body != "one":
			f.fault(key, "round %d: %s read %q, want \"one\"", round, reader.name, far.Body)
		case far.ETag != created.ETag:
			f.fault(key, "round %d: create gave %s, %s read %s", round, created.ETag, reader.name, far.ETag)
		}

		updated := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "two", Routed: routed})
		if !updated.OK {
			f.missed(key, updated, "round %d: update %s", round, describe(updated))
			continue
		}
		switch far := reader.do(request{Op: "get", Key: key}); {
		case !far.OK:
			f.missed(key, far, "round %d: %s's read after the update %s", round, reader.name, describe(far))
		case far.Body != "two":
			f.fault(key, "round %d: after the update %s read %q, want \"two\"", round, reader.name, far.Body)
		case far.ETag != updated.ETag:
			f.fault(key, "round %d: update gave %s, %s read %s", round, updated.ETag, reader.name, far.ETag)
		}
	}
	d.report(pairName("etag stable", writer, reader), routed, f, d.rounds())
}

// discardedAck simulates a lost acknowledgement by throwing away an answer the writer did in fact
// receive. It does not create transport-level ambiguity — ambiguousWrite does that — so what it
// exercises is only the recovery a writer performs afterwards: that a re-read shows the write
// landed, body and ETag both, and that re-sending the same conditional write on the spent ETag is
// refused rather than applied a second time.
func (d *driver) discardedAck(writer, reader side, routed bool) {
	var f findings
	for round := range d.cfg.rounds {
		key := d.key("ack-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "base", Routed: routed})
		if !created.OK {
			f.missed(key, created, "round %d: create %s", round, describe(created))
			continue
		}
		landed := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "updated", Routed: routed})
		if !landed.OK {
			f.missed(key, landed, "round %d: update %s", round, describe(landed))
			continue
		}

		switch reread := reader.do(request{Op: "get", Key: key}); {
		case !reread.OK:
			f.missed(key, reread, "round %d: re-read %s", round, describe(reread))
		case reread.Body != "updated":
			f.fault(key, "round %d: re-read %q, want \"updated\"", round, reread.Body)
		case reread.ETag != landed.ETag:
			f.fault(key, "round %d: re-read gave %s, the write gave %s", round, reread.ETag, landed.ETag)
		}

		retry := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "retried", Routed: routed})
		if retry.Status != http.StatusPreconditionFailed {
			f.missed(key, retry, "round %d: the retry on the spent etag %s, want status 412", round, describe(retry))
		}
		switch after := reader.do(request{Op: "get", Key: key}); {
		case !after.OK:
			f.missed(key, after, "round %d: the read after the retry %s", round, describe(after))
		case after.Body != "updated":
			f.fault(key, "round %d: the refused retry left %q", round, after.Body)
		}
	}
	d.report(pairName("discarded ack", writer, reader), routed, f, d.rounds())
}

// ambiguousWrite aborts a conditional write client-side while it is in flight, so the writer
// genuinely cannot tell whether it landed. What the store owes is that the object is left at
// exactly one of the two values with an ETag that matches it: never a third value, and never the
// old body under a new ETag.
func (d *driver) ambiguousWrite(writer, reader side, routed bool) {
	var f findings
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
			f.missed(key, created, "round %d: create %s", round, describe(created))
			continue
		}

		// Only a write the injected deadline cut off was interrupted as this check means it. Any
		// other answer sets the round aside rather than counting it: a refusal is a fault, as it
		// is anywhere, and a 500 is silence nobody here timed.
		attempt := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "after", Routed: routed, Abort: int(abort.Milliseconds())})
		switch {
		case attempt.OK:
			finished++
			abort = max(abortFloor, abort/2)
		case attempt.Aborted:
			interrupted++
		default:
			f.missed(key, attempt, "round %d: the write answered %s instead of being cut off, so the round says nothing about ambiguity", round, describe(attempt))
			continue
		}

		after := reader.do(request{Op: "get", Key: key})
		switch {
		case !after.OK:
			f.missed(key, after, "round %d: re-read after the aborted write %s", round, describe(after))
		case after.Body == "after" && after.ETag != created.ETag:
			landed++
		case after.Body == "before" && after.ETag == created.ETag:
			untouched++
		case after.Body == "after" || after.Body == "before":
			f.fault(key, "round %d: body %q under etag %s, which belongs to the other value", round, after.Body, after.ETag)
		default:
			f.fault(key, "round %d: left %q, which is neither value", round, after.Body)
		}
	}
	// If no write was ever cut off, the check exercised only the ordinary path and has shown
	// nothing about ambiguity, whatever the rounds that did run concluded.
	detail := fmt.Sprintf("%s, %d interrupted (%d landed, %d untouched), %d finished first, final abort %s",
		d.rounds(), interrupted, landed, untouched, finished, abort.Round(time.Millisecond))
	if interrupted == 0 {
		// No answer is being classified: the probe failed to make its own condition happen.
		f.silence("interruption", "no write was interrupted, so ambiguity was not exercised")
	}
	d.reportMeasured(pairName("ambiguous write", writer, reader), routed, f, detail, map[string]int64{
		"rounds":         int64(d.cfg.rounds),
		"interrupted":    int64(interrupted),
		"landed":         int64(landed),
		"untouched":      int64(untouched),
		"finished_first": int64(finished),
		"final_abort_ms": abort.Milliseconds(),
	})
}

// staleETag: a conditional write on an ETag several writes out of date is refused and leaves the
// current state alone.
func (d *driver) staleETag(writer, reader side, routed bool) {
	var f findings
	for round := range d.cfg.rounds {
		key := d.key("stale-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "gen-0", Routed: routed})
		if !created.OK {
			f.missed(key, created, "round %d: create %s", round, describe(created))
			continue
		}

		current, ok := d.supersede(&f, writer, key, created.ETag, routed)
		if !ok {
			continue
		}

		if stale := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "clobbered", Routed: routed}); stale.Status != http.StatusPreconditionFailed {
			f.missed(key, stale, "round %d: the stale write %s, want status 412", round, describe(stale))
		}
		switch after := reader.do(request{Op: "get", Key: key}); {
		case !after.OK:
			f.missed(key, after, "round %d: the read after the refused write %s", round, describe(after))
		case after.Body != current:
			f.fault(key, "round %d: the refused write left %q, want %q", round, after.Body, current)
		}
	}
	d.report(pairName("stale etag", writer, reader), routed, f, "3 intervening writes per round")
}

// supersede writes three generations over an object, each on the ETag of the one before, and
// returns the last one's body. It reports false when a write did not succeed, having noted why: one
// nobody answered may have landed all the same, so what the object holds is no longer known.
func (d *driver) supersede(f *findings, writer side, key, etag string, routed bool) (string, bool) {
	var body string
	for gen := 1; gen <= 3; gen++ {
		body = fmt.Sprintf("gen-%d", gen)
		written := writer.do(request{Op: "put-if-match", Key: key, ETag: etag, Body: body, Routed: routed})
		if !written.OK {
			f.missed(key, written, "%s: gen %d %s", key, gen, describe(written))
			return "", false
		}
		etag = written.ETag
	}
	return body, true
}

// visible separates the two things a read owes. The first read after an acknowledged write must
// already see it — that is linearizability, and every miss is a failure however quickly the write
// turns up afterwards. How long a missed write then takes to appear is reported beside it, as the
// size of the window in which two regions disagree, never as the criterion.
func (d *driver) visible(writer, reader side, routed bool) {
	var (
		f      findings
		delays []time.Duration
		missed int
		never  int
	)
	for round := range d.cfg.rounds {
		key := d.key("visible-%s-%t-%d", writer.name, routed, round)
		written := writer.do(request{Op: "put-if-absent", Key: key, Body: "written", Routed: routed})
		if !written.OK {
			f.missed(key, written, "round %d: write %s", round, describe(written))
			continue
		}

		first := reader.do(request{Op: "get", Key: key})
		if first.OK && first.Body == "written" {
			continue
		}
		if !first.OK && first.Status != http.StatusNotFound {
			f.missed(key, first, "round %d: the first read after the write %s, which is neither the write nor its absence", round, describe(first))
			continue
		}
		missed++
		f.fault(key, "round %d: the first read after the write %s, body %q", round, describe(first), first.Body)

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
		detail += fmt.Sprintf(", %d not seen to appear (waited up to %s)", never, visibleCap)
	}
	d.report(pairName("first-read visibility", writer, reader), routed, f, detail)
}

// waitVisible waits for a write a first read missed. It gives up at the cap, and as soon as a read
// says neither what the key holds nor that it is absent: the miss is already recorded, and how
// long it lasted can no longer be measured.
func (d *driver) waitVisible(reader side, key, want string) (time.Duration, bool) {
	began := time.Now()
	for time.Since(began) < visibleCap {
		read := reader.do(request{Op: "get", Key: key})
		switch {
		case read.OK && read.Body == want:
			return time.Since(began), true
		case !read.OK && read.Status != http.StatusNotFound:
			return 0, false
		}
		time.Sleep(50 * time.Millisecond)
	}
	return 0, false
}

// deleteVisible: a delete acknowledged on one side is not-found to a consistent read on the
// other. A lock release is a delete, and a start that still sees a released lock refuses a
// resource that is free.
func (d *driver) deleteVisible(writer, reader side, routed bool) {
	var f findings
	for round := range d.cfg.rounds {
		key := d.key("del-%s-%t-%d", writer.name, routed, round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "lock", Routed: routed}); !created.OK {
			f.missed(key, created, "round %d: create %s", round, describe(created))
			continue
		}
		if gone := writer.do(request{Op: "delete", Key: key, Routed: routed}); !gone.OK {
			f.missed(key, gone, "round %d: delete %s", round, describe(gone))
			continue
		}
		readsAbsent(&f, reader, key, round)
	}
	d.report(pairName("delete visible", writer, reader), routed, f, d.rounds())
}

// readsAbsent reads a key whose delete was acknowledged. An acknowledgement of a delete holds
// nothing that could be checked, so only the read shows that it was carried out.
func readsAbsent(f *findings, reader side, key string, round int) {
	switch read := reader.do(request{Op: "get", Key: key}); {
	case read.Status == http.StatusNotFound:
	case read.OK:
		f.fault(key, "round %d: the deleted key still reads %q", round, read.Body)
	default:
		f.missed(key, read, "round %d: the read after the delete %s, which is neither the object nor its absence", round, describe(read))
	}
}

// attempt is one side's write in a race, and what the store answered it.
type attempt struct {
	side side
	body string
	got  answer
}

// raceVerdict judges one pair of conditional writes issued at the same instant. Exclusivity is one
// success and one explicit 412. A success paired with a timeout, a 500 or a 409 says nothing
// about whether the store would have serialized the two, so it is inconclusive — never a pass. A
// 409 is an answer, and still not a fault: it is how a store says that two conditional writes met
// and that it judged this one on neither. Any other refusal is one of a write it owed an outcome.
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
	}
	v = unclear
	for _, got := range []answer{a.got, b.got} {
		if !got.OK && !refusedOnState(got) && shortfall(got) == fails {
			v = fails
		}
	}
	return attempt{}, v, fmt.Sprintf("one side %s and the other %s, so neither won on a precondition", describe(a.got), describe(b.got))
}

// exclusiveUpdate: of two If-Match writes on one ETag, issued from both regions at one instant,
// exactly one succeeds and the other is refused on the precondition, and both regions then read
// the winner's body under the winner's ETag. This is what a manifest compare-and-swap is, and the
// property the backend has no recovery from losing.
func (d *driver) exclusiveUpdate(a, b side, routed bool) {
	var f findings
	tally := map[verdict]int{}
	for round := range d.cfg.rounds {
		key := d.key("excl-update-%t-%d", routed, round)
		created := a.do(request{Op: "put-if-absent", Key: key, Body: "base", Routed: routed})
		if !created.OK {
			f.missed(key, created, "round %d: create %s", round, describe(created))
			tally[shortfall(created)]++
			continue
		}

		fromA, fromB := "from-"+a.name, "from-"+b.name
		ra, rb := d.fireTogether(a, b,
			request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: fromA, Routed: routed},
			request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: fromB, Routed: routed})

		won, v, why := raceVerdict(attempt{side: a, body: fromA, got: ra}, attempt{side: b, body: fromB, got: rb})
		tally[v]++
		switch v {
		case passes:
			d.agreeOnWinner(&f, round, key, a, b, won)
		case fails:
			f.fault(key, "round %d: %s", round, why)
		default:
			// raceVerdict has asked both answers whether they were one.
			f.silence(key, "round %d: %s", round, why)
		}
	}
	d.report("if-match exclusivity "+a.name+"|"+b.name, routed, f, d.pairs(tally))
}

// exclusiveCreate: of two If-None-Match creates of one key, issued from both regions at one
// instant, exactly one succeeds and the other is refused. This is what a lock acquisition is.
func (d *driver) exclusiveCreate(a, b side, routed bool) {
	var f findings
	tally := map[verdict]int{}
	for round := range d.cfg.rounds {
		key := d.key("excl-create-%t-%d", routed, round)
		fromA, fromB := "from-"+a.name, "from-"+b.name
		ra, rb := d.fireTogether(a, b,
			request{Op: "put-if-absent", Key: key, Body: fromA, Routed: routed},
			request{Op: "put-if-absent", Key: key, Body: fromB, Routed: routed})

		won, v, why := raceVerdict(attempt{side: a, body: fromA, got: ra}, attempt{side: b, body: fromB, got: rb})
		tally[v]++
		switch v {
		case passes:
			d.agreeOnWinner(&f, round, key, a, b, won)
		case fails:
			f.fault(key, "round %d: %s", round, why)
		default:
			// raceVerdict has asked both answers whether they were one.
			f.silence(key, "round %d: %s", round, why)
		}
	}
	d.report("create exclusivity "+a.name+"|"+b.name, routed, f, d.pairs(tally))
}

// agreeOnWinner checks that both regions read the same surviving body under the same ETag, and
// that it is the one the winning write returned. A race the store serialized but then shows
// differently in each region is not a serialized race.
func (d *driver) agreeOnWinner(f *findings, round int, key string, a, b side, won attempt) {
	for _, reader := range []side{a, b} {
		switch read := reader.do(request{Op: "get", Key: key}); {
		case !read.OK:
			f.missed(key, read, "round %d: %s could not read the winner: %s", round, reader.name, describe(read))
		case read.Body != won.body:
			f.fault(key, "round %d: %s reads %q, %s won with %q", round, reader.name, read.Body, won.side.name, won.body)
		case read.ETag != won.got.ETag:
			f.fault(key, "round %d: %s reads etag %s, the winning write returned %s", round, reader.name, read.ETag, won.got.ETag)
		}
	}
}

// judgeCounter judges one counter race. Every acknowledged value must be unique, and the
// persisted counter must be at least the highest acknowledged one. With no aborts injected every
// increment must complete; with aborts, both regions must still have got somewhere, or the check
// has not exercised contention at all.
//
// With aborts or without, the counter is dense but for the writes nobody was told the outcome of.
// Each of those may have landed and taken one value, and nothing else takes a value unseen, so a
// counter further ahead of what was acknowledged than there were such writes skipped one. Where a
// whole burst was never heard from there is no such count, and density cannot be judged. Nor can
// completeness be where a request went unanswered uninvited. What was acknowledged still can, and
// is judged on its own: whether the counter could be read back afterwards changes none of it.
func judgeCounter(ra, rb answer, burst int, aborted bool, final answer) (findings, string) {
	claimed := slices.Concat(ra.Values, rb.Values)
	slices.Sort(claimed)
	var highest int64
	if len(claimed) > 0 {
		highest = claimed[len(claimed)-1]
	}

	const counter = "counter"
	var f findings
	for i := 1; i < len(claimed); i++ {
		if claimed[i] == claimed[i-1] {
			f.fault(counter, "value %d was allocated twice", claimed[i])
		}
	}
	for _, got := range []answer{ra, rb} {
		if got.Wrong > 0 {
			f.fault(counter, "%d requests were answered with neither what a compare-and-swap needs nor the loss of its race: %s", got.Wrong, got.Err)
		}
		// Whatever else holds, an error that no abort explains is never beside a pass.
		if got.Unfinished > 0 {
			f.silence(counter, "%d increments that no abort cut off ended without a value: %s", got.Unfinished, got.Err)
		}
	}

	body := strings.TrimSpace(final.Body)
	last, err := strconv.ParseInt(body, 10, 64)
	read := final.OK && err == nil
	switch {
	case final.Status == http.StatusNotFound && len(claimed) == 0:
		// Nothing was acknowledged, so there need be no counter.
	case !final.OK:
		f.missed(counter, final, "the counter could not be read back: %s", describe(final))
	case err != nil:
		f.fault(counter, "the counter does not read as a number: %q", final.Body)
	case last < highest:
		f.fault(counter, "the counter is %d, below the highest acknowledged value %d", last, highest)
	}

	reached := highest
	if read {
		reached = max(reached, last)
	}
	unseen, wrong := ra.Unseen+rb.Unseen, ra.Wrong+rb.Wrong
	heard := !ra.unanswered() && !rb.unanswered()
	// A wrong answer to a write is already a fault, and that write may have landed too.
	if skipped := reached - int64(len(claimed)+unseen+wrong); heard && skipped > 0 {
		f.fault(counter, "the counter reached %d over %d acknowledged increments and %d writes that nobody answered, so %d values were skipped", reached, len(claimed), unseen, skipped)
	}

	detail := fmt.Sprintf("%d increments from each side, %d acknowledged (%d and %d), counter %q", burst, len(claimed), len(ra.Values), len(rb.Values), body)
	// Only where the counter and the acknowledged values agree so far: a counter that failed
	// any test above must not be described as holding to anything.
	if aborted && read && f.verdict() == passes && len(claimed) > 0 {
		detail += "; " + surplus(last, len(claimed), highest)
	}

	complete, dense := len(claimed) == 2*burst, read && last == int64(2*burst)
	// The silence filed below is not an answer's to classify: it is requests inside a burst, which
	// wentSilent has already told from those that were refused.
	silent := ra.wentSilent() || rb.wentSilent()
	switch {
	case len(claimed) == 0 && silent:
		f.silence(counter, "no increment was acknowledged, so contention was not exercised: %s %s", ra.Err, rb.Err)
	case aborted:
		for _, got := range []answer{ra, rb} {
			if len(got.Values) > 0 {
				continue
			}
			const nowhere = "one region acknowledged no increments at all, so contention was not exercised"
			if got.wentSilent() {
				f.silence(counter, "%s: %s", nowhere, got.Err)
				continue
			}
			f.fault(counter, nowhere)
		}
	case silent && !(complete && dense):
		f.silence(counter, "%d of %d increments completed, and some requests were not answered, so what is missing says nothing: %s %s", len(claimed), 2*burst, ra.Err, rb.Err)
	case silent: // it cost nothing: every increment completed and the counter is dense
	case !complete:
		f.fault(counter, "%d of %d increments completed with no aborts injected: %s %s", len(claimed), 2*burst, ra.Err, rb.Err)
	}
	return f, detail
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
	f, detail := judgeCounter(ra, rb, d.cfg.burst, aborted, final)
	d.reportMeasured(label, routed, f, detail, counted(ra, rb, d.cfg.burst, abort, final.Body))
}

// counted is the numbers a counter check's detail is written from. A counter that does not read as
// a number has none to give, and is left out.
func counted(ra, rb answer, burst, abortMs int, final string) map[string]int64 {
	measures := map[string]int64{
		"increments_sent_each_side": int64(burst),
		"acknowledged_first_side":   int64(len(ra.Values)),
		"acknowledged_second_side":  int64(len(rb.Values)),
		"writes_unanswered":         int64(ra.Unseen + rb.Unseen),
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
	var f findings
	for round := range d.cfg.rounds {
		key := d.key("cdel-%s-%t-%d", writer.name, routed, round)
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "held", Routed: routed})
		if !created.OK {
			f.missed(key, created, "round %d: create %s", round, describe(created))
			continue
		}

		// Replacing it makes the etag just read stale, as a lock retaken by another run does.
		replaced := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "retaken", Routed: routed})
		if !replaced.OK {
			f.missed(key, replaced, "round %d: replace %s", round, describe(replaced))
			continue
		}

		stale := writer.do(request{Op: "delete-if-match", Key: key, ETag: created.ETag, Routed: routed})
		switch {
		case stale.OK:
			f.fault(key, "round %d: the stale etag deleted the object that replaced it", round)
			continue
		case !refusedOnState(stale):
			f.missed(key, stale, "round %d: the stale delete %s, which is neither a refusal nor a conflict", round, describe(stale))
			continue
		}

		switch after := reader.do(request{Op: "get", Key: key}); {
		case !after.OK:
			f.missed(key, after, "round %d: reading back after the refused delete %s", round, describe(after))
			continue
		case after.Body != "retaken":
			f.fault(key, "round %d: the refused delete left %q", round, after.Body)
			continue
		}

		if matched := writer.do(request{Op: "delete-if-match", Key: key, ETag: replaced.ETag, Routed: routed}); !matched.OK {
			f.missed(key, matched, "round %d: the matching delete %s", round, describe(matched))
			continue
		}
		readsAbsent(&f, reader, key, round)
	}
	d.report(pairName(conditionalDeleteCheck, writer, reader), routed, f, d.rounds())
}

// deleteThenRecreate asks whether an etag read before a delete can remove the object that takes
// the key afterwards. S3 etags are a hash of content, so a successor holding the same bytes is
// expected to carry the same etag and be deletable under it; that arm is reported, not failed,
// because the backend never recreates a lock with another run's content. A successor holding
// *different* bytes must be safe, and that is what this fails on: it is the case the backend's
// conditional lock release relies on.
func (d *driver) deleteThenRecreate(writer, reader side, routed bool) {
	var f findings
	sameETag := 0
	for round := range d.cfg.rounds {
		key := d.key("recreate-%s-%t-%d", writer.name, routed, round)
		first := writer.do(request{Op: "put-if-absent", Key: key, Body: "run-one", Routed: routed})
		if !first.OK {
			f.missed(key, first, "round %d: create %s", round, describe(first))
			continue
		}
		if gone := writer.do(request{Op: "delete-if-match", Key: key, ETag: first.ETag, Routed: routed}); !gone.OK {
			f.missed(key, gone, "round %d: deleting the first object %s", round, describe(gone))
			continue
		}

		// The successor is another run, so its bytes differ, as two runs' lock bodies do.
		second := writer.do(request{Op: "put-if-absent", Key: key, Body: "run-two", Routed: routed})
		if !second.OK {
			f.missed(key, second, "round %d: recreating the key %s", round, describe(second))
			continue
		}

		stale := writer.do(request{Op: "delete-if-match", Key: key, ETag: first.ETag, Routed: routed})
		if stale.OK {
			f.fault(key, "round %d: the deleted object's etag removed the run that took the key after it", round)
			continue
		}
		if !refusedOnState(stale) {
			f.missed(key, stale, "round %d: the stale delete %s, which is neither a refusal nor a conflict", round, describe(stale))
			continue
		}
		switch after := reader.do(request{Op: "get", Key: key}); {
		case !after.OK:
			f.missed(key, after, "round %d: reading the successor after the refused delete %s", round, describe(after))
			continue
		case after.Body != "run-two":
			f.fault(key, "round %d: after the refused delete the successor reads %q", round, after.Body)
			continue
		}

		// The successor's own etag does remove it. A resource's lock is one key, taken by run after
		// run, so this is the delete every release of a lock makes.
		if ended := writer.do(request{Op: "delete-if-match", Key: key, ETag: second.ETag, Routed: routed}); !ended.OK {
			f.missed(key, ended, "round %d: deleting the successor under its own etag %s", round, describe(ended))
			continue
		}
		readsAbsent(&f, reader, key, round)

		// The same bytes again. Where an etag is a hash of content this successor carries the
		// deleted object's etag and is deletable under it, which is reported rather than failed:
		// the backend writes a run's own version into its lock, so two runs never hold the same
		// bytes, and nothing it does relies on this case being safe.
		twin := d.key("twin-%s-%t-%d", writer.name, routed, round)
		once := writer.do(request{Op: "put-if-absent", Key: twin, Body: "same", Routed: routed})
		if !once.OK {
			f.missed(twin, once, "round %d: create of the twin %s", round, describe(once))
			continue
		}
		if gone := writer.do(request{Op: "delete-if-match", Key: twin, ETag: once.ETag, Routed: routed}); !gone.OK {
			f.missed(twin, gone, "round %d: deleting the twin %s", round, describe(gone))
			continue
		}
		if again := writer.do(request{Op: "put-if-absent", Key: twin, Body: "same", Routed: routed}); !again.OK {
			f.missed(twin, again, "round %d: recreating the twin %s", round, describe(again))
			continue
		}
		switch reused := writer.do(request{Op: "delete-if-match", Key: twin, ETag: once.ETag, Routed: routed}); {
		case reused.OK:
			sameETag++
			readsAbsent(&f, reader, twin, round)
		case !refusedOnState(reused):
			f.missed(twin, reused, "round %d: deleting the second twin %s, which is neither done nor refused", round, describe(reused))
		}
	}
	detail := fmt.Sprintf("%s, a successor holding different bytes was always safe; one holding the same bytes was deletable under the old etag in %d of %d",
		d.rounds(), sameETag, d.cfg.rounds)
	d.report(pairName("delete then recreate", writer, reader), routed, f, detail)
}

// refusedOnState reports a conditional request the storage turned down for what the object holds.
// A 409 is a concurrent conditional write on the key, which refuses this one just as a 412 does.
func refusedOnState(a answer) bool {
	return a.Status == http.StatusPreconditionFailed || a.Status == http.StatusConflict
}

func (d *driver) rounds() string { return fmt.Sprintf("%d rounds", d.cfg.rounds) }

func (d *driver) pairs(tally map[verdict]int) string {
	return fmt.Sprintf("%d simultaneous pairs: %d exclusive, %d not, %d inconclusive",
		d.cfg.rounds, tally[passes], tally[fails], tally[unclear])
}

const (
	// cleanUpTries is how often a delete that went unanswered is sent, and cleanUpCap how long each
	// may take. A delete is safe to repeat, and one lost answer should not leave an object behind.
	cleanUpTries = 4
	cleanUpCap   = 10 * time.Second

	// cleanUpMisses is how many keys may go unanswered through every try before storage is taken to
	// have stopped answering, so that a run does not wait out the cap on each of hundreds.
	cleanUpMisses = 3
)

// cleanUp deletes what the run wrote, newest first. The objects under the store's key prefix are
// the last written and the ones that matter most: they make the prefix look in use, and a machine
// that is being stopped may not leave time for all of them.
func (d *driver) cleanUp(here side) {
	misses := 0
	for _, key := range slices.Backward(d.written) {
		if misses == cleanUpMisses {
			d.left = append(d.left, key)
			continue
		}
		var got answer
		again := backoff.WithMaxRetries(backoff.NewExponentialBackOff(), cleanUpTries-1)
		_ = backoff.Retry(func() error {
			got = here.do(request{Op: "delete", Key: key, Abort: int(cleanUpCap.Milliseconds())})
			if got.unanswered() {
				return errors.New(got.Err)
			}
			return nil
		}, again)
		if got.OK {
			continue
		}
		if got.unanswered() {
			misses++
		}
		d.left = append(d.left, key)
	}
	d.say("cleanup: %d objects deleted, %d left behind", len(d.written)-len(d.left), len(d.left))
	for _, key := range d.left {
		d.say("               left behind: %s", key)
	}
}
