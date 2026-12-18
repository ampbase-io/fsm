package main

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

const (
	// settleCap bounds how long a read waits for the other region's write to appear, and
	// settleFloor is the delay above which that visibility is late rather than one round trip.
	settleCap   = 20 * time.Second
	settleFloor = 500 * time.Millisecond

	// abortAfter is the timeout injected into half the increments of one counter check.
	abortAfter = 40 * time.Millisecond
)

// side is one end of the pair, reached the same way whichever end it is.
type side struct {
	name string

	do func(request) answer
}

type driver struct {
	ctx    context.Context
	store  *store
	peer   *peer
	cfg    settings
	prefix string

	// skew is the far side's clock minus this one's, so one firing instant can be expressed on
	// each side's own clock.
	skew time.Duration

	failed int
}

func drive(ctx context.Context, s *store, cfg settings) error {
	d := &driver{
		ctx:    ctx,
		store:  s,
		peer:   &peer{addr: cfg.peer, client: &http.Client{Timeout: 90 * time.Second}},
		cfg:    cfg,
		prefix: "fsm-probe/" + ulid.Make().String() + "/",
	}

	here := side{name: cfg.region, do: func(r request) answer { return d.store.do(ctx, r) }}
	there := side{name: cfg.peerRegion, do: func(r request) answer { return d.peer.do(ctx, r) }}

	if err := d.await(there); err != nil {
		return err
	}
	say("bucket=%s here=%s there=%s prefix=%s", d.store.bucket, here.name, there.name, d.prefix)
	d.measureSkew(there)

	switch d.cfg.mode {
	case "writes":
		d.writeChecks(here, there)
	default:
		d.readChecks(here, there)
		d.writeChecks(here, there)
	}

	d.cleanUp(here)
	if d.failed > 0 {
		return fmt.Errorf("%d checks failed", d.failed)
	}
	say("all checks passed")
	return nil
}

// readChecks cover what one side's write owes the other's read.
func (d *driver) readChecks(here, there side) {
	for _, pair := range [][2]side{{here, there}, {there, here}} {
		writer, reader := pair[0], pair[1]
		d.readAfterWrite(writer, reader)
		d.readAfterCreate(writer, reader)
		d.etagStable(writer, reader)
		d.lostResponse(writer, reader)
		d.staleETag(writer, reader)
		for _, routed := range []bool{true, false} {
			d.settle(writer, reader, routed)
			d.deleteVisible(writer, reader, routed)
		}
	}
}

// writeChecks cover what two regions' writes owe each other. The leader-routed variant runs
// first, so neither verdict can be an artefact of ordering.
func (d *driver) writeChecks(here, there side) {
	for _, routed := range []bool{true, false} {
		d.exclusiveUpdate(here, there, routed)
		d.exclusiveCreate(here, there, routed)
		d.counter(here, there, routed, false)
		d.counter(here, there, routed, true)
	}
}

func (d *driver) key(name string) string { return d.prefix + name }

// name labels a check by its direction and whether its writes were leader-routed.
func name(check string, routed bool, parts ...string) string {
	for _, part := range parts {
		check += " " + part
	}
	if routed {
		check += " (leader-routed)"
	}
	return check
}

// check prints one verdict; failures are what matter, so they carry their detail with them.
func (d *driver) check(check string, failures []string, detail string) {
	if len(failures) == 0 {
		say("PASS  %-46s %s", check, detail)
		return
	}

	d.failed++
	say("FAIL  %-46s %s", check, detail)
	for i, failure := range failures {
		if i == 5 {
			say("        ... and %d more", len(failures)-5)
			return
		}
		say("        %s", failure)
	}
}

// await waits for the far side, so a machine still booting does not fail the run.
func (d *driver) await(there side) error {
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		if a := there.do(request{Op: "get", Key: d.key("ping")}); a.Status == http.StatusNotFound {
			return nil
		}
		time.Sleep(2 * time.Second)
	}
	return fmt.Errorf("peer %s never answered", d.peer.addr)
}

// measureSkew estimates the far side's clock offset from round trips, so the simultaneity the
// exclusivity checks rest on can be stated rather than assumed.
func (d *driver) measureSkew(there side) {
	var best, offset time.Duration
	for i := range 7 {
		sent := time.Now()
		a := there.do(request{Op: "get", Key: d.key("ping")})
		rtt := time.Since(sent)
		if i == 0 || rtt < best {
			best, offset = rtt, time.UnixMilli(a.Now).Sub(sent.Add(rtt/2))
		}
	}
	d.skew = offset
	say("clock skew %s, best round trip %s", offset.Round(time.Millisecond), best.Round(time.Millisecond))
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

// readAfterWrite: a write acknowledged on one side is visible to a consistent read on the other,
// for a key that already exists.
func (d *driver) readAfterWrite(writer, reader side) {
	var failures []string
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("raw-%s-%d", writer.name, round))
		if first := writer.do(request{Op: "put", Key: key, Body: "v1"}); !first.OK {
			failures = append(failures, fmt.Sprintf("round %d: first write: %s", round, first.Err))
			continue
		}
		if second := writer.do(request{Op: "put", Key: key, Body: "v2"}); !second.OK {
			failures = append(failures, fmt.Sprintf("round %d: second write: %s", round, second.Err))
			continue
		}
		switch read := reader.do(request{Op: "get", Key: key}); {
		case !read.OK:
			failures = append(failures, fmt.Sprintf("round %d: read: status %d %s", round, read.Status, read.Err))
		case read.Body != "v2":
			failures = append(failures, fmt.Sprintf("round %d: read %q, want \"v2\"", round, read.Body))
		}
	}
	d.check(name("read-after-write", false, writer.name+"->"+reader.name), failures, d.rounds())
}

// readAfterCreate: a create acknowledged on one side is never not-found to a consistent read on
// the other. A not-found that is wrong is worse than a stale body: it reads as "no such run".
func (d *driver) readAfterCreate(writer, reader side) {
	var failures []string
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("rac-%s-%d", writer.name, round))
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created"}); !created.OK {
			failures = append(failures, fmt.Sprintf("round %d: create: %s", round, created.Err))
			continue
		}
		switch read := reader.do(request{Op: "get", Key: key}); {
		case read.Status == http.StatusNotFound:
			failures = append(failures, fmt.Sprintf("round %d: not-found for a key just created", round))
		case !read.OK:
			failures = append(failures, fmt.Sprintf("round %d: read: status %d %s", round, read.Status, read.Err))
		case read.Body != "created":
			failures = append(failures, fmt.Sprintf("round %d: read %q", round, read.Body))
		}
	}
	d.check(name("read-after-create", false, writer.name+"->"+reader.name), failures, d.rounds())
}

// etagStable: the ETag a conditional write returns is the one a later consistent read returns, on
// both sides. A cached-ETag compare-and-swap rests on this.
func (d *driver) etagStable(writer, reader side) {
	var failures []string
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("etag-%s-%d", writer.name, round))
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "one"})
		if !created.OK {
			failures = append(failures, fmt.Sprintf("round %d: create: %s", round, created.Err))
			continue
		}
		if near := writer.do(request{Op: "get", Key: key}); near.ETag != created.ETag {
			failures = append(failures, fmt.Sprintf("round %d: create gave %s, local read %s", round, created.ETag, near.ETag))
		}
		if far := reader.do(request{Op: "get", Key: key}); far.ETag != created.ETag {
			failures = append(failures, fmt.Sprintf("round %d: create gave %s, %s read %s", round, created.ETag, reader.name, far.ETag))
		}

		updated := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "two"})
		if !updated.OK {
			failures = append(failures, fmt.Sprintf("round %d: update: status %d %s", round, updated.Status, updated.Err))
			continue
		}
		if far := reader.do(request{Op: "get", Key: key}); far.ETag != updated.ETag {
			failures = append(failures, fmt.Sprintf("round %d: update gave %s, %s read %s", round, updated.ETag, reader.name, far.ETag))
		}
	}
	d.check(name("etag stable", false, writer.name+"->"+reader.name), failures, d.rounds())
}

// lostResponse: a conditional write whose answer the writer never sees. Re-reading must show it
// landed, body and ETag both, and re-sending it must be refused rather than applied twice — which
// is what tells a writer to re-read instead of assuming it failed.
func (d *driver) lostResponse(writer, reader side) {
	var failures []string
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("lost-%s-%d", writer.name, round))
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "base"})
		if !created.OK {
			failures = append(failures, fmt.Sprintf("round %d: create: %s", round, created.Err))
			continue
		}
		landed := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "updated"})
		if !landed.OK {
			failures = append(failures, fmt.Sprintf("round %d: update: status %d %s", round, landed.Status, landed.Err))
			continue
		}

		switch reread := reader.do(request{Op: "get", Key: key}); {
		case !reread.OK:
			failures = append(failures, fmt.Sprintf("round %d: re-read: status %d %s", round, reread.Status, reread.Err))
		case reread.Body != "updated":
			failures = append(failures, fmt.Sprintf("round %d: re-read %q, want \"updated\"", round, reread.Body))
		case reread.ETag != landed.ETag:
			failures = append(failures, fmt.Sprintf("round %d: re-read gave %s, the write gave %s", round, reread.ETag, landed.ETag))
		}

		retry := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "retried"})
		if retry.Status != http.StatusPreconditionFailed {
			failures = append(failures, fmt.Sprintf("round %d: retry on the spent etag: status %d, want 412", round, retry.Status))
		}
		if after := reader.do(request{Op: "get", Key: key}); after.Body != "updated" {
			failures = append(failures, fmt.Sprintf("round %d: the refused retry left %q", round, after.Body))
		}
	}
	d.check(name("lost response", false, writer.name+"->"+reader.name), failures, d.rounds())
}

// staleETag: a conditional write on an ETag several writes out of date is refused and leaves the
// current state alone.
func (d *driver) staleETag(writer, reader side) {
	var failures []string
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("stale-%s-%d", writer.name, round))
		created := writer.do(request{Op: "put-if-absent", Key: key, Body: "gen-0"})
		if !created.OK {
			failures = append(failures, fmt.Sprintf("round %d: create: %s", round, created.Err))
			continue
		}

		etag, current := created.ETag, "gen-0"
		for gen := 1; gen <= 3; gen++ {
			body := fmt.Sprintf("gen-%d", gen)
			written := writer.do(request{Op: "put-if-match", Key: key, ETag: etag, Body: body})
			if !written.OK {
				failures = append(failures, fmt.Sprintf("round %d: gen %d: status %d %s", round, gen, written.Status, written.Err))
				break
			}
			etag, current = written.ETag, body
		}

		if stale := writer.do(request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "clobbered"}); stale.Status != http.StatusPreconditionFailed {
			failures = append(failures, fmt.Sprintf("round %d: stale write: status %d, want 412", round, stale.Status))
		}
		if after := reader.do(request{Op: "get", Key: key}); after.Body != current {
			failures = append(failures, fmt.Sprintf("round %d: the refused write left %q, want %q", round, after.Body, current))
		}
	}
	d.check(name("stale etag", false, writer.name+"->"+reader.name), failures, "3 intervening writes per round")
}

// settle measures how long a write acknowledged on one side takes to become visible to a
// consistent read on the other. Zero is what a linearizable bucket owes; anything above it is the
// window in which two regions disagree, and the reason two writes can both win one ETag.
func (d *driver) settle(writer, reader side, routed bool) {
	var (
		failures []string
		delays   []time.Duration
		never    int
	)
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("settle-%s-%t-%d", writer.name, routed, round))
		written := writer.do(request{Op: "put-if-absent", Key: key, Body: "settled", Routed: routed})
		if !written.OK {
			failures = append(failures, fmt.Sprintf("round %d: write: status %d %s", round, written.Status, written.Err))
			continue
		}

		delay, ok := d.waitVisible(reader, key, "settled")
		if !ok {
			never++
			continue
		}
		delays = append(delays, delay)
	}

	detail := d.rounds()
	if len(delays) > 0 {
		slices.Sort(delays)
		median := delays[len(delays)/2]
		detail += fmt.Sprintf(", median %s, slowest %s", median.Round(time.Millisecond), delays[len(delays)-1].Round(time.Millisecond))
		// The median stands in for "the first read already saw it", since one slow round trip is
		// not evidence of staleness.
		if median > settleFloor {
			failures = append(failures, fmt.Sprintf("median visibility delay %s exceeds %s", median.Round(time.Millisecond), settleFloor))
		}
	}
	if never > 0 {
		detail += fmt.Sprintf(", %d never visible within %s", never, settleCap)
		failures = append(failures, fmt.Sprintf("%d of %d writes were still invisible after %s", never, d.cfg.rounds, settleCap))
	}
	d.check(name("settle", routed, writer.name+"->"+reader.name), failures, detail)
}

func (d *driver) waitVisible(reader side, key, want string) (time.Duration, bool) {
	began := time.Now()
	for time.Since(began) < settleCap {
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
	var failures []string
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("del-%s-%t-%d", writer.name, routed, round))
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "lock", Routed: routed}); !created.OK {
			failures = append(failures, fmt.Sprintf("round %d: create: %s", round, created.Err))
			continue
		}
		if gone := writer.do(request{Op: "delete", Key: key, Routed: routed}); !gone.OK {
			failures = append(failures, fmt.Sprintf("round %d: delete: %s", round, gone.Err))
			continue
		}
		if read := reader.do(request{Op: "get", Key: key}); read.Status != http.StatusNotFound {
			failures = append(failures, fmt.Sprintf("round %d: the deleted key still reads (status %d, body %q)", round, read.Status, read.Body))
		}
	}
	d.check(name("delete visible", routed, writer.name+"->"+reader.name), failures, d.rounds())
}

// exclusiveUpdate: of two If-Match writes on one ETag, issued from both regions at one instant,
// exactly one succeeds, and the surviving state is the winner's. This is the property a manifest
// compare-and-swap is, and the one the backend has no recovery from losing.
func (d *driver) exclusiveUpdate(a, b side, routed bool) {
	var failures []string
	both, neither := 0, 0
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("excl-update-%t-%d", routed, round))
		created := a.do(request{Op: "put-if-absent", Key: key, Body: "base", Routed: routed})
		if !created.OK {
			failures = append(failures, fmt.Sprintf("round %d: create: %s", round, created.Err))
			continue
		}

		ra, rb := d.fireTogether(a, b,
			request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "from-" + a.name, Routed: routed},
			request{Op: "put-if-match", Key: key, ETag: created.ETag, Body: "from-" + b.name, Routed: routed})

		switch {
		case ra.OK && rb.OK:
			both++
			failures = append(failures, fmt.Sprintf("round %d: both writes on one etag succeeded", round))
			continue
		case !ra.OK && !rb.OK:
			neither++
			failures = append(failures, fmt.Sprintf("round %d: neither succeeded (%d/%s, %d/%s)", round, ra.Status, ra.Err, rb.Status, rb.Err))
			continue
		}

		winner := a.name
		if rb.OK {
			winner = b.name
		}
		if after := a.do(request{Op: "get", Key: key}); after.Body != "from-"+winner {
			failures = append(failures, fmt.Sprintf("round %d: %s won but the state is %q", round, winner, after.Body))
		}
	}
	d.check(name("if-match exclusivity", routed, a.name+"|"+b.name), failures, d.pairs(both, neither))
}

// exclusiveCreate: of two If-None-Match creates of one key, issued from both regions at one
// instant, exactly one succeeds. This is what a lock acquisition is.
func (d *driver) exclusiveCreate(a, b side, routed bool) {
	var failures []string
	both, neither := 0, 0
	for round := range d.cfg.rounds {
		key := d.key(fmt.Sprintf("excl-create-%t-%d", routed, round))
		ra, rb := d.fireTogether(a, b,
			request{Op: "put-if-absent", Key: key, Body: "from-" + a.name, Routed: routed},
			request{Op: "put-if-absent", Key: key, Body: "from-" + b.name, Routed: routed})

		switch {
		case ra.OK && rb.OK:
			both++
			failures = append(failures, fmt.Sprintf("round %d: both creates succeeded", round))
		case !ra.OK && !rb.OK:
			neither++
			failures = append(failures, fmt.Sprintf("round %d: neither succeeded (%d/%s, %d/%s)", round, ra.Status, ra.Err, rb.Status, rb.Err))
		}
	}
	d.check(name("create exclusivity", routed, a.name+"|"+b.name), failures, d.pairs(both, neither))
}

// counter: one counter under simultaneous increments from both regions. No two may claim the same
// value. With timeouts injected an increment whose write landed unseen leaves a gap, which is
// fine — such a counter has to be unique, not dense.
func (d *driver) counter(a, b side, routed, withTimeouts bool) {
	key := d.key(fmt.Sprintf("counter-%t-%t", routed, withTimeouts))
	abort := 0
	label := []string{a.name + "|" + b.name}
	if withTimeouts {
		abort = int(abortAfter.Milliseconds())
		label = append(label, "under timeouts")
	}

	ra, rb := d.fireTogether(a, b,
		request{Op: "burst", Key: key, N: d.cfg.burst, Abort: abort, Routed: routed},
		request{Op: "burst", Key: key, N: d.cfg.burst, Abort: abort, Routed: routed})

	var failures []string
	claimed := slices.Concat(ra.Values, rb.Values)
	slices.Sort(claimed)
	for i := 1; i < len(claimed); i++ {
		if claimed[i] == claimed[i-1] {
			failures = append(failures, fmt.Sprintf("value %d claimed twice", claimed[i]))
		}
	}
	if !withTimeouts && len(claimed) != 2*d.cfg.burst {
		failures = append(failures, fmt.Sprintf("%d of %d increments completed: %s %s", len(claimed), 2*d.cfg.burst, ra.Err, rb.Err))
	}

	final := a.do(request{Op: "get", Key: key})
	detail := fmt.Sprintf("%d increments, %d distinct, counter %s", 2*d.cfg.burst, len(claimed), final.Body)
	d.check(name("counter", routed, label...), failures, detail)
}

func (d *driver) rounds() string { return fmt.Sprintf("%d rounds", d.cfg.rounds) }

func (d *driver) pairs(both, neither int) string {
	return fmt.Sprintf("%d simultaneous pairs, both-won %d, neither-won %d", d.cfg.rounds, both, neither)
}

func (d *driver) cleanUp(here side) {
	gone, left := 0, 0
	for _, key := range d.keys() {
		if here.do(request{Op: "delete", Key: key}).OK {
			gone++
			continue
		}
		left++
	}
	say("cleanup: %d objects deleted, %d refused", gone, left)
}

// keys lists every key the run can have written, so cleanup needs no listing.
func (d *driver) keys() []string {
	var keys []string
	for _, region := range []string{d.cfg.region, d.cfg.peerRegion} {
		for round := range d.cfg.rounds {
			for _, shape := range []string{"raw", "rac", "etag", "lost", "stale"} {
				keys = append(keys, d.key(fmt.Sprintf("%s-%s-%d", shape, region, round)))
			}
			for _, routed := range []bool{false, true} {
				keys = append(keys,
					d.key(fmt.Sprintf("settle-%s-%t-%d", region, routed, round)),
					d.key(fmt.Sprintf("del-%s-%t-%d", region, routed, round)))
			}
		}
	}
	for round := range d.cfg.rounds {
		for _, routed := range []bool{false, true} {
			keys = append(keys,
				d.key(fmt.Sprintf("excl-update-%t-%d", routed, round)),
				d.key(fmt.Sprintf("excl-create-%t-%d", routed, round)))
		}
	}
	for _, routed := range []bool{false, true} {
		for _, withTimeouts := range []bool{false, true} {
			keys = append(keys, d.key(fmt.Sprintf("counter-%t-%t", routed, withTimeouts)))
		}
	}
	return keys
}
