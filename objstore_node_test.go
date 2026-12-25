package fsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/protobuf/proto"
)

const (
	getCounter = "GET fsm/nodes-epoch"
	putCounter = "PUT fsm/nodes-epoch"
	getSelf    = "GET fsm/nodes/self"
	putSelf    = "PUT fsm/nodes/self"
	listNodes  = "LIST fsm/nodes/"

	// unanswered is a failure the SDK's retryer does not send a request again on, whether or not
	// the request landed.
	unanswered = http.StatusForbidden
)

// nodeHarness is a store under test, self, over a wire that names each request it sends, and a
// second store over the same bucket for whatever a peer or an operator does.
type nodeHarness struct {
	*leaseHarness
	wire *formatWire
	self *objectStore
	peer *objectStore
	bus  *fake.Bus

	reader      *sdkmetric.ManualReader
	instruments *instruments
}

func newNodeHarness(t *testing.T) *nodeHarness {
	t.Helper()
	h := newBareHarness(t)
	h.peer = h.store("peer", time.Minute)
	h.self = h.open(nil)
	return h
}

// newBareHarness is a nodeHarness on an empty prefix, with neither store open.
func newBareHarness(t *testing.T) *nodeHarness {
	t.Helper()
	h := &nodeHarness{leaseHarness: newLeaseHarness(t), reader: sdkmetric.NewManualReader(), bus: fake.NewBus()}
	h.wire = newFormatWire(h.s3)
	var err error
	if h.instruments, err = newInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.reader)).Meter("fsm")); err != nil {
		t.Fatalf("failed to create instruments: %v", err)
	}
	return h
}

// open is another process of self's node over h's wire.
func (h *nodeHarness) open(configure func(*ObjectStorageConfig)) *objectStore {
	h.t.Helper()
	s, err := h.tryOpen(configure)
	if err != nil {
		h.t.Fatalf("failed to open the store: %v", err)
	}
	return s
}

func (h *nodeHarness) tryOpen(configure func(*ObjectStorageConfig)) (*objectStore, error) {
	h.t.Helper()
	cfg := h.wire.config()
	// The test drives renewal itself.
	cfg.LeaseTimeout, cfg.HeartbeatPeriod = time.Minute, time.Hour
	if configure != nil {
		configure(cfg)
	}
	s, err := newObjectStore(context.Background(), slog.New(slog.DiscardHandler), h.instruments, cfg, "self", h.bus, map[string]int{"deploys": 4}, defaultDrainTimeout)
	if err != nil {
		return nil, err
	}
	h.t.Cleanup(func() { s.Close() })
	if cfg.HeartbeatPeriod == time.Hour {
		driveRenewal(s)
	}
	return s, nil
}

func (h *nodeHarness) violations(kind string) int64 {
	h.t.Helper()
	return counterValue(h.t, collect(h.t, h.reader), "fsm.object_storage.violations", attrViolation, kind)
}

// next places a fault on the next send of the named request.
func (h *nodeHarness) next(name string, fault func(*http.Request, sender) (*http.Response, error)) {
	h.nth(name, 1, fault)
}

// nth places a fault on the nth send of the named request from now.
func (h *nodeHarness) nth(name string, n int, fault func(*http.Request, sender) (*http.Response, error)) {
	h.wire.mu.Lock()
	sent := h.wire.sends[name]
	h.wire.mu.Unlock()
	h.wire.on(name, sent+n, fault)
}

// down refuses the next hundred sends of the named request, until the returned func is called.
func (h *nodeHarness) down(name string) (up func()) {
	var restored atomic.Bool
	for n := range 100 {
		h.nth(name, n+1, func(req *http.Request, send sender) (*http.Response, error) {
			if restored.Load() {
				return send(req)
			}
			return reply(req, unanswered, ""), nil
		})
	}
	return func() { restored.Store(true) }
}

// sentBy is what self sends during do.
func (h *nodeHarness) sentBy(do func()) []string {
	before := len(h.wire.all())
	do()
	return h.wire.all()[before:]
}

// told is how often peers have been told to look for a run.
func (h *nodeHarness) told() int {
	n := 0
	for _, e := range h.bus.Published() {
		if e.Subject == subjectPending {
			n++
		}
	}
	return n
}

func (h *nodeHarness) node(id string) nodeRecord {
	h.t.Helper()
	record, err := h.peer.readNode(context.Background(), id)
	if err != nil {
		h.t.Fatalf("failed to read node %s: %v", id, err)
	}
	return record
}

// rewriteNode replaces a node's record under its ETag, as only a fault or an operator would.
func (h *nodeHarness) rewriteNode(id string, change func(*fsmv1.NodeLiveness)) {
	h.t.Helper()
	record := h.node(id)
	change(record.live)
	if _, err := h.peer.writeNode(context.Background(), id, record.live, record.etag); err != nil {
		h.t.Errorf("failed to rewrite node %s: %v", id, err)
	}
}

func (h *nodeHarness) counter() int64 {
	h.t.Helper()
	last, _, err := h.peer.readCounter(context.Background())
	if err != nil {
		h.t.Fatalf("failed to read the counter: %v", err)
	}
	return last
}

func (h *nodeHarness) remove(key string) {
	h.t.Helper()
	if _, err := h.s3.Client().DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(h.s3.Bucket()), Key: &key}); err != nil {
		h.t.Errorf("failed to delete %s: %v", key, err)
	}
}

// spoil replaces an object by bytes that are no message.
func (h *nodeHarness) spoil(key string) {
	h.t.Helper()
	h.replace(key, []byte("\xff not a record"))
}

// replace puts body where there is an object, in one step: a run read between a delete and a write
// is a run that is gone.
func (h *nodeHarness) replace(key string, body []byte) {
	h.t.Helper()
	ctx := context.Background()
	_, etag, err := h.peer.getObject(ctx, key)
	if err == nil {
		err = h.peer.putIfMatch(ctx, key, body, etag)
	}
	if err != nil {
		h.t.Errorf("failed to replace %s: %v", key, err)
	}
}

func (h *nodeHarness) epoch() int64 {
	h.t.Helper()
	reg := h.self.currentRegistration()
	if reg == nil {
		h.t.Fatal("the node has no registration")
	}
	return reg.epoch
}

// ownedBy makes the run's manifest name o.
func (h *nodeHarness) ownedBy(version ulid.ULID, o owner) {
	h.t.Helper()
	h.rewriteRun(version, func(m *fsmv1.RunManifest) { m.OwnerNode, m.OwnerEpoch = o.node, o.epoch })
}

func (h *nodeHarness) rewriteRun(version ulid.ULID, change func(*fsmv1.RunManifest)) {
	h.t.Helper()
	_, err := h.peer.casManifest(context.Background(), version, func(m *fsmv1.RunManifest) error {
		change(m)
		return nil
	})
	if err != nil {
		h.t.Errorf("failed to rewrite the run: %v", err)
	}
}

// unowned starts a run nobody owns.
func (h *nodeHarness) unowned(id string) Run {
	h.t.Helper()
	run := Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	if err := appendStartedWith(h.peer, &run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}); err != nil {
		h.t.Fatalf("failed to start the run: %v", err)
	}
	return run
}

func (h *nodeHarness) claim() []claimedRun {
	h.t.Helper()
	claimed, err := h.self.claimRuns(context.Background(), []fsmKey{deployKey})
	if err != nil {
		h.t.Fatalf("claimRuns: %v", err)
	}
	return claimed
}

func putRun(run Run) string { return "PUT fsm/runs/" + run.StartVersion.String() }
func getRun(run Run) string { return "GET fsm/runs/" + run.StartVersion.String() }

// TestOwnershipDecidesClaim covers what a claim makes of every state a manifest's ownership can
// be in, met on the scan and met on the conflict of the claim's own write alike. A state no part
// of the protocol writes is reported, and costs the pass no other run.
func TestOwnershipDecidesClaim(t *testing.T) {
	t.Parallel()
	foreign := func(node string) func(*nodeHarness, ulid.ULID) {
		return func(h *nodeHarness, v ulid.ULID) {
			h.ownedBy(v, owner{node: node, epoch: h.node("other").live.GetEpoch()})
		}
	}
	set := func(change func(*fsmv1.RunManifest)) func(*nodeHarness, ulid.ULID) {
		return func(h *nodeHarness, v ulid.ULID) { h.rewriteRun(v, change) }
	}
	other := func(first func(*nodeHarness)) func(*nodeHarness, ulid.ULID) {
		return func(h *nodeHarness, v ulid.ULID) {
			foreign("other")(h, v)
			first(h)
		}
	}
	for _, tc := range []struct {
		name      string
		state     func(*nodeHarness, ulid.ULID)
		claimed   bool
		violation string
	}{
		{name: "unowned", state: func(*nodeHarness, ulid.ULID) {}, claimed: true},
		{name: "another generation", state: set(func(m *fsmv1.RunManifest) { m.Generation-- }), violation: violationOwnership},
		{name: "no generation", state: set(func(m *fsmv1.RunManifest) { m.Generation = 0 }), violation: violationOwnership},
		{name: "a negative lease epoch", state: set(func(m *fsmv1.RunManifest) { m.LeaseEpoch = -1 }), violation: violationOwnership},
		{name: "the last lease epoch", state: set(func(m *fsmv1.RunManifest) { m.LeaseEpoch = math.MaxInt64 }), violation: violationOwnership},
		{name: "a negative owner epoch", state: set(func(m *fsmv1.RunManifest) { m.OwnerNode, m.OwnerEpoch = "other", -1 }), violation: violationOwnership},
		{name: "an owner without an epoch", state: set(func(m *fsmv1.RunManifest) { m.OwnerNode = "other" }), violation: violationOwnership},
		{name: "an epoch without an owner", state: set(func(m *fsmv1.RunManifest) { m.OwnerEpoch = 3 }), violation: violationOwnership},
		{name: "this registration", state: func(h *nodeHarness, v ulid.ULID) { h.ownedBy(v, nodeOwner(h.self)) }, claimed: true},
		{name: "an earlier registration of this node", state: func(h *nodeHarness, v ulid.ULID) { h.ownedBy(v, owner{"self", h.epoch() - 1}) }, claimed: true},
		{name: "a later registration of this node", state: func(h *nodeHarness, v ulid.ULID) { h.ownedBy(v, owner{"self", h.epoch() + 1}) }},
		{name: "a live node", state: other(func(*nodeHarness) {})},
		{name: "a fenced node", state: other(func(h *nodeHarness) {
			h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
		}), claimed: true},
		{name: "a node whose lease ran out", state: other(func(h *nodeHarness) {
			h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Expiry = 1 })
		}), claimed: true},
		{name: "a node registered again since", state: other(func(h *nodeHarness) {
			h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Epoch++ })
		}), claimed: true},
		{name: "a node whose record is of an earlier epoch", state: other(func(h *nodeHarness) {
			h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Epoch--; l.Fenced = true })
		}), violation: violationLiveness},
		{name: "a node with no record", state: foreign("ghost"), violation: violationLiveness},
		{name: "a node whose record is unusable", state: other(func(h *nodeHarness) { h.spoil("fsm/nodes/other") }), violation: violationLiveness},
		{name: "a node whose record is empty", state: other(func(h *nodeHarness) {
			h.remove("fsm/nodes/other")
			seed(h.t, h.s3, "fsm/nodes/other", nil)
		}), violation: violationLiveness},
		{name: "a node whose record cannot be read", state: other(func(h *nodeHarness) { h.down("GET fsm/nodes/other") })},
	} {
		for _, met := range []string{"on the scan", "on a conflict"} {
			t.Run(tc.name+"/"+met, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				// So that an epoch below other's, and below self's, is still one a registration has.
				h.store("other", time.Minute)
				run, bystander := h.unowned("subject"), h.unowned("bystander")

				enter := func() { tc.state(h, run.StartVersion) }
				if met == "on the scan" {
					enter()
				} else {
					h.next(putRun(run), after(enter))
				}
				claimed := h.claim()

				versions := map[ulid.ULID]bool{}
				for _, c := range claimed {
					versions[c.resource.version] = true
				}
				if versions[run.StartVersion] != tc.claimed || owns(h.self, run.StartVersion) != tc.claimed {
					t.Errorf("claimed=%v held=%v, want both %v", versions[run.StartVersion], owns(h.self, run.StartVersion), tc.claimed)
				}
				if !versions[bystander.StartVersion] {
					t.Error("the pass did not claim the other run")
				}
				for _, kind := range []string{violationOwnership, violationLiveness, violationLock, violationCounter} {
					want := int64(0)
					if kind == tc.violation {
						want = 1
					}
					if got := h.violations(kind); got != want {
						t.Errorf("%d %s violations counted, want %d", got, kind, want)
					}
				}
				if tc.claimed {
					m := mustManifest(t, h.peer, run.StartVersion)
					if ownerOf(m) != nodeOwner(h.self) {
						t.Errorf("the claimed run names %v, want %v", ownerOf(m), nodeOwner(h.self))
					}
				}
			})
		}
	}
}

// TestExpiredOwnerIsFenced verifies what makes a node dead is the write that fences it: its record
// says so once its run is taken, and keeps everything else it said.
func TestExpiredOwnerIsFenced(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		fault func(h *nodeHarness)
		taken bool
	}{
		{name: "answered", fault: func(*nodeHarness) {}, taken: true},
		{name: "its answer lost", fault: func(h *nodeHarness) { h.next("PUT fsm/nodes/other", losesAnswer(unanswered)) }, taken: true},
		{name: "the node renewed first", fault: func(h *nodeHarness) {
			h.next("PUT fsm/nodes/other", after(func() {
				h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Expiry = time.Now().Add(time.Minute).UnixMilli() })
			}))
		}},
		{name: "refused throughout", fault: func(h *nodeHarness) { h.down("PUT fsm/nodes/other") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			other := h.store("other", time.Minute)
			run := startRun(t, other, "taken")
			h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Expiry = 1 })
			before := h.node("other").live
			tc.fault(h)

			if got := len(h.claim()) == 1; got != tc.taken || owns(h.self, run.StartVersion) != tc.taken {
				t.Fatalf("taken=%v, want %v", got, tc.taken)
			}
			now := h.node("other").live
			if now.GetFenced() != tc.taken {
				t.Errorf("fenced=%v, want %v", now.GetFenced(), tc.taken)
			}
			if tc.taken {
				before.Fenced = true
				if !proto.Equal(before, now) {
					t.Errorf("the fence left %v, want %v", now, before)
				}
			}
		})
	}
}

// TestEpochsOnlyGrow verifies a registration's epoch is above every one its id has held, whichever
// of the two records of that survives, and that with neither the node does not start.
func TestEpochsOnlyGrow(t *testing.T) {
	t.Parallel()
	restart := func(t *testing.T, h *nodeHarness) int64 {
		t.Helper()
		h.self = h.open(nil)
		return h.epoch()
	}
	t.Run("both present", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		if before := h.epoch(); restart(t, h) <= before {
			t.Errorf("epoch %d follows %d", h.epoch(), before)
		}
	})
	t.Run("the counter lost", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Epoch = 40 })
		h.remove("fsm/nodes-epoch")
		if restart(t, h) != 41 || h.counter() != 41 {
			t.Errorf("registered at %d with the counter at %d, want 41", h.epoch(), h.counter())
		}
		if h.violations(violationCounter) == 0 {
			t.Error("the missing counter was not reported")
		}
	})
	t.Run("the counter behind", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Epoch = 40 })
		if restart(t, h) != 41 || h.violations(violationCounter) == 0 {
			t.Errorf("registered at %d (violations %d), want 41 and a report", h.epoch(), h.violations(violationCounter))
		}
	})
	t.Run("the node's record lost", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		before := h.epoch()
		h.remove("fsm/nodes/self")
		if restart(t, h) <= before {
			t.Errorf("epoch %d follows %d", h.epoch(), before)
		}
	})
	for name, lose := range map[string]func(*nodeHarness){
		"both lost":            func(h *nodeHarness) { h.remove("fsm/nodes/self"); h.remove("fsm/nodes-epoch") },
		"the counter unusable": func(h *nodeHarness) { h.spoil("fsm/nodes-epoch") },
		"the counter empty": func(h *nodeHarness) {
			h.remove("fsm/nodes-epoch")
			seed(h.t, h.s3, "fsm/nodes-epoch", nil)
		},
		"the node's record unusable": func(h *nodeHarness) { h.spoil("fsm/nodes/self") },
		"the node's record empty": func(h *nodeHarness) {
			h.remove("fsm/nodes/self")
			seed(h.t, h.s3, "fsm/nodes/self", nil)
		},
		"no epoch left": func(h *nodeHarness) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Epoch = math.MaxInt64 })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			lose(h)
			before := objects(t, h.s3)
			if _, err := h.tryOpen(nil); err == nil {
				t.Fatal("the node started")
			}
			if !sameObjects(before, objects(t, h.s3)) {
				t.Error("the refused start wrote something")
			}
		})
	}
}

// TestFirstRegistrationMeetsAPeers verifies a peer that registers between this node's read of the
// counter and its listing does not make a new prefix look like one that lost its counter.
func TestFirstRegistrationMeetsAPeers(t *testing.T) {
	t.Parallel()
	h := newBareHarness(t)
	h.next(listNodes, after(func() { h.peer = h.store("peer", time.Minute) }))
	h.self = h.open(nil)
	if h.epoch() != 2 || h.violations(violationCounter) != 0 {
		t.Errorf("registered at %d with %d violations, want 2 with none", h.epoch(), h.violations(violationCounter))
	}
}

// TestUnansweredEpochIsAbandoned verifies an epoch whose write got no answer is nobody's: another
// node may have been given it.
func TestUnansweredEpochIsAbandoned(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	issued := h.counter()
	h.next(putCounter, losesAnswer(unanswered))
	h.self = h.open(nil)
	if got := h.epoch(); got != issued+2 {
		t.Errorf("registered at %d, want %d: %d went unanswered", got, issued+2, issued+1)
	}
}

// TestUnansweredRegistration verifies a node whose recovery landed without its knowing takes that
// registration up when it finds it, unless a peer has fenced it since, and is not superseded by
// itself.
func TestUnansweredRegistration(t *testing.T) {
	t.Parallel()
	for _, fenced := range []bool{false, true} {
		name := map[bool]string{false: "still standing", true: "fenced meanwhile"}[fenced]
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			ctx := context.Background()
			// The record is lost, so the next renewal is refused and finds nothing.
			h.remove("fsm/nodes/self")
			up := func() {}
			h.nth(putSelf, 2, func(req *http.Request, send sender) (*http.Response, error) {
				up = h.down(getSelf)
				return losesAnswer(unanswered)(req, send)
			})
			h.self.maintain(ctx)
			if h.self.currentRegistration() != nil {
				t.Fatal("the node counts itself registered on a write nobody confirmed")
			}
			if err := h.self.refusal(); !errors.Is(err, ErrNodeUnregistered) {
				t.Fatalf("the unregistered node refuses runs with %v", err)
			}
			landed := h.node("self").live.GetEpoch()
			if fenced {
				h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Fenced = true })
			}

			up()
			h.self.maintain(ctx)
			if got := h.epoch(); (got == landed) == fenced || got < landed {
				t.Errorf("registered at %d after %d landed (fenced=%v)", got, landed, fenced)
			}
			if live := h.node("self").live; live.GetFenced() || live.GetEpoch() != h.epoch() {
				t.Errorf("the record is %v, want epoch %d and not fenced", live, h.epoch())
			}
		})
	}
}

// TestRenewal covers each answer a renewal can get, and what the node is then.
func TestRenewal(t *testing.T) {
	t.Parallel()
	const (
		stands     = "the same registration"
		registered = "a new registration"
		none       = "no registration"
		retired    = "retired"
	)
	for _, tc := range []struct {
		name      string
		fault     func(h *nodeHarness)
		want      string
		violation bool
	}{
		{name: "answered", fault: func(*nodeHarness) {}, want: stands},
		{name: "storage down", fault: func(h *nodeHarness) { h.down(putSelf) }, want: stands},
		{name: "refused and unreadable", fault: func(h *nodeHarness) {
			h.next(putSelf, answers(http.StatusPreconditionFailed, ""))
			h.down(getSelf)
		}, want: stands},
		{name: "fenced first", fault: func(h *nodeHarness) {
			h.next(putSelf, after(func() { h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Fenced = true }) }))
		}, want: registered},
		{name: "missing", fault: func(h *nodeHarness) { h.remove("fsm/nodes/self") }, want: registered, violation: true},
		{name: "an earlier epoch", fault: func(h *nodeHarness) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Epoch-- })
		}, want: registered, violation: true},
		{name: "another process at this epoch", fault: func(h *nodeHarness) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Registrant = []byte("someone") })
		}, want: registered, violation: true},
		{name: "unusable", fault: func(h *nodeHarness) { h.spoil("fsm/nodes/self") }, want: none, violation: true},
		{name: "superseded", fault: func(h *nodeHarness) { h.open(nil) }, want: retired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			s, run := h.self, startRun(t, h.self, "held")
			if !s.beginExecution(run.token) {
				t.Fatal("failed to begin the run")
			}
			before := s.currentRegistration()
			tc.fault(h)
			found := objects(t, h.s3)["fsm/nodes/self"]
			s.maintain(context.Background())

			now := s.currentRegistration()
			got := none
			switch {
			case errors.Is(s.refusal(), ErrNodeSuperseded):
				got = retired
			case now != nil && now == before:
				got = stands
			case now != nil && now.epoch > before.epoch:
				got = registered
			}
			if got != tc.want {
				t.Fatalf("the node has %s, want %s", got, tc.want)
			}
			if held := owns(s, run.StartVersion); held != (tc.want == stands) {
				t.Errorf("the run's lease is held=%v with %s", held, got)
			}
			if tc.want != stands && slot(s, run.StartVersion) != leaseUnwinding {
				t.Errorf("slot is %v, want the goroutine's until it returns", slot(s, run.StartVersion))
			}
			if counted := h.violations(violationLiveness) > 0; counted != tc.violation {
				t.Errorf("violation counted=%v, want %v", counted, tc.violation)
			}
			switch tc.want {
			case none, retired:
				// Nor later: neither record is this process's to replace.
				s.maintain(context.Background())
				if !bytes.Equal(found, objects(t, h.s3)["fsm/nodes/self"]) {
					t.Error("the node wrote over a record that is not its own")
				}
				if claimed, err := s.claimRuns(context.Background(), []fsmKey{deployKey}); err == nil || len(claimed) != 0 {
					t.Errorf("the node claimed %v (err=%v)", claimed, err)
				}
				refused := Run{ID: "refused", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
				if err := appendStarted(s, &refused); !errors.Is(err, s.refusal()) {
					t.Errorf("a START returned %v, want %v", err, s.refusal())
				}
			}
		})
	}
}

// TestHungRenewalIsGivenUp verifies a renewal storage never answers is abandoned with the lease
// still to run, so that the next one can save it.
func TestHungRenewalIsGivenUp(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.self = h.open(func(cfg *ObjectStorageConfig) { cfg.LeaseTimeout = 2 * time.Second })
	expiry := h.node("self").live.GetExpiry()
	h.next(putSelf, neverAnswers)
	h.self.maintain(context.Background())
	if left := time.Until(time.UnixMilli(expiry)); left < 500*time.Millisecond {
		t.Errorf("the hung renewal was given up with %v of the lease left", left)
	}
	h.self.maintain(context.Background())
	if got := h.node("self").live.GetExpiry(); got <= expiry {
		t.Error("the next renewal did not extend the record")
	}
}

// TestFinishedRunEndsItsLease verifies each path that finds a run it holds finished ends the lease,
// which nothing else would for as long as the process lives.
func TestFinishedRunEndsItsLease(t *testing.T) {
	t.Parallel()
	for name, find := range map[string]func(*objectStore, Run) error{
		"its cancel": func(s *objectStore, r Run) error {
			return s.cancelOwnedRun(context.Background(), r.token, errors.New("stop"))
		},
		"its start":      func(s *objectStore, r Run) error { return s.SetRunning(context.Background(), r) },
		"its transition": appendComplete,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "finished")
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_COMPLETE })
			if err := find(h.self, run); err != nil && !errors.Is(err, errRunSettled) {
				t.Errorf("got %v", err)
			}
			if got := slot(h.self, run.StartVersion); got != leaseFree {
				t.Errorf("slot is %v, want free", got)
			}
		})
	}
}

// TestRenewalExtends verifies a renewal is done only once the record expires as late as it asked:
// one refused because an earlier renewal had landed unnoticed is sent again.
func TestRenewalExtends(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	reg := h.self.currentRegistration()
	h.next(putSelf, losesAnswer(unanswered))
	h.self.maintain(context.Background())
	first := h.node("self").live.GetExpiry()

	time.Sleep(5 * time.Millisecond)
	h.self.maintain(context.Background())
	if got := h.node("self").live.GetExpiry(); got <= first {
		t.Errorf("the second renewal left the expiry at %d, which the first had set", got)
	}
	if h.self.currentRegistration() != reg {
		t.Error("a lost answer cost the node its registration")
	}
}

// TestRegistrationLostUnderAnAcquisition loses the registration while a START, a claim and a
// cancel's claim each have their manifest write in flight. None installs a lease of the lost
// registration, whether or not a successor has taken the run here meanwhile, and the run stays one
// any node can take.
func TestRegistrationLostUnderAnAcquisition(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"start", "claim", "cancel"} {
		for _, successor := range []bool{false, true} {
			name := op
			if successor {
				name += " with a successor"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				ctx := context.Background()
				var run Run
				if op == "start" {
					run = Run{ID: "crossed", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
				} else {
					run = h.unowned("crossed")
				}

				var next *acquisition
				h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
					take := func() {
						if !successor {
							return
						}
						for _, c := range h.claim() {
							next = acquisitionOf(c.resource.token)
						}
					}
					loseNode(t, h.self)
					if op != "start" {
						take()
						return send(req)
					}
					// A START's run exists only once its write lands.
					resp, err := send(req)
					take()
					return resp, err
				})

				switch op {
				case "start":
					// The run exists, so its caller is told so; this dispatch of it is refused.
					if err := appendStarted(h.self, &run); err != nil {
						t.Errorf("START returned %v for a run that exists", err)
					}
					if h.self.beginExecution(run.token) {
						t.Error("the START's own dispatch began without a lease")
					}
				case "claim":
					if claimed := h.claim(); len(claimed) != 0 {
						t.Errorf("the claim returned %v", claimed)
					}
				case "cancel":
					if err := h.self.cancelPending(ctx, run.StartVersion, &CancelError{Reason: "stop"}); err != nil {
						t.Errorf("cancelPending: %v", err)
					}
				}

				m := mustManifest(t, h.peer, run.StartVersion)
				if manifestTerminal(m) {
					t.Fatal("the lost claim settled the run")
				}
				if successor {
					if next == nil || !h.self.holds(next) {
						t.Fatal("the successor lost its lease")
					}
					if h.self.checkFence(m, next) != nil {
						t.Errorf("the manifest names %v at lease epoch %d, not the successor", ownerOf(m), m.GetLeaseEpoch())
					}
					return
				}
				if got := slot(h.self, run.StartVersion); got != leaseFree {
					t.Errorf("slot is %v, want free", got)
				}
				if len(h.claim()) != 1 {
					t.Error("nothing can take the run")
				}
			})
		}
	}
}

// TestFenceIsTheWholeAcquisition verifies a holder's write is refused when any one part of the
// acquisition its manifest names is not its own.
func TestFenceIsTheWholeAcquisition(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*fsmv1.RunManifest){
		"node":        func(m *fsmv1.RunManifest) { m.OwnerNode = "other" },
		"owner epoch": func(m *fsmv1.RunManifest) { m.OwnerEpoch++ },
		"lease epoch": func(m *fsmv1.RunManifest) { m.LeaseEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "fenced")
			h.rewriteRun(run.StartVersion, change)
			if err := appendComplete(h.self, run); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("the write returned %v, want ErrLeaseLost", err)
			}
		})
	}
}

// TestUnansweredClaim verifies a claim whose write was not answered is settled by the manifest,
// and that a run which may name this node, unread, is given back: it would have a live owner that
// is not running it.
func TestUnansweredClaim(t *testing.T) {
	t.Parallel()
	t.Run("landed", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.unowned("claimed")
		h.next(putRun(run), losesAnswer(unanswered))
		if claimed := h.claim(); len(claimed) != 1 || !h.self.holds(claimed[0].resource.token) {
			t.Fatalf("claimed %v, want the run, held", claimed)
		}
		if got := mustManifest(t, h.peer, run.StartVersion).GetLeaseEpoch(); got != 1 {
			t.Errorf("lease epoch %d, want 1", got)
		}
	})
	// The client sends an unanswered write again and is refused by its own first one. The claim has
	// the run then, and writes nothing more.
	for _, read := range []string{"read back", "unreadable once"} {
		t.Run("landed and sent again, "+read, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.unowned("claimed")
			h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
				if read == "unreadable once" {
					h.next(getRun(run), answers(unanswered, ""))
				}
				return losesAnswer(http.StatusInternalServerError)(req, send)
			})
			var claimed []claimedRun
			sent := h.sentBy(func() { claimed = h.claim() })
			if epoch, held := h.self.ownedEpoch(run.StartVersion); len(claimed) != 1 || !held || epoch != 1 {
				t.Errorf("claimed %v, held=%v at %d, want the run at 1", claimed, held, epoch)
			}
			if got := mustManifest(t, h.peer, run.StartVersion).GetLeaseEpoch(); got != 1 {
				t.Errorf("lease epoch %d, want 1", got)
			}
			if puts := countSent(sent, putRun(run)); puts != 2 {
				t.Errorf("the claim sent its write %d times, want the one write and the client's second send", puts)
			}
		})
	}
	t.Run("not landed", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.unowned("claimed")
		h.next(putRun(run), answers(unanswered, ""))
		if claimed := h.claim(); len(claimed) != 0 || slot(h.self, run.StartVersion) != leaseFree {
			t.Fatalf("claimed %v with the slot %v, want nothing", claimed, slot(h.self, run.StartVersion))
		}
	})
	t.Run("landed and unreadable", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.unowned("claimed")
		h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
			h.next(getRun(run), answers(unanswered, ""))
			return losesAnswer(unanswered)(req, send)
		})
		if claimed := h.claim(); len(claimed) != 0 || slot(h.self, run.StartVersion) != leaseFree {
			t.Fatalf("claimed %v with the slot %v, want nothing", claimed, slot(h.self, run.StartVersion))
		}
		if o := ownerOf(mustManifest(t, h.peer, run.StartVersion)); o != (owner{}) {
			t.Errorf("the run was left to %v, who is not running it", o)
		}
	})
}

// TestFailedReleaseIsSentAgain verifies a release storage failed is sent until it is answered,
// and keeps the slot until then: the run names a live node that is not running it, and nobody else
// can take it.
func TestFailedReleaseIsSentAgain(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "given-back")
	h.self.cfg.HeartbeatPeriod = 20 * time.Millisecond
	up := h.down(putRun(run))
	h.self.releaseLease(context.Background(), acquisitionFor(run), 0)
	time.Sleep(60 * time.Millisecond)
	if got := slot(h.self, run.StartVersion); got != leaseReleasing {
		t.Fatalf("slot is %v while the manifest still names this node, want leaseReleasing", got)
	}

	up()
	eventually(t, 5*time.Second, func() bool { return slot(h.self, run.StartVersion) == leaseFree }, "the slot was never freed")
	if o := ownerOf(mustManifest(t, h.peer, run.StartVersion)); o != (owner{}) {
		t.Errorf("the slot was freed with the run still owned by %v", o)
	}
}

// TestLossDuringClaimPassStopsRuns verifies a run stops as soon as its node's registration is lost,
// though the coordination loop is stuck in a claim pass.
func TestLossDuringClaimPassStopsRuns(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	wire := newFormatWire(h.s3)
	m := h.manager("self", func(cfg *ObjectStorageConfig) {
		cfg.Client = wire.client()
		quietLeases(cfg)
	})
	entered, block := make(chan struct{}, 1), make(chan struct{})
	start := blockingFSM(t, m, "stuck", entered, block)
	version, err := start(context.Background(), "stuck-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	within(t, entered, 5*time.Second, "the run to execute")

	scanning, release := make(chan struct{}), make(chan struct{})
	defer sync.OnceFunc(func() { close(release) })()
	s := m.store.(*objectStore)
	scan := "LIST " + s.lockPrefix("orderReq")
	wire.mu.Lock()
	sent := wire.sends[scan]
	wire.mu.Unlock()
	wire.on(scan, sent+1, after(func() { close(scanning); <-release }))
	m.nudgeClaim()
	within(t, scanning, 5*time.Second, "the claim pass to block")

	loseNode(t, s)
	eventually(t, 5*time.Second, func() bool { return !executing(m, version) }, "the run went on without a lease")
}

// TestShutdownHandsOver verifies a closing store fences its node, in one write for all of its runs
// and after its roster entries are gone, and says so once.
func TestShutdownHandsOver(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		fault  func(h *nodeHarness)
		fenced bool
		told   int
	}{
		{name: "answered", fault: func(*nodeHarness) {}, fenced: true, told: 1},
		{name: "its answer lost", fault: func(h *nodeHarness) { h.next(putSelf, losesAnswer(unanswered)) }, fenced: true, told: 1},
		{name: "refused by a renewal of its own", fault: func(h *nodeHarness) {
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Expiry++ })
		}, fenced: true, told: 1},
		{name: "storage down", fault: func(h *nodeHarness) { h.down(putSelf) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			startQueuedRun(t, h.peer, "queued", "deploys")
			startRun(t, h.self, "plain")
			if len(h.claim()) != 1 {
				t.Fatal("failed to claim the queued run")
			}
			tc.fault(h)

			before := h.told()
			sent := h.sentBy(func() { h.self.Close() })
			if got := h.node("self").live.GetFenced(); got != tc.fenced {
				t.Errorf("fenced=%v, want %v", got, tc.fenced)
			}
			if told := h.told() - before; told != tc.told {
				t.Errorf("peers were told %d times, want %d", told, tc.told)
			}
			q, _, err := h.peer.getQueue(context.Background(), "deploys")
			if err != nil || len(q.GetJobs()) != 0 {
				t.Errorf("the roster is %v (err=%v), want it empty", q.GetJobs(), err)
			}
			if want := []string{"GET fsm/queues/deploys", "PUT fsm/queues/deploys", putSelf}; tc.name == "answered" && !slices.Equal(sent, want) {
				t.Errorf("sent %q, want %q", sent, want)
			}
			if len(h.sentBy(func() { h.self.Close() })) != 0 {
				t.Error("a second Close sent requests")
			}
		})
	}
}

// TestShutdownWithARunLeft verifies a store closed over a goroutine that has not returned leaves
// its node to its lease, so no peer executes the run beside it, and does stop renewing it.
func TestShutdownWithARunLeft(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.self = h.open(func(cfg *ObjectStorageConfig) { cfg.HeartbeatPeriod = 20 * time.Millisecond })
	run := startRun(t, h.self, "stuck")
	if !h.self.beginExecution(run.token) {
		t.Fatal("failed to begin the run")
	}
	before := h.told()
	h.self.Close()

	if h.node("self").live.GetFenced() {
		t.Error("the node was fenced with a run still executing")
	}
	if h.told() != before {
		t.Error("peers were told of a run they cannot take")
	}
	if sent := h.sentBy(func() { time.Sleep(100 * time.Millisecond) }); len(sent) != 0 {
		t.Errorf("the closed store sent %q", sent)
	}
	if h.self.beginExecution(run.token) {
		t.Error("the closed store let an execution begin")
	}
}

// TestShutdownWaitsForWrites verifies the fence follows a claim still in flight when the store
// closes: after it, the claim would name a dead node that then goes on to write as a live one.
func TestShutdownWaitsForWrites(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.unowned("in-flight")
	sending, release := make(chan struct{}), make(chan struct{})
	h.next(putRun(run), after(func() { close(sending); <-release }))
	claimed, closed := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(claimed)
		h.self.claimRuns(context.Background(), []fsmKey{deployKey})
	}()
	within(t, sending, 5*time.Second, "the claim's write")
	go func() {
		defer close(closed)
		h.self.Close()
	}()
	eventually(t, 5*time.Second, func() bool { return h.self.refusal() != nil }, "the store never retired")
	time.Sleep(50 * time.Millisecond)
	if h.node("self").live.GetFenced() {
		t.Error("the node was fenced with its claim in flight")
	}
	close(release)
	within(t, claimed, 5*time.Second, "the claim")
	within(t, closed, 5*time.Second, "the close")
	if !h.node("self").live.GetFenced() {
		t.Error("the node was not fenced once its claim was answered")
	}
	if owns(h.self, run.StartVersion) {
		t.Error("the claim installed a lease in a closed store")
	}
}

// TestShutdownWaitsForItsRenewal verifies Close writes nothing to the node's record until a renewal
// in flight has been answered: the fence is made from what that renewal left.
func TestShutdownWaitsForItsRenewal(t *testing.T) {
	t.Parallel()
	h := newBareHarness(t)
	h.peer = h.store("peer", time.Minute)
	h.self = h.open(func(cfg *ObjectStorageConfig) { cfg.HeartbeatPeriod = time.Second })
	renewing, release := make(chan struct{}), make(chan struct{})
	h.next(putSelf, after(func() { close(renewing); <-release }))
	within(t, renewing, 10*time.Second, "a renewal")

	closed := make(chan struct{})
	before := len(h.wire.all())
	go func() {
		defer close(closed)
		h.self.Close()
	}()
	eventually(t, 5*time.Second, func() bool { return h.self.refusal() != nil }, "the store never retired")
	time.Sleep(50 * time.Millisecond)
	if sent := h.wire.all()[before:]; len(sent) != 0 {
		t.Errorf("Close sent %q with a renewal in flight", sent)
	}
	close(release)
	within(t, closed, 5*time.Second, "the close")
	if !h.node("self").live.GetFenced() {
		t.Error("the node was not fenced once its renewal was answered")
	}
}

// TestLockBodies verifies a lock says who holds it as the message or not at all: one that cannot
// be read is reported, is taken by nobody, and costs a scan no other run.
func TestLockBodies(t *testing.T) {
	t.Parallel()
	version := ulid.Make()
	message := func(lock *fsmv1.ResourceLock) []byte {
		body, err := proto.Marshal(lock)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"empty", nil},
		{"a bare version", versionBytes(version)},
		{"garbage", []byte("\xff\xff")},
		{"no version", message(&fsmv1.ResourceLock{Parent: versionBytes(version)})},
		{"a version that is none", message(&fsmv1.ResourceLock{RunVersion: bytes.Repeat([]byte("!"), ulid.EncodedSize)})},
		{"a parent that is none", message(&fsmv1.ResourceLock{RunVersion: versionBytes(version), Parent: []byte("x")})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.unowned("bystander")
			run := Run{ID: "blocked", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			seed(t, h.s3, h.self.lockKey(run), tc.body)

			if len(h.claim()) != 1 {
				t.Error("the scan did not claim the other run")
			}
			if h.violations(violationLock) == 0 {
				t.Error("the scan did not report the lock")
			}
			if _, running := errors.AsType[*AlreadyRunningError](appendStarted(h.self, &run)); running {
				t.Error("a START named a holder")
			}
			if got := objectAt(t, h.s3, h.self.lockKey(run)); !bytes.Equal(got, tc.body) {
				t.Errorf("the lock is now %q", got)
			}
		})
	}

	h := newNodeHarness(t)
	parent := startRun(t, h.self, "parent")
	child := Run{ID: "child", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: parent.StartVersion}
	if err := appendStarted(h.self, &child); err != nil {
		t.Fatal(err)
	}
	var lock fsmv1.ResourceLock
	if err := proto.Unmarshal(objectAt(t, h.s3, h.self.lockKey(child)), &lock); err != nil {
		t.Fatal(err)
	}
	if want := (&fsmv1.ResourceLock{RunVersion: versionBytes(child.StartVersion), Parent: versionBytes(parent.StartVersion)}); !proto.Equal(want, &lock) {
		t.Errorf("the lock is %v, want %v", &lock, want)
	}
}

// TestNodeRequests pins what node liveness costs, and that each request goes to the leader.
func TestNodeRequests(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	ctx := context.Background()
	about := func(sent []string) []string {
		return slices.DeleteFunc(sent, func(name string) bool {
			return !strings.Contains(name, "/nodes") && !strings.Contains(name, "/runs/")
		})
	}
	expect := func(what string, want []string, do func()) {
		t.Helper()
		if got := about(h.sentBy(do)); !slices.Equal(got, want) {
			t.Errorf("%s sent %q, want %q", what, got, want)
		}
	}

	expect("a restart", []string{getSelf, getCounter, putCounter, putSelf}, func() { h.self = h.open(nil) })
	for _, id := range []string{"a", "b", "c"} {
		startRun(t, h.self, id)
	}
	expect("a heartbeat over three idle runs", []string{putSelf}, func() {
		h.self.maintain(ctx)
	})

	other := h.store("other", time.Minute)
	for _, id := range []string{"d", "e", "f"} {
		startRun(t, other, id)
	}
	owners := func(do func()) []string {
		return slices.DeleteFunc(h.sentBy(do), func(name string) bool { return !strings.Contains(name, "/nodes") })
	}
	if got, want := owners(func() { h.claim() }), []string{"GET fsm/nodes/other"}; !slices.Equal(got, want) {
		t.Errorf("a pass over three runs of a live owner sent %q, want %q", got, want)
	}
	h.rewriteNode("other", func(l *fsmv1.NodeLiveness) { l.Expiry = 1 })
	if got, want := owners(func() {
		if n := len(h.claim()); n != 3 {
			t.Errorf("claimed %d of the dead node's 3 runs", n)
		}
	}), []string{"GET fsm/nodes/other", "PUT fsm/nodes/other"}; !slices.Equal(got, want) {
		t.Errorf("a pass over three runs of a dead owner sent %q, want %q", got, want)
	}

	pending := startRun(t, h.peer, "pending")
	expect("a cancel of a live node's pending run", []string{getRun(pending), "GET fsm/nodes/peer"}, func() {
		if err := h.self.cancelPending(ctx, pending.StartVersion, &CancelError{Reason: "stop"}); err != nil {
			t.Error(err)
		}
	})
	if plain := h.wire.unrouted(); len(plain) != 0 {
		t.Errorf("not leader-routed: %q", plain)
	}
}

// TestConfigIsCopied verifies a caller that changes its configuration after New changes nothing in
// the store, whose goroutines read it.
func TestConfigIsCopied(t *testing.T) {
	t.Parallel()
	h := newLeaseHarness(t)
	cfg := &ObjectStorageConfig{Bucket: h.s3.Bucket(), Client: h.s3.Client(), LeaseTimeout: time.Minute}
	queues := map[string]int{"deploys": 2}
	s, err := newObjectStore(t.Context(), slog.New(slog.DiscardHandler), testInstruments(t), cfg, "self", nil, queues, defaultDrainTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	cfg.LeaseTimeout, queues["deploys"] = time.Second, 9
	if s.cfg.LeaseTimeout != time.Minute || s.queues["deploys"] != 2 {
		t.Errorf("the store follows its caller: %v, %v", s.cfg.LeaseTimeout, s.queues)
	}
}

// TestLostRegistrationMeetsASuccessor verifies a node that lost its registration, and finds another
// process's later one when it goes to register again, stands down for good. Registering over it
// would have two processes take the id from each other in turn.
func TestLostRegistrationMeetsASuccessor(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	loseRegistration(h.self)
	successor := h.open(nil)
	h.self.maintain(context.Background())
	if err := h.self.refusal(); !errors.Is(err, ErrNodeSuperseded) {
		t.Errorf("the node goes on with %v, want ErrNodeSuperseded", err)
	}
	if got, want := h.node("self").live.GetEpoch(), successor.currentRegistration().epoch; got != want {
		t.Errorf("the record is at epoch %d, want the successor's %d", got, want)
	}
}

// TestMissingRecordRefusesUpdate verifies an update of an object that is gone is a refusal to read
// again, whichever way storage says so: Tigris and AWS S3 answer it with a 404 and others with a 412.
func TestMissingRecordRefusesUpdate(t *testing.T) {
	t.Parallel()
	for name, failsPrecondition := range map[string]bool{"404": false, "412": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.s3.MissingFailsPrecondition = failsPrecondition
			before := h.epoch()

			h.remove("fsm/nodes/self")
			h.self.maintain(context.Background())
			if h.violations(violationLiveness) != 1 || h.self.currentRegistration() == nil || h.epoch() <= before {
				t.Errorf("reported %d times, at epoch %d after %d, want one report and a new registration", h.violations(violationLiveness), h.epoch(), before)
			}

			run := startRun(t, h.self, "gone")
			h.next(putRun(run), after(func() { h.remove("fsm/runs/" + run.StartVersion.String()) }))
			_, err := h.self.casManifest(context.Background(), run.StartVersion, func(m *fsmv1.RunManifest) error {
				m.RetryCount++
				return nil
			})
			if !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("an update of a manifest that is gone: %v, want ErrFsmNotFound", err)
			}
		})
	}
}

// TestLateClaimCannotLand verifies a claim that gave up on its write leaves the manifest so that the
// write cannot land afterwards. It would make this live node the owner of a run it is not running,
// and a cancel's claim can be of an FSM this node does not run, which no claim pass here looks for.
func TestLateClaimCannotLand(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		owner func(h *nodeHarness) owner
	}{
		{"unowned", func(*nodeHarness) owner { return owner{} }},
		{"a dead owner's", func(h *nodeHarness) owner {
			dead := h.store("dead", time.Minute)
			o := nodeOwner(dead)
			declareDead(t, dead)
			return o
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := h.unowned("late")
			h.ownedBy(run.StartVersion, tc.owner(h))
			var late func() int
			h.next(putRun(run), keeps(&late))
			if err := h.self.cancelPending(context.Background(), run.StartVersion, errors.New("stop")); err == nil {
				t.Error("the cancel did not report the write that failed")
			}
			if status := late(); status != http.StatusPreconditionFailed {
				t.Errorf("the late write was answered %d, want 412", status)
			}
			m := mustManifest(t, h.peer, run.StartVersion)
			if o := ownerOf(m); o != (owner{}) || slot(h.self, run.StartVersion) != leaseFree {
				t.Errorf("the run is owned by %v with the slot %v", o, slot(h.self, run.StartVersion))
			}
			if err := h.peer.cancelPending(context.Background(), run.StartVersion, errors.New("stop")); err != nil {
				t.Errorf("a peer's cancel: %v", err)
			}
			if !manifestTerminal(mustManifest(t, h.peer, run.StartVersion)) {
				t.Error("a peer could not settle the run")
			}
		})
	}
}

// keeps is a fault on a write that has yet to land when its sender is told of a failure: late sends
// it, and returns the status storage answers.
func keeps(late *func() int) func(*http.Request, sender) (*http.Response, error) {
	return func(req *http.Request, send sender) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		kept := req.Clone(context.Background())
		kept.Body = io.NopCloser(bytes.NewReader(body))
		*late = func() int {
			resp, err := send(kept)
			if err != nil {
				return 0
			}
			resp.Body.Close()
			return resp.StatusCode
		}
		return reply(req, unanswered, ""), nil
	}
}

func countSent(sent []string, name string) int {
	n := 0
	for _, s := range sent {
		if s == name {
			n++
		}
	}
	return n
}

// keepsClaim is keeps for the next write that raises run's lease epoch to epoch, whichever write of
// the manifest that is. The others go through.
func (h *nodeHarness) keepsClaim(run Run, epoch int64, late *func() int) {
	for n := 1; n <= 4; n++ {
		h.nth(putRun(run), n, func(req *http.Request, send sender) (*http.Response, error) {
			body, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			req.Body = io.NopCloser(bytes.NewReader(body))
			var m fsmv1.RunManifest
			if err := proto.Unmarshal(body, &m); err != nil {
				return nil, err
			}
			switch {
			case m.GetLeaseEpoch() == 1 && n == 1:
				return losesAnswer(http.StatusInternalServerError)(req, send)
			case m.GetLeaseEpoch() == epoch && ownerOf(&m) != (owner{}) && *late == nil:
				return keeps(late)(req, send)
			}
			return send(req)
		})
	}
}

// TestOutstandingClaimSpoilsNoAdoption verifies a claim takes the run only at the lease epoch of the
// last write it sent. Taken at an earlier one, that write could still land and raise the epoch above
// the lease's: the run's next write would be refused as another owner's, by a manifest that names this
// very node. It covers every claim there is, and the two ways an earlier epoch comes to name this
// node: the claim's own first write, landed unanswered, and a lease this node lost track of.
func TestOutstandingClaimSpoilsNoAdoption(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, prior := range []struct {
		name string
		set  func(h *nodeHarness, queue string, late *func() int) Run
	}{
		{name: "its first write landed", set: func(h *nodeHarness, queue string, late *func() int) Run {
			run := h.pending("spoiled", queue)
			h.keepsClaim(run, 2, late)
			return run
		}},
		{name: "a lease lost track of", set: func(h *nodeHarness, queue string, late *func() int) Run {
			run := h.pending("spoiled", queue)
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) {
				o := nodeOwner(h.self)
				m.OwnerNode, m.OwnerEpoch, m.LeaseEpoch = o.node, o.epoch, 1
			})
			h.next(putRun(run), keeps(late))
			return run
		}},
	} {
		for _, queue := range []string{"", "deploys"} {
			t.Run(prior.name+"/claim pass/queue="+queue, func(t *testing.T) {
				t.Parallel()
				h := newNodeHarness(t)
				var late func() int
				run := prior.set(h, queue, &late)
				claimed := h.claim()
				h.refusedLate(late)
				if len(claimed) == 0 {
					// Given back: it is claimed anew, at an epoch of its own.
					if claimed = h.claim(); len(claimed) != 1 {
						t.Fatal("the run was not claimed again")
					}
				}
				run.token = claimed[0].resource.token
				if err := h.self.SetRunning(ctx, run); err != nil {
					t.Fatalf("SetRunning: %v", err)
				}
				if err := appendComplete(h.self, run); err != nil {
					t.Errorf("the claimed run's COMPLETE: %v", err)
				}
			})
		}
		t.Run(prior.name+"/cancel", func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			var late func() int
			run := prior.set(h, "", &late)
			// The late write lands once the claim is over and the cancel's FINISH begins, if it gets there.
			entry := h.self.runEntryKey(run.TypeName, run.ID, run.Action, run.StartVersion)
			h.next("PUT "+entry, after(func() { h.refusedLate(late) }))
			err := h.self.cancelPending(ctx, run.StartVersion, errors.New("stop"))
			h.refusedLate(late)
			m := mustManifest(t, h.peer, run.StartVersion)
			switch {
			case err == nil && !manifestTerminal(m):
				t.Errorf("the cancel settled nothing and says it did: owned by %v", ownerOf(m))
			case err != nil && ownerOf(m) != (owner{}):
				t.Errorf("the cancel failed and left the run to %v, who is not running it", ownerOf(m))
			}
			if err := h.peer.cancelPending(ctx, run.StartVersion, errors.New("stop")); err != nil {
				t.Errorf("a peer's cancel: %v", err)
			}
			if !manifestTerminal(mustManifest(t, h.peer, run.StartVersion)) {
				t.Error("nobody could settle the run")
			}
		})
	}
}

// pending is a run nobody has claimed, on queue if that is not empty.
func (h *nodeHarness) pending(id, queue string) Run {
	h.t.Helper()
	if queue == "" {
		return h.unowned(id)
	}
	return startQueuedRun(h.t, h.peer, id, queue)
}

// refusedLate has storage apply a write that was kept back, if one was ever sent.
func (h *nodeHarness) refusedLate(late func() int) {
	h.t.Helper()
	if late == nil {
		return
	}
	if status := late(); status != http.StatusPreconditionFailed {
		h.t.Errorf("the late write was answered %d, want 412", status)
	}
}

// TestLastLeaseEpochIsNotClaimed verifies a claim does not raise a lease epoch to one no write would
// accept: the run is reported and left as it is, whoever asks.
func TestLastLeaseEpochIsNotClaimed(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := h.unowned("limit")
	h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.LeaseEpoch = math.MaxInt64 - 1 })
	if claimed := h.claim(); len(claimed) != 0 {
		t.Errorf("claimed %v", claimed)
	}
	if got := h.violations(violationOwnership); got != 1 {
		t.Errorf("%d violations, want 1", got)
	}
	if err := h.self.cancelPending(context.Background(), run.StartVersion, errors.New("stop")); err != nil {
		t.Errorf("cancelPending: %v", err)
	}
	if m := mustManifest(t, h.peer, run.StartVersion); m.GetLeaseEpoch() != math.MaxInt64-1 || ownerOf(m) != (owner{}) {
		t.Errorf("the run was written over: epoch %d, owner %v", m.GetLeaseEpoch(), ownerOf(m))
	}

	// One below it is the last a claim takes, and its owner can write.
	last := h.unowned("last")
	h.rewriteRun(last.StartVersion, func(m *fsmv1.RunManifest) { m.LeaseEpoch = math.MaxInt64 - 2 })
	claimed := h.claim()
	if len(claimed) != 1 {
		t.Fatalf("claimed %v, want the last claimable run", claimed)
	}
	last.token = claimed[0].resource.token
	if err := appendComplete(h.self, last); err != nil {
		t.Errorf("its owner's write: %v", err)
	}
}

// TestClosedStoreWritesNothing verifies Close refuses a cancel, a signal and the settling of a swept
// cancel as it does every other write, and that the node is not fenced before one in flight has ended.
func TestClosedStoreWritesNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name, first       string // the request held while the store closes, up to the run's version
		inFlight, refused error
		send              func(s *objectStore, run Run) error
	}{
		// Its lease is gone by the time its read is answered.
		{name: "sweep", first: "GET fsm/runs/", inFlight: ErrLeaseLost, send: func(s *objectStore, run Run) error {
			return s.cancelOwnedRun(ctx, run.token, errors.New("stop"))
		}},
		{name: "cancel", first: "PUT fsm/cancel/", refused: ErrShutdown, send: func(s *objectStore, run Run) error {
			_, err := s.requestCancel(ctx, run.StartVersion, errors.New("stop"))
			return err
		}},
		{name: "signal", first: "PUT fsm/signals/", refused: ErrShutdown, send: func(s *objectStore, run Run) error {
			return s.recordSignal(ctx, run, &fsmv1.Signal{Id: "one", Name: "go"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "live")
			name := tc.first + run.StartVersion.String()
			if tc.name == "signal" {
				name += "/one"
			}
			sending, release := make(chan struct{}), make(chan struct{})
			h.next(name, after(func() { close(sending); <-release }))
			sent, closed := make(chan error, 1), make(chan struct{})
			go func() { sent <- tc.send(h.self, run) }()
			within(t, sending, 5*time.Second, "the write")
			go func() { defer close(closed); h.self.Close() }()
			eventually(t, 5*time.Second, func() bool { return h.self.refusal() != nil }, "the store never retired")
			time.Sleep(50 * time.Millisecond)
			if h.node("self").live.GetFenced() {
				t.Error("the node was fenced with the write in flight")
			}
			close(release)
			if err := within(t, sent, 5*time.Second, "the write's answer"); !errors.Is(err, tc.inFlight) {
				t.Errorf("the write in flight: %v, want %v", err, tc.inFlight)
			}
			within(t, closed, 5*time.Second, "the close")
			if !h.node("self").live.GetFenced() {
				t.Error("the node was not fenced once the write was answered")
			}

			if requests := h.sentBy(func() {
				if err := tc.send(h.self, run); !errors.Is(err, tc.refused) {
					t.Errorf("after Close: %v, want %v", err, tc.refused)
				}
			}); len(requests) != 0 {
				t.Errorf("the closed store sent %q", requests)
			}
		})
	}
}

// TestClosedStoreAnswersUnavailable verifies the RPC tells a client whose cancel or signal a closed
// store refused that another worker can take it.
func TestClosedStoreAnswersUnavailable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	m, stop := newObjectBackendWith(t, quietLeases).newManager(nil)
	start, _, err := m.Register[orderReq, orderResp]("closing").
		Start("wait", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}).
		End("done", acceptTestSignals()).
		Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	version := startOrder(t, start, "live").String()
	stop()

	admin := &adminServer{m: m}
	_, cancelErr := admin.Cancel(ctx, connect.NewRequest(&fsmv1.CancelRequest{Version: version}))
	_, signalErr := admin.Signal(ctx, connect.NewRequest(&fsmv1.SignalRequest{Version: version, Name: "advance", Payload: []byte(`{"Stage":1}`)}))
	for name, err := range map[string]error{"cancel": cancelErr, "signal": signalErr} {
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Errorf("the %s was answered %v, want unavailable", name, err)
		}
	}
}

// TestCancelLeavesAStartedRunsOwner verifies a cancel of a run a peer has started, which it may not
// settle, does not ask about that peer, let alone fence it.
func TestCancelLeavesAStartedRunsOwner(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.peer, "started")
	h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_RUNNING })
	h.rewriteNode("peer", func(l *fsmv1.NodeLiveness) { l.Expiry = 1 })
	sent := h.sentBy(func() {
		if err := h.self.cancelPending(context.Background(), run.StartVersion, errors.New("stop")); err != nil {
			t.Errorf("cancelPending: %v", err)
		}
	})
	if !slices.Equal(sent, []string{getRun(run)}) {
		t.Errorf("the cancel sent %q, want one read of the run", sent)
	}
	if h.node("peer").live.GetFenced() {
		t.Error("the cancel fenced the peer")
	}
}

// TestCancelSaysWhyItSettledNothing verifies a node that may not claim does not report a cancel as
// one with nothing to settle.
func TestCancelSaysWhyItSettledNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("before the claim", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.unowned("waiting")
		loseRegistration(h.self)
		if err := h.self.cancelPending(ctx, run.StartVersion, errors.New("stop")); !errors.Is(err, ErrNodeUnregistered) {
			t.Errorf("got %v, want ErrNodeUnregistered", err)
		}
	})
	t.Run("during the claim", func(t *testing.T) {
		t.Parallel()
		h := newNodeHarness(t)
		run := h.unowned("waiting")
		h.next(getRun(run), after(func() { loseRegistration(h.self) }))
		if err := h.self.cancelPending(ctx, run.StartVersion, errors.New("stop")); !errors.Is(err, ErrNodeUnregistered) {
			t.Errorf("got %v, want ErrNodeUnregistered", err)
		}
	})
}

// TestCancelOfFinishedRunLeavesItsQueue verifies a lease ended because the run was found finished
// gives its queue slot back with it.
func TestCancelOfFinishedRunLeavesItsQueue(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startQueuedRun(t, h.peer, "finished", "deploys")
	claimed := h.claim()
	if len(claimed) != 1 {
		t.Fatalf("claimed %v, want the run", claimed)
	}
	h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.Status = fsmv1.RunState_RUN_STATE_COMPLETE })
	if err := h.self.cancelOwnedRun(context.Background(), claimed[0].resource.token, errors.New("stop")); err != nil {
		t.Fatal(err)
	}
	q, _, err := h.peer.getQueue(context.Background(), "deploys")
	if err != nil || len(q.GetJobs()) != 0 {
		t.Errorf("the roster keeps %v (err=%v)", q.GetJobs(), err)
	}
}

// TestCounterViolationIsCountedOnce verifies a registration that has to raise the counter again
// reports what is wrong with it once.
func TestCounterViolationIsCountedOnce(t *testing.T) {
	t.Parallel()
	for name, wrong := range map[string]func(*nodeHarness){
		"behind":  func(*nodeHarness) {},
		"missing": func(h *nodeHarness) { h.remove("fsm/nodes-epoch") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			h.rewriteNode("self", func(l *fsmv1.NodeLiveness) { l.Epoch = 40 })
			wrong(h)
			h.next("PUT fsm/nodes-epoch", answers(http.StatusPreconditionFailed, ""))
			h.self = h.open(nil)
			if got := h.violations(violationCounter); got != 1 {
				t.Errorf("one registration counted %d violations, want 1", got)
			}
		})
	}
}

// TestRefusedClaimPassIsQuiet verifies a claim pass of a node that may not claim does not log an
// error each time: the loss was logged when it was found.
func TestRefusedClaimPassIsQuiet(t *testing.T) {
	t.Parallel()
	for _, refusal := range []error{ErrNodeUnregistered, ErrNodeSuperseded, ErrShutdown} {
		var out bytes.Buffer
		m := &Manager{logger: slog.New(slog.NewTextHandler(&out, nil))}
		m.claimPass(context.Background(), refusingClaimer{err: refusal})
		if out.Len() != 0 {
			t.Errorf("%v logged %q", refusal, out.String())
		}
	}
	var out bytes.Buffer
	m := &Manager{logger: slog.New(slog.NewTextHandler(&out, nil))}
	m.claimPass(context.Background(), refusingClaimer{err: errors.New("storage down")})
	if !strings.Contains(out.String(), "level=ERROR") {
		t.Errorf("a failed pass logged %q, want an error", out.String())
	}
}

type refusingClaimer struct{ err error }

func (c refusingClaimer) claimRuns(context.Context, []fsmKey) ([]claimedRun, error) {
	return nil, c.err
}

// TestReleasePace verifies the attempts at an unanswered release spread out, to the lease timeout and
// no further, and never run out.
func TestReleasePace(t *testing.T) {
	t.Parallel()
	s := &objectStore{cfg: &ObjectStorageConfig{HeartbeatPeriod: time.Second, LeaseTimeout: 10 * time.Second}}
	pace := s.releasePace()
	first, last := pace.NextBackOff(), time.Duration(0)
	for range 100 {
		last = pace.NextBackOff()
		if last == backoff.Stop || last > 15*time.Second {
			t.Fatalf("an attempt waits %v", last)
		}
	}
	if first > 1500*time.Millisecond || last < 5*time.Second {
		t.Errorf("the attempts wait from %v to %v, want about 1s to about 10s", first, last)
	}
}

// TestAbandonedClaimLeavesItsQueue verifies a claim that gives up on its write frees its queue slot
// however long storage took over the manifest.
func TestAbandonedClaimLeavesItsQueue(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startQueuedRun(t, h.peer, "abandoned", "deploys")
	h.next(putRun(run), answers(unanswered, ""))
	h.nth(putRun(run), 2, neverAnswers)
	if claimed := h.claim(); len(claimed) != 0 {
		t.Fatalf("claimed %v", claimed)
	}
	q, _, err := h.peer.getQueue(context.Background(), "deploys")
	if err != nil || len(q.GetJobs()) != 0 {
		t.Errorf("the roster keeps %v (err=%v)", q.GetJobs(), err)
	}
}

// TestAdmissionNeedsItsRoster verifies a run is not taken for admitted by a write that was refused
// because the roster is gone, on a node that cannot make another.
func TestAdmissionNeedsItsRoster(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.self.queues = nil
	mustAdmit(t, h.queueStore("configured", time.Minute, map[string]int{"deploys": 4}), "deploys", ulid.Make(), true)
	startQueuedRun(t, h.peer, "ungated", "deploys")
	h.next("PUT fsm/queues/deploys", after(func() { h.remove("fsm/queues/deploys") }))
	if claimed := h.claim(); len(claimed) != 0 {
		t.Errorf("claimed %v with no roster to admit it", claimed)
	}
}

// TestReleaseLeavesASuccessor verifies a release changes nothing on a run that has been claimed
// since, by another node or by this one again.
func TestReleaseLeavesASuccessor(t *testing.T) {
	t.Parallel()
	for name, by := range map[string]func(*nodeHarness) owner{
		"a peer's":  func(h *nodeHarness) owner { return nodeOwner(h.peer) },
		"its own":   func(h *nodeHarness) owner { return nodeOwner(h.self) },
		"unclaimed": func(*nodeHarness) owner { return owner{} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "taken")
			h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) {
				successor := by(h)
				m.OwnerNode, m.OwnerEpoch, m.LeaseEpoch = successor.node, successor.epoch, m.LeaseEpoch+1
			})
			before := mustManifest(t, h.peer, run.StartVersion)
			h.self.releaseLease(context.Background(), acquisitionFor(run), 0)
			if after := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(before, after) {
				t.Errorf("the release changed %v to %v", before, after)
			}
		})
	}
}

// readsEmpty answers a read as storage would, with an empty body.
func readsEmpty(req *http.Request, send sender) (*http.Response, error) {
	resp, err := send(req)
	if err != nil {
		return nil, err
	}
	resp.Body.Close()
	resp.Body, resp.ContentLength = io.NopCloser(strings.NewReader("")), 0
	return resp, nil
}

// TestReleaseLeavesAnUnusableManifest verifies a release writes nothing over a manifest that was
// read as empty. It parses as a run at no lease epoch, one short of a started run's first, which
// would pass for the one its claim was written over.
func TestReleaseLeavesAnUnusableManifest(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	h.self.cfg.HeartbeatPeriod = 20 * time.Millisecond
	run := startRun(t, h.self, "misread")
	before := mustManifest(t, h.peer, run.StartVersion)
	forgetManifest(run)
	h.next(getRun(run), readsEmpty)
	// The release is sent again on a timer, which may fire before the manifest is looked at here.
	looked := make(chan struct{})
	h.nth(getRun(run), 2, func(req *http.Request, send sender) (*http.Response, error) {
		<-looked
		return send(req)
	})
	h.self.releaseLease(context.Background(), acquisitionFor(run), 0)
	after := mustManifest(t, h.peer, run.StartVersion)
	close(looked)
	if !proto.Equal(before, after) {
		t.Fatalf("the release changed %v to %v", before, after)
	}
	// An answer that could not be used is none: the run still names this node, so it is sent again.
	eventually(t, 5*time.Second, func() bool {
		return ownerOf(mustManifest(t, h.peer, run.StartVersion)) == owner{}
	}, "the release was not sent again")
}

// TestReleaseEndsAtAnInvalidOwner verifies a release leaves a manifest no claim could have been
// written over as it is, and gives up the slot: asking again would find the same.
func TestReleaseEndsAtAnInvalidOwner(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "broken")
	h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) { m.OwnerEpoch, m.LeaseEpoch = 0, 0 })
	before := mustManifest(t, h.peer, run.StartVersion)
	h.self.releaseLease(context.Background(), acquisitionFor(run), 0)
	if after := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(before, after) {
		t.Errorf("the release changed %v to %v", before, after)
	}
	if got := slot(h.self, run.StartVersion); got != leaseFree {
		t.Errorf("the slot is %v, want it free", got)
	}
}

// TestNodeIDMustFitItsKey: the node's record is the first object a new node writes, so an id storage
// has no key for is refused before anything is sent, and one that fits exactly registers.
func TestNodeIDMustFitItsKey(t *testing.T) {
	t.Parallel()
	for _, over := range []int{0, 1} {
		wire := newFormatWire(fake.NewS3(t))
		cfg := wire.config()
		room := maxKeyBytes - len((&objectStore{cfg: cfg}).nodeKey(""))
		// Two of them are escaped, to three bytes each: it is the key that has to fit.
		id := "//" + strings.Repeat("n", room-6+over)
		s, err := newObjectStore(context.Background(), slog.New(slog.DiscardHandler), testInstruments(t), cfg, id, nil, nil, defaultDrainTimeout)
		if err == nil {
			s.Close()
		}
		if refused := err != nil; refused != (over > 0) {
			t.Errorf("a key %d over the limit: New = %v", over, err)
		}
		if sent := wire.requests(); over > 0 && len(sent) != 0 {
			t.Errorf("the refused node sent %q", sent)
		}
	}
}

// driveRenewal leaves s's renewal to the test, which calls maintain. The two may not run at once.
func driveRenewal(s *objectStore) {
	s.stopRenewing(context.Background())
	s.stopRenewing = func(context.Context) {}
}

// loseRegistration ends s's registration as its renewal does on finding its node fenced.
func loseRegistration(s *objectStore) {
	s.endRegistration(context.Background(), s.currentRegistration(), errNodeDead)
}
