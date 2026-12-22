package fsm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// queueStore builds an objectStore over the harness' shared fake S3 with the given queue
// capacities configured, so the admission helpers can be exercised directly.
func (h *leaseHarness) queueStore(nodeID string, leaseTimeout time.Duration, queues map[string]int) *objectStore {
	h.t.Helper()
	store, err := newObjectStore(context.Background(), slog.Default(), testInstruments(h.t), &ObjectStorageConfig{
		Bucket:       h.s3.Bucket(),
		Client:       h.s3.Client(),
		LeaseTimeout: leaseTimeout,
	}, nodeID, nil, queues)
	if err != nil {
		h.t.Fatalf("failed to create object store: %v", err)
	}
	h.t.Cleanup(func() { store.Close() })
	return store
}

// tokenOf returns the acquisition that has v's slot in s, or nil.
func tokenOf(s *objectStore, v ulid.ULID) *acquisition {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.leases[v].token
}

// tryAdmit admits v to the queue under the slot s has for it, or one reserved for it as a claim
// would, and which a refusal gives up.
func tryAdmit(ctx context.Context, s *objectStore, queue string, v ulid.ULID) (bool, error) {
	token := tokenOf(s, v)
	if token == nil {
		token = s.reserveClaim(v)
	}
	id := s.mintAdmission(token)
	verdict, err := s.admit(ctx, queue, v, id, func() error { return nil })
	if verdict != admissionGranted {
		s.advance(token, claimAbandoned)
	}
	return verdict == admissionGranted, err
}

func mustAdmit(t *testing.T, s *objectStore, queue string, v ulid.ULID, want bool) {
	t.Helper()
	got, err := tryAdmit(context.Background(), s, queue, v)
	if err != nil {
		t.Fatalf("admitting %s: %v", v, err)
	}
	if got != want {
		t.Fatalf("admitting %s: admitted=%v, want %v", v, got, want)
	}
}

// mustLeave gives back v's admission, as a claim that lost its run does.
func mustLeave(t *testing.T, s *objectStore, queue string, v ulid.ULID) {
	t.Helper()
	token := tokenOf(s, v)
	if err := s.releaseQueued(context.Background(), queue, token); err != nil {
		t.Fatalf("releasing %s: %v", v, err)
	}
	if token != nil {
		s.advance(token, claimAbandoned)
	}
}

// TestAdmitQueuedCapacity covers the core admission gate: runs are admitted up to capacity, a full
// roster refuses further admission, and releasing a slot lets a waiting run in.
func TestAdmitQueuedCapacity(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.queueStore("node-a", 30*time.Second, map[string]int{"q": 2})

	v1, v2, v3 := ulid.Make(), ulid.Make(), ulid.Make()
	mustAdmit(t, s, "q", v1, true)
	mustAdmit(t, s, "q", v2, true)
	mustAdmit(t, s, "q", v3, false) // full at capacity 2

	mustLeave(t, s, "q", v1)
	mustAdmit(t, s, "q", v3, true) // the freed slot admits v3
}

// TestAdmissionIsItsIdentity verifies a roster entry is used and removed by the admission that made
// it alone: not by a peer's, and not by a later one of the same node, as a restarted process's is.
func TestAdmissionIsItsIdentity(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.queueStore("node-a", 30*time.Second, map[string]int{"q": 2})
	ctx := context.Background()

	v := ulid.Make()
	mustAdmit(t, a, "q", v, true)
	id := a.admissionOf(tokenOf(a, v))
	if again, err := a.admit(ctx, "q", v, id, func() error { return nil }); again != admissionGranted || err != nil {
		t.Fatalf("an admission did not recognize its own entry: %v (err=%v)", again, err)
	}

	for _, node := range []string{"node-b", "node-a"} {
		other := h.queueStore(node, 30*time.Second, map[string]int{"q": 2})
		token := other.reserveClaim(v)
		if verdict, err := other.admitQueued(ctx, "q", token); verdict != admissionOccupied || err != nil {
			t.Errorf("%s was admitted over the entry: %v (err=%v)", node, verdict, err)
		}
		if err := other.releaseQueued(ctx, "q", token); err != nil {
			t.Fatalf("releaseQueued: %v", err)
		}
		q, _, err := a.getQueue(ctx, "q")
		if err != nil || len(q.GetJobs()) != 1 || findAdmission(q, id) == nil {
			t.Fatalf("after another %s released its own, the roster is %v (err=%v)", node, q.GetJobs(), err)
		}
	}
}

// TestAdmitQueuedCASRetryLosesLastSlot pins the admission verdict to the roster the CAS actually
// wrote, not to whatever a losing attempt computed. node-a reads a roster with one slot free and
// appends its job, a peer takes that slot before node-a's conditional write lands, and the retry
// re-reads a full roster: node-a must report "not admitted". Carrying the losing attempt's verdict
// out instead lets node-a lease and run the manifest with no slot behind it, putting capacity+1
// transitions in flight cluster-wide.
func TestAdmitQueuedCASRetryLosesLastSlot(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.queueStore("node-a", 30*time.Second, map[string]int{"q": 2})
	peer := h.queueStore("node-peer", 30*time.Second, map[string]int{"q": 2})
	ctx := context.Background()

	// One of q's two slots is already taken, so node-a's first attempt sees room for its job.
	mustAdmit(t, peer, "q", ulid.Make(), true)

	// The peer claims the last slot inside node-a's CAS window — after node-a has read and mutated
	// the roster, before its write lands — so the conditional PUT fails and casQueue retries
	// against a full roster. Errors go through t.Errorf: the hook runs on a server goroutine.
	queueKey := a.queueKey("q")
	h.s3.SetPrePut(func(key string) {
		if key != queueKey {
			return
		}
		h.s3.SetPrePut(nil) // one interposition only, so the peer's own write is not intercepted
		switch admitted, err := tryAdmit(ctx, peer, "q", ulid.Make()); {
		case err != nil:
			t.Errorf("peer admission: %v", err)
		case !admitted:
			t.Error("peer failed to take the last slot; the CAS window was not exercised")
		}
	})

	v := ulid.Make()
	mustAdmit(t, a, "q", v, false)

	q, _, err := a.getQueue(ctx, "q")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if len(q.GetJobs()) != 2 {
		t.Fatalf("expected the roster to stay at its capacity of 2, got %d jobs: %+v", len(q.GetJobs()), q.GetJobs())
	}
	if job := findJob(q, v); job != nil {
		t.Fatalf("expected no roster slot for the refused run, got %+v", job)
	}
}

// TestReclaimStaleJobs checks the roster staleness filter: a job whose heartbeat predates the
// lease timeout is dropped, a fresh one is kept.
func TestReclaimStaleJobs(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.queueStore("node-a", 100*time.Millisecond, nil)

	now := time.Now().UnixMilli()
	q := &fsmv1.QueueFile{
		Capacity: 3,
		Jobs: []*fsmv1.QueueJob{
			{RunVersion: versionBytes(ulid.Make()), OwnerNode: "fresh", Heartbeat: now},
			{RunVersion: versionBytes(ulid.Make()), OwnerNode: "stale", Heartbeat: now - 500}, // > 100ms old
		},
	}
	if !s.reclaimStaleJobs(q) {
		t.Fatal("expected the stale entry to be reclaimed")
	}
	if len(q.Jobs) != 1 || q.Jobs[0].GetOwnerNode() != "fresh" {
		t.Fatalf("expected only the fresh job to remain, got %+v", q.Jobs)
	}
	if s.reclaimStaleJobs(q) {
		t.Fatal("expected no further reclamation")
	}
}

// TestAdmitQueuedUnconfiguredDefersToRoster confirms a node missing the queue from its own config
// still honors the cluster limit: with no roster it defers (does not admit ungated, creates no
// roster), and once a configured node seeds the roster it gates against that authoritative capacity.
func TestAdmitQueuedUnconfiguredDefersToRoster(t *testing.T) {
	h := newLeaseHarness(t)
	unconfigured := h.queueStore("node-x", 30*time.Second, nil)
	configured := h.queueStore("node-a", 30*time.Second, map[string]int{"q": 1})
	ctx := context.Background()

	// No roster yet and no configured capacity to seed one: the unconfigured node does NOT admit
	// (the run stays pending for a configured node) and creates no roster.
	mustAdmit(t, unconfigured, "q", ulid.Make(), false)
	if _, _, err := unconfigured.getQueue(ctx, "q"); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("expected no roster created by an unconfigured node, got err=%v", err)
	}

	// Once a configured node seeds the roster (capacity 1, one job), the unconfigured node gates
	// against the roster's authoritative capacity instead of bypassing it.
	v := ulid.Make()
	mustAdmit(t, configured, "q", v, true)              // fills the single slot
	mustAdmit(t, unconfigured, "q", ulid.Make(), false) // roster full → not admitted

	// Freeing the slot lets the unconfigured node admit, still within the roster's capacity.
	mustLeave(t, configured, "q", v)
	mustAdmit(t, unconfigured, "q", ulid.Make(), true)
}

// TestQueueCapacityClusterWide is the multi-node contract test: several managers sharing one bucket
// must never run more than a queue's capacity concurrently, cluster-wide — the property the
// in-process runner violates (N x size). A shared inflight counter records the peak concurrency
// observed across all nodes' transitions; it must not exceed capacity.
func TestQueueCapacityClusterWide(t *testing.T) {
	const (
		capacity = 2
		nodes    = 3
		runs     = 6
	)

	bus := fake.NewBus()
	b := newObjectBackendWithBus(t, bus, func(cfg *ObjectStorageConfig) {
		cfg.LeaseTimeout = 2 * time.Second
		cfg.HeartbeatPeriod = 200 * time.Millisecond
		cfg.ClaimInterval = 50 * time.Millisecond
	})
	ctx := context.Background()

	var inflight, maxSeen atomic.Int32
	register := func(m *Manager) Start[orderReq, orderResp] {
		start, _, err := m.Register[orderReq, orderResp]("capq").
			Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				n := inflight.Add(1)
				for {
					prev := maxSeen.Load()
					if n <= prev || maxSeen.CompareAndSwap(prev, n) {
						break
					}
				}
				time.Sleep(80 * time.Millisecond)
				inflight.Add(-1)
				return nil, nil
			}).
			End("done").
			Build(ctx)
		if err != nil {
			t.Fatalf("failed to build FSM: %v", err)
		}
		return start
	}

	var starter Start[orderReq, orderResp]
	m0, _ := b.newManager(map[string]int{"deploys": capacity})
	starter = register(m0)
	for i := 1; i < nodes; i++ {
		m, _ := b.newManager(map[string]int{"deploys": capacity})
		register(m)
	}

	// Every node's claim loop must be subscribed before the pending broadcasts fire, so no wakeup
	// is missed and work spreads across the fleet.
	eventually(t, 5*time.Second, func() bool {
		return bus.SubscriberCount(subjectPending) >= nodes
	}, "not all nodes subscribed to the pending subject")

	versions := make([]ulid.ULID, 0, runs)
	for i := 0; i < runs; i++ {
		v, err := starter(ctx, fmt.Sprintf("capq-%d", i), NewRequest(&orderReq{}, &orderResp{}), WithQueue("deploys"))
		if err != nil {
			t.Fatalf("failed to start capq-%d: %v", i, err)
		}
		versions = append(versions, v)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for _, v := range versions {
		if err := m0.Wait(waitCtx, v); err != nil {
			t.Fatalf("queued run %s completed with error: %v", v, err)
		}
	}

	if got := maxSeen.Load(); got > capacity {
		t.Fatalf("cluster-wide concurrency exceeded capacity: peak %d > %d", got, capacity)
	}
}

// TestQueueSlotReclaimedAfterNodeDeath covers heartbeat reclamation end to end: a node claims a
// queued slot and then "dies" (its heartbeat and lease lapse); a peer must reclaim the abandoned
// slot within the timeout and drive the run to completion, even though the queue's capacity is one.
func TestQueueSlotReclaimedAfterNodeDeath(t *testing.T) {
	bus := fake.NewBus()
	nodes := 0
	b := newObjectBackendWithBus(t, bus, func(cfg *ObjectStorageConfig) {
		nodes++
		cfg.LeaseTimeout = 150 * time.Millisecond
		cfg.ClaimInterval = time.Hour // only the pending wakeup claims, for determinism
		cfg.HeartbeatPeriod = 50 * time.Millisecond
		if nodes == 1 {
			cfg.LeaseTimeout, cfg.HeartbeatPeriod = 2*time.Hour, time.Hour
		}
	})
	ctx := context.Background()

	m1, _ := b.newManager(map[string]int{"deploys": 1})
	entered := make(chan struct{}, 1)
	block := make(chan struct{})
	defer close(block)
	start := blockingFSM(t, m1, "reclaimq", entered, block)

	version, err := start(ctx, "reclaimq-1", NewRequest(&orderReq{}, &orderResp{}), WithQueue("deploys"))
	if err != nil {
		t.Fatalf("failed to start queued FSM: %v", err)
	}
	<-entered // node-1 admitted, claimed, and is running the sole slot

	expireRecord(t, m1.store.(*objectStore))
	time.Sleep(200 * time.Millisecond) // node-2 finds the queue slot stale after its own lease timeout

	m2, _ := b.newManager(map[string]int{"deploys": 1})
	completingFSM(t, m2, "reclaimq")

	// Wake node-2 once its claim loop is subscribed; it must reclaim node-1's stale slot to admit
	// and complete the run despite the capacity of one.
	eventually(t, 2*time.Second, func() bool {
		return bus.SubscriberCount(subjectPending) >= 2
	}, "node-2 never subscribed to the pending subject")
	bus.Publish(subjectPending, &fsmv1.RunEvent{Kind: fsmv1.RunEventKind_RUN_EVENT_KIND_PENDING})

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, version); err != nil {
		t.Fatalf("reclaimed run completed with error: %v", err)
	}
}

// startQueuedRun persists a queued run unowned (the deferred/ingress shape), so the claim path can
// admit and claim it. It returns the Run whose lock the claim scan will surface.
func startQueuedRun(t *testing.T, s *objectStore, id, queue string) Run {
	t.Helper()
	return startQueuedChild(t, s, id, queue, ulid.ULID{})
}

// startQueuedChild is startQueuedRun for a run with a parent, when parent is not zero.
func startQueuedChild(t *testing.T, s *objectStore, id, queue string, parent ulid.ULID) Run {
	t.Helper()
	run := Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Queue: queue, Parent: parent}
	_, err := s.Start(context.Background(), run, &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_START,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        "created",
	}, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true})
	if err != nil {
		t.Fatalf("failed to start queued run: %v", err)
	}
	return run
}

// scanOne returns the single lock entry the queued run planted, failing if there isn't exactly one.
func scanOne(t *testing.T, s *objectStore) lockEntry {
	t.Helper()
	entries, err := s.scanLocks(context.Background(), s.lockPrefix("orderReq"))
	if err != nil {
		t.Fatalf("scanLocks: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected exactly one lock entry, got %d", len(entries))
	}
	return entries[0]
}

// TestClaimQueuedSkipsHeldRun asserts the reservation-first gate: a run this store already holds is
// skipped before the roster is touched, so a Resume racing the claim tick cannot double-admit it.
func TestClaimQueuedSkipsHeldRun(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.queueStore("node-a", 10*time.Second, map[string]int{"deploys": 1})
	ctx := context.Background()

	startQueuedRun(t, a, "app-1", "deploys")
	e := scanOne(t, a)

	if _, won := a.claimEntry(ctx, deployKey, e, verdicts{}); !won {
		t.Fatal("expected node-a to win the first queued claim")
	}
	// A second claim of the same run on the same store falls out at reserveClaim without re-admitting.
	if _, won := a.claimEntry(ctx, deployKey, e, verdicts{}); won {
		t.Fatal("expected the repeat claim of a held run to be skipped")
	}

	q, _, err := a.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if len(q.GetJobs()) != 1 {
		t.Fatalf("expected exactly one roster slot after a repeat claim, got %+v", q.GetJobs())
	}
}

// TestClaimQueuedReleasesSlotOnLostRace covers the RFC's "Interaction with run manifests"
// compensation: when a node admits a queued run into the roster but then loses the manifest claim,
// it must release the admitted slot rather than leak it.
func TestClaimQueuedReleasesSlotOnLostRace(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.queueStore("node-a", 10*time.Second, map[string]int{"deploys": 1})
	b := h.queueStore("node-b", 10*time.Second, map[string]int{"deploys": 1})
	ctx := context.Background()

	run := startQueuedRun(t, a, "app-1", "deploys")
	e := scanOne(t, a) // a's claimable snapshot, captured before b takes the manifest

	// b wins the manifest first, so a's later claimReserved loses the race.
	if _, err := b.claimManifest(ctx, run.StartVersion, verdicts{}); err != nil {
		t.Fatalf("node-b claim: %v", err)
	}

	// Once b releases, a fresh local claim could use the old admission just
	// before the losing claim removes it. Keep it out until the release lands.
	var writes atomic.Int32
	h.s3.SetPrePut(func(key string) {
		if key != a.queueKey("deploys") || writes.Add(1) != 2 {
			return
		}
		h.s3.SetPrePut(nil)
		releaseAll(ctx, b)
		if _, won := a.claimEntry(ctx, deployKey, e, verdicts{}); won {
			t.Error("successor claimed during roster release")
		}
	})
	if _, won := a.claimEntry(ctx, deployKey, e, verdicts{}); won {
		t.Fatal("expected node-a to lose the queued claim after b took the manifest")
	}

	q, _, err := a.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if findJob(q, run.StartVersion) != nil {
		t.Fatalf("expected node-a's admitted slot released after losing the claim, got %+v", q.GetJobs())
	}
	if _, won := a.claimEntry(ctx, deployKey, e, verdicts{}); !won {
		t.Fatal("successor could not claim after roster release")
	}
}

// TestReleaseLeaseFreesQueueSlot asserts the graceful-release path (Close / ForgetRun): releasing a
// queued run's lease also frees its roster slot, so a peer re-admits at once instead of waiting out
// the heartbeat timeout.
func TestReleaseLeaseFreesQueueSlot(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.queueStore("node-a", 10*time.Second, map[string]int{"deploys": 1})
	ctx := context.Background()

	run := startQueuedRun(t, a, "app-1", "deploys")
	entry := scanOne(t, a)
	claimed, won := a.claimEntry(ctx, deployKey, entry, verdicts{})
	if !won {
		t.Fatal("expected node-a to claim the queued run")
	}

	// The manifest is already unowned during the roster PUT. A local claim
	// must not reuse the admission that this release is about to remove.
	h.s3.SetPrePut(func(key string) {
		if key != a.queueKey("deploys") {
			return
		}
		h.s3.SetPrePut(nil)
		if _, won := a.claimEntry(ctx, deployKey, entry, verdicts{}); won {
			t.Error("claimed before roster release completed")
		}
	})
	a.releaseLease(ctx, acquisitionOf(claimed.resource.token), 0)

	q, _, err := a.getQueue(ctx, "deploys")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if findJob(q, run.StartVersion) != nil {
		t.Fatalf("expected the roster slot freed on lease release, got %+v", q.GetJobs())
	}
}
