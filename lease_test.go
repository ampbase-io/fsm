package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	awsretry "github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/oklog/ulid/v2"
)

// leaseHarness shares one fake S3 between several objectStores acting as distinct nodes.
type leaseHarness struct {
	t  *testing.T
	s3 *fake.S3
}

func newLeaseHarness(t *testing.T) *leaseHarness {
	t.Helper()
	return &leaseHarness{t: t, s3: fake.NewS3(t)}
}

func (s *objectStore) ownedEpoch(version ulid.ULID) (int64, bool) {
	token := s.snapshotOwned()[version]
	if token == nil {
		return 0, false
	}
	return token.leaseEpoch, true
}

func owns(s *objectStore, version ulid.ULID) bool {
	_, ok := s.ownedEpoch(version)
	return ok
}

func mustManifest(t *testing.T, s *objectStore, version ulid.ULID) *fsmv1.RunManifest {
	t.Helper()
	manifest, _, err := s.getManifest(context.Background(), version)
	if err != nil {
		t.Fatalf("failed to read manifest: %v", err)
	}
	return manifest
}

// claimVersion claims a run as a claim pass does that found its lock agreeing with its manifest.
func claimVersion(ctx context.Context, s *objectStore, version ulid.ULID, seen verdicts) (*activeResource, error) {
	m, _, err := s.getManifest(ctx, version)
	if err != nil {
		return nil, err
	}
	parent, err := manifestParent(m)
	if err != nil {
		return nil, err
	}
	hold := lockHold{key: s.lockKey(lockedRun(version, m)), version: version, parent: parent}
	return s.claimManifest(ctx, lockEntry{lockHold: hold, manifest: m}, seen)
}

func anyStatus(*fsmv1.RunManifest) bool { return true }

// asymmetricTimings gives the first manager a backend creates a lapsing lease (a heartbeat too slow
// for it, or none, and no claim loop) and every later manager aggressive claim timings, so the second
// manager takes over the first's runs. The first has to start its run within its lease; the second's
// is one that a slow machine does not cost it.
func asymmetricTimings(ownerHeartbeat time.Duration) func(*ObjectStorageConfig) {
	nodes := 0
	return func(cfg *ObjectStorageConfig) {
		nodes++
		if nodes == 1 {
			cfg.LeaseTimeout = min(ownerHeartbeat/2, time.Second)
			cfg.HeartbeatPeriod = ownerHeartbeat
			cfg.ClaimInterval = time.Hour
			return
		}
		cfg.LeaseTimeout = 2 * time.Second
		cfg.HeartbeatPeriod = 50 * time.Millisecond
		cfg.ClaimInterval = 75 * time.Millisecond
	}
}

func (h *leaseHarness) store(nodeID string, leaseTimeout time.Duration) *objectStore {
	h.t.Helper()
	return h.storeWith(nodeID, leaseTimeout, h.s3.Client())
}

// resendingStore is a store whose S3 client keeps the SDK's standard retryer but re-sends at
// once, so a test of a write the retryer re-sends doesn't wait out its jittered backoff.
func (h *leaseHarness) resendingStore(nodeID string) *objectStore {
	h.t.Helper()
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.Retryer = awsretry.NewStandard(func(so *awsretry.StandardOptions) {
			so.Backoff = awsretry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
		})
	})
	return h.storeWith(nodeID, 10*time.Second, client)
}

func (h *leaseHarness) storeWith(nodeID string, leaseTimeout time.Duration, client *s3.Client) *objectStore {
	h.t.Helper()

	store, err := newObjectStore(context.Background(), slog.Default(), testInstruments(h.t), &ObjectStorageConfig{
		Bucket:       h.s3.Bucket(),
		Client:       client,
		LeaseTimeout: leaseTimeout,
		// So that a short lease runs out under its holder.
		HeartbeatPeriod: 10 * time.Second,
	}, nodeID, nil, nil, defaultDrainTimeout)
	if err != nil {
		h.t.Fatalf("failed to create object store: %v", err)
	}
	h.t.Cleanup(func() { store.Close() })
	return store
}

var deployKey = fsmKey{typeName: "orderReq", action: "deploy"}

func startRun(t *testing.T, s *objectStore, id string) Run {
	t.Helper()

	run := Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	if err := appendStarted(s, &run); err != nil {
		t.Fatalf("failed to append start event: %v", err)
	}
	return run
}

func appendStarted(s *objectStore, run *Run) error {
	return appendStartedWith(s, run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}})
}

func appendStartedWith(s *objectStore, run *Run, start *startRecord) error {
	_, err := s.Start(context.Background(), *run, &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_START,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        "created",
	}, start)
	run.token = start.token
	return err
}

func appendComplete(s *objectStore, run Run) error {
	_, err := s.Append(context.Background(), run, &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_COMPLETE,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        "created",
	})
	return err
}

func appendFinished(s *objectStore, run Run) error {
	_, err := s.Append(context.Background(), run, &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_FINISH,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        "done",
	})
	return err
}

// finishRun drives a started run through completion and finish.
func finishRun(t *testing.T, s *objectStore, run Run) {
	t.Helper()
	if err := appendComplete(s, run); err != nil {
		t.Fatalf("failed to append complete event: %v", err)
	}
	if err := appendFinished(s, run); err != nil {
		t.Fatalf("failed to append finish event: %v", err)
	}
}

// putLock plants a resource lock recording version as its holder.
func putLock(t *testing.T, s *objectStore, key string, version ulid.ULID) {
	t.Helper()
	body, err := lockBody(Run{StartVersion: version})
	if err != nil {
		t.Fatalf("failed to marshal lock: %v", err)
	}
	if err := s.putIfAbsent(context.Background(), key, body); err != nil {
		t.Fatalf("failed to create lock: %v", err)
	}
}

// releaseAll gives every lease s holds back, as failed resumes would.
func releaseAll(ctx context.Context, s *objectStore) {
	for _, token := range s.snapshotOwned() {
		s.releaseLease(ctx, token, 0)
	}
}

// declareDead fences s's registration, as a peer that found its lease run out does.
func declareDead(t *testing.T, s *objectStore) {
	t.Helper()
	self := owner{node: s.node, epoch: s.currentRegistration().epoch}
	death, err := s.fence(context.Background(), self, nodeRecord{}, func(*fsmv1.NodeLiveness) bool { return true })
	if err != nil || death == nil {
		t.Errorf("failed to fence %v: death=%v err=%v", self, death, err)
	}
}

// expireRecord makes s's registration one a peer finds expired, while s, whose clock says otherwise,
// still counts on it. No test then depends on how much a node gets done within a short lease.
func expireRecord(t *testing.T, s *objectStore) {
	t.Helper()
	ageRecord(t, s, time.Millisecond)
}

// ageRecord is expireRecord with how long ago the registration expired.
func ageRecord(t *testing.T, s *objectStore, by time.Duration) {
	t.Helper()
	ctx := context.Background()
	record, err := s.readNode(ctx, s.node)
	if err != nil {
		t.Fatalf("failed to read node %s: %v", s.node, err)
	}
	record.live.Expiry = time.Now().Add(-by).UnixMilli()
	if _, err := s.writeNode(ctx, s.node, record.live, record.etag); err != nil {
		t.Fatalf("failed to expire node %s: %v", s.node, err)
	}
}

// nodeOwner is the owner a manifest names for a run s holds now.
func nodeOwner(s *objectStore) owner {
	return owner{node: s.node, epoch: s.currentRegistration().epoch}
}

func runLockKey(s *objectStore, run Run) string {
	return s.lockKey(run)
}

func TestLeaseStampedAtStart(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)

	run := startRun(t, s, "lease-1")

	manifest := mustManifest(t, s, run.StartVersion)
	if ownerOf(manifest) != nodeOwner(s) || manifest.GetGeneration() != storageGeneration {
		t.Fatalf("expected owner %v of generation %d, got %v of %d", nodeOwner(s), storageGeneration, ownerOf(manifest), manifest.GetGeneration())
	}
	if manifest.GetLeaseEpoch() != 1 {
		t.Fatalf("expected lease epoch 1, got %d", manifest.GetLeaseEpoch())
	}
	if epoch, ok := s.ownedEpoch(run.StartVersion); !ok || epoch != 1 {
		t.Fatalf("expected lease tracked at epoch 1, got %d (tracked=%v)", epoch, ok)
	}
}

func TestFencedAppendAfterSteal(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "steal-1")
	expireRecord(t, a)

	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected node-b to claim the expired run, got %v (err=%v)", claimed, err)
	}

	if err := appendComplete(a, run); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected fenced mid-run append to return ErrLeaseLost, got %v", err)
	}
	if err := appendFinished(a, run); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected fenced finish to return ErrLeaseLost, got %v", err)
	}

	manifest := mustManifest(t, a, run.StartVersion)
	if len(manifest.GetCompletedStates()) != 0 {
		t.Fatalf("fenced append still mutated the manifest: %v", manifest.GetCompletedStates())
	}
	if manifestTerminal(manifest) {
		t.Fatal("fenced finish still completed the manifest")
	}
	if _, err := a.readHistory(ctx, run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("fenced finish still wrote history: %v", err)
	}
	if _, _, err := a.getObject(ctx, runLockKey(a, run)); err != nil {
		t.Fatalf("expected the resource lock to survive a fenced finish, got %v", err)
	}

	// The tripped fence dropped the lease, so the coordinate loop's sweep of executing runs
	// without a lease cancels the local run.
	if owns(a, run.StartVersion) {
		t.Fatal("expected the fenced lease dropped")
	}
}

func TestClaimEligibility(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()

	// A live lease is not claimable.
	a := h.store("node-a", 10*time.Second)
	live := startRun(t, a, "held-1")
	b := h.store("node-b", 10*time.Second)
	if claimed, err := b.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
		t.Fatalf("expected no claims against a live lease, got %v (err=%v)", claimed, err)
	}

	// Its holder counts on an expired lease no more than a peer does, and claims nothing.
	c := h.store("node-c", 10*time.Second)
	startRun(t, c, "self-1")
	expireRecord(t, c)
	loseRegistration(c)
	if claimed, err := c.claimRuns(ctx, []fsmKey{deployKey}); !errors.Is(err, ErrNodeUnregistered) || len(claimed) != 0 {
		t.Fatalf("expected no claims by a node whose lease ran out, got %v (err=%v)", claimed, err)
	}

	// The expired run is claimable by a peer; the live one stays with its owner.
	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected exactly the expired run claimed, got %v (err=%v)", claimed, err)
	}
	if claimed[0].resource.version == live.StartVersion {
		t.Fatal("claimed the live run instead of the expired one")
	}

	manifest := mustManifest(t, b, claimed[0].resource.version)
	if manifest.GetOwnerNode() != "node-b" || manifest.GetLeaseEpoch() != 2 {
		t.Fatalf("expected owner node-b at epoch 2, got %q/%d", manifest.GetOwnerNode(), manifest.GetLeaseEpoch())
	}
}

// TestUnownedStartClaimableByPeer covers the RPC ingress' persist-then-ack split: a START
// persisted unowned carries no lease, so the persisting node never executes it and a peer claims
// it immediately — no lease-expiry wait. Without the unowned persist the accepting node would own
// the run and a peer could not take it until the lease lapsed, pinning execution to the ingress.
func TestUnownedStartClaimableByPeer(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()

	ingress := h.store("node-ingress", 10*time.Second)
	run := Run{ID: "unowned-1", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	start := &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: true}
	if err := appendStartedWith(ingress, &run, start); err != nil {
		t.Fatalf("failed to append unowned start: %v", err)
	}
	if run.token != nil {
		t.Fatal("an unowned start must have a nil fencing token")
	}

	if owns(ingress, run.StartVersion) {
		t.Fatal("an unowned start must not be leased to the persisting node")
	}
	manifest := mustManifest(t, ingress, run.StartVersion)
	if manifest.GetOwnerNode() != "" || manifest.GetLeaseEpoch() != 0 {
		t.Fatalf("expected an unleased manifest, got owner %q at epoch %d", manifest.GetOwnerNode(), manifest.GetLeaseEpoch())
	}

	worker := h.store("node-worker", 10*time.Second)
	claimed, err := worker.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected the peer to claim the unowned run immediately, got %v (err=%v)", claimed, err)
	}
	if claimed[0].resource.version != run.StartVersion {
		t.Fatalf("unexpected claimed version %s", claimed[0].resource.version)
	}
	claimedManifest := mustManifest(t, worker, run.StartVersion)
	if claimedManifest.GetOwnerNode() != "node-worker" || claimedManifest.GetLeaseEpoch() != 1 {
		t.Fatalf("expected owner node-worker at epoch 1, got %q/%d", claimedManifest.GetOwnerNode(), claimedManifest.GetLeaseEpoch())
	}
}

func TestClaimPassDispatchesDespiteScanFailure(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.resendingStore("worker")
	run := startRun(t, s, "first")
	releaseAll(t.Context(), s)

	// Resource types are scanned in order. Fail the second scan after the
	// first has committed its claim, before the pass can dispatch anything.
	later := Run{ID: "second", StartVersion: ulid.Make(), TypeName: "shipment", Action: "send"}
	putLock(t, s, s.lockKey(later), later.StartVersion)
	h.s3.SetFailGet(s.manifestKey(later.StartVersion))

	failed := &fsm{typeName: later.TypeName, action: later.Action}
	var logs bytes.Buffer
	m := &Manager{
		store:  s,
		logger: slog.New(slog.NewTextHandler(&logs, nil)),
		fsms: map[fsmKey]*fsm{
			deployKey: {resumeOne: func(_ context.Context, resource *activeResource) error {
				if resource.version != run.StartVersion {
					t.Fatalf("unexpected claim %s", resource.version)
				}
				run.token = resource.token
				finishRun(t, s, run)
				return nil
			}},
			failed.key(): failed,
		},
	}
	if err := m.resume(t.Context(), failed); err == nil {
		t.Fatal("explicit resume did not report the scan failure")
	}
	m.claimPass(t.Context(), s)
	if !bytes.Contains(logs.Bytes(), []byte("claim pass failed")) {
		t.Errorf("scan failure was not reported: %s", &logs)
	}
	manifest := mustManifest(t, s, run.StartVersion)
	if !manifestTerminal(manifest) || owns(s, run.StartVersion) {
		t.Fatalf("earlier claim stranded: status=%v owner=%q epoch=%d", manifest.Status, manifest.OwnerNode, manifest.LeaseEpoch)
	}
}

func TestShutdownDuringClaimPass(t *testing.T) {
	h := newLeaseHarness(t)
	peer := h.store("peer", time.Hour)
	run := startRun(t, peer, "first")
	releaseAll(t.Context(), peer)

	// The second LIST cannot start until the first type's claim has committed.
	scanning := make(chan struct{})
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Query().Get("prefix") != peer.lockPrefix("shipment") {
				return http.DefaultClient.Do(req)
			}
			close(scanning)
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
	})
	m, err := New(Config{NodeID: "worker", ObjectStorage: &ObjectStorageConfig{
		Bucket: h.s3.Bucket(), Client: client, ClaimInterval: time.Hour,
	}})
	if err != nil {
		t.Fatal(err)
	}
	shutdown := sync.OnceFunc(func() { m.Shutdown(5 * time.Second) })
	defer shutdown()
	completingFSM(t, m, run.Action)
	m.mu.Lock()
	m.fsms[fsmKey{typeName: "shipment", action: "send"}] = &fsm{}
	m.mu.Unlock()
	m.nudgeClaim()
	within(t, scanning, 5*time.Second, "second resource scan")
	if got := mustManifest(t, peer, run.StartVersion).OwnerNode; got != "worker" {
		t.Fatalf("first claim owned by %q before shutdown", got)
	}

	shutdown()
	manifest := mustManifest(t, peer, run.StartVersion)
	if manifest.Status != fsmv1.RunState_RUN_STATE_PENDING {
		t.Fatalf("expected a pending run, got status=%v", manifest.Status)
	}
	if _, err := claimVersion(t.Context(), peer, run.StartVersion, verdicts{}); err != nil {
		t.Fatalf("peer could not recover the run: %v", err)
	}
}

func TestClaimCarriesResumeState(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "resume-1")
	if err := appendComplete(a, run); err != nil {
		t.Fatalf("failed to append complete event: %v", err)
	}
	expireRecord(t, a)

	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected one claimed run, got %v (err=%v)", claimed, err)
	}
	resource := claimed[0].resource
	if resource.version != run.StartVersion {
		t.Fatalf("unexpected claimed version %s", resource.version)
	}
	if len(resource.completedTransitions) != 1 || resource.completedTransitions[0] != "created" {
		t.Fatalf("expected completed transition [created], got %v", resource.completedTransitions)
	}
}

func TestClaimRace(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	startRun(t, a, "race-1")
	expireRecord(t, a)

	b := h.store("node-b", 10*time.Second)
	c := h.store("node-c", 10*time.Second)

	results := make(chan int, 2)
	for _, s := range []*objectStore{b, c} {
		go func() {
			claimed, err := s.claimRuns(ctx, []fsmKey{deployKey})
			if err != nil {
				t.Errorf("claimRuns failed: %v", err)
			}
			results <- len(claimed)
		}()
	}
	if total := <-results + <-results; total != 1 {
		t.Fatalf("expected exactly one node to win the claim race, got %d claims", total)
	}
}

// TestClaimRaceSameStore races two claimers on one store — a caller-invoked Resume against
// the claim tick — which the claim reservation must resolve to a single claim and a single
// epoch bump.
func TestClaimRaceSameStore(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	run := startRun(t, a, "selfrace-1")
	expireRecord(t, a)

	b := h.store("node-b", 10*time.Second)
	results := make(chan int, 2)
	for range 2 {
		go func() {
			claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
			if err != nil {
				t.Errorf("claimRuns failed: %v", err)
			}
			results <- len(claimed)
		}()
	}
	if total := <-results + <-results; total != 1 {
		t.Fatalf("expected exactly one same-store claim, got %d", total)
	}
	if epoch := mustManifest(t, b, run.StartVersion).GetLeaseEpoch(); epoch != 2 {
		t.Fatalf("expected a single epoch bump to 2, got %d", epoch)
	}
}

// TestClaimSurvivesLostResponse covers the lost-200 replay on the claim path: the claim's
// manifest CAS succeeds server-side but its response is lost, so the client sends it again, is
// refused, and reads its own claim back. It has the run then, at the epoch it wrote, and the
// claimer must not fence itself.
func TestClaimSurvivesLostResponse(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	run := startRun(t, a, "lost-1")
	expireRecord(t, a)

	wire := newFormatWire(h.s3)
	b := h.storeWith("node-b", 10*time.Second, wire.client())
	wire.on("PUT "+b.manifestKey(run.StartVersion), 1, losesAnswer(http.StatusInternalServerError))
	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected the claim to survive a lost response, got %v (err=%v)", claimed, err)
	}

	manifest := mustManifest(t, b, run.StartVersion)
	if got := manifest.GetLeaseEpoch(); got != 2 {
		t.Fatalf("expected the one claim to raise the epoch to 2, got %d", got)
	}
	if epoch, ok := b.ownedEpoch(run.StartVersion); !ok || epoch != manifest.GetLeaseEpoch() {
		t.Fatalf("expected the tracked epoch to match the manifest's %d, got %d (tracked=%v)", manifest.GetLeaseEpoch(), epoch, ok)
	}
	// The claimer's next write must pass its own fence.
	run.token = claimed[0].resource.token
	if err := appendComplete(b, run); err != nil {
		t.Fatalf("claimer fenced itself after a lost claim response: %v", err)
	}
}

func TestForgetRunReleasesLease(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "forget-1")
	if err := a.ForgetRun(run); err != nil {
		t.Fatalf("failed to forget run: %v", err)
	}

	if _, tracked := a.ownedEpoch(run.StartVersion); tracked {
		t.Fatal("expected the lease dropped by ForgetRun")
	}
	if owner := mustManifest(t, b, run.StartVersion).GetOwnerNode(); owner != "" {
		t.Fatalf("expected ownership released, still owned by %q", owner)
	}
	if claimed, err := b.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 1 {
		t.Fatalf("expected the released run claimable, got %v (err=%v)", claimed, err)
	}
}

// TestForgetRunDefersReclaim verifies the deferred lease slot behind ForgetRun: the node that
// failed to resume a run skips it on its next pass — no write, no epoch bump, and the slot does
// not read as owned — while a peer claims it at once, and the node retries once the retry
// interval (ten lease timeouts) has passed.
func TestForgetRunDefersReclaim(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", time.Minute)
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "defer-1")
	a.cfg.LeaseTimeout = 20 * time.Millisecond // a 200ms retry interval, under a registration that stands
	if err := a.ForgetRun(run); err != nil {
		t.Fatalf("failed to forget run: %v", err)
	}
	puts, epoch := h.s3.Puts(), mustManifest(t, a, run.StartVersion).GetLeaseEpoch()

	if claimed, err := a.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
		t.Fatalf("expected the forgetting node to skip the run, got %v (err=%v)", claimed, err)
	}
	if got := h.s3.Puts(); got != puts {
		t.Fatalf("expected a deferred pass to write nothing, got %d puts", got-puts)
	}
	if got := mustManifest(t, a, run.StartVersion).GetLeaseEpoch(); got != epoch {
		t.Fatalf("expected the epoch untouched by a deferred pass, got %d after %d", got, epoch)
	}
	if owns(a, run.StartVersion) {
		t.Fatal("expected a deferred slot not to read as a held lease")
	}

	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected a peer to claim the run at once, got %v (err=%v)", claimed, err)
	}
	run.token = claimed[0].resource.token
	if err := b.ForgetRun(run); err != nil {
		t.Fatalf("failed to forget run on the peer: %v", err)
	}

	eventually(t, 5*time.Second, func() bool {
		claimed, err := a.claimRuns(ctx, []fsmKey{deployKey})
		return err == nil && len(claimed) == 1
	}, "the run never became claimable again on the node that deferred it")
	if got := mustManifest(t, a, run.StartVersion).GetLeaseEpoch(); got <= epoch {
		t.Fatalf("expected the epoch advanced by the retry, got %d after %d", got, epoch)
	}
}

// TestStartOfACommittedRun exercises what a START makes of a manifest its run already has. The START
// did commit, whoever has the run. The lease is taken with the manifest it would have written, under
// the registration it captured. Any other lease is somebody else's, an earlier process of the same
// node id included.
func TestStartOfACommittedRun(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.store("node-a", 10*time.Second)
	run := startRun(t, a, "adopt-1")

	// The attempt whose answer was lost left no lease.
	forget := func() { a.advance(acquisitionOf(run.token), leaseLost) }
	forget()
	if err := appendStarted(a, &run); err != nil {
		t.Fatalf("expected the node to adopt its own manifest, got %v", err)
	}
	if epoch, ok := a.ownedEpoch(run.StartVersion); !ok || epoch != startLeaseEpoch {
		t.Fatalf("expected the lease adopted at epoch %d, got %d (tracked=%v)", startLeaseEpoch, epoch, ok)
	}

	unleased := func(who string, s *objectStore) {
		t.Helper()
		again := run
		if err := appendStarted(s, &again); err != nil {
			t.Errorf("%s: the run exists, and its START returned %v", who, err)
		}
		if owns(s, run.StartVersion) {
			t.Errorf("%s: the START took a lease that is not its own", who)
		}
	}
	unleased("another node", h.store("node-b", 10*time.Second))
	unleased("a later process of the node", h.store("node-a", 10*time.Second))

	if _, err := a.casManifest(t.Context(), run.StartVersion, func(m *fsmv1.RunManifest) error {
		m.LeaseEpoch = 7
		return nil
	}); err != nil {
		t.Fatalf("failed to raise the lease epoch: %v", err)
	}
	forget()
	unleased("a later acquisition of the same registration", a)
}

// TestCommittedStartOutlivesItsOwner has a START's create land unanswered, and its node fenced and a
// peer take the run before the client sends the create again. The run exists and executes, so the
// START has succeeded; what it has lost is the right to run it here.
func TestCommittedStartOutlivesItsOwner(t *testing.T) {
	t.Parallel()
	for _, finished := range []bool{false, true} {
		t.Run(fmt.Sprintf("finished=%t", finished), func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := Run{ID: "taken", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			var taken Run
			h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
				if resp, err := send(req); err != nil || resp.StatusCode != http.StatusOK {
					t.Errorf("the create: %v %v", resp, err)
				}
				declareDead(t, h.self)
				claimed, err := h.peer.claimRuns(context.Background(), []fsmKey{deployKey})
				if err != nil || len(claimed) != 1 {
					t.Errorf("the peer claimed %v: %v", claimed, err)
					return reply(req, http.StatusInternalServerError, ""), nil
				}
				taken = run
				taken.token = claimed[0].resource.token
				if finished {
					finishRun(t, h.peer, taken)
				}
				return reply(req, http.StatusInternalServerError, ""), nil
			})
			if err := appendStarted(h.self, &run); err != nil {
				t.Fatalf("the committed START: %v", err)
			}
			if owns(h.self, run.StartVersion) || h.self.beginExecution(run.token) {
				t.Error("the START took the run back")
			}
			if finished {
				if !objectGone(t, h.peer, h.peer.lockKey(run)) {
					t.Error("the finished run's lock is back")
				}
				return
			}
			if err := appendComplete(h.peer, taken); err != nil {
				t.Errorf("the successor's write: %v", err)
			}
		})
	}
}

// TestStartLinksParentBeforeManifest pins the START order for a child run: the parent link is
// written before the manifest, so a link can only be missing from a run that does not exist,
// and a link without a manifest is inert — never a live, lock-holding run its parent cannot
// find. A START that failed has used its version up: another one of the resource starts.
func TestStartLinksParentBeforeManifest(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	s := h.store("node-a", 10*time.Second)
	parent := startRun(t, s, "parent-1")
	childOf := func(id string) Run {
		return Run{ID: id, StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Parent: parent.StartVersion}
	}
	noActiveChildren := func(when string) {
		t.Helper()
		children, err := s.ActiveChildren(ctx, parent.StartVersion)
		if err != nil {
			t.Fatalf("ActiveChildren failed: %v", err)
		}
		if len(children) != 0 {
			t.Fatalf("expected no active children %s, got %v", when, children)
		}
	}

	// The link write fails: no manifest was written, so the run does not exist.
	unlinked := childOf("child-unlinked")
	h.s3.SetFailPut(s.childKey(parent.StartVersion, unlinked.StartVersion))
	if err := appendStarted(s, &unlinked); err == nil {
		t.Fatal("expected Start to fail when the parent link cannot be written")
	}
	if _, _, err := s.getManifest(ctx, unlinked.StartVersion); !errors.Is(err, ErrStartAborted) {
		t.Fatalf("a run whose link failed has a manifest (err=%v), want its version aborted", err)
	}
	noActiveChildren("after a failed link")

	// The manifest write fails after the link: the link is inert until the run exists.
	linked := childOf("child-linked")
	h.s3.SetFailPut(s.manifestKey(linked.StartVersion))
	if err := appendStarted(s, &linked); err == nil {
		t.Fatal("expected Start to fail when the manifest cannot be written")
	}
	noActiveChildren("for a link without a manifest")

	// Its abort was refused as well, so the next START of the resource cannot tell it from one that
	// is still on its way, until the same START sent again settles it.
	h.s3.SetFailPut("")
	if err := appendStarted(s, &linked); err != nil {
		t.Fatalf("failed START blocked its retry: %v", err)
	}
	if objectGone(t, s, s.childKey(parent.StartVersion, linked.StartVersion)) {
		t.Fatal("expected the link of a live child")
	}
	if err := appendStarted(s, &unlinked); !errors.Is(err, ErrStartAborted) {
		t.Fatalf("an aborted START sent again = %v, want ErrStartAborted", err)
	}
}

// TestStartRetryAfterFinish covers a START sent again whose run already completed: it did commit, and
// must not re-execute the run or leave a lock behind.
func TestStartRetryAfterFinish(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)

	run := startRun(t, a, "replay-1")
	finishRun(t, a, run)

	if err := appendStarted(a, &run); err != nil {
		t.Fatalf("a finished run's START sent again = %v, want it committed", err)
	}

	if _, tracked := a.ownedEpoch(run.StartVersion); tracked {
		t.Fatal("expected no lease adopted from a terminal manifest")
	}
	if got := mustManifest(t, a, run.StartVersion).GetStatus(); got != fsmv1.RunState_RUN_STATE_COMPLETE {
		t.Fatalf("expected the manifest to stay COMPLETE, got %v", got)
	}
	if _, _, err := a.getObject(ctx, runLockKey(a, run)); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("expected the retry's lock removed, got %v", err)
	}
}

// TestStartSurvivesResentLockCreate covers a lock create that lands but answers an error: the S3
// client's retryer re-sends it and meets the lock its first attempt wrote. That lock names the
// run being started, so the start proceeds instead of refusing itself as already running. The
// lingering case resends the create that follows reaping a finished run's leftover lock.
func TestStartSurvivesResentLockCreate(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, s *objectStore)
	}{
		{"free", func(*testing.T, *objectStore) {}},
		{"finished run's lock lingers", func(t *testing.T, s *objectStore) {
			done := startRun(t, s, "resent-lock")
			finishRun(t, s, done)
			putLock(t, s, runLockKey(s, done), done.StartVersion)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.resendingStore("node-a")
			tt.setup(t, s)

			run := Run{ID: "resent-lock", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			// The first lock create that lands; a 412 on a lingering lock lands nothing.
			h.s3.ErroredPuts = 1
			err := appendStarted(s, &run)
			if are, ok := errors.AsType[*AlreadyRunningError](err); ok && are.Version == run.StartVersion {
				t.Fatalf("start refused by its own lock: AlreadyRunningError names the run's own version %s", are.Version)
			}
			if err != nil {
				t.Fatalf("failed to start: %v", err)
			}
			if !owns(s, run.StartVersion) {
				t.Fatal("expected the start to lease the run to its node")
			}

			finishRun(t, s, run)
			if got := mustManifest(t, s, run.StartVersion).GetStatus(); got != fsmv1.RunState_RUN_STATE_COMPLETE {
				t.Fatalf("expected the run to complete, got %v", got)
			}
			if !objectGone(t, s, runLockKey(s, run)) {
				t.Fatal("expected the finished run's lock removed")
			}
		})
	}
}

// TestStartRefusesLockOfAnotherRun is the case a resent create must not swallow: a 412 on a lock
// naming another run still reports that run, whether it is live or its START is in flight.
func TestStartRefusesLockOfAnotherRun(t *testing.T) {
	tests := []struct {
		name  string
		other func(t *testing.T, s *objectStore) ulid.ULID
	}{
		{"live", func(t *testing.T, s *objectStore) ulid.ULID {
			return startRun(t, s, "contended").StartVersion
		}},
		{"start in flight", func(t *testing.T, s *objectStore) ulid.ULID {
			version := ulid.Make()
			putLock(t, s, runLockKey(s, Run{ID: "contended", Action: "deploy", TypeName: "orderReq"}), version)
			return version
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.resendingStore("node-a")
			other := tt.other(t, s)

			run := Run{ID: "contended", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			are, ok := errors.AsType[*AlreadyRunningError](appendStarted(s, &run))
			if !ok {
				t.Fatal("expected AlreadyRunningError")
			}
			if are.Version != other {
				t.Fatalf("expected the error to name the holder %s, got %s", other, are.Version)
			}
		})
	}
}

// TestStartSurvivesEveryResentCreate lands every create of a START — lock, event,
// manifest — behind an error, so each re-send meets its own object. A leased start adopts its
// own manifest's lease; an unowned one has no lease to adopt.
func TestStartSurvivesEveryResentCreate(t *testing.T) {
	for _, unowned := range []bool{false, true} {
		t.Run(fmt.Sprintf("unowned=%t", unowned), func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.resendingStore("node-a")

			run := Run{ID: "resent-all", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			h.s3.ErroredPuts = 3
			start := &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: unowned}
			if err := appendStartedWith(s, &run, start); err != nil {
				t.Fatalf("failed to start: %v", err)
			}
			if owns(s, run.StartVersion) == unowned {
				t.Fatalf("expected the node to own the run: %t", !unowned)
			}
			if got := mustManifest(t, s, run.StartVersion).GetStatus(); got != fsmv1.RunState_RUN_STATE_PENDING {
				t.Fatalf("expected a PENDING manifest, got %v", got)
			}
		})
	}
}

// TestCompletedRunLockCleanedAtStart covers the crash window between manifest completion and
// lock deletion: a new run for the resource finishes the cleanup instead of reporting a
// spurious AlreadyRunning.
func TestCompletedRunLockCleanedAtStart(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)

	run := startRun(t, a, "restart-1")
	finishRun(t, a, run)

	lockKey := runLockKey(a, run)
	putLock(t, a, lockKey, run.StartVersion)

	next := startRun(t, a, "restart-1")
	hold, err := a.lockOwner(ctx, lockKey)
	if err != nil || hold.version != next.StartVersion {
		t.Fatalf("expected the lock held by the new run %s, got %s (err=%v)", next.StartVersion, hold.version, err)
	}
}

// TestScanLocksBeyondFanout guards the fan-out shape itself: a scan of more locks than
// scanFanout must complete and return every resolvable entry. Both a mis-ordered
// waiter-closer and an undersized channel deadlock exactly here, and no other test scans
// past the bound.
func TestScanLocksBeyondFanout(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)

	const runs = 2*scanFanout + 1
	for i := range runs {
		startRun(t, a, fmt.Sprintf("fan-%02d", i))
	}

	done := make(chan struct{})
	var entries []lockEntry
	go func() {
		defer close(done)
		var err error
		entries, err = a.scanLocks(ctx, a.lockPrefix("orderReq"))
		if err != nil {
			t.Errorf("scanLocks failed: %v", err)
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("scanLocks hung scanning more locks than scanFanout")
	}
	if len(entries) != runs {
		t.Fatalf("expected %d entries, got %d", runs, len(entries))
	}
}

// TestStaleOrphanLockReaped covers lock-without-manifest recovery: a lock old enough that no
// START can still be writing its manifest is reaped; a fresh one is left alone.
func TestStaleOrphanLockReaped(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)

	staleVersion := testULID(t, uint64(time.Now().Add(-time.Minute).UnixMilli()))
	staleKey := a.lockKey(Run{TypeName: "orderReq", ID: "stale-1", Action: "deploy", StartVersion: staleVersion})
	putLock(t, a, staleKey, staleVersion)

	freshVersion := ulid.Make()
	freshKey := a.lockKey(Run{TypeName: "orderReq", ID: "fresh-1", Action: "deploy", StartVersion: freshVersion})
	putLock(t, a, freshKey, freshVersion)

	entries, err := a.scanLocks(ctx, a.lockPrefix("orderReq"))
	if err != nil {
		t.Fatalf("scanLocks failed: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no resolvable entries, got %v", entries)
	}

	if _, _, err := a.getObject(ctx, staleKey); !errors.Is(err, ErrFsmNotFound) {
		t.Fatalf("expected the stale lock reaped, got %v", err)
	}
	if _, _, err := a.getObject(ctx, freshKey); err != nil {
		t.Fatalf("expected the fresh lock left in place, got %v", err)
	}
}

func TestZombieNodeFencedAfterRestart(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a1 := h.store("node-a", 10*time.Second)

	run := startRun(t, a1, "zombie-1")

	// A restarted incarnation of the same node finds its own stale lease and re-claims it;
	// the epoch bump fences the old incarnation even though the NodeID matches.
	a2 := h.store("node-a", 10*time.Second)
	claimed, err := a2.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected the restarted node to reclaim its stale self-lease, got %v (err=%v)", claimed, err)
	}
	if err := appendComplete(a1, run); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected the zombie incarnation to be fenced, got %v", err)
	}
	run.token = claimed[0].resource.token
	if err := appendComplete(a2, run); err != nil {
		t.Fatalf("expected the new incarnation to append freely, got %v", err)
	}
}

func TestFinishDropsLease(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "finish-1")
	finishRun(t, a, run)

	if _, tracked := a.ownedEpoch(run.StartVersion); tracked {
		t.Fatal("expected the lease dropped at finish")
	}
	if claimed, err := b.claimRuns(ctx, []fsmKey{deployKey}); err != nil || len(claimed) != 0 {
		t.Fatalf("expected nothing claimable after finish, got %v (err=%v)", claimed, err)
	}
}

func TestCloseHandsOverRuns(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "close-1")
	if err := a.Close(); err != nil {
		t.Fatalf("failed to close store: %v", err)
	}

	if record, err := b.readNode(ctx, "node-a"); err != nil || !record.live.GetFenced() {
		t.Fatalf("expected the closed node fenced, got %v (err=%v)", record.live, err)
	}

	// Peers claim immediately instead of waiting out the lease timeout.
	claimed, err := b.claimRuns(ctx, []fsmKey{deployKey})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected the released run claimable, got %v (err=%v)", claimed, err)
	}
	if epoch := mustManifest(t, b, run.StartVersion).GetLeaseEpoch(); epoch != 2 {
		t.Fatalf("expected epoch 2 after release and re-claim, got %d", epoch)
	}
}

// --- Manager-level lease tests ---

// TestHeartbeatKeepsOwnership verifies a live owner is never robbed: a second manager with an
// aggressive claim loop and an explicit Resume must not take a run whose owner heartbeats.
func TestHeartbeatKeepsOwnership(t *testing.T) {
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.LeaseTimeout = time.Second
		cfg.HeartbeatPeriod = 100 * time.Millisecond
		cfg.ClaimInterval = 100 * time.Millisecond
	})
	ctx := context.Background()

	m1, _ := b.newManager(nil)
	var (
		entered = make(chan struct{}, 1)
		block   = make(chan struct{})
	)
	start := blockingFSM(t, m1, "keep", entered, block)
	version, err := start(ctx, "keep-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered

	m2, _ := b.newManager(nil)
	var stolen atomic.Int32
	_, resume, err := m2.Register[orderReq, orderResp]("keep").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			stolen.Add(1)
			return nil, nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	if err := resume(ctx); err != nil {
		t.Fatalf("failed to resume: %v", err)
	}

	// Hold the run well past several lease timeouts while m1's heartbeat defends it.
	time.Sleep(2500 * time.Millisecond)
	close(block)
	if err := m1.Wait(ctx, version); err != nil {
		t.Fatalf("FSM completed with error: %v", err)
	}
	if got := stolen.Load(); got != 0 {
		t.Fatalf("a heartbeating owner's run was claimed %d times", got)
	}
}

// TestLeaseLossCancelsRun verifies the takeover path end to end: an owner whose heartbeat
// cannot keep up loses its lease to a peer's claim loop, the peer completes the run from its
// recorded state, and the old owner's local context is canceled with ErrLeaseLost.
func TestLeaseLossCancelsRun(t *testing.T) {
	// The first manager heartbeats slower than its lease expires, so every extension leaves a
	// takeover window.
	b := newObjectBackendWith(t, asymmetricTimings(2*time.Second))
	ctx := context.Background()

	m1, _ := b.newManager(nil)
	var (
		entered  = make(chan struct{}, 1)
		canceled = make(chan error, 1)
	)
	start, _, err := m1.Register[orderReq, orderResp]("takeover").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			<-ctx.Done()
			canceled <- context.Cause(ctx)
			return nil, ctx.Err()
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "takeover-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered

	// The second manager's claim loop takes the run once the lease lapses; no explicit
	// Resume call is involved.
	m2, _ := b.newManager(nil)
	completingFSM(t, m2, "takeover")

	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, version); err != nil {
		t.Fatalf("claimed run completed with error: %v", err)
	}

	select {
	case cause := <-canceled:
		if !errors.Is(cause, ErrLeaseLost) {
			t.Fatalf("expected the old owner's run canceled with ErrLeaseLost, got %v", cause)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the old owner's run was never canceled after losing its lease")
	}
}

// TestResumeContinuesPastFailedRun verifies a caller-invoked Resume dispatches every claimed
// run even when one fails: the claims are already this node's, so stopping at the first
// failure would leave the remainder heartbeat-extended but never executed.
func TestResumeContinuesPastFailedRun(t *testing.T) {
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.ClaimInterval = time.Hour // the explicit Resume is the only claim path
		cfg.LeaseTimeout, cfg.HeartbeatPeriod = 2*time.Hour, time.Hour
	})
	ctx := context.Background()

	m1, _ := b.newManager(nil)
	var (
		entered = make(chan struct{}, 2)
		block   = make(chan struct{})
	)
	defer close(block)
	start := blockingFSM(t, m1, "poison", entered, block)

	// poison-1 sorts before poison-2 in the lock listing, so the failing run is dispatched
	// first and the healthy one only completes if Resume keeps going.
	v1, err := start(ctx, "poison-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered
	v2, err := start(ctx, "poison-2", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered

	// Corrupt the first run's persisted resource so its resume fails to unmarshal.
	store := m1.store.(*objectStore)
	if _, err := store.casManifest(ctx, v1, func(m *fsmv1.RunManifest) error {
		m.Resource = []byte("corrupt")
		return nil
	}); err != nil {
		t.Fatalf("failed to corrupt resource: %v", err)
	}

	expireRecord(t, store)

	m2, _ := b.newManager(nil)
	resume := completingFSM(t, m2, "poison")
	if err := resume(ctx); err == nil {
		t.Fatal("expected Resume to report the poisoned run")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, v2); err != nil {
		t.Fatalf("healthy run after the poisoned one completed with error: %v", err)
	}

	// The poisoned run's claim was released for another node (or a later pass) to retry.
	if owner := mustManifest(t, store, v1).GetOwnerNode(); owner != "" {
		t.Fatalf("expected the poisoned run's lease released, still owned by %q", owner)
	}
}

// TestLostLeaseDelayedRunNeverExecutes verifies the ownership check at execute-start: a
// delayed run whose lease was claimed by another node during the delay must cancel before its
// first transition's side effects run, no matter how long after the loss it dispatches.
func TestLostLeaseDelayedRunNeverExecutes(t *testing.T) {
	b := newObjectBackendWith(t, asymmetricTimings(2*time.Second))
	ctx := context.Background()

	m1, _ := b.newManager(nil)
	var executed atomic.Int32
	start, _, err := m1.Register[orderReq, orderResp]("dsteal").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			executed.Add(1)
			return nil, nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	dispatchAt := time.Now().Add(1200 * time.Millisecond)
	version, err := start(ctx, "dsteal-1", NewRequest(&orderReq{}, &orderResp{}), WithDelayedStart(dispatchAt))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}

	// m2's claim loop takes the run while it waits out its delay (m1's slow heartbeat lets
	// the lease lapse) and completes it after the delay elapses.
	m2, _ := b.newManager(nil)
	completingFSM(t, m2, "dsteal")

	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, version); err != nil {
		t.Fatalf("claimed run completed with error: %v", err)
	}

	// Wait until well past the dispatch moment (m2 resumes from the persisted delay_until and may
	// finish right at it), then confirm m1 never ran user code.
	time.Sleep(time.Until(dispatchAt) + 500*time.Millisecond)
	if got := executed.Load(); got != 0 {
		t.Fatalf("the old owner executed a stolen delayed run %d times", got)
	}
}

// TestDelayUntilStoredAsMilliseconds verifies a START records the delay at millisecond
// precision. A regression to Unix seconds would truncate the sub-second component, making a
// resumed delayed run's dispatch nondeterministic; the resume read-side (time.UnixMilli in
// resumeOne) is exercised by TestLostLeaseDelayedRunNeverExecutes.
func TestDelayUntilStoredAsMilliseconds(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("node-a", 10*time.Second)
	ctx := context.Background()

	// A target with a guaranteed non-zero sub-second component, so seconds truncation is visible.
	target := time.Now().Truncate(time.Second).Add(1234 * time.Millisecond)
	run := Run{ID: "delay-ms", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	if _, err := s.Start(ctx, run, &fsmv1.StateEvent{
		Type:         fsmv1.EventType_EVENT_TYPE_START,
		Id:           run.ID,
		ResourceType: run.TypeName,
		Action:       run.Action,
		State:        "created",
	}, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, DelayUntil: target}); err != nil {
		t.Fatalf("failed to append start: %v", err)
	}

	if got := mustManifest(t, s, run.StartVersion).GetDelayUntil(); got != target.UnixMilli() {
		t.Fatalf("expected delay_until %d (UnixMilli), got %d", target.UnixMilli(), got)
	}
}

// TestClaimResumesFromCompletedStates verifies a claimed run continues from the transitions
// its previous owner durably completed rather than starting over.
func TestClaimResumesFromCompletedStates(t *testing.T) {
	b := newObjectBackendWith(t, asymmetricTimings(time.Hour))
	ctx := context.Background()

	m1, _ := b.newManager(nil)
	var (
		entered = make(chan struct{}, 1)
		block   = make(chan struct{})
	)
	defer close(block)
	start, _, err := m1.Register[orderReq, orderResp]("phased").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return NewResponse(&orderResp{Status: "created"}), nil
		}).
		To("shipped", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			select {
			case <-block:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "phased-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	<-entered

	m2, _ := b.newManager(nil)
	var reranCreated, ranShipped atomic.Int32
	if _, _, err := m2.Register[orderReq, orderResp]("phased").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			reranCreated.Add(1)
			return nil, nil
		}).
		To("shipped", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			ranShipped.Add(1)
			return nil, nil
		}).
		End("done").
		Build(ctx); err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m2.Wait(waitCtx, version); err != nil {
		t.Fatalf("claimed run completed with error: %v", err)
	}

	if got := reranCreated.Load(); got != 0 {
		t.Fatalf("claimed run re-executed a completed transition %d times", got)
	}
	if got := ranShipped.Load(); got != 1 {
		t.Fatalf("expected the interrupted transition to run once on the claimer, ran %d times", got)
	}
}

// failManifestPut refuses the first PUT to each run manifest from now on and lets the others
// through. It takes whichever write comes first: where a heartbeat or a claim loop runs, name the
// write instead (manifestFault).
func failManifestPut(s3 *fake.S3) {
	var (
		mu      sync.Mutex
		refused = map[string]bool{}
	)
	s3.SetPrePut(func(key string) {
		if path.Base(path.Dir(key)) != "runs" {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if !refused[key] {
			refused[key] = true
			s3.SetFailPut(key)
			return
		}
		s3.SetFailPut("")
	})
}

// TestSetRunningReleasesRunOnFailedWrite verifies a start the backend could not record hands the
// run back: SetRunning reports ErrLeaseLost, this node keeps no lease for the heartbeat to extend,
// and the manifest is unowned, so a peer may claim the run at once.
func TestSetRunningReleasesRunOnFailedWrite(t *testing.T) {
	h := newLeaseHarness(t)
	a := h.store("node-a", 10*time.Second)
	b := h.store("node-b", 10*time.Second)

	run := startRun(t, a, "sr-fail")
	// The START has written the manifest, so SetRunning's is the next write to it.
	failManifestPut(h.s3)
	defer h.s3.SetPrePut(nil)

	if err := a.SetRunning(context.Background(), run); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost from a start that could not be recorded, got %v", err)
	}
	if owns(a, run.StartVersion) {
		t.Fatal("the node kept the lease on a run it is not running")
	}
	if owner := mustManifest(t, a, run.StartVersion).GetOwnerNode(); owner != "" {
		t.Fatalf("expected the manifest released, still owned by %q", owner)
	}
	if _, err := claimVersion(context.Background(), b, run.StartVersion, verdicts{}); err != nil {
		t.Fatalf("expected a peer to claim the released run, got %v", err)
	}
}

// TestRunFinishesAfterFailedStartRecord verifies a run whose start could not be recorded is
// neither stranded nor executed unrecorded: it is handed back, claimed again, and runs once.
func TestRunFinishesAfterFailedStartRecord(t *testing.T) {
	h := newLeaseHarness(t)
	fault := &manifestFault{}
	m, err := New(Config{
		NodeID: "node-a",
		ObjectStorage: &ObjectStorageConfig{
			Bucket:              h.s3.Bucket(),
			Client:              fault.client(h),
			ClaimInterval:       50 * time.Millisecond,
			HeartbeatPeriod:     100 * time.Millisecond,
			WaitPollInterval:    time.Millisecond,
			WaitPollMaxInterval: 10 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(func() { m.Shutdown(5 * time.Second) })

	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	close(release)
	start := blockingFSM(t, m, "unrecorded", entered, release)

	// SetRunning's write is the first to say the run is running; a heartbeat may write before it.
	fault.arm(func(m *fsmv1.RunManifest) bool { return m.GetStatus() == fsmv1.RunState_RUN_STATE_RUNNING })

	version, err := start(context.Background(), "unrecorded-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	waitRun(t, m, version)
	within(t, entered, 10*time.Second, "the run's one execution")
	if !noSignal(entered) {
		t.Fatal("the run executed more than once")
	}
	if epoch := mustManifest(t, m.store.(*objectStore), version).GetLeaseEpoch(); epoch < 2 {
		t.Fatalf("the run finished at lease epoch %d, so its start was never refused and it was not handed back", epoch)
	}
}

func TestStartReservesBeforeManifest(t *testing.T) {
	h := newLeaseHarness(t)
	var s *objectStore
	scanned := false
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := http.DefaultClient.Do(req)
			if err != nil || req.Method != http.MethodPut || req.Header.Get("If-None-Match") == "" || path.Base(path.Dir(req.URL.Path)) != "runs" {
				return resp, err
			}
			// The manifest is visible, but START has not received its response.
			scanned = true
			claims, err := s.claimRuns(t.Context(), []fsmKey{deployKey})
			if err != nil || len(claims) != 0 {
				t.Errorf("claim pass during START returned %d claims, err=%v", len(claims), err)
			}
			return resp, nil
		})
	})
	s = h.storeWith("worker", time.Minute, client)
	run := startRun(t, s, "starting")
	if !scanned {
		t.Fatal("missed manifest create")
	}
	manifest := mustManifest(t, s, run.StartVersion)
	if epoch, ok := s.ownedEpoch(run.StartVersion); !ok || epoch != 1 || manifest.LeaseEpoch != epoch {
		t.Fatalf("local epoch=%d held=%t, durable epoch=%d", epoch, ok, manifest.LeaseEpoch)
	}
}

func TestClaimReservationReplaced(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("worker", time.Minute)
	run := startRun(t, s, "replacement")
	version := run.StartVersion
	releaseAll(t.Context(), s)

	// Replace the reservation while the old CAS is in flight. The write can
	// still commit, but the old caller must receive nothing to dispatch.
	old := s.reserveClaim(version)
	next := make(chan *acquisition, 1)
	h.s3.SetPrePut(func(key string) {
		if key != s.manifestKey(version) {
			return
		}
		h.s3.SetPrePut(nil)
		s.advance(old, claimAbandoned)
		next <- s.reserveClaim(version)
	})
	m, err := s.claimReserved(t.Context(), old, "", anyStatus, verdicts{})
	s.advance(old, claimAbandoned)
	if m != nil || !errors.Is(err, errClaimLost) {
		t.Fatalf("stale claim returned manifest=%v err=%v", m, err)
	}
	current := within(t, next, time.Second, "replacement reservation")
	if current == nil || !s.reserved(current) || owns(s, version) {
		t.Fatal("stale completion disturbed the replacement reservation")
	}
	if got := mustManifest(t, s, version).LeaseEpoch; got != 2 {
		t.Fatalf("in-flight claim did not commit at epoch 2, got %d", got)
	}
	// A late lease loss must not remove the new reservation either.
	s.advance(old, leaseLost)
	if _, err := s.claimReserved(t.Context(), current, "", anyStatus, verdicts{}); err != nil {
		t.Fatal(err)
	}
	if epoch, ok := s.ownedEpoch(version); !ok || epoch != 3 {
		t.Fatalf("replacement lease epoch=%d held=%t", epoch, ok)
	}
	// A retry seeing the same node as owner must not bump the successor's epoch.
	if _, err := s.claimReserved(t.Context(), old, "", anyStatus, verdicts{}); !errors.Is(err, errClaimLost) {
		t.Fatalf("stale retry returned %v", err)
	}
	if got := mustManifest(t, s, version).LeaseEpoch; got != 3 {
		t.Fatalf("stale retry changed the durable epoch to %d", got)
	}
}

func TestDispatchLosesLeaseBeforeResponse(t *testing.T) {
	h := newLeaseHarness(t)
	var s *objectStore
	var run Run
	var replaced atomic.Bool
	replace := func() {
		s.advance(acquisitionFor(run), leaseLost)
		if _, err := claimVersion(t.Context(), s, run.StartVersion, verdicts{}); err != nil {
			t.Errorf("reclaim: %v", err)
		}
	}
	client := s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := http.DefaultClient.Do(req)
			if err == nil && req.Method == http.MethodPut && req.Header.Get("If-Match") != "" && replaced.CompareAndSwap(false, true) {
				replace()
			}
			return resp, err
		})
	})
	s = h.storeWith("worker", time.Minute, client)
	run = startRun(t, s, "dispatch")
	if err := s.SetRunning(t.Context(), run); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("dispatch after replacement returned %v", err)
	}
	if epoch, ok := s.ownedEpoch(run.StartVersion); !ok || epoch != 2 {
		t.Fatalf("successor epoch=%d held=%t", epoch, ok)
	}
}
