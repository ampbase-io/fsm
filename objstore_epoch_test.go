package fsm

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

func TestEpochOnlyRollout(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := t.Context()
	legacy := h.store("compat", time.Minute)
	cfg := &ObjectStorageConfig{Bucket: h.s3.Bucket(), Client: h.s3.Client(), EpochOnly: true, HeartbeatPeriod: time.Hour}
	writer, err := newObjectStore(ctx, slog.Default(), testInstruments(t), cfg, "writer", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	cfg.EpochOnly = false // the constructor must have captured the flag
	r := startRun(t, writer, "epoch")
	v := r.StartVersion
	if err := writer.SetRunning(ctx, r); err != nil {
		t.Fatal(err)
	}
	m, tag, err := writer.getManifest(ctx, v)
	if err != nil || !epochHeld(m) || m.OwnerEpoch != writer.currentEpoch() {
		t.Fatal("epoch format", m, err)
	}
	writer.extendLeases(ctx)
	if _, after, err := writer.getManifest(ctx, v); err != nil || after != tag {
		t.Fatal("per-run heartbeat on epoch acquisition", err)
	}
	if _, err := legacy.claimManifest(ctx, v); !errors.Is(err, errClaimLost) {
		t.Fatal("live epoch stolen", err)
	}
	// Unowned ingress remains unowned, then the claim uses the worker's mode.
	queued := Run{ID: "submitted", StartVersion: ulid.Make(), TypeName: "orderReq", Action: "deploy"}
	if err := appendStartedWith(legacy, queued, &startRecord{Unowned: true}); err != nil {
		t.Fatal(err)
	}
	if m := mustManifest(t, legacy, queued.StartVersion); m.OwnerEpoch != 0 || m.LeaseExpiry != 0 {
		t.Fatal("ingress took ownership")
	}
	claimed, err := writer.claimManifest(ctx, queued.StartVersion)
	if err != nil || !epochHeld(claimed) {
		t.Fatal("epoch claim", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, after, err := legacy.getManifest(ctx, v); err != nil || after != tag {
		t.Fatal("shutdown rewrote epoch manifest", err)
	}
	if err := legacy.cancelPending(ctx, v, &CancelError{Reason: "running"}); err != nil {
		t.Fatal(err)
	}
	if manifestTerminal(mustManifest(t, legacy, v)) {
		t.Fatal("settled running run")
	}
	if err := legacy.cancelPending(ctx, queued.StartVersion, &CancelError{Reason: "pending"}); err != nil {
		t.Fatal(err)
	}
	if !manifestTerminal(mustManifest(t, legacy, queued.StartVersion)) {
		t.Fatal("pending cancel not settled")
	}
	recovered, err := legacy.claimManifest(ctx, v)
	if err != nil || epochHeld(recovered) || recovered.GetLeaseEpoch() != 2 {
		t.Fatal("legacy recovery", err)
	}
	if _, err := writer.claimManifest(ctx, v); !errors.Is(err, errClaimLost) {
		t.Fatal("closed node claimed", err)
	}
}

func TestEpochManager(t *testing.T) {
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) { cfg.EpochOnly = true })
	m, _ := b.newManager(nil)
	entered, release := make(chan struct{}, 1), make(chan struct{})
	start := blockingFSM(t, m, "epoch-execution", entered, release)
	v, err := start(t.Context(), "id", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatal(err)
	}
	within(t, entered, 5*time.Second, "epoch transition")
	close(release)
	waitRun(t, m, v)
	manifest := mustManifest(t, m.store.(*objectStore), v)
	if !epochHeld(manifest) || manifest.Status != fsmv1.RunState_RUN_STATE_COMPLETE {
		t.Fatal("epoch ownership changed during execution", manifest)
	}
}

// Interpose loss and recovery inside the original conditional write. The new
// reservation must survive both the old installation and its failure cleanup.
func TestClaimCrossesRegistration(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(map[bool]string{true: "settle", false: "dispatch"}[pending], func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.registered("node")
			s.cfg.EpochOnly = true
			ctx := t.Context()
			r := Run{ID: "crossed", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
			if err := appendStartedWith(s, r, &startRecord{Unowned: true}); err != nil {
				t.Fatal(err)
			}
			v := r.StartVersion
			old := s.currentEpoch()
			expireNode(t, s)
			successor := make(chan *reservation, 1)
			h.s3.SetPrePut(func(key string) {
				if key != s.manifestKey(v) {
					return
				}
				h.s3.SetPrePut(nil)
				if dead, err := s.confirmFence(ctx, s.node, old, nil); err != nil || !dead {
					t.Error("fence", err)
				}
				if err := s.maintainNode(ctx); err != nil {
					t.Error(err)
				}
				successor <- s.reserveClaim(v)
			})
			acquire := func() error {
				if pending {
					return s.cancelPending(ctx, v, &CancelError{Reason: "lost"})
				}
				_, err := s.claimManifest(ctx, v)
				return err
			}
			err := acquire()
			if !errors.Is(err, ErrLeaseLost) || owns(s, v) {
				t.Fatalf("stale completion installed: %v", err)
			}
			var op *reservation
			select {
			case op = <-successor:
			default:
				t.Fatal("claim did not reach CAS")
			}
			if op == nil || op.registration <= old {
				t.Fatal("successor not reserved")
			}
			m := mustManifest(t, s, v)
			if m.OwnerEpoch != old || manifestTerminal(m) {
				t.Fatal("old claim settled or changed epoch")
			}
			got, err := s.claimIf(ctx, op, v, "", nil, false)
			if err != nil || got.OwnerEpoch != op.registration {
				t.Fatal("successor lost its reservation", err)
			}
			if _, err := s.claimManifest(ctx, v); !errors.Is(err, errClaimLost) {
				t.Fatal("duplicate claim", err)
			}
		})
	}
}

func TestEpochRestartAndLegacyCompatibility(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := t.Context()
	old := h.registered("fixed")
	old.cfg.EpochOnly = true
	previous := startRun(t, old, "previous")
	newer := h.registered("fixed")
	newer.cfg.EpochOnly = true
	current := startRun(t, newer, "current")
	if _, err := old.claimManifest(ctx, current.StartVersion); !errors.Is(err, errClaimLost) {
		t.Fatal("older process took newer lease", err)
	}
	if _, err := newer.claimManifest(ctx, previous.StartVersion); err != nil {
		t.Fatal("could not recover predecessor", err)
	}
	// Model the pre-upgrade self-claim arm. This is why sharing IDs
	// across releases is unsafe even with the reserved expiry.
	v := current.StartVersion
	legacyMayClaim := func(m *fsmv1.RunManifest, node string) bool {
		return !manifestTerminal(m) && (m.OwnerNode == "" || m.OwnerNode == node || m.LeaseExpiry < time.Now().UnixMilli())
	}
	m := mustManifest(t, newer, v)
	if legacyMayClaim(m, "other") || !legacyMayClaim(m, newer.node) {
		t.Fatal("legacy claim predicate changed")
	}
	if _, err := newer.casManifest(ctx, v, func(m *fsmv1.RunManifest) error {
		m.LeaseEpoch++
		m.LeaseExpiry = newer.nextExpiry()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := appendComplete(newer, current); !errors.Is(err, ErrLeaseLost) || owns(newer, v) {
		t.Fatal("legacy takeover did not fence writer", err)
	}
}

func TestRegistrationSurvivesSingleRecordLoss(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := t.Context()
	first := h.registered("fixed")
	if err := first.deleteObject(ctx, first.key("nodes-epoch")); err != nil {
		t.Fatal(err)
	}
	second := h.registered("fixed")
	if second.currentEpoch() <= first.currentEpoch() {
		t.Fatal("counter loss reused epoch")
	}
	if err := second.deleteObject(ctx, second.nodeKey(second.node)); err != nil {
		t.Fatal(err)
	}
	third := h.registered("fixed")
	if third.currentEpoch() <= second.currentEpoch() {
		t.Fatal("record loss reused epoch")
	}
	h.s3.LostPuts = 1
	fourth := h.registered("fixed")
	if fourth.currentEpoch() <= third.currentEpoch()+1 {
		t.Fatal("assumed ownership of an ambiguous counter write")
	}
}
