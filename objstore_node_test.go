package fsm

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

// A manually stepped node has no ticker racing the fault injection.
func (h *leaseHarness) manualNode(id string) *objectStore {
	ctx, cancel := context.WithCancel(h.t.Context())
	h.t.Cleanup(cancel)
	return &objectStore{
		admissionDone:   ctx.Done(),
		cancelAdmission: cancel,
		cfg:             ObjectStorageConfig{Bucket: h.s3.Bucket()},
		client:          h.s3.Client(),
		logger:          slog.Default(),
		node:            id,
		instruments:     testInstruments(h.t),
		leases:          map[ulid.ULID]lease{},
		finishes:        map[ulid.ULID]runFinish{},
		bus:             busOrNoop(nil),
	}
}

func TestRegistrationAttemptAcrossReset(t *testing.T) {
	h := newLeaseHarness(t)
	a, b := h.manualNode("same"), h.manualNode("same")
	ctx := t.Context()
	ready, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	h.s3.SetPrePut(func(key string) {
		if key == a.nodeKey(a.node) {
			h.s3.SetPrePut(nil)
			close(ready)
			<-resume
		}
	})
	result := make(chan error, 1)
	go func() { result <- a.registerNode(ctx, nil) }()
	within(t, ready, 5*time.Second, "first candidate")
	if err := b.deleteObject(ctx, b.key("nodes-epoch")); err != nil {
		t.Fatal(err)
	}
	h.s3.SetPrePut(func(key string) {
		if key == b.nodeKey(b.node) {
			h.s3.SetPrePut(nil)
			h.s3.LostPuts = 1
		}
	})
	if err := b.registerNode(ctx, nil); err != nil {
		t.Fatal(err)
	}
	unblock()
	if err := <-result; !errors.Is(err, errSuperseded) || a.currentEpoch() != 0 {
		t.Fatalf("another attempt accepted candidate: %v", err)
	}
	if b.currentEpoch() != 1 || b.inc.live.AttemptId == "" {
		t.Fatal("expected counter reuse and an identified winner")
	}
	id := b.inc.live.AttemptId
	if err := b.renewNode(ctx); err != nil {
		t.Fatal(err)
	}
	live, err := b.readNode(ctx, b.node)
	if err != nil || live.live.AttemptId != id {
		t.Fatal("renewal changed attempt", err)
	}
}

func TestInvalidationDuringStart(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.manualNode("node")
	ctx := t.Context()
	if err := s.registerNode(ctx, nil); err != nil {
		t.Fatal(err)
	}
	r := Run{ID: "crossed", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	h.s3.SetPrePut(func(k string) {
		if k != s.manifestKey(r.StartVersion) {
			return
		}
		h.s3.SetPrePut(nil)
		s.invalidate()
	})
	if err := appendStarted(s, r); !errors.Is(err, ErrLeaseLost) || owns(s, r.StartVersion) {
		t.Fatalf("start installed after loss: %v", err)
	}
}

func TestFencedAndSuperseded(t *testing.T) {
	h := newLeaseHarness(t)
	a, b := h.manualNode("shared"), h.manualNode("shared")
	ctx := t.Context()
	if err := a.registerNode(ctx, nil); err != nil {
		t.Fatal(err)
	}
	old := a.currentEpoch()
	r := startRun(t, a, "old")
	live, err := b.readNode(ctx, b.node)
	if err != nil {
		t.Fatal(err)
	}
	live.live.Fenced = true
	if _, err := b.writeRecord(ctx, b.nodeKey(b.node), live.etag, live.live); err != nil {
		t.Fatal(err)
	}
	if err := a.maintainNode(ctx); err != nil || a.currentEpoch() <= old || owns(a, r.StartVersion) {
		t.Fatalf("failed recovery: %v", err)
	}
	if err := b.registerNode(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.maintainNode(ctx); !errors.Is(err, errSuperseded) || a.currentEpoch() != 0 {
		t.Fatalf("did not stand down: %v", err)
	}
	if a.reserveClaim(ulid.Make()) != nil {
		t.Fatal("superseded node reserved")
	}
}

func (h *leaseHarness) registered(id string) *objectStore {
	s := h.manualNode(id)
	if err := s.registerNode(h.t.Context(), nil); err != nil {
		h.t.Fatal(err)
	}
	return s
}

func seedEpoch(t *testing.T, s *objectStore, id string) Run {
	t.Helper()
	r := startRun(t, s, id)
	if _, err := s.casManifest(t.Context(), r.StartVersion, func(m *fsmv1.RunManifest) error { m.LeaseExpiry = leaseUnderEpoch; return nil }); err != nil {
		t.Fatal(err)
	}
	return r
}

func expireNode(t *testing.T, s *objectStore) {
	t.Helper()
	s.inc.live.Expiry = 1
	tag, err := s.writeRecord(t.Context(), s.nodeKey(s.node), s.inc.etag, s.inc.live)
	if err != nil {
		t.Fatal(err)
	}
	s.inc.etag = tag
}

func TestMixedTakeover(t *testing.T) {
	h := newLeaseHarness(t)
	a, b := h.registered("a"), h.registered("b")
	r := seedEpoch(t, a, "mixed")
	ctx, v := t.Context(), r.StartVersion
	m := &Manager{store: b}
	if n, err := m.CountEpochRuns(ctx); err != nil || n != 1 {
		t.Fatal("unregistered run missed", n, err)
	}
	if _, err := b.claimManifest(ctx, v); !errors.Is(err, errClaimLost) {
		t.Fatal("live owner stolen", err)
	}
	expireNode(t, a)
	h.s3.SetPrePut(func(key string) {
		if key == a.nodeKey(a.node) {
			h.s3.SetPrePut(nil)
			if err := a.renewNode(ctx); err != nil {
				t.Error(err)
			}
		}
	})
	if _, err := b.claimManifest(ctx, v); !errors.Is(err, errClaimLost) {
		t.Fatal("renewal lost to stale fence", err)
	}
	expireNode(t, a)
	got, err := b.claimManifest(ctx, v)
	if err != nil || epochHeld(got) || got.OwnerEpoch != b.currentEpoch() || got.LeaseEpoch != 2 {
		t.Fatal("legacy takeover", got, err)
	}
	dead, err := a.readNode(ctx, a.node)
	if err != nil || !dead.live.Fenced || dead.live.AttemptId != a.inc.live.AttemptId {
		t.Fatal("owner not fenced", err)
	}
	if err := a.renewNode(ctx); !errors.Is(err, errFenced) {
		t.Fatal("renewed through fence", err)
	}
	if err := appendComplete(a, r); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("stale writer", err)
	}
	if n, err := m.CountEpochRuns(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	b.releaseLeases(ctx)
	if got := mustManifest(t, b, v); got.OwnerNode != "" || got.OwnerEpoch != 0 || got.LeaseExpiry != 0 {
		t.Fatal("partial release")
	}
}

func TestClaimVerdictDoesNotCrossFormats(t *testing.T) {
	h := newLeaseHarness(t)
	a, b := h.registered("a"), h.registered("b")
	v := seedEpoch(t, a, "change").StartVersion
	expireNode(t, a)
	h.s3.SetPrePut(func(key string) {
		if key == b.manifestKey(v) {
			h.s3.SetPrePut(nil)
			_, err := a.casManifest(t.Context(), v, func(m *fsmv1.RunManifest) error {
				m.LeaseExpiry = 1
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		}
	})
	if _, err := b.claimManifest(t.Context(), v); !errors.Is(err, errClaimLost) {
		t.Fatal("reused verdict after format changed", err)
	}
	if _, err := b.claimManifest(t.Context(), v); err != nil {
		t.Fatal("fresh pass", err)
	}
}

func TestNoDeathFromMissingOrRegressedRecord(t *testing.T) {
	h := newLeaseHarness(t)
	a, b := h.registered("a"), h.registered("b")
	v := seedEpoch(t, a, "missing").StartVersion
	ctx := t.Context()
	if _, err := a.casManifest(ctx, v, func(m *fsmv1.RunManifest) error { m.OwnerEpoch++; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := b.claimPending(ctx, v); !errors.Is(err, errClaimLost) {
		t.Fatal("regressed", err)
	}
	if err := a.deleteObject(ctx, a.nodeKey(a.node)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.claimPending(ctx, v); !errors.Is(err, errClaimLost) {
		t.Fatal("missing", err)
	}
}

func TestShutdownFenceAnnouncement(t *testing.T) {
	for _, mode := range []string{"stale", "superseded", "failed"} {
		t.Run(mode, func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.store("owner", time.Minute)
			bus := fake.NewBus()
			s.bus = bus
			ctx := t.Context()
			switch mode {
			case "stale":
				live := s.inc.live
				if _, err := s.writeRecord(ctx, s.nodeKey(s.node), s.inc.etag, live); err != nil {
					t.Fatal(err)
				}
			case "superseded":
				h.registered("owner")
			case "failed":
				h.s3.SetFailPut(s.nodeKey(s.node))
			}
			err := s.Close()
			if again := s.Close(); again != err {
				t.Fatalf("second Close returned %v, first returned %v", again, err)
			}
			switch {
			case mode == "failed" && (err == nil || len(bus.Published()) != 0):
				t.Fatal("announced unconfirmed fence", err)
			case mode == "failed":
				return
			case err != nil:
				t.Fatal(err)
			}
			events := bus.Published()
			if len(events) != 1 || events[0].Subject != subjectPending {
				t.Fatal(events)
			}
			node, err := s.readNode(ctx, s.node)
			if err != nil || node.live.Fenced != (mode == "stale") {
				t.Fatal("wrong incarnation fenced", err)
			}
		})
	}
}

func TestInvalidationDuringExecutionWrite(t *testing.T) {
	for phase, write := range map[string]func(*objectStore, Run) error{
		"dispatch":   func(s *objectStore, r Run) error { return s.SetRunning(t.Context(), r) },
		"transition": appendComplete,
		"finish":     appendFinished,
	} {
		t.Run(phase, func(t *testing.T) {
			h := newLeaseHarness(t)
			s := h.registered("worker")
			r := startRun(t, s, "lost")
			key := s.manifestKey(r.StartVersion)
			h.s3.SetPrePut(func(k string) {
				// Dispatch loses authority while its manifest CAS is in flight.
				// Appends lose authority between the immutable event and manifest.
				if (phase == "dispatch") != (k == key) {
					return
				}
				h.s3.SetPrePut(nil)
				s.invalidate()
			})
			if err := write(s, r); !errors.Is(err, ErrLeaseLost) {
				t.Fatalf("accepted after invalidation: %v", err)
			}
			if phase != "dispatch" && mustManifest(t, s, r.StartVersion).EventCount != 1 {
				t.Fatal("event committed after local loss")
			}
		})
	}
}
