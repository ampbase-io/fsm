package fsm

import (
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
)

// A manually stepped node has no ticker racing the fault injection.
func (h *leaseHarness) manualNode(id string) *objectStore {
	return &objectStore{cfg: &ObjectStorageConfig{Bucket: h.s3.Bucket()}, client: h.s3.Client(), logger: slog.Default(), node: id, instruments: testInstruments(h.t), leases: map[ulid.ULID]lease{}, finishes: map[ulid.ULID]runFinish{}, bus: busOrNoop(nil)}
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
