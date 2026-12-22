package fsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"google.golang.org/protobuf/proto"
)

// manager is a Manager over the harness' bucket under the given node name.
func (h *leaseHarness) manager(nodeID string, configure func(*ObjectStorageConfig)) *Manager {
	h.t.Helper()

	cfg := &ObjectStorageConfig{
		Bucket:              h.s3.Bucket(),
		Client:              h.s3.Client(),
		WaitPollInterval:    time.Millisecond,
		WaitPollMaxInterval: 10 * time.Millisecond,
	}
	configure(cfg)
	m, err := New(Config{ObjectStorage: cfg, NodeID: nodeID})
	if err != nil {
		h.t.Fatalf("failed to create manager %s: %v", nodeID, err)
	}
	h.t.Cleanup(func() { m.Shutdown(5 * time.Second) })
	return m
}

// claimsFast makes a node claim an unowned run within tens of milliseconds, and never take a
// live owner's: the lease timeout stays long.
func claimsFast(cfg *ObjectStorageConfig) {
	cfg.LeaseTimeout = time.Minute
	cfg.HeartbeatPeriod = time.Hour
	cfg.ClaimInterval = 20 * time.Millisecond
}

// nodeCounts counts calls per node.
type nodeCounts struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *nodeCounts) add(node string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]int{}
	}
	c.n[node]++
	return c.n[node]
}

func (c *nodeCounts) of(node string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[node]
}

// manifestFault refuses one node's first write of a run manifest that match picks, from arm on,
// and lets every other request through. A run's manifest is written by its transitions, its
// node's heartbeat and its release alike, so the write is known by what it says and never by
// being the next one. It is answered 403 in the node's client, where the choice and the refusal
// are one step: a client error, which the SDK's retryer does not send again.
type manifestFault struct {
	match atomic.Pointer[func(*fsmv1.RunManifest) bool]
}

func (f *manifestFault) arm(match func(*fsmv1.RunManifest) bool) { f.match.Store(&match) }

// client is the harness' client with the fault in it.
func (f *manifestFault) client(h *leaseHarness) *s3.Client {
	return s3.New(h.s3.Client().Options(), func(o *s3.Options) {
		o.HTTPClient = smithyhttp.ClientDoFunc(f.do)
	})
}

func (f *manifestFault) do(req *http.Request) (*http.Response, error) {
	manifest, err := putManifest(req)
	if err != nil {
		return nil, err
	}
	match := f.match.Load()
	if manifest == nil || match == nil || !(*match)(manifest) || !f.match.CompareAndSwap(match, nil) {
		return http.DefaultClient.Do(req)
	}
	return forbidden(req), nil
}

// putManifest is the run manifest req writes, or nil when it writes none. req can still be sent.
func putManifest(req *http.Request) (*fsmv1.RunManifest, error) {
	if req.Method != http.MethodPut || path.Base(path.Dir(req.URL.Path)) != "runs" {
		return nil, nil
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	req.Body = io.NopCloser(bytes.NewReader(body))
	manifest := &fsmv1.RunManifest{}
	return manifest, proto.Unmarshal(body, manifest)
}

// recordsHalt matches the manifest write that records a halted transition's CANCEL.
func recordsHalt(m *fsmv1.RunManifest) bool {
	return !manifestTerminal(m) && m.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED
}

// TestUnconfirmedFinishIsFinishedByPeer verifies a run whose FINISH its node could not write is
// finished by a peer at once: the first node runs its finalizers once and does not retry in
// place, the peer runs them and records the run's response, and a waiter on the first node gets
// the peer's outcome.
func TestUnconfirmedFinishIsFinishedByPeer(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	fault := &manifestFault{}
	m1 := h.manager("node-1", func(cfg *ObjectStorageConfig) {
		quietLeases(cfg)
		cfg.Client = fault.client(h)
	})
	m2 := h.manager("node-2", claimsFast)

	var created, finalized nodeCounts
	register := func(m *Manager, node string) Start[orderReq, orderResp] {
		start, _, err := m.Register[orderReq, orderResp]("unconfirmed").
			Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
				created.add(node)
				return NewResponse(&orderResp{Status: "ok"}), nil
			}).
			End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
				if finalized.add(node) == 1 && node == "node-1" {
					fault.arm(manifestTerminal)
				}
			})).
			Build(ctx)
		if err != nil {
			t.Fatalf("failed to build FSM on %s: %v", node, err)
		}
		return start
	}
	start := register(m1, "node-1")
	register(m2, "node-2")

	version, err := start(ctx, "unconfirmed-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m1.Wait(waitCtx, version); err != nil {
		t.Fatalf("Wait on the first node = %v, want the peer's successful outcome", err)
	}

	// A retry in place would come within the finisher's first backoff, 150 ms at most.
	time.Sleep(400 * time.Millisecond)
	if got := finalized.of("node-1"); got != 1 {
		t.Errorf("the first node ran its finalizers %d times, want once", got)
	}
	if got := finalized.of("node-2"); got != 1 {
		t.Errorf("the peer ran the finalizers %d times, want once", got)
	}
	if got := created.of("node-1") + created.of("node-2"); got != 1 {
		t.Errorf("the completed transition ran %d times, want once", got)
	}
	// The first node's slot waits out its retry interval; the run finished meanwhile.
	if got := slot(m1.store.(*objectStore), version); got != leaseReleasing {
		t.Errorf("the first node's slot is %v, want leaseReleasing", got)
	}

	// The peer resumed straight into its finisher, so the response in both came off the manifest.
	const want = `{"Status":"ok"}`
	for _, m := range []*Manager{m1, m2} {
		if result, err := m.RunResult(ctx, version); err != nil || string(result) != want {
			t.Errorf("RunResult = %q, %v; want %q", result, err, want)
		}
		he, err := m.store.History(ctx, version)
		if err != nil {
			t.Fatalf("History: %v", err)
		}
		if got := he.GetLastEvent().GetResponse(); string(got) != want {
			t.Errorf("History's FINISH response = %q, want %q", got, want)
		}
	}
}

// TestUnconfirmedFinishRetriedHere verifies the node that gave a run back claims it again once
// its goroutine has returned and the retry interval has passed, and finishes it: with no peer,
// the run is not stranded.
func TestUnconfirmedFinishRetriedHere(t *testing.T) {
	h := newLeaseHarness(t)
	ctx := context.Background()
	fault := &manifestFault{}
	m := h.manager("node-1", func(cfg *ObjectStorageConfig) {
		cfg.Client = fault.client(h)
		cfg.LeaseTimeout = time.Minute
		cfg.HeartbeatPeriod = 40 * time.Millisecond
		cfg.ClaimInterval = 20 * time.Millisecond
	})

	var (
		created   atomic.Int32
		finalized atomic.Int32
	)
	start, _, err := m.Register[orderReq, orderResp]("retried").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			created.Add(1)
			return nil, nil
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			if finalized.Add(1) != 1 {
				return
			}
			fault.arm(manifestTerminal)
			// A heartbeat writes the manifest between the arming and the FINISH.
			m.store.(*objectStore).extendLeases(ctx)
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "retried-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m.Wait(waitCtx, version); err != nil {
		t.Fatalf("Wait = %v", err)
	}
	if got := finalized.Load(); got != 2 {
		t.Errorf("finalizers ran %d times, want twice: once for each acquisition", got)
	}
	if got := created.Load(); got != 1 {
		t.Errorf("the completed transition ran %d times, want once", got)
	}
	if epoch := mustManifest(t, m.store.(*objectStore), version).GetLeaseEpoch(); epoch < 2 {
		t.Errorf("the run finished at lease epoch %d, want a later acquisition than the first", epoch)
	}
}

// TestWhatRepeatsAfterRelinquish pins what a consumer's code sees run again when a run is given
// back at its FINISH and finished by the next claimant: finalizers always; a completed
// transition never; a halting transition only when its halt was never recorded.
func TestWhatRepeatsAfterRelinquish(t *testing.T) {
	for _, tc := range []struct {
		name string
		// haltRecorded is whether the halting transition's CANCEL reaches the manifest.
		haltRecorded bool
		wantHalting  int
	}{
		{name: "halt recorded", haltRecorded: true, wantHalting: 1},
		{name: "halt not recorded", haltRecorded: false, wantHalting: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLeaseHarness(t)
			ctx := context.Background()
			fault := &manifestFault{}
			m1 := h.manager("node-1", func(cfg *ObjectStorageConfig) {
				quietLeases(cfg)
				cfg.Client = fault.client(h)
			})
			m2 := h.manager("node-2", claimsFast)

			var completing, halting, finalized nodeCounts
			register := func(m *Manager, node string) Start[orderReq, orderResp] {
				start, _, err := m.Register[orderReq, orderResp]("repeats").
					Start("completing", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
						completing.add(node)
						return nil, nil
					}).
					To("halting", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
						halting.add(node)
						if node == "node-1" && !tc.haltRecorded {
							fault.arm(recordsHalt)
						}
						return nil, Abort(errors.New("halted"))
					}).
					End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
						if finalized.add(node) == 1 && node == "node-1" {
							fault.arm(manifestTerminal)
						}
					})).
					Build(ctx)
				if err != nil {
					t.Fatalf("failed to build FSM on %s: %v", node, err)
				}
				return start
			}
			start := register(m1, "node-1")
			register(m2, "node-2")

			version, err := start(ctx, "repeats-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatalf("failed to start FSM: %v", err)
			}
			waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			if err := m2.Wait(waitCtx, version); !isA[*AbortError](err) {
				t.Fatalf("Wait = %v, want the abort", err)
			}
			eventually(t, 5*time.Second, func() bool { return !executing(m1, version) && !executing(m2, version) },
				"the run's goroutines did not return")

			if got := finalized.of("node-1"); got != 1 {
				t.Errorf("the first node ran its finalizers %d times, want once", got)
			}
			if got := finalized.of("node-2"); got != 1 {
				t.Errorf("the next claimant ran the finalizers %d times, want once", got)
			}
			if got := completing.of("node-1") + completing.of("node-2"); got != 1 {
				t.Errorf("the completed transition ran %d times, want once", got)
			}
			if got := halting.of("node-1") + halting.of("node-2"); got != tc.wantHalting {
				t.Errorf("the halting transition ran %d times, want %d", got, tc.wantHalting)
			}
			he, err := m2.store.History(ctx, version)
			if err != nil {
				t.Fatalf("History: %v", err)
			}
			if last := he.GetLastEvent(); last.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_ABORT || last.GetError() != "halted" {
				t.Errorf("the run finished as %v %q, want the abort", last.GetHaltKind(), last.GetError())
			}
		})
	}
}
