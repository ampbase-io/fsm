package fsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// ownersWrites is every write an owner makes to its run's manifest.
var ownersWrites = map[string]func(*objectStore, Run) error{
	"start of execution": func(s *objectStore, run Run) error { return s.SetRunning(context.Background(), run) },
	"transition":         appendComplete,
	"finish":             appendFinished,
	"release": func(s *objectStore, run Run) error {
		s.releaseLease(context.Background(), acquisitionFor(run), 0)
		return ErrLeaseLost // it has nobody to tell
	},
}

// TestKnownManifestIsNoFence: a peer takes the run over between two writes of an owner that has yet to
// notice, and so still goes by the manifest it knows. The write is refused, whichever it is, the owner
// learns that it lost the run, and the peer's manifest is as the peer left it.
func TestKnownManifestIsNoFence(t *testing.T) {
	t.Parallel()
	for name, write := range ownersWrites {
		for etags, contentETags := range map[string]bool{"the body's MD5": true, "an etag for every write": false} {
			t.Run(name+"/"+etags, func(t *testing.T) {
				t.Parallel()
				h := newBareHarness(t)
				h.s3.ContentETags = contentETags
				h.peer, h.self = h.store("peer", time.Minute), h.open(nil)
				run := startRun(t, h.self, "taken")

				h.rewriteRun(run.StartVersion, func(m *fsmv1.RunManifest) {
					m.OwnerNode, m.OwnerEpoch, m.LeaseEpoch = "peer", nodeOwner(h.peer).epoch, m.LeaseEpoch+1
				})
				taken := mustManifest(t, h.peer, run.StartVersion)
				if !owns(h.self, run.StartVersion) {
					t.Fatal("the first owner has noticed, so this tests nothing")
				}

				var err error
				sent := h.sentBy(func() { err = write(h.self, run) })
				if !errors.Is(err, ErrLeaseLost) {
					t.Errorf("the write returned %v, want ErrLeaseLost", err)
				}
				if got := count(sent, putRun(run)); got != 1 {
					t.Errorf("%d manifest writes were sent, want the one that is refused", got)
				}
				if left := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(left, taken) {
					t.Errorf("the peer's manifest became %v", left)
				}
				if owns(h.self, run.StartVersion) {
					t.Error("the first owner kept its lease")
				}
			})
		}
	}
}

// TestKnownManifestDecidesNothing: what an owner knows is only ever written over. When it says that there
// is nothing to write, or that the write has no place, storage is asked, for the manifest may have
// changed. Here the run has been finished under another event since.
func TestKnownManifestDecidesNothing(t *testing.T) {
	t.Parallel()
	s := newLeaseHarness(t).store("node-a", time.Minute)
	run := startRun(t, s, "settled")
	if err := s.SetRunning(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	finishElsewhere(t, s, run.StartVersion)
	// The manifest it knows is RUNNING already, and asks for no write.
	if err := s.SetRunning(context.Background(), run); !errors.Is(err, errRunSettled) {
		t.Errorf("SetRunning = %v, want errRunSettled", err)
	}
}

// TestKnownManifestIsForgottenUnanswered: a transition's manifest write is given up on and is still on
// its way when the transition is recorded again. The second attempt reads the manifest, and one of the
// two writes lands: the late one is refused, though an ETag is a hash of the body.
func TestKnownManifestIsForgottenUnanswered(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "late")
	run.pending = &pendingAppend{}
	manifest := h.self.manifestKey(run.StartVersion)

	complete := func(ctx context.Context) error {
		_, err := h.self.Append(ctx, run, &fsmv1.StateEvent{
			Type: fsmv1.EventType_EVENT_TYPE_COMPLETE, Id: run.ID, ResourceType: run.TypeName, Action: run.Action, State: "created",
		})
		return err
	}
	// Taken off its sender, who is told nothing, and delivered below.
	var late *http.Request
	h.next(putRun(run), func(req *http.Request, _ sender) (*http.Response, error) {
		late = copyRequest(t, req)
		return reply(req, unanswered, ""), nil
	})
	if err := complete(context.Background()); err == nil || errors.Is(err, ErrLeaseLost) {
		t.Fatalf("the unanswered write returned %v, want storage's error", err)
	}

	var err error
	sent := h.sentBy(func() { err = complete(context.Background()) })
	if err != nil {
		t.Fatalf("the second attempt: %v", err)
	}
	if got := count(sent, "GET "+manifest); got != 1 {
		t.Errorf("the second attempt read the manifest %d times, want once", got)
	}
	recorded := mustManifest(t, h.peer, run.StartVersion)

	resp, err := h.wire.deliver(late)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusPreconditionFailed {
		t.Errorf("the late write was answered %d, want 412", resp.StatusCode)
	}
	if left := mustManifest(t, h.peer, run.StartVersion); !proto.Equal(left, recorded) || left.GetEventCount() != 2 {
		t.Errorf("the manifest is %v, want the one the second attempt left", left)
	}
	if err := appendFinished(h.self, run); err != nil {
		t.Errorf("the FINISH after it: %v", err)
	}
}

// TestLateWriteThatLandsFirst is the other order: the write that was given up on lands before the second
// attempt, which finds its event recorded and writes nothing.
func TestLateWriteThatLandsFirst(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "landed")
	run.pending = &pendingAppend{}
	h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
		if _, err := send(req); err != nil {
			return nil, err
		}
		return reply(req, unanswered, ""), nil
	})
	if err := appendComplete(h.self, run); err == nil {
		t.Fatal("the unanswered write returned no error")
	}
	var err error
	sent := h.sentBy(func() { err = appendComplete(h.self, run) })
	if err != nil {
		t.Fatalf("the second attempt: %v", err)
	}
	if got := count(sent, putRun(run)); got != 0 {
		t.Errorf("the second attempt wrote the manifest %d times over its own event", got)
	}
	if got := mustManifest(t, h.peer, run.StartVersion).GetEventCount(); got != 2 {
		t.Errorf("%d events are counted, want 2", got)
	}
}

// TestCancelAndSignalLeaveTheManifest: neither a cancel nor a signal writes the manifest, so the next
// write of the run's owner is not refused for one that came since the last.
func TestCancelAndSignalLeaveTheManifest(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "told")
	if err := h.self.SetRunning(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	if _, err := h.peer.requestCancel(context.Background(), run.StartVersion, errors.New("stop")); err != nil {
		t.Fatal(err)
	}
	recordTestSignal(t, h.peer, run, "advance")

	var err error
	sent := h.sentBy(func() { err = appendComplete(h.self, run) })
	if err != nil {
		t.Fatal(err)
	}
	if got := countRequests(sent); got != (requests{puts: 2}) {
		t.Errorf("COMPLETE sent %q, want its event and the manifest", sent)
	}
	cancels, err := h.self.pendingCancellations(context.Background())
	if err != nil || len(cancels) != 1 {
		t.Errorf("the sweep finds %v, %v, want the cancel", cancels, err)
	}
}

// TestKnownLockIsNoAuthority: a finished run deletes its lock without reading it, as long as it is the
// one it took. Any other is read, and dealt with by what it says.
func TestKnownLockIsNoAuthority(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct {
		// becomes is what the lock's key holds by the time of the delete.
		becomes func(h *nodeHarness, run Run) []byte
		reads   int
		gone    bool
		failed  int64
	}{
		"its own": {gone: true},
		"a successor's": {becomes: func(h *nodeHarness, run Run) []byte {
			return mustLockBody(h.t, Run{StartVersion: ulid.Make()})
		}, reads: 1},
		"its own, with another parent": {becomes: func(h *nodeHarness, run Run) []byte {
			return mustLockBody(h.t, Run{StartVersion: run.StartVersion, Parent: ulid.Make()})
		}, reads: 1, gone: true},
		"no lock at all": {becomes: func(*nodeHarness, Run) []byte { return []byte("no lock") }, reads: 1, failed: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			run := startRun(t, h.self, "locked")
			lock := h.self.lockKey(run)
			if tc.becomes != nil {
				h.replace(lock, tc.becomes(h, run))
			}
			var err error
			sent := h.sentBy(func() { err = appendFinished(h.self, run) })
			if err != nil {
				t.Fatal(err)
			}
			if got := count(sent, "GET "+lock); got != tc.reads {
				t.Errorf("the lock was read %d times, want %d", got, tc.reads)
			}
			if _, _, err := h.peer.getObject(ctx, lock); errors.Is(err, ErrFsmNotFound) != tc.gone {
				t.Errorf("the lock is gone: %t, want %t", !tc.gone, tc.gone)
			}
			if tc.failed != 0 {
				if got := counterValue(t, collect(t, h.reader), "fsm.run.cleanup.failures", attrCleanupStep, cleanupLock); got != tc.failed {
					t.Errorf("counted %d failed deletes, want %d", got, tc.failed)
				}
			}
		})
	}
}

func mustLockBody(t *testing.T, run Run) []byte {
	t.Helper()
	body, err := lockBody(run)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// TestHistoryDuringTheArchivePass: History and RunResult answer the same of a finished run before,
// between any two requests of the pass that archives it, and after, and so when the whole pass comes
// between two requests of theirs.
func TestHistoryDuringTheArchivePass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	finished := func(t *testing.T, h *leaseHarness) (Run, *objectStore, *formatWire, *fsmv1.HistoryEvent, []byte) {
		t.Helper()
		s, wire := h.wiredStore("node-a")
		run := startChild(t, s, "read", ulid.Make())
		run.fsmErr = RunErr{Err: halt(Abort(errors.New("boom"))), State: "created"}
		event := finishEvent(run, "done")
		event.Response = []byte("last")
		if _, err := s.Append(ctx, run, event); err != nil {
			t.Fatal(err)
		}
		ageRun(t, s, run.StartVersion, pastRetention)
		history, err := s.History(ctx, run.StartVersion)
		if err != nil {
			t.Fatal(err)
		}
		return run, s, wire, history, event.Response
	}
	check := func(t *testing.T, s *objectStore, run Run, when string, want *fsmv1.HistoryEvent, response []byte) {
		t.Helper()
		if got, err := s.History(ctx, run.StartVersion); err != nil || !proto.Equal(got, want) {
			t.Errorf("%s: History = %v, %v, want %v", when, got, err, want)
		}
		if got, err := s.RunResult(ctx, run.StartVersion); err != nil || !sameResponse(got, response) {
			t.Errorf("%s: RunResult = %q, %v, want %q", when, got, err, response)
		}
	}

	t.Run("a read between two requests of the pass", func(t *testing.T) {
		t.Parallel()
		h := newLeaseHarness(t)
		run, s, wire, want, response := finished(t, h)
		peer := h.store("node-b", time.Minute)
		between := 0
		wire.each(func(name string) {
			between++
			check(t, peer, run, "before "+name, want, response)
		})
		result, err := visit(s, markerOf(t, peer, run.StartVersion))
		wire.each(nil)
		if result != archiveCompacted || between < 10 {
			t.Fatalf("the pass made %q of the run (%v) in %d requests", result, err, between)
		}
		check(t, peer, run, "after the pass", want, response)
	})

	t.Run("the pass between two requests of a read", func(t *testing.T) {
		t.Parallel()
		for before := 1; before <= 3; before++ {
			h := newLeaseHarness(t)
			run, s, wire, want, response := finished(t, h)
			peer := h.store("node-b", time.Minute)
			n := 0
			wire.each(func(string) {
				if n++; n != before {
					return
				}
				if result, err := visit(peer, markerOf(t, peer, run.StartVersion)); result != archiveCompacted {
					t.Errorf("the pass made %q of the run (%v)", result, err)
				}
			})
			got, err := s.History(ctx, run.StartVersion)
			wire.each(nil)
			if err != nil || !proto.Equal(got, want) {
				t.Errorf("archived before request %d: History = %v, %v, want %v", before, got, err, want)
			}
			if n < before {
				t.Errorf("History sent %d requests, so the pass never ran", n)
			}
			check(t, peer, run, "after the pass", want, response)
		}
	})
}

// TestHealthyFinishWritesNoHistory: only a manifest that contradicts the run has its finisher write the
// record, and the FINISH's cleanup then sends nothing for it.
func TestHealthyFinishWritesNoHistory(t *testing.T) {
	t.Parallel()
	for _, queue := range []string{"", "deploys"} {
		h := newNodeHarness(t)
		run := Run{ID: "healthy", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq", Queue: queue, Parent: ulid.Make()}
		if err := appendStarted(h.self, &run); err != nil {
			t.Fatal(err)
		}
		sent := h.sentBy(func() { finishRun(t, h.self, run) })
		for _, request := range sent {
			if strings.Contains(request, "/history/") {
				t.Errorf("queue %q: the finisher sent %s", queue, request)
			}
		}
	}
}

// copyRequest is a request that can be delivered after its sender has gone.
func copyRequest(t *testing.T, req *http.Request) *http.Request {
	t.Helper()
	body, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatal(err)
	}
	copied := req.Clone(context.Background())
	copied.Body = io.NopCloser(bytes.NewReader(body))
	return copied
}
