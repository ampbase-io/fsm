package fsm

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"strings"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// withoutETag delivers a request and loses the ETag of its answer.
func withoutETag(req *http.Request, send sender) (*http.Response, error) {
	resp, err := send(req)
	if err == nil {
		resp.Header.Del("ETag")
	}
	return resp, err
}

// TestNoConditionIsSentWithoutAnETag: every helper that replaces or deletes an object under an ETag refuses
// to when it is given none, and sends nothing: storage might take an empty condition for no condition.
func TestNoConditionIsSentWithoutAnETag(t *testing.T) {
	t.Parallel()
	ctx, body := context.Background(), []byte("new")
	for name, call := range map[string]func(*objectStore, string) error{
		"putConditional": func(s *objectStore, key string) error {
			_, err := s.putConditional(ctx, key, body, ifMatch(""))
			return err
		},
		"replaceObject": func(s *objectStore, key string) error {
			_, err := s.replaceObject(ctx, key, body, "")
			return err
		},
		"putIfMatch":      func(s *objectStore, key string) error { return s.putIfMatch(ctx, key, body, "") },
		"deleteMatching":  func(s *objectStore, key string) error { _, err := s.deleteMatching(ctx, key, ""); return err },
		"deleteUnchanged": func(s *objectStore, key string) error { return s.deleteUnchanged(ctx, key, "") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			key := h.self.key("locks", "guarded")
			if err := h.peer.putIfAbsent(ctx, key, []byte("old")); err != nil {
				t.Fatal(err)
			}
			var err error
			if sent := h.sentBy(func() { err = call(h.self, key) }); len(sent) != 0 {
				t.Errorf("sent %q", sent)
			}
			if !errors.Is(err, errNoETag) || errors.Is(err, errEtagMismatch) {
				t.Errorf("answered %v, want errNoETag", err)
			}
		})
	}
}

// TestNoETagIsNoLeaveToOverwrite: a roster and a node's record are created when none is there, which their
// helpers know by an empty ETag. Over one that is there, and was read without its ETag, that is refused.
func TestNoETagIsNoLeaveToOverwrite(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, call := range map[string]func(*objectStore, string) error{
		"putRoster": func(s *objectStore, key string) error { return s.putRoster(ctx, key, []byte("new"), "") },
		"replace": func(s *objectStore, key string) error {
			_, err := s.replace(ctx, key, &fsmv1.NodeLiveness{}, "")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newNodeHarness(t)
			key := h.self.key("queues", "there")
			if err := h.peer.putIfAbsent(ctx, key, []byte("old")); err != nil {
				t.Fatal(err)
			}
			if err := call(h.self, key); !errors.Is(err, errEtagMismatch) {
				t.Errorf("answered %v, want errEtagMismatch", err)
			}
			if left, _, err := h.peer.getObject(ctx, key); err != nil || string(left) != "old" {
				t.Errorf("the object is %q, %v", left, err)
			}
		})
	}
}

// TestManifestWriteWithNoETag: an owner whose write was acknowledged with no ETag reads the manifest before
// the next one. If that is answered with none either, the write is not sent, the append fails as one that
// storage did not answer does, and a later attempt records the event.
func TestManifestWriteWithNoETag(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "bare")
	run.pending = &pendingAppend{}
	h.next(putRun(run), withoutETag)
	if err := h.self.SetRunning(context.Background(), run); err != nil {
		t.Fatal(err)
	}

	h.next(getRun(run), withoutETag)
	var err error
	sent := h.sentBy(func() { err = appendComplete(h.self, run) })
	if !errors.Is(err, errNoETag) || classifyAppend(err) != appendUnanswered {
		t.Errorf("with no ETag to be had the append returned %v, want errNoETag, to be tried again", err)
	}
	if got := count(sent, putRun(run)); got != 0 || count(sent, getRun(run)) != 1 {
		t.Errorf("sent %q, want one read of the manifest and no write", sent)
	}

	sent = h.sentBy(func() { err = appendComplete(h.self, run) })
	if err != nil {
		t.Fatalf("the next attempt: %v", err)
	}
	if count(sent, getRun(run)) != 1 || count(sent, putRun(run)) != 1 {
		t.Errorf("sent %q, want one read of the manifest and one write", sent)
	}
	if got := mustManifest(t, h.peer, run.StartVersion).GetEventCount(); got != 2 {
		t.Errorf("%d events are counted, want 2", got)
	}
}

// TestRetainedRunKeepsNoManifest: a Run that a caller keeps after it finished, or after its lease was lost,
// does not keep the bytes of its manifest. Not parallel, since it counts the heap.
func TestRetainedRunKeepsNoManifest(t *testing.T) {
	const runs, size = 16, 1 << 20
	for name, end := range map[string]func(*testing.T, *nodeHarness, []Run){
		"finished": func(t *testing.T, h *nodeHarness, kept []Run) {
			for _, run := range kept {
				finishRun(t, h.self, run)
			}
		},
		"lease lost": func(_ *testing.T, h *nodeHarness, _ []Run) { loseRegistration(h.self) },
	} {
		t.Run(name, func(t *testing.T) {
			h := newNodeHarness(t)
			before := heapInUse()
			kept := make([]Run, runs)
			for i := range kept {
				run := benchRun()
				if err := appendStartedWith(h.self, &run, &startRecord{Resource: []byte(strings.Repeat("x", size)), Transitions: []string{"created", "done"}}); err != nil {
					t.Fatal(err)
				}
				// Its goroutine has yet to return when the lease ends, as a finisher's has.
				if !h.self.beginExecution(run.token) {
					t.Fatal("failed to take the slot for the execution")
				}
				kept[i] = run
			}
			end(t, h, kept)
			// The fake holds what it stores in this heap too.
			for _, key := range listed(t, h.peer, h.peer.key("")) {
				h.remove(key)
			}
			if grown := int64(heapInUse()) - int64(before); grown > runs*size/4 {
				t.Errorf("%d kept runs hold %d KiB, want next to nothing of their %d KiB of manifests", runs, grown>>10, runs*size>>10)
			}
			runtime.KeepAlive(kept)
		})
	}
}

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

// TestLateAcknowledgementIsNotRemembered: a write that is acknowledged once the lease is gone leaves
// nothing with the acquisition, which has no write to come.
func TestLateAcknowledgementIsNotRemembered(t *testing.T) {
	t.Parallel()
	h := newNodeHarness(t)
	run := startRun(t, h.self, "late")
	h.next(putRun(run), func(req *http.Request, send sender) (*http.Response, error) {
		resp, err := send(req)
		loseRegistration(h.self)
		return resp, err
	})
	if err := appendComplete(h.self, run); err != nil {
		t.Fatalf("the write that landed: %v", err)
	}
	if manifest, _ := acquisitionFor(run).takeManifest(); manifest != nil {
		t.Error("the manifest is remembered")
	}
}
