package fsm

import (
	"context"
	"errors"
	"strings"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

func TestReview124AbortWithFinishKey(t *testing.T) {
	h := newNodeHarness(t)
	s := h.peer
	run := dueRun(t, s, "compact", 0)
	v := run.StartVersion
	if result, err := visit(s, markerOf(t, s, v)); err != nil || result != archiveCompacted {
		t.Fatalf("archive: %v %v", result, err)
	}
	m := mustManifest(t, s, v)
	if len(m.GetEndEventKey()) == 0 {
		t.Fatal("no FINISH")
	}
	m.Status = fsmv1.RunState_RUN_STATE_ABORTED
	m.AbortCause = fsmv1.StartAbortCause_START_ABORT_CAUSE_READER
	_, etag, err := s.getObject(context.Background(), s.manifestKey(v))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.putIfMatch(context.Background(), s.manifestKey(v), objectOf(t, m), etag); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := s.History(ctx, v); err != nil {
		t.Fatal(err)
	}
	if err := h.self.WaitRun(ctx, v); !errors.Is(err, errManifestUnusable) {
		t.Errorf("History confirms completion, Wait returned %v", err)
	}
}

func TestReview125StartReason(t *testing.T) {
	run := oldRun(t, "aborted")
	record := abortRecordOf(run)
	record.AbortCause = fsmv1.StartAbortCause_START_ABORT_CAUSE_STARTER
	record.Error = "internal storage detail"
	for _, err := range []error{&startAborted{record: record}, &StartUnknownError{Version: run.StartVersion, Err: errors.New(record.Error)}} {
		if got := startError(err); strings.Contains(got.Error(), record.Error) {
			t.Errorf("Start RPC returned %v", got)
		}
	}
}
