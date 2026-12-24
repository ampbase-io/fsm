package fsm

import (
	"context"
	"strings"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
)

func TestReview124ContradictoryAbort(t *testing.T) {
	h := newNodeHarness(t)
	run := oldRun(t, "abandoned")
	h.abandon(run)
	record := abortRecordOf(run)
	record.Status = fsmv1.RunState_RUN_STATE_PENDING
	h.storeRecord(run, record)
	if got := h.claim(); len(got) != 0 {
		m := mustManifest(t, h.self, run.StartVersion)
		t.Fatalf("claimed an abort with a contradictory status: owner=%q epoch=%d abort=%v start=%q", m.GetOwnerNode(), m.GetLeaseEpoch(), m.GetAbortCause(), m.GetStartEventKey())
	}
}

func TestReview125AbortReason(t *testing.T) {
	h := newNodeHarness(t)
	run := oldRun(t, "aborted")
	record := abortRecordOf(run)
	record.AbortCause = fsmv1.StartAbortCause_START_ABORT_CAUSE_STARTER
	record.Error = "internal storage detail"
	h.storeRecord(run, record)
	admin := &adminServer{m: h.manager("rpc", func(*ObjectStorageConfig) {})}
	ctx := context.Background()
	v := run.StartVersion.String()
	_, cancelErr := admin.Cancel(ctx, connect.NewRequest(&fsmv1.CancelRequest{Version: v}))
	_, signalErr := admin.Signal(ctx, connect.NewRequest(&fsmv1.SignalRequest{Version: v, Name: "test"}))
	for name, err := range map[string]error{"Cancel": cancelErr, "Signal": signalErr} {
		if connect.CodeOf(err) != connect.CodeNotFound || strings.Contains(err.Error(), record.Error) {
			t.Errorf("%s returned %v", name, err)
		}
	}
}
