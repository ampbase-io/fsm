package fsm

import (
	"testing"
	"time"
)

func TestPartialClaimPass(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.store("worker", time.Minute)
	r := startRun(t, s, "partial")
	s.releaseLeases(t.Context())
	h.s3.SetFailList(s.lockPrefix("zzz"))
	claims, err := s.claimRuns(t.Context(), []fsmKey{deployKey, {typeName: "zzz"}})
	if err == nil || len(claims) != 1 || claims[0].resource.version != r.StartVersion {
		t.Fatalf("claims=%v error=%v", claims, err)
	}
}
