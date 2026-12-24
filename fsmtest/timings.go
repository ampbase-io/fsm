package fsmtest

import (
	"testing"
	"time"

	"github.com/ampbase-io/fsm"
)

// AsymmetricTimings gives the first manager a Backend creates a lapsing lease (a heartbeat of
// ownerHeartbeat against a lease of half that, at most a second, and no claim loop) and every later
// manager aggressive claim timings, so a second manager takes over the first's runs. The first has
// to start its run within its lease: at 2s or more it has the whole second. time.Hour never renews
// the lease at all. A later manager has a lease that a slow machine does not cost it. Pass it to
// NewObjectBackend through WithObjectConfig.
func AsymmetricTimings(ownerHeartbeat time.Duration) func(*fsm.ObjectStorageConfig) {
	nodes := 0
	return func(cfg *fsm.ObjectStorageConfig) {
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

// Eventually fails the test unless cond becomes true within d, polling every few milliseconds.
func Eventually(t testing.TB, d time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}
