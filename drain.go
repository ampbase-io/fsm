package fsm

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
)

// defaultDrainTimeout is Config.DrainTimeout's default.
const defaultDrainTimeout = 10 * time.Second

// drain is what the report of a stopped run asks of it. The run's request carries it, and no context does:
// an initializer may replace the run's.
type drain struct {
	// finalized is set while the run's finalizers have returned: nothing but the library's own
	// writes is left, and a stop can be that of the lease the run's own FINISH ended.
	finalized atomic.Bool
}

// setFinalized records whether the run's finalizers have returned. A request that no run loop drives has
// no drain.
func (d *drain) setFinalized(finalized bool) {
	if d != nil {
		d.finalized.Store(finalized)
	}
}

// watchDrain reports a queued run that is stopped, by a shutdown or a lost lease, and has not
// returned DrainTimeout later (Config.DrainTimeout). runCtx is what a stop ends; an operator's cancel
// does not end it, since the run's finalizers go on after one. The run calls returned as it returns.
func (m *Manager) watchDrain(runCtx context.Context, logger *slog.Logger, run Run, d *drain) (returned func()) {
	done := make(chan struct{})
	unlink := context.AfterFunc(runCtx, func() { m.awaitReturn(runCtx, logger, run, d, done) })
	return func() {
		unlink()
		close(done)
	}
}

// awaitReturn follows a stopped run until it has returned, and reports it once if that is late.
func (m *Manager) awaitReturn(runCtx context.Context, logger *slog.Logger, run Run, d *drain, done <-chan struct{}) {
	stoppedAt := time.Now()
	due := time.NewTimer(m.drainTimeout)
	defer due.Stop()
	select {
	case <-done:
		return
	case <-due.C:
	}
	if d.finalized.Load() {
		return
	}

	ctx := context.WithoutCancel(runCtx)
	logger = logger.With("queue", run.Queue)
	logger.ErrorContext(ctx, "queued run has not returned since it was stopped",
		"error", context.Cause(runCtx), "drain_timeout", m.drainTimeout)
	m.instruments.runOverran(ctx, run)

	<-done
	m.instruments.overrunReturned(ctx, run)
	logger.InfoContext(ctx, "overrun run returned", "after", time.Since(stoppedAt))
}
