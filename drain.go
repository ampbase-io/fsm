package fsm

import (
	"context"
	"log/slog"
	"time"
)

// defaultDrainTimeout is Config.DrainTimeout's default.
const defaultDrainTimeout = 10 * time.Second

// watchDrain reports a queued run that is stopped, by a shutdown or a lost lease, and has not
// returned DrainTimeout later (Config.DrainTimeout). runCtx is what a stop ends; an operator's cancel
// does not end it, since the run's finalizers go on after one. The run calls returned as it returns.
func (m *Manager) watchDrain(runCtx context.Context, logger *slog.Logger, run Run) (returned func()) {
	done := make(chan struct{})
	unlink := context.AfterFunc(runCtx, func() { m.awaitReturn(runCtx, logger, run, done) })
	return func() {
		unlink()
		close(done)
	}
}

// awaitReturn follows a stopped run until it has returned, and reports it once if that is late.
func (m *Manager) awaitReturn(runCtx context.Context, logger *slog.Logger, run Run, done <-chan struct{}) {
	stoppedAt := time.Now()
	due := time.NewTimer(m.drainTimeout)
	defer due.Stop()
	select {
	case <-done:
		return
	case <-due.C:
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
