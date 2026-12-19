package fsm

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/oklog/ulid/v2"
)

type runner interface {
	// Run reports whether fn ran or was accepted for asynchronous execution.
	Run(ctx context.Context, logger *slog.Logger, ack chan struct{}, fn func()) bool
}

type waitFunc func(context.Context, *slog.Logger) bool

func (wait waitFunc) Run(ctx context.Context, logger *slog.Logger, ack chan struct{}, fn func()) bool {
	close(ack)
	if !wait(ctx, logger) {
		return false
	}
	fn()
	return true
}

func (m *Manager) admissionClosed() <-chan struct{} {
	s, ok := m.store.(admissionController)
	if !ok {
		return nil
	}
	return s.admissionClosed()
}

// queueGated reports whether a run passes through a queue's shared, cluster-wide capacity limit: a
// queue is set and neither a delay nor a run-after dependency takes precedence over it. It is the
// single home for the precedence runnerFromOpts encodes as switch order; admissionControlled and
// admissionQueue (objstore_store.go) classify their own representation of a run through it.
func queueGated(queue string, delayed, hasRunAfter bool) bool {
	return queue != "" && !delayed && !hasRunAfter
}

// admissionControlled reports whether a run to be started would execute through a queue's shared
// capacity limit, from its start options.
func admissionControlled(opts *startOptions) bool {
	return queueGated(opts.queue, !opts.until.IsZero(), opts.runAfter.Compare(ulid.ULID{}) != 0)
}

func runnerFromOpts(opts *startOptions, m *Manager) runner {
	switch {
	case !opts.until.IsZero():
		return delayedRunner(opts.until, m.admissionClosed())
	case opts.runAfter.Compare(ulid.ULID{}) != 0:
		return m.runAfter(opts.runAfter)
	case opts.queue != "":
		if _, ok := m.store.(runClaimer); ok {
			// Object backend: the queue's cluster-wide capacity was already enforced when the claim
			// loop admitted this run, so it executes directly. The in-process queuedRunner would
			// re-limit per node (the N×size bug) — it is bolt-only.
			return defaultRunner()
		}
		q, ok := m.runners[opts.queue]
		if !ok {
			m.logger.Warn("queue not found, using default runner", "queue", opts.queue)
			return defaultRunner()
		}
		return q
	default:
		return defaultRunner()
	}
}

func defaultRunner() runner {
	return waitFunc(func(context.Context, *slog.Logger) bool { return true })
}

func delayedRunner(delayUntil time.Time, closed <-chan struct{}) waitFunc {
	return func(ctx context.Context, logger *slog.Logger) bool {
		delay := time.Until(delayUntil)
		logger.DebugContext(ctx, "delaying start", "delay", delay)
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
			return true
		case <-closed:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

func (m *Manager) waitForDependency(ctx context.Context, after ulid.ULID) error {
	closed := m.admissionClosed()
	if closed == nil {
		return m.Wait(ctx, after)
	}
	// Cancel in-flight storage reads as well as the wait between polls.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-closed:
			cancel()
		case <-ctx.Done():
		}
	}()
	return m.Wait(ctx, after)
}

func (m *Manager) runAfter(after ulid.ULID) waitFunc {
	return func(ctx context.Context, logger *slog.Logger) bool {
		switch err := m.waitForDependency(ctx, after); {
		case errors.Is(err, context.Canceled):
			logger.InfoContext(ctx, "context canceled, fsm shutting down")
			return false
		case errors.Is(err, ErrFsmNotFound):
			logger.WarnContext(ctx, "FSM not found, immediately starting", "run_after_version", after.String())
		case err != nil:
			logger.ErrorContext(ctx, "failed to wait for FSM to complete, immediately starting", "error", err)
		}
		return true
	}
}

type queuedRunner struct {
	name string

	inflight, size int

	queue chan queueItem

	queued []func()
}

type queueItem struct {
	fn func()

	ack chan struct{}
}

// occupancy logs a queue state change with the runner's current load.
func (r *queuedRunner) occupancy(logger *slog.Logger, msg string) {
	logger.Debug(msg, "inflight", r.inflight, "queued", len(r.queued))
}

func (r *queuedRunner) Run(ctx context.Context, logger *slog.Logger, ack chan struct{}, fn func()) bool {
	item := queueItem{
		fn: func() {
			logger.DebugContext(ctx, "running queued function")
			fn()
		},
		ack: ack,
	}
	r.queue <- item
	<-item.ack
	return true
}

// run drives the queue. Its logger already carries the queue's name and size.
func (r *queuedRunner) run(quit <-chan struct{}, logger *slog.Logger) {
	logger.Info("started")

	done := make(chan struct{}, r.size)
	for {
		select {
		case <-quit:
			logger.Info("exiting")
			return
		case <-done:
			r.inflight--
			r.occupancy(logger, "done")
			switch len(r.queued) {
			case 0:
				continue
			default:
				f := r.queued[0]
				r.queued = r.queued[1:]
				r.inflight++
				r.occupancy(logger, "executing")
				go func() {
					f()
					done <- struct{}{}
				}()
			}
		case item := <-r.queue:
			switch {
			case r.inflight >= r.size:
				r.queued = append(r.queued, item.fn)
				r.occupancy(logger, "queued")
			default:
				r.inflight++
				r.occupancy(logger, "executing")
				go func() {
					item.fn()
					done <- struct{}{}
				}()
			}
			close(item.ack)
		}
	}
}
