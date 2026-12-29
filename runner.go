package fsm

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/oklog/ulid/v2"
)

type runner interface {
	Run(ctx context.Context, logger *slog.Logger, ack chan struct{}, fn func())
}

type runnerFn func(ctx context.Context, logger *slog.Logger, fn func())

func (r runnerFn) Run(ctx context.Context, logger *slog.Logger, ack chan struct{}, fn func()) {
	close(ack)
	r(ctx, logger, fn)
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

// takesSlot reports whether a run executes in a slot of its queue. On BoltDB one of a queue this process has
// not configured executes without (runnerFromOpts).
func (m *Manager) takesSlot(opts *startOptions) bool {
	if _, ok := m.store.(runClaimer); ok {
		return admissionControlled(opts)
	}
	_, configured := m.runners[opts.queue]
	return configured && admissionControlled(opts)
}

// runnerFromOpts returns the runner a run executes through, and whether that calls the run at once, with
// nothing to wait for. One switch says both: a Start that dispatches such a run waits for it to be registered
// (runInstance.atOnce), and would wait as long as any other runner does.
func runnerFromOpts(opts *startOptions, m *Manager) (r runner, atOnce bool) {
	switch {
	case !opts.until.IsZero():
		return delayedRunner(opts.until, m.done), false
	case opts.runAfter.Compare(ulid.ULID{}) != 0:
		return runAfter(m, opts.runAfter, m.done), false
	case opts.queue != "":
		if _, ok := m.store.(runClaimer); ok {
			// Object backend: the queue's cluster-wide capacity was already enforced when the claim
			// loop admitted this run, so it executes directly. The in-process queuedRunner would
			// re-limit per node (the N×size bug) — it is bolt-only.
			return defaultRunner(), true
		}
		q, ok := m.runners[opts.queue]
		if !ok {
			m.logger.Warn("queue not found, using default runner", "queue", opts.queue)
			return defaultRunner(), true
		}
		return q, false
	default:
		return defaultRunner(), true
	}
}

func defaultRunner() runner {
	return runnerFn(func(ctx context.Context, logger *slog.Logger, fn func()) {
		fn()
	})
}

// delayedRunner calls fn once delayUntil has come, unless quit closes first.
func delayedRunner(delayUntil time.Time, quit <-chan struct{}) runner {
	return runnerFn(func(ctx context.Context, logger *slog.Logger, fn func()) {
		delay := delayUntil.Sub(time.Now())
		logger.DebugContext(ctx, "delaying start", "delay", delay)
		t := time.NewTimer(delay)
		select {
		case <-t.C:
			fn()
		case <-ctx.Done():
			t.Stop()
		case <-quit:
			t.Stop()
		}
	})
}

type waiter interface {
	Wait(context.Context, ulid.ULID) error
}

// runAfter calls fn once the run it follows has finished, unless quit closes first: that run may be one the
// shutdown stopped, which will not finish here.
func runAfter(w waiter, after ulid.ULID, quit <-chan struct{}) runner {
	return runnerFn(func(ctx context.Context, logger *slog.Logger, fn func()) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			select {
			case <-quit:
				cancel()
			case <-ctx.Done():
			}
		}()

		err := w.Wait(ctx, after)
		switch {
		case errors.Is(err, context.Canceled):
			logger.InfoContext(ctx, "context canceled, fsm shutting down")
			return
		case errors.Is(err, ErrFsmNotFound), errors.Is(err, ErrStartAborted), errors.Is(err, ErrStartExcluded):
			logger.WarnContext(ctx, "FSM not found, immediately starting", "run_after_version", after.String())
		case err != nil:
			logger.ErrorContext(ctx, "failed to wait for FSM to complete, immediately starting", "error", err)
		}
		fn()
	})
}

type queuedRunner struct {
	name string

	inflight, size int

	// quit ends the queue: what executes goes on, and nothing else begins.
	quit <-chan struct{}

	queue chan queueItem

	queued []queueItem
}

type queueItem struct {
	fn func()

	ack chan struct{}

	// over is closed once fn has returned, or will never be called.
	over chan struct{}
}

// occupancy logs a queue state change with the runner's current load.
func (r *queuedRunner) occupancy(logger *slog.Logger, msg string) {
	logger.Debug(msg, "inflight", r.inflight, "queued", len(r.queued))
}

// Run returns once fn has returned, as every runner does, so that whoever waits for the run's goroutine
// waits for its handler. For a run still waiting when the queue stops it returns without calling fn.
func (r *queuedRunner) Run(ctx context.Context, logger *slog.Logger, ack chan struct{}, fn func()) {
	item := queueItem{
		fn: func() {
			logger.DebugContext(ctx, "running queued function")
			fn()
		},
		ack:  ack,
		over: make(chan struct{}),
	}
	select {
	case r.queue <- item:
	case <-r.quit:
		close(ack)
		return
	}
	<-item.over
}

// run drives the queue. Its logger already carries the queue's name and size.
func (r *queuedRunner) run(logger *slog.Logger) {
	logger.Info("started")

	defer func() {
		for _, item := range r.queued {
			close(item.over)
		}
	}()

	done := make(chan struct{}, r.size)
	execute := func(item queueItem) {
		r.inflight++
		r.occupancy(logger, "executing")
		go func() {
			defer close(item.over)
			item.fn()
			done <- struct{}{}
		}()
	}
	for {
		select {
		case <-r.quit:
			logger.Info("exiting")
			return
		case <-done:
			r.inflight--
			r.occupancy(logger, "done")
			// A run stopped by the shutdown gives its slot back, and quit may not have been seen yet.
			if len(r.queued) == 0 || closed(r.quit) {
				continue
			}
			next := r.queued[0]
			r.queued = r.queued[1:]
			execute(next)
		case item := <-r.queue:
			switch {
			case r.inflight >= r.size, closed(r.quit):
				r.queued = append(r.queued, item)
				r.occupancy(logger, "queued")
			default:
				execute(item)
			}
			close(item.ack)
		}
	}
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
