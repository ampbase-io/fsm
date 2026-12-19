package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// The queues/ prefix holds one QueueFile per queue name — the shared, CAS-serialized roster of a
// queue's admitted (in-flight) runs. It is how the object backend enforces a queue's concurrency
// limit across the whole cluster, replacing the in-process queuedRunner the BoltDB backend keeps.
// Admission is integrated into the claim loop (claimEntry, objstore_lease.go): before a node
// leases a queued run's manifest it CAS-admits the run here iff the roster is below capacity; on
// FINISH it CAS-removes. Pending queued runs are not recorded here — they live under locks/ and are
// admitted as slots free.

// errQueueNoChange is returned by a casQueue mutation when the roster already holds the desired
// state, so the CAS write is skipped. It is not surfaced to callers.
var errQueueNoChange = errors.New("queue roster unchanged")

func (s *objectStore) queueKey(name string) string {
	return s.key("queues", escapeSegment(name))
}

// queueCapacity reports the configured capacity for a queue and whether this node knows it. The
// roster object's stored capacity is authoritative once created; this value seeds it on the first
// write and gates admission for a queue this node has no configuration for.
func (s *objectStore) queueCapacity(name string) (int, bool) {
	c, ok := s.queues[name]
	return c, ok
}

// getQueue reads a queue roster with a consistent read, returning it with the ETag to CAS against.
func (s *objectStore) getQueue(ctx context.Context, name string) (*fsmv1.QueueFile, string, error) {
	body, etag, err := s.getObject(ctx, s.queueKey(name))
	if err != nil {
		return nil, "", err
	}
	var q fsmv1.QueueFile
	if err := proto.Unmarshal(body, &q); err != nil {
		return nil, "", fmt.Errorf("unmarshal queue %s: %w", name, err)
	}
	return &q, etag, nil
}

// casQueue applies mutate to the queue roster under a compare-and-swap, creating the object
// (seeded with this node's configured capacity) when absent and retrying on concurrent
// modification, so mutate always observes fresh state. mutate therefore runs once per attempt and
// must derive everything it reports from the roster it is handed, resetting any verdict it carries
// out to the caller rather than accumulating it across attempts. mutate may return
// errQueueNoChange to skip the write when the roster already holds the desired state — leaving a
// not-yet-created roster uncreated. It returns the roster as written (or as read, for a no-op).
func (s *objectStore) casQueue(ctx context.Context, name string, mutate func(*fsmv1.QueueFile) error) (*fsmv1.QueueFile, error) {
	key := s.queueKey(name)
	var result *fsmv1.QueueFile
	op := func() error {
		queue, etag, err := s.getQueue(ctx, name)
		switch {
		case errors.Is(err, ErrFsmNotFound):
			// The roster does not exist yet. Only a node that has the queue configured can seed its
			// authoritative capacity, so an unconfigured node skips here (no write): admitQueued
			// then leaves the run pending for a configured node — rather than admitting ungated and
			// breaking the cluster limit — and release/heartbeat have nothing to do on an absent
			// roster. The empty etag from the miss signals a create to putRoster below.
			capacity, ok := s.queueCapacity(name)
			if !ok {
				return nil
			}
			queue = &fsmv1.QueueFile{Capacity: int32(capacity)}
		case err != nil:
			return backoff.Permanent(err)
		}

		switch mErr := mutate(queue); {
		case errors.Is(mErr, errQueueNoChange):
			result = queue
			return nil
		case mErr != nil:
			return backoff.Permanent(mErr)
		}

		body, err := proto.Marshal(queue)
		if err != nil {
			return backoff.Permanent(fmt.Errorf("marshal queue %s: %w", name, err))
		}

		switch werr := s.putRoster(ctx, key, body, etag); {
		case werr == nil:
			s.instruments.queueCommit(ctx, name)
			s.instruments.queueDepth(ctx, name, len(queue.GetJobs()))
			result = queue
			return nil
		case errors.Is(werr, errEtagMismatch):
			s.instruments.casRetry(ctx, "queue")
			s.logger.DebugContext(ctx, "queue roster changed concurrently, retrying", "queue", name)
			return werr
		default:
			return backoff.Permanent(werr)
		}
	}
	if err := backoff.Retry(op, retryBackoff(ctx, maxManifestCASRetries)); err != nil {
		return nil, err
	}
	return result, nil
}

// putRoster persists the roster body under the right conditional and classifies the result for
// casQueue's retry loop: a new roster (no prior etag) is created with If-None-Match, an existing one
// updated with an If-Match compare-and-swap. A create that loses the race (412) is reported as an
// etag mismatch, so casQueue re-reads and CASes against the winner's roster.
func (s *objectStore) putRoster(ctx context.Context, key string, body []byte, etag string) error {
	if etag != "" {
		return s.putIfMatch(ctx, key, body, etag)
	}
	err := s.putIfAbsent(ctx, key, body)
	if errors.Is(err, errPreconditionFailed) {
		return errEtagMismatch
	}
	return err
}

// A roster has no fencing field. Keep the last acknowledged heartbeat as
// a receipt, and abandon uncertain entries to expiry rather than stealing one.
type admission struct {
	registration int64
	heartbeat    atomic.Int64
}

func (s *objectStore) admit(ctx context.Context, name string, version ulid.ULID, slot *admission) (bool, error) {
	admitted := false
	_, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		// casQueue re-runs this on every CAS retry, against a freshly read roster, so the verdict
		// is recomputed from scratch: an attempt that appended a job and then lost the write must
		// not leave admitted set when the retry finds the race winner holding the last slot.
		admitted = false

		changed := s.reclaimStaleJobs(q)

		switch job := findJob(q, version); {
		case job != nil:
			// Already rostered: admitted if it is ours (idempotent); otherwise a live peer holds
			// the slot and we leave it be.
			admitted = job.GetOwnerNode() == s.node && slot.heartbeat.Load() == job.Heartbeat
		case len(q.GetJobs()) < int(q.GetCapacity()):
			slot.heartbeat.Store(time.Now().UnixMilli())
			q.Jobs = append(q.Jobs, &fsmv1.QueueJob{
				RunVersion: versionBytes(version),
				OwnerNode:  s.node,
				Heartbeat:  slot.heartbeat.Load(),
			})
			admitted = true
			return nil
		}
		// Not admitted (a peer holds it, or the queue is full): persist only a reclamation, if any.
		if !changed {
			return errQueueNoChange
		}
		return nil
	})
	return admitted, err
}

func (s *objectStore) releaseAdmission(ctx context.Context, name string, version ulid.ULID, slot *admission) error {
	if slot == nil {
		return nil
	}
	_, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		job := findJob(q, version)
		if job == nil || job.Heartbeat != slot.heartbeat.Load() || s.currentEpoch() != slot.registration {
			return errQueueNoChange
		}
		if !removeOwnedJob(q, version, s.node) {
			return errQueueNoChange
		}
		return nil
	})
	return err
}

func (s *objectStore) heartbeatQueues(ctx context.Context) {
	for name, slots := range s.ownedByQueue() {
		switch err := s.heartbeatQueue(ctx, name, slots); {
		case errors.Is(err, context.Canceled):
			return
		case err != nil:
			s.logger.ErrorContext(ctx, "failed to heartbeat queue roster", "error", err, "queue", name)
		}
	}
}

// A retry must recheck both the roster and the local lease. Only a
// successful CAS advances the receipts used to release these slots.
func (s *objectStore) heartbeatQueue(ctx context.Context, name string, slots map[ulid.ULID]*admission) error {
	updated := map[*admission]int64{}
	_, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		clear(updated)
		changed := s.reclaimStaleJobs(q)
		for v, slot := range slots {
			job := findJob(q, v)
			if !s.ownsAdmission(v, slot, job) {
				continue
			}
			job.Heartbeat = time.Now().UnixMilli()
			updated[slot] = job.Heartbeat
		}
		if !changed && len(updated) == 0 {
			return errQueueNoChange
		}
		return nil
	})
	if err != nil {
		return err
	}
	for slot, stamp := range updated {
		slot.heartbeat.Store(stamp)
	}
	return nil
}

func (s *objectStore) ownsAdmission(v ulid.ULID, slot *admission, job *fsmv1.QueueJob) bool {
	if slot == nil || job == nil || job.OwnerNode != s.node || job.Heartbeat != slot.heartbeat.Load() {
		return false
	}
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	current := s.leases[v]
	return current.owned() && current.slot == slot
}

// reclaimStaleJobs drops roster entries whose heartbeat is older than the lease timeout — the slots
// of nodes that died or lost the run — and reports whether any were removed. Staleness uses the
// lease timeout so a job and its owner's manifest lease expire together on a crash.
//
// Staleness is a local-clock liveness heuristic, mirroring lease expiry (claimable): a roster slot
// carries no fencing token, unlike the manifest's lease epoch. So a node whose clock runs far ahead
// of a peer — or a peer paused longer than the lease timeout — can reclaim a still-live slot and
// admit another run, briefly exceeding capacity. Capacity is therefore a soft limit under clock
// skew, the same trade-off the RFC accepts for lease takeover (correctness of run *state* still
// rests on the epoch CAS; only the concurrency count is heuristic).
func (s *objectStore) reclaimStaleJobs(q *fsmv1.QueueFile) bool {
	cutoff := time.Now().Add(-s.cfg.leaseTimeout()).UnixMilli()
	kept := q.Jobs[:0]
	removed := false
	for _, job := range q.Jobs {
		if job.GetHeartbeat() < cutoff {
			removed = true
			continue
		}
		kept = append(kept, job)
	}
	q.Jobs = kept
	return removed
}

// findJob returns version's job in the roster, or nil.
func findJob(q *fsmv1.QueueFile, version ulid.ULID) *fsmv1.QueueJob {
	target := versionBytes(version)
	for _, job := range q.GetJobs() {
		if bytes.Equal(job.GetRunVersion(), target) {
			return job
		}
	}
	return nil
}

// removeOwnedJob removes version's job iff it is owned by node, reporting whether it removed one.
func removeOwnedJob(q *fsmv1.QueueFile, version ulid.ULID, node string) bool {
	target := versionBytes(version)
	for i, job := range q.GetJobs() {
		if bytes.Equal(job.GetRunVersion(), target) && job.GetOwnerNode() == node {
			q.Jobs = append(q.Jobs[:i], q.Jobs[i+1:]...)
			return true
		}
	}
	return false
}

// versionBytes is the text encoding of a run version, matching how run versions are stored in
// manifests (RunManifest.run_version) and lock bodies.
func versionBytes(version ulid.ULID) []byte {
	b, _ := version.MarshalText() // a valid ULID never fails to marshal
	return b
}
