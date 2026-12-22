package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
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

// checkQueueKeysFit refuses a configured queue whose roster storage would not take: no node could
// admit a run to it.
func (s *objectStore) checkQueueKeysFit() error {
	for name := range s.queues {
		if n := len(s.queueKey(name)); n > maxKeyBytes {
			return fmt.Errorf("queue %q needs a %d-byte object key and storage's limit is %d", name, n, maxKeyBytes)
		}
	}
	return nil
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
	// Never written so: it would parse as a queue with no room and nobody admitted.
	if len(body) == 0 {
		return nil, "", fmt.Errorf("queue %s is empty", name)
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

// admission is what a roster made of a run that asked to be admitted.
type admission int

const (
	admissionFull     admission = iota // no room, or no roster this node can seed
	admissionOccupied                  // another admission of the run is still on the roster
	admissionGranted
)

// admitQueued admits the run token reserves to the queue, if there is room. It is called from the
// claim path only after the run's manifest passed the claimable check, so this node is the run's
// legitimate taker. Admission always gates against the roster's stored capacity, so a node that
// lacks the queue in its own config still honors the cluster limit once a configured node has
// seeded the roster; if no roster exists yet and this node cannot seed one, the run is not
// admitted and stays pending for a configured node rather than running ungated (casQueue).
//
// Its identity is recorded on token before the roster is written, so an admission whose answer was
// lost can still be given back.
func (s *objectStore) admitQueued(ctx context.Context, name string, token *acquisition) (admission, error) {
	return s.admit(ctx, name, token.version, s.mintAdmission(token), func() error { return nil })
}

// admit CAS-adds an entry with identity id for version iff there is room and no entry for the run,
// reclaiming the stale ones it passes. An entry with id is an earlier attempt of this very
// admission. Any other, a peer's or an earlier acquisition's of this node, is not this one's to
// use: it goes when its holder removes it, or stale. may is asked on every attempt.
func (s *objectStore) admit(ctx context.Context, name string, version ulid.ULID, id []byte, may func() error) (admission, error) {
	verdict := admissionFull
	roster, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		// casQueue re-runs this on every CAS retry, against a freshly read roster, so the verdict
		// is recomputed from scratch: an attempt that appended a job and then lost the write must
		// not leave the run admitted when the retry finds the race winner holding the last slot.
		verdict = admissionFull
		if err := may(); err != nil {
			return err
		}

		if findAdmission(q, id) != nil {
			verdict = admissionGranted
			return errQueueNoChange
		}
		changed := s.reclaimStaleJobs(q)
		switch {
		case findJob(q, version) != nil:
			verdict = admissionOccupied
		case len(q.GetJobs()) < int(q.GetCapacity()):
			q.Jobs = append(q.Jobs, &fsmv1.QueueJob{
				RunVersion: versionBytes(version),
				OwnerNode:  s.node,
				Heartbeat:  time.Now().UnixMilli(),
				Admission:  id,
			})
			verdict = admissionGranted
			return nil
		}
		// Not admitted: persist only a reclamation, if any.
		if !changed {
			return errQueueNoChange
		}
		return nil
	})
	if roster == nil {
		// None, and none this node can seed: an attempt before it went was refused.
		return admissionFull, err
	}
	return verdict, err
}

// mintAdmission records a new admission identity on token and returns it.
func (s *objectStore) mintAdmission(token *acquisition) []byte {
	id := versionBytes(ulid.Make())
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	token.admission = id
	return id
}

// admissionOf returns the identity token was last given, or nil when it has no admission.
func (s *objectStore) admissionOf(token *acquisition) []byte {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return token.admission
}

// heldAdmissions is the identities of the admissions this node's leases have.
func (s *objectStore) heldAdmissions() map[string]struct{} {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	held := map[string]struct{}{}
	for _, l := range s.leases {
		if l.state.held() && l.token.admission != nil {
			held[string(l.token.admission)] = struct{}{}
		}
	}
	return held
}

// dropAdmission forgets id once it is known to be on no roster, unless token has a later one.
func (s *objectStore) dropAdmission(token *acquisition, id []byte) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if bytes.Equal(token.admission, id) {
		token.admission = nil
	}
}

// releaseQueued removes the roster entry of token's admission, freeing its slot. It goes by the
// admission's identity, so whenever it lands it touches no other acquisition's entry, this node's
// next one included. A token with no admission, or whose entry is gone, has nothing to free.
func (s *objectStore) releaseQueued(ctx context.Context, name string, token *acquisition) error {
	if token == nil {
		return nil
	}
	return s.leaveQueue(ctx, name, []*acquisition{token})
}

// leaveQueues removes the roster entries that went with tokens, one CAS per queue, so a run this
// node gives up at shutdown is admitted elsewhere at once instead of once its entry is stale.
func (s *objectStore) leaveQueues(ctx context.Context, tokens []*acquisition) {
	for name, tokens := range byQueue(slices.Values(tokens)) {
		if err := s.leaveQueue(ctx, name, tokens); err != nil {
			s.logger.ErrorContext(ctx, "failed to leave queue roster", "error", err, "queue", name)
		}
	}
}

func (s *objectStore) leaveQueue(ctx context.Context, name string, tokens []*acquisition) error {
	ids := map[*acquisition][]byte{}
	for _, token := range tokens {
		if id := s.admissionOf(token); id != nil {
			ids[token] = id
		}
	}
	if len(ids) == 0 {
		return nil
	}
	removed, err := s.removeAdmissions(ctx, name, slices.Collect(maps.Values(ids)))
	if err != nil {
		return err
	}
	// One that was not there is kept: the write that adds it may be in flight (readmit), and the
	// run's goroutine asks once more as it returns (leaveLost).
	for token, id := range ids {
		if _, gone := removed[string(id)]; gone {
			s.dropAdmission(token, id)
		}
	}
	return nil
}

// removeAdmissions takes the entries of the admissions named by ids off the roster, and returns the
// identities of those that were on it.
func (s *objectStore) removeAdmissions(ctx context.Context, name string, ids [][]byte) (map[string]struct{}, error) {
	removed := map[string]struct{}{}
	_, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		clear(removed)
		q.Jobs = slices.DeleteFunc(q.Jobs, func(job *fsmv1.QueueJob) bool {
			named := slices.ContainsFunc(ids, func(id []byte) bool { return bytes.Equal(job.GetAdmission(), id) })
			if named {
				removed[string(job.GetAdmission())] = struct{}{}
			}
			return named
		})
		if len(removed) == 0 {
			return errQueueNoChange
		}
		return nil
	})
	return removed, err
}

// heartbeatQueues renews the admissions of the runs this node holds, one CAS per queue, and asks
// again for those it finds gone: reclaimed as stale while this node was paused or cut off. A run
// goes on without one, over the queue's capacity, rather than stop for it.
func (s *objectStore) heartbeatQueues(ctx context.Context) {
	if s.begin() != nil {
		return
	}
	defer s.end()
	held := byQueue(maps.Values(s.snapshotOwned()))
	renewed := make(map[string][]*acquisition, len(held))
	for name, tokens := range held {
		switch err := s.renewAdmissions(ctx, name, tokens); {
		case err == nil:
			renewed[name] = tokens
		case !errors.Is(err, context.Canceled):
			s.logger.ErrorContext(ctx, "failed to heartbeat queue roster", "error", err, "queue", name)
		}
	}
	// Every queue is renewed before any run is admitted again, which takes requests for each run
	// and could keep another queue's entries waiting until they are stale.
	s.readmitAll(ctx, renewed)
	s.reportUnadmitted(ctx, held)
}

// readmitAll asks for a new admission for each run that has none, until a queue has refused one:
// it would refuse the others too. It starts none once it has taken a heartbeat period, since
// whatever else the caller does each period waits for it, and leaves the rest to the next.
func (s *objectStore) readmitAll(ctx context.Context, byName map[string][]*acquisition) {
	deadline := time.Now().Add(s.cfg.heartbeatPeriod())
	for name, tokens := range byName {
		for _, token := range tokens {
			if s.admissionOf(token) != nil {
				continue
			}
			if ctx.Err() != nil || time.Now().After(deadline) {
				return
			}
			if !s.readmit(ctx, name, token) {
				break
			}
		}
	}
}

// renewAdmissions refreshes the entries of the admissions tokens hold, reclaims the stale ones of
// others, and drops the admissions whose entry is gone. It adds nothing: an entry that is gone
// gave its slot away, and another run may have it.
func (s *objectStore) renewAdmissions(ctx context.Context, name string, tokens []*acquisition) error {
	gone := map[*acquisition][]byte{}
	roster, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		clear(gone)
		now, changed := time.Now().UnixMilli(), s.reclaimStaleJobs(q)
		for _, token := range tokens {
			id := s.admissionOf(token)
			if id == nil || !s.holds(token) {
				continue
			}
			job := findAdmission(q, id)
			if job == nil {
				gone[token] = id
				continue
			}
			job.Heartbeat, changed = now, true
		}
		if !changed {
			return errQueueNoChange
		}
		return nil
	})
	if err != nil {
		return err
	}
	if roster == nil {
		// There is no roster, and none this node can seed: nothing on it is anyone's.
		for _, token := range tokens {
			if id := s.admissionOf(token); id != nil {
				gone[token] = id
			}
		}
	}
	for token, id := range gone {
		s.dropAdmission(token, id)
		s.instruments.admissionLost(ctx, name)
		s.logger.WarnContext(ctx, "queue admission of an executing run is gone, asking for another", versionAttr(token.version), "queue", name)
	}
	return nil
}

// readmit asks for a new admission for a run this node holds and has none for. The run may be
// finishing meanwhile, and its FINISH removes the entry of whatever identity is recorded: so the
// lease is asked for on every attempt of the write, which the identity is recorded before, and once
// more after it. The last is for a FINISH that read the roster before this entry was on it, found
// nothing to remove and wrote nothing, which leaves this write to land on the roster it read. The
// entry then goes when the run's goroutine returns, or here if it has.
// It reports false when the queue had no room.
func (s *objectStore) readmit(ctx context.Context, name string, token *acquisition) bool {
	manifest, _, err := s.getManifest(ctx, token.version)
	switch {
	case err != nil:
		s.logger.ErrorContext(ctx, "failed to read a run to admit again", "error", err, versionAttr(token.version), "queue", name)
		return true
	case manifestTerminal(manifest):
		return true
	}
	if err := s.checkFence(manifest, token); err != nil {
		// The run's next write is refused as well, and may be long in coming.
		s.reportOwnership(ctx, err)
		return true
	}
	id := s.mintAdmission(token)
	verdict, err := s.admit(ctx, name, token.version, id, func() error {
		if !s.holds(token) {
			return ErrLeaseLost
		}
		return nil
	})
	if !s.holds(token) {
		if s.executing(token) {
			// The run may be at work yet, and keeps the slot until its goroutine returns, which
			// gives it back (leaveLost).
			return true
		}
		// The write may have landed whatever became of it, and the goroutine asked before it did. So
		// the entry is removed here, on a context a shutdown does not end.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseReleaseTimeout)
		defer cancel()
		if _, err := s.removeAdmissions(ctx, name, [][]byte{id}); err != nil {
			s.logger.ErrorContext(ctx, "failed to release queue slot", "error", err, versionAttr(token.version), "queue", name)
		}
		return true
	}
	switch {
	case err != nil:
		// Unanswered: the identity stays, and the next heartbeat finds its entry or does not.
		s.logger.ErrorContext(ctx, "failed to admit an executing run again", "error", err, versionAttr(token.version), "queue", name)
		return true
	case verdict == admissionGranted:
		s.logger.InfoContext(ctx, "executing run admitted to its queue again", versionAttr(token.version), "queue", name)
		return true
	case verdict == admissionFull:
		s.instruments.readmissionRefused(ctx, name)
	}
	s.dropAdmission(token, id)
	return verdict != admissionFull
}

// reportUnadmitted records how many of the runs held have no admission, for each queue, and a last
// zero for a queue that had some and has no run here now.
func (s *objectStore) reportUnadmitted(ctx context.Context, held map[string][]*acquisition) {
	counts := map[string]int{}
	for name, tokens := range held {
		counts[name] = 0
		for _, token := range tokens {
			if s.holds(token) && s.admissionOf(token) == nil {
				counts[name]++
			}
		}
	}

	s.leaseMu.Lock()
	for name := range s.unadmitted {
		if _, reported := counts[name]; !reported {
			counts[name] = 0
		}
	}
	s.unadmitted = map[string]struct{}{}
	for name, n := range counts {
		if n > 0 {
			s.unadmitted[name] = struct{}{}
		}
	}
	s.leaseMu.Unlock()

	for name, n := range counts {
		s.instruments.queueUnadmitted(ctx, name, n)
	}
}

// reclaimStaleJobs drops roster entries whose heartbeat is older than the lease timeout — the slots
// of nodes that died or lost the run — and reports whether any were removed. Staleness uses the
// lease timeout so a job and its owner's registration expire together on a crash. An entry of a run
// this node holds is never one of them: late is not lost while nobody else has reclaimed it, and a
// claim pass that outlasts the timeout must not admit another run in its place.
//
// Staleness is a local-clock liveness heuristic, as a node's expiry is, and nothing fences the
// holder of a reclaimed slot: it finds out at its next heartbeat. So a node whose clock runs far ahead
// of a peer — or a peer paused longer than the lease timeout — can reclaim a still-live slot and
// admit another run, briefly exceeding capacity. Capacity is therefore a soft limit under clock
// skew, the same trade-off the RFC accepts for lease takeover (correctness of run *state* still
// rests on the epoch CAS; only the concurrency count is heuristic).
func (s *objectStore) reclaimStaleJobs(q *fsmv1.QueueFile) bool {
	cutoff := time.Now().Add(-s.cfg.leaseTimeout()).UnixMilli()
	mine := s.heldAdmissions()
	kept := q.Jobs[:0]
	removed := false
	for _, job := range q.Jobs {
		if _, held := mine[string(job.GetAdmission())]; job.GetHeartbeat() < cutoff && !held {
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

// findAdmission returns the entry of the admission named id, or nil.
func findAdmission(q *fsmv1.QueueFile, id []byte) *fsmv1.QueueJob {
	for _, job := range q.GetJobs() {
		if bytes.Equal(job.GetAdmission(), id) {
			return job
		}
	}
	return nil
}

// versionBytes is the text encoding of a run version, matching how run versions are stored in
// manifests (RunManifest.run_version) and lock bodies.
func versionBytes(version ulid.ULID) []byte {
	b, _ := version.MarshalText() // a valid ULID never fails to marshal
	return b
}
