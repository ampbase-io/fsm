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
//
// Every write raises the roster's revision. An ETag may be a hash of the body, and a queue that
// drains would otherwise come back to the ETag it had, letting a write its sender gave up on land.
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
		default:
			// Known whatever becomes of a write, which may not be needed or not be answered.
			s.instruments.queueDepth(ctx, name, len(queue.GetJobs()))
		}

		switch mErr := mutate(queue); {
		case errors.Is(mErr, errQueueNoChange):
			result = queue
			return nil
		case mErr != nil:
			return backoff.Permanent(mErr)
		}

		queue.Revision++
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
	admissionUnknown  admission = iota // the roster was not read, or the run may not be admitted
	admissionFull                      // no room, or no roster this node can seed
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
// lost can still be given back. The manifest is not asked again here: the claim that follows asks it,
// and gives the admission back if the run is no longer to be had.
func (s *objectStore) admitQueued(ctx context.Context, name string, token *acquisition) (admission, error) {
	return s.admit(ctx, name, token, func() error { return nil })
}

// admit CAS-adds an entry for token's run iff there is room and no entry for the run, reclaiming the
// stale ones it passes. An entry with the identity it mints is an earlier attempt of this very
// admission. Any other, a peer's or an earlier acquisition's of this node, is not this one's to
// use: it goes when its holder removes it, or stale.
//
// may is asked on every attempt that would add the entry, after the roster was read, so whatever
// changes the roster once may has answered has the write refused.
//
// With an error, the verdict is what the roster read gave before the request that failed: a refusal
// stands, and an admission is one whose write may or may not have landed.
func (s *objectStore) admit(ctx context.Context, name string, token *acquisition, may func() error) (admission, error) {
	id := versionBytes(ulid.Make())
	verdict := admissionUnknown
	roster, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		// casQueue re-runs this on every CAS retry, against a freshly read roster, so the verdict
		// is recomputed from scratch: an attempt that appended a job and then lost the write must
		// not leave the run admitted when the retry finds the race winner holding the last slot.
		verdict = admissionUnknown
		if findAdmission(q, id) != nil {
			verdict = admissionGranted
			return errQueueNoChange
		}
		// An attempt before this one was refused, or its entry would be here.
		s.dropAdmission(token, id)

		changed := s.reclaimStaleJobs(q)
		switch {
		case findJob(q, token.version) != nil:
			verdict = admissionOccupied
		case len(q.GetJobs()) >= int(q.GetCapacity()):
			verdict = admissionFull
		default:
			if err := may(); err != nil {
				return err
			}
			if !s.recordAdmission(token, id) {
				return ErrLeaseLost
			}
			q.Jobs = append(q.Jobs, &fsmv1.QueueJob{
				RunVersion: versionBytes(token.version),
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
	switch {
	case err != nil:
		return verdict, err
	case roster == nil:
		// None, and none this node can seed: an attempt before it went was refused.
		return admissionFull, nil
	case verdict == admissionGranted:
		s.confirmAdmission(token, id)
	}
	return verdict, nil
}

// recordAdmission notes id on token before the write that adds its entry is sent. It refuses an
// acquisition that has given its slot up: whoever ended it found no admission to give back.
func (s *objectStore) recordAdmission(token *acquisition, id []byte) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if !s.hasSlot(token) {
		return false
	}
	token.admission, token.admitted = id, false
	return true
}

// confirmAdmission notes that id's entry is on the roster, unless token has given it up since.
func (s *objectStore) confirmAdmission(token *acquisition, id []byte) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if bytes.Equal(token.admission, id) {
		token.admitted = true
	}
}

// admissionOf returns the identity recorded on token, or nil when it has no admission.
func (s *objectStore) admissionOf(token *acquisition) []byte {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return token.admission
}

// admittedTo reports whether token's entry has been seen on its queue's roster, and not gone since.
func (s *objectStore) admittedTo(token *acquisition) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return token.admitted
}

// holdsEntry reports whether a roster entry is that of a lease this node holds.
func (s *objectStore) holdsEntry(job *fsmv1.QueueJob) bool {
	version, err := ulid.Parse(string(job.GetRunVersion()))
	if err != nil {
		return false
	}
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	l := s.leases[version]
	return l.state.held() && l.token.admission != nil && bytes.Equal(l.token.admission, job.GetAdmission())
}

// loseAdmission notes that id's entry is gone from the roster, and reports whether that ended an
// admission the run had. The identity stays: until the roster is next written, a write that would
// add the entry may be on its way.
func (s *objectStore) loseAdmission(token *acquisition, id []byte) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if !bytes.Equal(token.admission, id) || !token.admitted {
		return false
	}
	token.admitted = false
	return true
}

// dropAdmission forgets id once no entry of it is on the roster or can still land there, unless token
// has a later one.
func (s *objectStore) dropAdmission(token *acquisition, id []byte) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if bytes.Equal(token.admission, id) {
		token.admission, token.admitted = nil, false
	}
}

// releaseQueued removes the roster entry of token's admission, freeing its slot. It goes by the
// admission's identity, so whenever it lands it touches no other acquisition's entry, this node's
// next one included. A token with no admission has nothing to free.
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
	named := slices.Collect(maps.Values(ids))
	// Written even with none of them there: the write that adds one may still be on its way, given
	// up on by this node or sent by a readmit, and this one has it refused.
	_, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		q.Jobs = slices.DeleteFunc(q.Jobs, func(job *fsmv1.QueueJob) bool {
			return slices.ContainsFunc(named, func(id []byte) bool { return bytes.Equal(job.GetAdmission(), id) })
		})
		return nil
	})
	if err != nil {
		return err
	}
	for token, id := range ids {
		s.dropAdmission(token, id)
	}
	return nil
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
			if s.admissionOf(token) != nil || !s.holds(token) {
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
// gave its slot away, and another run may have it. One that is gone may also have yet to land, sent
// by a readmit that got no answer, so finding one gone is written too, which has it refused. What the
// roster read said is noted even if that write fails; only the identity then has to stay.
func (s *objectStore) renewAdmissions(ctx context.Context, name string, tokens []*acquisition) error {
	present, gone := map[*acquisition][]byte{}, map[*acquisition][]byte{}
	roster, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		clear(present)
		clear(gone)
		now, changed := time.Now().UnixMilli(), s.reclaimStaleJobs(q)
		for _, token := range tokens {
			id := s.admissionOf(token)
			if id == nil || !s.holds(token) {
				continue
			}
			job := findAdmission(q, id)
			if job == nil {
				gone[token], changed = id, true
				continue
			}
			present[token] = id
			job.Heartbeat, changed = now, true
		}
		if !changed {
			return errQueueNoChange
		}
		return nil
	})
	if err == nil && roster == nil {
		// There is no roster, and none this node can seed: nothing on it is anyone's.
		for _, token := range tokens {
			if id := s.admissionOf(token); id != nil {
				gone[token] = id
			}
		}
	}
	for token, id := range present {
		s.confirmAdmission(token, id)
	}
	for token, id := range gone {
		if s.loseAdmission(token, id) {
			s.instruments.admissionLost(ctx, name)
			s.logger.WarnContext(ctx, "queue admission of an executing run is gone, asking for another", versionAttr(token.version), "queue", name)
		}
		if err == nil {
			s.dropAdmission(token, id)
		}
	}
	return err
}

// readmit asks for a new admission for a run this node holds and has none for. This node may be the
// last to learn that it holds it no longer, so the run's manifest is asked on every attempt, after
// the roster is read, and the node's own record once the entry may be on the roster. Whoever takes the
// run, or cancels it, has fenced that record first. A takeover the manifest does not show, and that
// changes no roster either, is therefore found there, and the entry is given back: a cancel's, or
// that of a peer whose own admission was reclaimed as stale before it claimed the run. Finding
// the node fenced ends its registration, and with it every lease, not this run's alone
// (checkRegistration).
//
// So an entry added here is that of a run whose owner had not been fenced once it was there. If the
// node is fenced later, or its record cannot be read, the entry goes as that of any lost lease does:
// when this node has learned of it and the run's goroutine has returned, or once stale.
//
// The run may be finishing here meanwhile, and its FINISH gives back whatever identity is recorded,
// writing the roster even if it finds no entry, so this write is refused; and none is recorded once
// the lease is gone. The lease is asked for again after the write, for one lost with no FINISH and
// for a removal that failed: the entry then goes when the run's goroutine returns, or here if it has.
// It reports false when the queue had no room.
func (s *objectStore) readmit(ctx context.Context, name string, token *acquisition) bool {
	verdict, err := s.admit(ctx, name, token, func() error { return s.stillOurs(ctx, token) })
	if verdict == admissionOccupied {
		// Only one that took this run from this node was admitted for it.
		signal(s.renewSoon)
	}
	if s.holds(token) && s.admissionOf(token) != nil && s.checkRegistration(ctx, token.registration) {
		s.leaveUnclaimed(name, token)
		return true
	}
	if !s.holds(token) {
		if s.executing(token) {
			// The run may be at work yet, and keeps the slot until its goroutine returns, which
			// gives it back (leaveLost).
			return true
		}
		// Nothing to do if the goroutine gave the admission back. If that failed the entry may be
		// there, and is removed here.
		s.leaveUnclaimed(name, token)
		return true
	}
	if verdict == admissionFull {
		s.instruments.readmissionRefused(ctx, name)
	}
	switch {
	case errors.Is(err, ErrLeaseLost), errors.Is(err, errRunSettled):
		// The run's next write is refused as well, and may be long in coming.
		return true
	case err != nil:
		// If the write was sent the identity stays, and the next heartbeat finds its entry or does not.
		s.logger.ErrorContext(ctx, "failed to admit an executing run again", "error", err, versionAttr(token.version), "queue", name)
	case verdict == admissionGranted:
		s.logger.InfoContext(ctx, "executing run admitted to its queue again", versionAttr(token.version), "queue", name)
	}
	return verdict != admissionFull
}

// stillOurs reports, as an error when not, whether the run's manifest names token's lease.
func (s *objectStore) stillOurs(ctx context.Context, token *acquisition) error {
	manifest, _, err := s.getManifest(ctx, token.version)
	if err != nil {
		return fmt.Errorf("read the run's manifest: %w", err)
	}
	// Asked first: a run another has finished was taken from this node before that.
	if err := s.checkFence(manifest, token); err != nil {
		s.reportOwnership(ctx, err)
		return err
	}
	if manifestTerminal(manifest) {
		return errRunSettled
	}
	return nil
}

// reportUnadmitted records how many of the runs held are not known to have an
// admission, for each queue, and a last zero for a queue that had some and has no run here now.
func (s *objectStore) reportUnadmitted(ctx context.Context, held map[string][]*acquisition) {
	counts := map[string]int{}
	for name, tokens := range held {
		counts[name] = 0
		for _, token := range tokens {
			if s.holds(token) && !s.admittedTo(token) {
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
// holder of a reclaimed slot: it finds out at its next heartbeat, if it still holds the run. So
// capacity bounds the entries exactly and the handlers executing only loosely. A slot can be reclaimed
// under a handler that is still executing when
//   - its node was paused, cut off from storage, or in a claim pass, for the lease timeout. The node's
//     own record is renewed apart from the rosters, so the node may be alive all the while;
//   - its node lost the lease and the handler has yet to return: only held leases are refreshed;
//   - this node's clock runs ahead of the owner's, or its lease timeout is the shorter: the entry
//     carries the time of its refresh and the reader decides how old is too old.
//
// It is the same trade-off the RFC accepts for lease takeover: correctness of run *state* still rests
// on the epoch CAS, and only the concurrency count is heuristic.
func (s *objectStore) reclaimStaleJobs(q *fsmv1.QueueFile) bool {
	cutoff := time.Now().Add(-s.cfg.leaseTimeout()).UnixMilli()
	kept := q.Jobs[:0]
	removed := false
	for _, job := range q.Jobs {
		if job.GetHeartbeat() < cutoff && !s.holdsEntry(job) {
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
