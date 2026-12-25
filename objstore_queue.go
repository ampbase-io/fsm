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
// An entry that is in the way goes if its owner is dead and has had its drain time (vacated). An owner
// the pass has yet to judge is judged between two attempts, since a mutator sends no request.
//
// The admission's identity is recorded on token before the roster is written, so one whose answer was
// lost can still be given back. The manifest is not asked again here: the claim that follows asks it,
// and gives the admission back if the run is no longer to be had.
func (s *objectStore) admitQueued(ctx context.Context, name string, token *acquisition, seen verdicts) (admission, error) {
	id := versionBytes(ulid.Make())
	for {
		// Every round judges an owner the pass has no verdict on, so this ends.
		verdict, unjudged, err := s.admit(ctx, name, token, id, seen)
		if err != nil || len(unjudged) == 0 {
			return verdict, err
		}
		died := false
		for _, o := range unjudged {
			s.judge(ctx, o, seen)
			died = died || seen[o] != nil
		}
		if !died {
			return verdict, nil
		}
	}
}

// admit CAS-adds an entry for token's run under the identity id iff there is room and no entry for the
// run, dropping the vacated ones it passes. An entry named id is an earlier attempt of this very
// admission. Any other, a peer's or an earlier acquisition's of this node, is not this one's to use.
//
// With a run not admitted come the owners of the entries in its way that seen has no verdict on.
func (s *objectStore) admit(ctx context.Context, name string, token *acquisition, id []byte, seen verdicts) (admission, []owner, error) {
	verdict, unjudged := admissionUnknown, []owner(nil)
	roster, err := s.casQueue(ctx, name, func(q *fsmv1.QueueFile) error {
		// casQueue re-runs this on every CAS retry, against a freshly read roster, so the verdict
		// is recomputed from scratch: an attempt that appended a job and then lost the write must
		// not leave the run admitted when the retry finds the race winner holding the last slot.
		verdict, unjudged = admissionUnknown, nil
		if findAdmission(q, id) != nil {
			verdict = admissionGranted
			return errQueueNoChange
		}
		// An attempt before this one was refused, or its entry would be here.
		s.dropAdmission(token, id)

		s.dropVacated(q, token.registration, seen)
		switch occupant := findJob(q, token.version); {
		case occupant != nil:
			verdict, unjudged = admissionOccupied, s.unjudged([]*fsmv1.QueueJob{occupant}, seen)
		case len(q.GetJobs()) >= int(q.GetCapacity()):
			verdict, unjudged = admissionFull, s.unjudged(q.GetJobs(), seen)
		default:
			if !s.recordAdmission(token, id) {
				return ErrLeaseLost
			}
			q.Jobs = append(q.Jobs, &fsmv1.QueueJob{
				RunVersion: versionBytes(token.version),
				OwnerNode:  s.node,
				OwnerEpoch: token.registration.epoch,
				Drain:      s.drainTimeout.Milliseconds(),
				Admission:  id,
			})
			verdict = admissionGranted
			return nil
		}
		// Not admitted. What was dropped is dropped again by whoever is admitted.
		return errQueueNoChange
	})
	if err == nil && roster == nil {
		// None, and none this node can seed: an attempt before it went was refused.
		return admissionFull, nil, nil
	}
	return verdict, unjudged, err
}

// slotOwner is the registration a roster entry names.
func slotOwner(job *fsmv1.QueueJob) owner {
	return owner{node: job.GetOwnerNode(), epoch: job.GetOwnerEpoch()}
}

// vacated reports whether an entry's run can have no handler left at work in its slot, going by the
// record that is its owner's death. A later epoch is at once: a node registers again only when the runs
// admitted under its last registration have returned or had their time (draining), and after a crash has
// none. A fenced node may have runs that are still returning: it stopped them a tenth of a lease before
// the expiry it wrote, and they have drain past that.
func vacated(job *fsmv1.QueueJob, death *fsmv1.NodeLiveness, now time.Time) bool {
	switch epoch := death.GetEpoch(); {
	case epoch > job.GetOwnerEpoch():
		return true
	case epoch == job.GetOwnerEpoch() && death.GetFenced():
		return now.UnixMilli() > death.GetExpiry()+job.GetDrain()
	}
	return false
}

// dropVacated takes off the roster the entries known to be vacated. One of this node's own, admitted
// under an earlier registration than reg, needs no verdict: reg's existence is its death. One under reg
// is never dropped here: whoever gave its run up removes it (releaseQueued).
func (s *objectStore) dropVacated(q *fsmv1.QueueFile, reg *registration, seen verdicts) {
	now := time.Now()
	q.Jobs = slices.DeleteFunc(q.Jobs, func(job *fsmv1.QueueJob) bool {
		if o := slotOwner(job); o.node == s.node {
			return o.epoch > 0 && o.epoch < reg.epoch
		}
		return vacated(job, seen[slotOwner(job)], now)
	})
}

// unjudged lists the owners of jobs that seen has no verdict on. This node needs none on itself; an
// entry that names no registration is judged for the report of it.
func (s *objectStore) unjudged(jobs []*fsmv1.QueueJob, seen verdicts) []owner {
	var owners []owner
	for _, job := range jobs {
		o := slotOwner(job)
		if _, judged := seen[o]; judged || (o.node == s.node && o.epoch > 0) || slices.Contains(owners, o) {
			continue
		}
		owners = append(owners, o)
	}
	return owners
}

// recordAdmission notes id on token before the write that adds its entry is sent. It refuses an
// acquisition that has given its slot up: whoever ended it found no admission to give back.
func (s *objectStore) recordAdmission(token *acquisition, id []byte) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if !s.hasSlot(token) {
		return false
	}
	token.admission = id
	return true
}

// admissionOf returns the identity recorded on token, or nil when it has no admission.
func (s *objectStore) admissionOf(token *acquisition) []byte {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return token.admission
}

// dropAdmission forgets id once no entry of it is on the roster or can still land there, unless token
// has a later one.
func (s *objectStore) dropAdmission(token *acquisition, id []byte) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if bytes.Equal(token.admission, id) {
		token.admission = nil
	}
}

// releaseQueued removes the roster entry of token's admission, freeing its slot. It goes by the
// admission's identity, so whenever it lands it touches no other acquisition's entry, this node's
// next one included. A token with no admission has nothing to free.
//
// While this node's registration stands nobody else may remove the entry, so every path that gives a
// slot back comes through here, and a removal storage did not answer is sent again (leaveLater).
func (s *objectStore) releaseQueued(ctx context.Context, name string, token *acquisition) error {
	if token == nil {
		return nil
	}
	err := s.leaveQueue(ctx, name, []*acquisition{token})
	if err != nil {
		s.leaveLater(name, token, s.releasePace())
	}
	return err
}

// leaveLater sends a failed removal again until it is answered, on a timer and not in a loop, as
// freeSlot does. It ends with the registration the entry names, and with the store: peers can then
// tell that the entry is over.
func (s *objectStore) leaveLater(name string, token *acquisition, pace backoff.BackOff) {
	time.AfterFunc(pace.NextBackOff(), func() {
		if s.begin() != nil {
			return
		}
		defer s.end()
		if s.currentRegistration() != token.registration {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
		defer cancel()
		if err := s.leaveQueue(ctx, name, []*acquisition{token}); err != nil {
			s.logger.ErrorContext(ctx, "failed to release queue slot, trying again later", "error", err, versionAttr(token.version), "queue", name)
			s.leaveLater(name, token, pace)
		}
	})
}

// leaveQueues removes the roster entries that went with tokens, one CAS per queue, so a run this
// node gives up at shutdown is admitted elsewhere at once, with nobody having to judge this node.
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
	// up on by this node, and this one has it refused.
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
