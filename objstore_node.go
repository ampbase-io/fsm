package fsm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

var (
	errSuperseded = errors.New("node superseded by another registration")
	errFenced     = errors.New("node fenced")
	errRegressed  = errors.New("missing or regressed liveness record")
)

// Only the renewal goroutine changes this record after startup. Close joins it
// before taking over. The lease table sees only registration, under leaseMu.
type incarnation struct {
	live *fsmv1.NodeLiveness
	etag string
}

func (s *objectStore) nodeKey(node string) string { return s.key("nodes", escapeSegment(node)) }

func (s *objectStore) readNode(ctx context.Context, node string) (incarnation, error) {
	b, tag, err := s.getObject(ctx, s.nodeKey(node))
	if err != nil {
		return incarnation{}, err
	}
	live := new(fsmv1.NodeLiveness)
	if err := proto.Unmarshal(b, live); err != nil {
		return incarnation{}, err
	}
	if tag == "" || live.Epoch <= 0 {
		return incarnation{}, errRegressed
	}
	return incarnation{live, tag}, nil
}

// writeRecord never falls back to an unconditional write. Return the ETag
// so a healthy heartbeat needs only one PUT.
func (s *objectStore) writeRecord(ctx context.Context, key, tag string, msg proto.Message) (string, error) {
	body, err := proto.Marshal(msg)
	if err != nil {
		return "", err
	}
	return s.conditionalETag(ctx, key, body, func(in *s3.PutObjectInput) {
		if tag == "" {
			in.IfNoneMatch = aws.String("*")
			return
		}
		in.IfMatch = aws.String(tag)
	})
}

func (s *objectStore) allocate(ctx context.Context, floor int64) (int64, error) {
	key := s.key("nodes-epoch")
	return backoff.RetryWithData(func() (int64, error) {
		b, tag, err := s.getObject(ctx, key)
		var counter fsmv1.NodeEpoch
		switch {
		case errors.Is(err, ErrFsmNotFound):
		case err != nil:
			return 0, backoff.Permanent(err)
		default:
			if err := proto.Unmarshal(b, &counter); err != nil {
				return 0, backoff.Permanent(err)
			}
		}
		high := max(counter.Last, floor)
		if high == math.MaxInt64 {
			return 0, backoff.Permanent(errors.New("node epoch exhausted"))
		}
		counter.Last = high + 1
		// Even an ambiguous success burns this number. Never infer ownership from a read.
		_, err = s.writeRecord(ctx, key, tag, &counter)
		return counter.Last, err
	}, retryBackoff(ctx, maxManifestCASRetries))
}

func (i incarnation) supersedes(prior *fsmv1.NodeLiveness) bool {
	if prior == nil || i.live == nil {
		return false
	}
	if i.live.Epoch == prior.Epoch {
		return i.live.AttemptId != prior.AttemptId
	}
	return i.live.Epoch > prior.Epoch
}

func (s *objectStore) registerNode(ctx context.Context, prior *fsmv1.NodeLiveness) error {
	return backoff.Retry(func() error {
		floor := prior.GetEpoch()
		old, err := s.readNode(ctx, s.node)
		if err != nil && !errors.Is(err, ErrFsmNotFound) {
			return backoff.Permanent(err)
		}
		if old.supersedes(prior) {
			return backoff.Permanent(errSuperseded)
		}
		epoch, err := s.allocate(ctx, max(floor, old.live.GetEpoch()))
		if err != nil {
			return backoff.Permanent(err)
		}
		live := &fsmv1.NodeLiveness{Epoch: epoch, Expiry: s.nextExpiry(), AttemptId: ulid.Make().String()}
		next, err := s.writeRegistration(ctx, old, live)
		switch {
		case errors.Is(err, errFenced):
			// Our ambiguous write landed and was fenced. Retry from its epoch.
			prior = next.live
			s.inc = next
			return err
		case err != nil:
			return err
		}
		s.inc = next
		s.leaseMu.Lock()
		s.registration = epoch
		s.leaseMu.Unlock()
		return nil
	}, retryBackoff(ctx, maxManifestCASRetries))
}

func (s *objectStore) writeRegistration(ctx context.Context, old incarnation, live *fsmv1.NodeLiveness) (incarnation, error) {
	tag, err := s.writeRecord(ctx, s.nodeKey(s.node), old.etag, live)
	if err == nil {
		return incarnation{live, tag}, nil
	}
	current, readErr := s.readNode(ctx, s.node)
	if readErr != nil {
		return incarnation{}, backoff.Permanent(errors.Join(err, readErr))
	}
	ours := current.live.Epoch == live.Epoch && current.live.AttemptId == live.AttemptId
	switch {
	case ours && current.live.Fenced:
		return current, errFenced
	case ours:
		return current, nil
	case current.live.Epoch > old.live.GetEpoch():
		return incarnation{}, backoff.Permanent(errSuperseded)
	case current.live.Epoch < old.live.GetEpoch(), current.live.AttemptId != old.live.GetAttemptId():
		return incarnation{}, backoff.Permanent(errRegressed)
	default:
		return incarnation{}, err
	}
}

func (s *objectStore) nextExpiry() int64 { return time.Now().Add(s.cfg.leaseTimeout()).UnixMilli() }

func (s *objectStore) renewNode(ctx context.Context) error {
	own := s.inc
	next := proto.Clone(own.live).(*fsmv1.NodeLiveness)
	next.Expiry = s.nextExpiry()
	tag, err := s.writeRecord(ctx, s.nodeKey(s.node), own.etag, next)
	if err == nil {
		s.inc = incarnation{next, tag}
		return nil
	}
	if !isPreconditionFailed(err) {
		return err
	}
	current, err := s.readNode(ctx, s.node)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return errRegressed
	case err != nil:
		return err
	case current.live.Epoch < own.live.Epoch:
		return errRegressed
	case current.supersedes(own.live):
		return errSuperseded
	case current.live.Fenced:
		return errFenced
	default:
		s.inc = current
		return nil
	}
}

func (s *objectStore) invalidate() {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	s.registration = 0
	for v, l := range s.leases {
		if l.execution != nil {
			s.leases[v] = lease{state: leaseUnwinding, execution: l.execution}
			continue
		}
		delete(s.leases, v)
	}
}

func (s *objectStore) maintainNode(ctx context.Context) error {
	if s.currentEpoch() == 0 {
		return s.registerNode(ctx, s.inc.live)
	}
	switch err := s.renewNode(ctx); {
	case errors.Is(err, errSuperseded):
		s.loseRegistration()
		return err
	case errors.Is(err, errRegressed), errors.Is(err, errFenced):
		s.loseRegistration()
		s.logger.WarnContext(ctx, "node registration lost", "error", err)
		return s.registerNode(ctx, s.inc.live)
	default:
		return err
	}
}

func (s *objectStore) loseRegistration() {
	s.invalidate()
	select {
	case s.lost <- struct{}{}:
	default:
	}
}

func (s *objectStore) currentEpoch() int64 {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.registration
}

func (s *objectStore) renewLoop(ctx context.Context) {
	period := s.cfg.heartbeatPeriod()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			attempt, cancel := context.WithTimeout(ctx, min(period, s.cfg.leaseTimeout()))
			err := s.maintainNode(attempt)
			cancel()
			if err != nil && ctx.Err() == nil {
				s.logger.ErrorContext(ctx, "node renewal failed", "error", err)
			}
			if errors.Is(err, errSuperseded) {
				return
			}
		}
	}
}

func (s *objectStore) startNode(ctx context.Context) error {
	initial, cancel := context.WithTimeout(ctx, max(leaseReleaseTimeout, s.cfg.leaseTimeout()))
	defer cancel()
	if err := s.registerNode(initial, nil); err != nil {
		return fmt.Errorf("register node: %w", err)
	}

	bg, stop := context.WithCancel(context.Background())
	admission, cancelAdmission := context.WithCancel(bg)
	s.admissionDone = admission.Done()
	s.cancelAdmission = cancelAdmission
	s.closeOnce = sync.OnceValue(func() error {
		s.stopAccepting()
		stop()
		s.operations.Wait()
		return s.shutdown()
	})
	s.operations.Go(func() { s.renewLoop(bg) })
	if !s.cfg.ArchiveDisabled {
		s.archiveCh = make(chan struct{})
		s.operations.Go(func() { s.archive(bg) })
	}
	return nil
}

// Only this combination selects liveness. Older writers can preserve owner_epoch
// as an unknown field while replacing the sentinel with a real expiry.
const leaseUnderEpoch int64 = math.MaxInt64

func epochHeld(m *fsmv1.RunManifest) bool {
	return m.OwnerNode != "" && m.OwnerEpoch > 0 && m.LeaseExpiry == leaseUnderEpoch
}

// confirmFence uses the same CAS for takeover and shutdown. A timeout or
// conflict alone proves nothing. Re-read before attempting another write.
func (s *objectStore) confirmFence(ctx context.Context, node string, epoch int64, self *incarnation) (bool, error) {
	first := self
	read := func() (incarnation, error) {
		if first == nil {
			return s.readNode(ctx, node)
		}
		first = nil
		return *self, nil
	}
	return backoff.RetryWithData(func() (bool, error) {
		current, err := read()
		if err != nil {
			return false, backoff.Permanent(fmt.Errorf("read liveness of %s at %d: %w", node, epoch, err))
		}
		live := current.live
		switch {
		case live.Epoch < epoch:
			return false, backoff.Permanent(errRegressed)
		case live.Epoch > epoch:
			return true, nil
		case self != nil && live.AttemptId != self.live.AttemptId:
			return false, backoff.Permanent(errSuperseded)
		case live.Fenced:
			return true, nil
		case self == nil && live.Expiry >= time.Now().UnixMilli():
			return false, nil
		}
		fenced := proto.Clone(live).(*fsmv1.NodeLiveness)
		fenced.Fenced = true
		switch _, err := s.writeRecord(ctx, s.nodeKey(node), current.etag, fenced); {
		case err == nil:
			return true, nil
		case hasHTTPStatus(err, 403):
			return false, backoff.Permanent(err)
		default:
			return false, err
		}
	}, retryBackoff(ctx, maxManifestCASRetries))
}

func (s *objectStore) mayTake(ctx context.Context, m *fsmv1.RunManifest, registration int64) bool {
	if manifestTerminal(m) || registration == 0 {
		return false
	}
	if !epochHeld(m) {
		return s.claimable(m, time.Now())
	}
	if m.OwnerNode == s.node && m.OwnerEpoch == registration {
		return true
	}
	dead, err := s.confirmFence(ctx, m.OwnerNode, m.OwnerEpoch, nil)
	if err != nil {
		s.logger.ErrorContext(ctx, "cannot establish owner death", "node", m.OwnerNode, "epoch", m.OwnerEpoch, "error", err)
	}
	return dead
}

func (s *objectStore) countEpochRuns(ctx context.Context) (int, error) {
	keys, err := s.listKeys(ctx, s.runsPrefix())
	if err != nil {
		return 0, err
	}
	count := 0
	for _, key := range keys {
		v, err := versionFromKey(key)
		if err != nil {
			return 0, err
		}
		run, _, err := s.getManifest(ctx, v)
		if err != nil {
			return 0, err
		}
		if !manifestTerminal(run) && run.LeaseExpiry == leaseUnderEpoch {
			count++
		}
	}
	return count, nil
}
