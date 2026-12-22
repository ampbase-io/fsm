package fsm

import (
	"context"
	"fmt"
	"time"

	awsretry "github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cenkalti/backoff/v4"
)

// refuseNewerFormat is an error when an object exists at format under the store's prefix, or when
// storage does not say whether one does. Versions after v0.1 keep their format record there and
// store runs in a layout this one would corrupt. v0.1 never writes the key.
//
// Whatever storage answers as that object refuses, and its body is not read: one this version
// cannot make sense of is no evidence that there is no record. A read that failed, for want of
// permission too, is no evidence either way. It is tried again until the deadline, which is the
// check's own because New has no context of its caller's, and then the store does not start. The
// deadline leaves a cold process time to find its credentials and connect.
func (s *objectStore) refuseNewerFormat(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, max(leaseReleaseTimeout, s.cfg.leaseTimeout()))
	defer cancel()

	key := s.key("format")
	var held bool
	var cause error
	op := func() error {
		var err error
		held, err = s.objectExists(ctx, key)
		// An attempt the deadline cut short says less than the failure before it.
		if cause == nil || ctx.Err() == nil {
			cause = err
		}
		return err
	}
	if err := backoff.Retry(op, backoff.WithContext(expBackoff(50*time.Millisecond, time.Second), ctx)); err != nil {
		return fmt.Errorf("cannot tell whether a version after v0.1 uses object storage prefix %s/%s, not starting: read %s: %w", s.cfg.Bucket, s.key(""), key, cause)
	}
	if held {
		return fmt.Errorf("object storage prefix %s/%s holds an object at %s, where versions after v0.1 keep their format record: v0.1 cannot run on such a store; upgrade this worker, or use another prefix", s.cfg.Bucket, s.key(""), key)
	}
	return nil
}

// objectExists asks storage whether it holds an object at key, without reading it.
func (s *objectStore) objectExists(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.cfg.Bucket, Key: &key}, leaderRouted, quickRetries)
	s.instruments.observeStorage(ctx, "get", start, err)
	if isNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	resp.Body.Close()
	return true, nil
}

// quickRetries has the SDK make its attempts at once and leave any wait to the caller's own
// retries: the SDK's waits would reach the caller's deadline and report that in place of what
// storage answered. It keeps all three because the SDK corrects a wrong clock within one call, and
// only by its third attempt. With fewer, such a worker is refused every time and never learns what
// the prefix holds.
func quickRetries(o *s3.Options) {
	o.Retryer = awsretry.NewStandard(func(o *awsretry.StandardOptions) {
		o.MaxAttempts = 3
		o.Backoff = awsretry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
	})
}
