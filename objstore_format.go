package fsm

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cenkalti/backoff/v4"
)

// refuseNewerFormat is an error when an object exists at format under the store's prefix. Versions
// after v0.1 keep their format record there and store runs in a layout this one would corrupt.
// v0.1 never writes the key.
//
// Whatever storage answers as that object refuses, and its body is not read: one this version
// cannot make sense of is no evidence that there is no record. A read that failed, for want of
// permission too, is no evidence either way. It is tried again until the deadline, which is the
// check's own because New has no context of its caller's. Then it is logged and the store starts,
// as v0.1.0 does: a storage outage at start-up is no new way for New to fail.
func (s *objectStore) refuseNewerFormat(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, leaseReleaseTimeout)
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
		s.logger.WarnContext(ctx, "cannot tell whether a version after v0.1 uses this prefix, starting without knowing", "key", key, "error", cause)
		return nil
	}
	if held {
		return fmt.Errorf("object storage prefix %s/%s holds an object at %s, where versions after v0.1 keep their format record: v0.1 cannot run on such a store; upgrade this worker, or use another prefix", s.cfg.Bucket, s.key(""), key)
	}
	return nil
}

// objectExists asks storage once whether it holds an object at key, without reading it. The SDK's
// own retries are off: they would wait inside the caller's, long enough to reach its deadline and
// report that in place of what storage answered.
func (s *objectStore) objectExists(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.cfg.Bucket, Key: &key}, leaderRouted, sdkRetriesOff)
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

func sdkRetriesOff(o *s3.Options) { o.Retryer = aws.NopRetryer{} }
