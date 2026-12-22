package fsm

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// refuseNewerFormat is an error when an object exists at format under the store's prefix. Versions
// after v0.1 keep their format record there and store runs in a layout this one would corrupt.
// v0.1 never writes the key.
//
// Whatever storage answers as that object refuses, and its body is not read: one this version
// cannot make sense of is no evidence that there is no record. A read that failed is not evidence
// of one either, so it is logged and the store starts, as v0.1.0 does: a storage outage at start-up
// is no new way for New to fail. The read is bounded, because New has no context of its caller's.
func (s *objectStore) refuseNewerFormat(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, leaseReleaseTimeout)
	defer cancel()

	key := s.key("format")
	start := time.Now()
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.cfg.Bucket, Key: &key}, leaderRouted)
	s.instruments.observeStorage(ctx, "get", start, err)
	switch {
	case err == nil:
		resp.Body.Close()
		return fmt.Errorf("object storage prefix %s/%s holds an object at %s, where versions after v0.1 keep their format record: v0.1 cannot run on such a store; upgrade this worker, or use another prefix", s.cfg.Bucket, s.key(""), key)
	case isNotFound(err):
		return nil
	}
	s.logger.WarnContext(ctx, "cannot tell whether a newer version uses this prefix, starting without knowing", "key", key, "error", err)
	return nil
}
