package fsm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/protobuf/proto"
)

// storageGeneration is the layout this binary reads and writes, and the only one it starts on.
//
// It is a development generation: format 2 is unreleased, and a bucket written part way through
// building it must never pass as a finished one. Every pull request that changes what is stored
// raises it by one, so two builds with different layouts refuse each other's buckets. 2 is
// reserved for the release, which sets it here.
const storageGeneration int32 = 1001

// firstDevelopmentGeneration is where the generations no release runs begin.
const firstDevelopmentGeneration int32 = 1001

// openFormat decides whether this store may run on its prefix, before it starts a goroutine or
// writes anything else. A prefix with a format record is judged by it; an empty one is given a
// record. One that holds objects and no record is refused, whatever the objects are: a prefix with
// something in it is not this store's to initialize, and none is skipped by name.
//
// The record is read here and never again, so a node does not notice one that changes under it.
// Nor can this see a format 1 process that has yet to write: a prefix is safe to initialize only
// if none can write to it, which is the operator's to ensure.
//
// The whole check is bounded, because New has no context of its caller's to end it.
func (s *objectStore) openFormat(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, max(leaseReleaseTimeout, s.cfg.leaseTimeout()))
	defer cancel()

	err := s.readFormat(ctx)
	if !errors.Is(err, ErrFsmNotFound) {
		return err
	}

	switch first, err := s.firstKey(ctx); {
	case err != nil:
		return s.formatUnknown(err)
	case first != "":
		// A peer may have initialized the prefix since the read, and the key be its own. It wrote
		// its record first, so a second read finds it.
		return s.readFormatOr(ctx, s.refuseUnrecorded(first))
	}
	return s.createFormat(ctx)
}

// warnUnreleasedFormat says at every start that a development build's data has no way forward: no
// release reads it, and the migration tool does not convert it.
func (s *objectStore) warnUnreleasedFormat(ctx context.Context) {
	if storageGeneration < firstDevelopmentGeneration {
		return
	}
	s.logger.WarnContext(ctx, "unreleased storage format: no release will read what this version stores", "generation", storageGeneration)
}

// readFormat is nil when the prefix's format record is one this binary runs, and
// ErrFsmNotFound when there is no record.
func (s *objectStore) readFormat(ctx context.Context) error {
	body, _, err := s.getObject(ctx, s.formatKey())
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return ErrFsmNotFound
	case err != nil:
		return s.formatUnknown(err)
	}

	// A body that is no record says nothing about the prefix, neither that it has none nor what it
	// is on. An empty one would parse, as generation 0.
	if len(body) == 0 {
		return s.formatUnknown(errors.New("the format record is empty"))
	}
	var record fsmv1.StorageFormat
	if err := proto.Unmarshal(body, &record); err != nil {
		return s.formatUnknown(fmt.Errorf("the format record cannot be parsed: %w", err))
	}
	switch generation, state := record.GetGeneration(), record.GetState(); {
	case generation != storageGeneration:
		return s.refuseFormat("is generation %d, state %s; this version runs generation %d only", generation, state, storageGeneration)
	case state == fsmv1.StorageFormat_STATE_MIGRATING:
		return s.refuseFormat("is being converted by migration %q; finish the migration before starting workers", record.GetMigration())
	case state != fsmv1.StorageFormat_STATE_ACTIVE:
		return s.refuseFormat("is in state %s; this version runs %s only", state, fsmv1.StorageFormat_STATE_ACTIVE)
	}
	return nil
}

// readFormatOr reads the record again, and answers with absent if there is still none.
func (s *objectStore) readFormatOr(ctx context.Context, absent error) error {
	err := s.readFormat(ctx)
	if errors.Is(err, ErrFsmNotFound) {
		return absent
	}
	return err
}

// createFormat gives an empty prefix its record. A create that did not succeed settles nothing: a
// peer's may have, or a migration's, or this one with its answer lost. The record says which.
func (s *objectStore) createFormat(ctx context.Context) error {
	body, err := proto.Marshal(&fsmv1.StorageFormat{
		Generation: storageGeneration,
		State:      fsmv1.StorageFormat_STATE_ACTIVE,
	})
	if err != nil {
		return fmt.Errorf("marshal format record: %w", err)
	}
	if err := s.putIfAbsent(ctx, s.formatKey(), body); err != nil {
		return s.readFormatOr(ctx, s.formatUnknown(err))
	}

	s.logger.InfoContext(ctx, "initialized storage format", "bucket", s.cfg.Bucket, "prefix", s.key(""), "generation", storageGeneration)
	return nil
}

// firstKey is the first key under the store's prefix, or empty when there is none. The prefix it
// lists ends in a slash, so a neighbour that merely starts with the same letters is not in it.
//
// A page with no key is not the end while it says there are more: a versioned prefix that was
// emptied can answer with pages of nothing but delete markers. The page size is left at storage's
// own for the same reason: a page of one could cost a round trip for each marker. The pages are
// walked here and not by the SDK's paginator, which asks for a repeated page for ever.
func (s *objectStore) firstKey(ctx context.Context) (string, error) {
	prefix := s.key("")
	in := &s3.ListObjectsV2Input{Bucket: &s.cfg.Bucket, Prefix: &prefix}
	for {
		start := time.Now()
		page, err := s.client.ListObjectsV2(ctx, in, leaderRouted)
		s.instruments.observeStorage(ctx, "list", start, err)
		if err != nil {
			return "", fmt.Errorf("list objects with prefix %s: %w", prefix, err)
		}
		if err := s.usablePage(page, prefix); err != nil {
			return "", fmt.Errorf("list objects with prefix %s: unusable answer: %w", prefix, err)
		}
		if len(page.Contents) > 0 {
			return aws.ToString(page.Contents[0].Key), nil
		}
		if !aws.ToBool(page.IsTruncated) {
			return "", nil
		}
		if aws.ToString(page.NextContinuationToken) == aws.ToString(in.ContinuationToken) {
			return "", fmt.Errorf("list objects with prefix %s: unusable answer: it says there are more where it started", prefix)
		}
		in.ContinuationToken = page.NextContinuationToken
	}
}

// usablePage says why an answer cannot be taken as a page of this prefix's listing. The client
// reads any document it is sent with a 200, and an empty body, as a page with no key, and a prefix
// is initialized on that reading: so a page must say how many keys it holds and whether there are
// more, and nothing in it may contradict that or be of another listing. Name and Prefix are held
// to only when present, because not every S3 implementation is known to echo them.
func (s *objectStore) usablePage(page *s3.ListObjectsV2Output, prefix string) error {
	if page.KeyCount == nil || page.IsTruncated == nil {
		return errors.New("it does not say both how many keys it holds and whether there are more")
	}
	if held := len(page.Contents); int(*page.KeyCount) != held || len(page.CommonPrefixes) > 0 {
		return fmt.Errorf("it counts %d keys and holds %d, with %d common prefixes nobody asked for", *page.KeyCount, held, len(page.CommonPrefixes))
	}
	if more, token := *page.IsTruncated, aws.ToString(page.NextContinuationToken); more != (token != "") {
		return fmt.Errorf("it says there are more: %t, and names where they start: %t", more, token != "")
	}
	if name := aws.ToString(page.Name); name != "" && name != s.cfg.Bucket {
		return fmt.Errorf("it is of bucket %q", name)
	}
	if echo := page.Prefix; echo != nil && *echo != prefix {
		return fmt.Errorf("it is of prefix %q", *echo)
	}
	for _, object := range page.Contents {
		if key := aws.ToString(object.Key); !strings.HasPrefix(key, prefix) {
			return fmt.Errorf("it holds key %q", key)
		}
	}
	return nil
}

func (s *objectStore) formatKey() string {
	return s.key("format")
}

// refuseFormat is a permanent refusal: starting again finds the same.
func (s *objectStore) refuseFormat(format string, args ...any) error {
	return fmt.Errorf("%w: %s/%s %w", ErrStorageFormat, s.cfg.Bucket, s.key(""), fmt.Errorf(format, args...))
}

// refuseUnrecorded refuses a prefix that holds objects and no record. The check cannot tell whose
// they are, so it names the first and what they may be.
func (s *objectStore) refuseUnrecorded(first string) error {
	return s.refuseFormat("holds objects (first: %s) and no format record, so this version will not initialize it: "+
		"it may be a v0.1.x or v0.2.0-alpha.0 store, which this version cannot run, or have lost its record, "+
		"or hold what something else left there, such as storageprobe's control objects (%s) or a console's folder marker (%s)",
		first, s.key("fsm-probe", ""), s.key(""))
}

// formatUnknown is a check that got no usable answer from storage, which says nothing about the
// prefix.
func (s *objectStore) formatUnknown(cause error) error {
	return fmt.Errorf("cannot establish the storage format of %s/%s: %w", s.cfg.Bucket, s.key(""), cause)
}
