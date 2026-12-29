package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// bucketReader reads one prefix of a bucket. It has no way to write.
type bucketReader struct {
	client *s3.Client
	name   string
	prefix string
}

// leaderRouted asks for a read of what was last written, whichever region wrote it.
func leaderRouted(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, smithyhttp.SetHeaderValue("X-Tigris-Consistent", "true"))
}

// object is one listed key, without the prefix, and what the listing says of it.
type object struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
	ETag string `json:"etag"`
}

// list is every key under the prefix, in order.
func (b *bucketReader) list(ctx context.Context) ([]string, error) {
	objects, err := b.objects(ctx)
	keys := make([]string, len(objects))
	for i, o := range objects {
		keys[i] = o.Key
	}
	return keys, err
}

// objects is every object under the prefix, in the order of their keys. The client reads any 200 as a page, an empty
// document included, so a page that does not show itself to be a whole part of this listing is an error:
// a key that is not seen here is a run that is lost.
func (b *bucketReader) objects(ctx context.Context) ([]object, error) {
	var (
		objects []object
		last    string
		token   *string
	)
	for {
		page, err := b.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &b.name, Prefix: &b.prefix, ContinuationToken: token}, leaderRouted)
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", b.prefix, err)
		}
		switch {
		case page.KeyCount == nil || page.IsTruncated == nil:
			return nil, errors.New("a page of the listing does not say how many keys it holds and whether there are more")
		case int(*page.KeyCount) != len(page.Contents) || len(page.CommonPrefixes) > 0:
			return nil, fmt.Errorf("a page of the listing counts %d keys and holds %d", *page.KeyCount, len(page.Contents))
		case *page.IsTruncated != (aws.ToString(page.NextContinuationToken) != ""):
			return nil, errors.New("a page of the listing contradicts itself on whether there are more")
		}
		for _, o := range page.Contents {
			full := aws.ToString(o.Key)
			key, ours := strings.CutPrefix(full, b.prefix)
			if !ours || full <= last {
				return nil, fmt.Errorf("the listing holds %q after %q", full, last)
			}
			if o.Size == nil || aws.ToString(o.ETag) == "" {
				return nil, fmt.Errorf("the listing gives %q no size or no ETag", full)
			}
			last = full
			objects = append(objects, object{Key: key, Size: *o.Size, ETag: *o.ETag})
		}
		if !*page.IsTruncated {
			return objects, nil
		}
		token = page.NextContinuationToken
	}
}

// errGone reports an object that is no longer there: something is writing.
var errGone = errors.New("deleted since it was listed")

func (b *bucketReader) get(ctx context.Context, listed string) ([]byte, error) {
	body, _, err := b.fetch(ctx, listed)
	return body, err
}

// fetch is get, with the ETag to replace or delete the object by.
func (b *bucketReader) fetch(ctx context.Context, listed string) (body []byte, etag string, err error) {
	key := b.prefix + listed
	got, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &b.name, Key: &key}, leaderRouted)
	if err != nil {
		// Only NoSuchKey says that the object is gone. Any other 404 is of the bucket.
		if coded, ok := errors.AsType[interface {
			error
			ErrorCode() string
		}](err); ok && coded.ErrorCode() == "NoSuchKey" {
			return nil, "", errGone
		}
		return nil, "", fmt.Errorf("get %s: %w", key, err)
	}
	defer got.Body.Close()
	body, err = io.ReadAll(got.Body)
	if err != nil {
		return nil, "", fmt.Errorf("read %s: %w", key, err)
	}
	return body, aws.ToString(got.ETag), nil
}

// readers bounds the objects read at once.
const readers = 32

// each calls fn for every item, readers at a time, and returns the first error, after which it starts
// no more.
func each[T any](ctx context.Context, items []T, fn func(context.Context, T) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	next := make(chan T)
	var wg sync.WaitGroup
	for range min(readers, len(items)) {
		wg.Go(func() {
			for item := range next {
				if err := fn(ctx, item); err != nil {
					cancel(err)
				}
			}
		})
	}
send:
	for _, item := range items {
		select {
		case next <- item:
		case <-ctx.Done():
			break send
		}
	}
	close(next)
	wg.Wait()
	return context.Cause(ctx)
}
