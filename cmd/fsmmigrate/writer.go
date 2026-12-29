package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// bucketWriter is a bucketReader that can write. A dry one notes each write and sends none.
//
// Every write has one result it may leave. One that is refused or not answered is settled by reading the
// key: it is done if that result is there, and an error if not, which leaves the migration to be resumed.
type bucketWriter struct {
	*bucketReader
	dry bool

	mu     sync.Mutex
	writes []string
}

func (w *bucketWriter) note(verb, key string) (send bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes = append(w.writes, verb+" "+key)
	return !w.dry
}

// create writes a key that nothing is under.
func (w *bucketWriter) create(ctx context.Context, key string, body []byte) error {
	return w.put(ctx, "create", key, body, ifAbsent)
}

// replace writes over the object that was read at etag.
func (w *bucketWriter) replace(ctx context.Context, key string, body []byte, etag string) error {
	if etag == "" {
		return fmt.Errorf("replace %s: it was read without an ETag", key)
	}
	return w.put(ctx, "replace", key, body, func(in *s3.PutObjectInput) { in.IfMatch = &etag })
}

func (w *bucketWriter) put(ctx context.Context, verb, key string, body []byte, condition func(*s3.PutObjectInput)) error {
	if !w.note(verb, key) {
		return nil
	}
	err := w.send(ctx, key, body, condition)
	if err == nil {
		return nil
	}
	switch there, _, readErr := w.fetch(ctx, key); {
	case readErr != nil:
		return fmt.Errorf("%s %s: %w", verb, key, errors.Join(err, readErr))
	case !bytes.Equal(there, body):
		return fmt.Errorf("%s %s, which holds something else: %w", verb, key, err)
	}
	return nil
}

// createOnce is create for a key whose every other writer matters: a create that did not succeed is not
// looked into.
func (w *bucketWriter) createOnce(ctx context.Context, key string, body []byte) error {
	return w.send(ctx, key, body, ifAbsent)
}

func (w *bucketWriter) send(ctx context.Context, key string, body []byte, condition func(*s3.PutObjectInput)) error {
	in := &s3.PutObjectInput{Bucket: &w.name, Key: aws.String(w.prefix + key), Body: bytes.NewReader(body)}
	condition(in)
	_, err := w.client.PutObject(ctx, in, leaderRouted)
	return err
}

func ifAbsent(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") }

// remove deletes the object that was read at etag. It has to be gone afterwards: nobody else writes.
func (w *bucketWriter) remove(ctx context.Context, key, etag string) error {
	if etag == "" {
		return fmt.Errorf("delete %s: it was read without an ETag", key)
	}
	if !w.note("delete", key) {
		return nil
	}
	_, err := w.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &w.name, Key: aws.String(w.prefix + key), IfMatch: &etag}, leaderRouted)
	if err == nil {
		return nil
	}
	if _, _, readErr := w.fetch(ctx, key); !errors.Is(readErr, errGone) {
		return fmt.Errorf("delete %s: %w", key, errors.Join(err, readErr))
	}
	return nil
}
