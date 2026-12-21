package fake

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// shortBody promises more than it sends and then fails, as a request whose context is cancelled
// part way through its body does.
type shortBody struct{ sent bool }

func (b *shortBody) Read(p []byte) (int, error) {
	if b.sent {
		return 0, io.ErrUnexpectedEOF
	}
	b.sent = true
	return copy(p, "part"), nil
}

func (b *shortBody) Close() error { return nil }

// TestPutLeavesTheObjectWhenTheBodyIsCutOff pins the fake to what a bucket does with a write that
// never finished arriving: refuse it, and leave the object alone. A fake that stored the bytes
// that did arrive would report an interrupted write as having truncated an object, which no real
// bucket would do and which a test cannot tell from a genuine finding.
func TestPutLeavesTheObjectWhenTheBodyIsCutOff(t *testing.T) {
	f := NewS3(t)
	ctx := context.Background()
	bucket, key := f.Bucket(), "cut-off"

	if _, err := f.Client().PutObject(ctx, &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    &key,
		Body:   strings.NewReader("whole"),
	}); err != nil {
		t.Fatalf("writing the object: %v", err)
	}

	req, err := http.NewRequest(http.MethodPut, f.URL()+"/"+bucket+"/"+key, &shortBody{})
	if err != nil {
		t.Fatalf("building the cut-off write: %v", err)
	}
	req.ContentLength = 64

	switch resp, err := http.DefaultClient.Do(req); {
	case err == nil && resp.StatusCode == http.StatusOK:
		resp.Body.Close()
		t.Fatal("the cut-off write was acknowledged")
	case err == nil:
		resp.Body.Close()
	}

	got, err := f.Client().GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		t.Fatalf("reading the object back: %v", err)
	}
	defer got.Body.Close()

	body, err := io.ReadAll(got.Body)
	if err != nil {
		t.Fatalf("reading the object's body: %v", err)
	}
	if string(body) != "whole" {
		t.Fatalf("the object holds %q after a cut-off write, want it untouched", body)
	}
}

// TestDeleteHonoursIfMatch pins the fake to the conditional delete the backend releases a resource
// lock with: a stale etag removes nothing, and a key rewritten after a delete carries a new etag,
// so the etag of a deleted object can never match the run that takes the key next.
func TestDeleteHonoursIfMatch(t *testing.T) {
	f := NewS3(t)
	ctx := context.Background()
	bucket, key := f.Bucket(), "lock"

	first, err := f.Client().PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader("run-one")})
	if err != nil {
		t.Fatalf("taking the lock: %v", err)
	}

	retaken, err := f.Client().PutObject(ctx, &s3.PutObjectInput{
		Bucket: &bucket, Key: &key, Body: strings.NewReader("run-two"), IfMatch: first.ETag,
	})
	if err != nil {
		t.Fatalf("retaking the lock: %v", err)
	}

	if _, err := f.Client().DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: first.ETag}); err == nil {
		t.Fatal("the stale etag deleted the lock that replaced it")
	}
	if _, err := f.Client().GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key}); err != nil {
		t.Fatalf("the refused delete removed the lock anyway: %v", err)
	}

	if _, err := f.Client().DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: retaken.ETag}); err != nil {
		t.Fatalf("the matching etag did not delete the lock: %v", err)
	}

	again, err := f.Client().PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader("run-one")})
	if err != nil {
		t.Fatalf("taking the lock again: %v", err)
	}
	if *again.ETag == *first.ETag {
		t.Fatal("a key rewritten after a delete carries the etag of the object that was deleted")
	}
}

// TestDeleteFaultsApplyInOrder pins the difference the two delete faults model: a conflict refuses
// before the object is removed, a lost answer refuses after. A test that relies on one getting the
// other would draw the opposite conclusion about what storage did.
func TestDeleteFaultsApplyInOrder(t *testing.T) {
	f := NewS3(t)
	ctx := context.Background()
	bucket, key := f.Bucket(), "locks/faults"

	held, err := f.Client().PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader("held")})
	if err != nil {
		t.Fatalf("taking the lock: %v", err)
	}
	gone := func() bool {
		t.Helper()
		_, err := f.Client().GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
		return err != nil
	}

	f.DeleteConflicts = 1
	if _, err := f.Client().DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: held.ETag}); err == nil {
		t.Fatal("a conflicted delete was not refused")
	}
	if gone() {
		t.Fatal("a conflicted delete removed the object it refused")
	}

	f.LostDeletes = 1
	if _, err := f.Client().DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: held.ETag}); err == nil {
		t.Fatal("a delete whose answer was lost was not refused")
	}
	if !gone() {
		t.Fatal("a delete whose answer was lost did not remove the object")
	}
}

// Capture the test failure even when a caller ignores the storage error.
type writeCheck struct {
	testing.TB
	reported atomic.Bool
}

func (c *writeCheck) Errorf(string, ...any) { c.reported.Store(true) }

func TestProtectedWrites(t *testing.T) {
	for _, key := range []string{"nodes/a", "fsm/nodes-epoch", "custom/prefix/format", "custom/runs/v"} {
		t.Run(key, func(t *testing.T) {
			check := &writeCheck{TB: t}
			f := NewS3(check)
			bucket := f.Bucket()
			client := f.Client()
			create := "*"
			in := &s3.PutObjectInput{Bucket: &bucket, Key: &key, IfNoneMatch: &create}
			first, err := client.PutObject(t.Context(), in)
			if err != nil {
				t.Fatal(err)
			}
			in.IfNoneMatch, in.IfMatch = nil, first.ETag
			if _, err := client.PutObject(t.Context(), in); err != nil || check.reported.Load() {
				t.Fatalf("conditional write rejected: %v", err)
			}

			in.IfMatch = nil
			if _, err := client.PutObject(t.Context(), in); err == nil || !check.reported.Load() {
				t.Error("unconditional PUT escaped the guard")
			}
			check.reported.Store(false)
			source := bucket + "/other"
			_, err = client.CopyObject(t.Context(), &s3.CopyObjectInput{
				Bucket: &bucket, Key: &key, CopySource: &source, CopySourceIfMatch: first.ETag,
			})
			if err == nil || !check.reported.Load() {
				t.Error("source condition allowed an unguarded destination overwrite")
			}
		})
	}
}
