package fake

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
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
// lock with: an etag of other bytes removes nothing, and one of the same bytes removes the object,
// though it was read before the key was deleted and taken again. So what protects a lock is that its
// body names its run, which no other run's does.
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
	if *again.ETag != *first.ETag {
		t.Fatalf("the same body has etag %s after a delete, want %s again", *again.ETag, *first.ETag)
	}
	if _, err := f.Client().DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: first.ETag}); err != nil {
		t.Fatalf("the etag of the bytes the key holds did not delete it: %v", err)
	}
}

// TestContentETagsRepeatWithTheBody covers the ETags the fake gives unasked: the bytes an object began
// with bring its first ETag back, after an overwrite and after a delete, and a condition on it holds
// again.
func TestContentETagsRepeatWithTheBody(t *testing.T) {
	f := NewS3(t)
	ctx := context.Background()
	bucket, key := f.Bucket(), "roster"
	put := func(body string, ifMatch *string) (*s3.PutObjectOutput, error) {
		return f.Client().PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader(body), IfMatch: ifMatch})
	}
	mustPut := func(body string) string {
		t.Helper()
		out, err := put(body, nil)
		if err != nil {
			t.Fatalf("writing %q: %v", body, err)
		}
		return *out.ETag
	}

	first := mustPut("empty")
	if want := `"a2e4822a98337283e39f7b60acf85ec9"`; first != want {
		t.Errorf("the etag is %s, want the MD5 of the body, %s", first, want)
	}
	if mustPut("one run") == first {
		t.Error("another body has the same etag")
	}
	if _, err := put("late", &first); err == nil {
		t.Error("a write under the first etag went through over another body")
	}
	if again := mustPut("empty"); again != first {
		t.Errorf("the first body again has etag %s, want %s", again, first)
	}
	if _, err := f.Client().DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key}); err != nil {
		t.Fatalf("deleting: %v", err)
	}
	mustPut("empty")
	if _, err := put("late", &first); err != nil {
		t.Errorf("a write under the first etag was refused though its body is back: %v", err)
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
	for _, key := range []string{
		"nodes/a", "fsm/nodes-epoch", "custom/prefix/format", "custom/runs/v",
		"fsm/runs-by-resource/machine/1/v/start", "runs-by-parent/p/c",
	} {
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

// put creates key through the owner's client.
func put(t *testing.T, f *S3, key string) {
	t.Helper()

	bucket, absent := f.Bucket(), "*"
	in := &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader(key), IfNoneMatch: &absent}
	if _, err := f.Client().PutObject(context.Background(), in); err != nil {
		t.Fatalf("writing %s: %v", key, err)
	}
}

// page reads one listing page of prefix.
func page(t *testing.T, f *S3, prefix string, maxKeys int32, token *string) *s3.ListObjectsV2Output {
	t.Helper()

	bucket := f.Bucket()
	out, err := f.Client().ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket:            &bucket,
		Prefix:            &prefix,
		MaxKeys:           &maxKeys,
		ContinuationToken: token,
	})
	if err != nil {
		t.Fatalf("listing %s: %v", prefix, err)
	}
	return out
}

func keysOf(out *s3.ListObjectsV2Output) []string {
	keys := make([]string, 0, len(out.Contents))
	for _, object := range out.Contents {
		keys = append(keys, *object.Key)
	}
	return keys
}

// TestListPaginates pins the listing to what a continuation owes: byte order, at most max-keys a
// page, and a resume strictly after the last key returned against the keys as they are then — so
// a key that survives the walk is returned once whatever is created or deleted around the cursor.
func TestListPaginates(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	for _, key := range []string{"p/b", "p/B", "p/a", "p/d", "p/c", "q/other"} {
		put(t, f, key)
	}

	first := page(t, f, "p/", 2, nil)
	if got := keysOf(first); !slices.Equal(got, []string{"p/B", "p/a"}) {
		t.Fatalf("first page %q, want the two least keys in byte order", got)
	}
	if !*first.IsTruncated || first.NextContinuationToken == nil {
		t.Fatal("a page that left keys behind is not truncated with a token")
	}

	// Behind the cursor: not returned. Ahead of it: returned. Deleted ahead of it: gone.
	put(t, f, "p/A")
	put(t, f, "p/bb")
	bucket, doomed := f.Bucket(), "p/c"
	if _, err := f.Client().DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: &bucket, Key: &doomed}); err != nil {
		t.Fatalf("deleting %s: %v", doomed, err)
	}

	rest := page(t, f, "p/", 10, first.NextContinuationToken)
	if got := keysOf(rest); !slices.Equal(got, []string{"p/b", "p/bb", "p/d"}) {
		t.Fatalf("second page %q, want every surviving key after the cursor and nothing behind it", got)
	}
	if *rest.IsTruncated {
		t.Fatal("the last page is truncated")
	}
}

func TestListPageSizeCapsWhatMaxKeysAsks(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	f.PageSize = 2
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		put(t, f, key)
	}

	bucket := f.Bucket()
	var got []string
	pages := 0
	paginator := s3.NewListObjectsV2Paginator(f.Client(), &s3.ListObjectsV2Input{Bucket: &bucket})
	for paginator.HasMorePages() {
		out, err := paginator.NextPage(context.Background())
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		pages++
		got = append(got, keysOf(out)...)
	}
	if pages != 3 || !slices.Equal(got, []string{"a", "b", "c", "d", "e"}) {
		t.Fatalf("%d pages holding %q, want every key once over 3 pages of at most 2", pages, got)
	}
}

// TestDenyDeletesIsScopedToAKeyAndAPrefix pins the denial to the policy it stands for: every kind
// of delete under the prefix is refused that key, existing object or not, and nothing else is.
func TestDenyDeletesIsScopedToAKeyAndAPrefix(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	f.DenyDeletes("worker", "runs/")
	ctx := context.Background()
	bucket := f.Bucket()
	worker := f.ClientAs("worker")
	put(t, f, "runs/kept")
	put(t, f, "locks/free")

	for _, key := range []string{"runs/kept", "runs/absent"} {
		if _, err := worker.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key}); status(err) != http.StatusForbidden {
			t.Fatalf("the worker's delete of %s: %v, want a 403", key, err)
		}
		etag := `"any"`
		if _, err := worker.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: &etag}); status(err) != http.StatusForbidden {
			t.Fatalf("the worker's conditional delete of %s: %v, want a 403 before the etag is looked at", key, err)
		}
	}

	denied, allowed := "runs/kept", "locks/free"
	batch, err := worker.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: &bucket,
		Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: &denied}, {Key: &allowed}}},
	})
	if err != nil {
		t.Fatalf("the worker's multi-object delete: %v", err)
	}
	if len(batch.Errors) != 1 || *batch.Errors[0].Key != denied || *batch.Errors[0].Code != "AccessDenied" {
		t.Fatalf("multi-object errors %+v, want AccessDenied for %s alone", batch.Errors, denied)
	}
	if len(batch.Deleted) != 1 || *batch.Deleted[0].Key != allowed {
		t.Fatalf("multi-object deleted %+v, want %s alone", batch.Deleted, allowed)
	}

	if got := keysOf(page(t, f, "", 10, nil)); !slices.Equal(got, []string{"runs/kept"}) {
		t.Fatalf("the bucket holds %q, want the denied key kept and the allowed one gone", got)
	}
	if _, err := f.Client().DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &denied}); err != nil {
		t.Fatalf("another key's delete under the prefix: %v", err)
	}
}

// TestConfineRefusesWhatReachesOutsideThePrefix pins a key scoped to one store: it works inside
// its prefix and is refused an object, a listing or the bucket's configuration anywhere else.
func TestConfineRefusesWhatReachesOutsideThePrefix(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	f.Confine("scoped", "fsm/")
	ctx := context.Background()
	bucket := f.Bucket()
	scoped := f.ClientAs("scoped")
	put(t, f, "fsm/locks/in")
	put(t, f, "other/out")

	get := func(key string) error {
		_, err := scoped.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
		return err
	}
	list := func(prefix string) error {
		_, err := scoped.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
		return err
	}
	if err := get("fsm/locks/in"); err != nil {
		t.Fatalf("a read inside the prefix: %v", err)
	}
	if err := list("fsm/locks/"); err != nil {
		t.Fatalf("a listing inside the prefix: %v", err)
	}
	for name, err := range map[string]error{
		"a read outside the prefix":        get("other/out"),
		"a read of an absent key outside":  get("other/absent"),
		"a listing of another prefix":      list("other/"),
		"a listing of the whole bucket":    list(""),
		"a read of the lifecycle settings": lifecycleOf(ctx, scoped, bucket),
	} {
		if status(err) != http.StatusForbidden {
			t.Errorf("%s: %v, want a 403", name, err)
		}
	}

	inside, outside := "fsm/locks/in", "other/out"
	batch, err := scoped.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: &bucket,
		Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: &inside}, {Key: &outside}}},
	})
	if err != nil {
		t.Fatalf("the multi-object delete: %v", err)
	}
	if len(batch.Errors) != 1 || *batch.Errors[0].Key != outside || *batch.Errors[0].Code != "AccessDenied" {
		t.Fatalf("multi-object errors %+v, want AccessDenied for %s alone", batch.Errors, outside)
	}
	if got := keysOf(page(t, f, "", 10, nil)); !slices.Equal(got, []string{outside}) {
		t.Fatalf("the bucket holds %q, want only the key outside the prefix", got)
	}
	if err := get("fsm/absent"); status(err) != http.StatusNotFound {
		t.Fatalf("a read of an absent key inside the prefix: %v, want a 404", err)
	}
}

func lifecycleOf(ctx context.Context, client *s3.Client, bucket string) error {
	_, err := client.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: &bucket})
	return err
}

// TestRevokeRefusesNewRequestsAndLetsAnAcceptedOneComplete pins the two halves of revocation as a
// bucket gives it: no new request is authorized, and one already accepted is not recalled.
func TestRevokeRefusesNewRequestsAndLetsAnAcceptedOneComplete(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	ctx := context.Background()
	bucket, key := f.Bucket(), "late"
	old := f.ClientAs("old-fleet")

	held := f.Hold(func(r *http.Request) bool {
		return r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/"+key)
	})

	landed := make(chan error, 1)
	go func() {
		_, err := old.PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader("accepted")})
		landed <- err
	}()
	awaitArrival(t, held)

	f.Revoke("old-fleet")
	if _, err := old.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key}); status(err) != http.StatusForbidden {
		t.Fatalf("a read with the revoked key: %v, want a 403", err)
	}

	held.Release()
	if err := <-landed; err != nil {
		t.Fatalf("the write accepted before the revocation: %v, want it to complete", err)
	}
	if got := keysOf(page(t, f, "", 10, nil)); !slices.Equal(got, []string{key}) {
		t.Fatalf("the bucket holds %q, want the accepted write", got)
	}
}

func TestLifecycleReadsBackWhatWasSet(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	ctx := context.Background()
	bucket := f.Bucket()

	_, err := f.Client().GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: &bucket})
	if apiErr, ok := errors.AsType[smithy.APIError](err); !ok || apiErr.ErrorCode() != "NoSuchLifecycleConfiguration" {
		t.Fatalf("a bucket with no rules answered %v, want NoSuchLifecycleConfiguration", err)
	}

	f.SetLifecycle(
		LifecycleRule{ID: "history", Prefix: "history/", ExpireDays: 30},
		LifecycleRule{ID: "off", Prefix: "events/", ExpireDays: 7, Disabled: true},
		LifecycleRule{ID: "uploads"},
	)
	out, err := f.Client().GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: &bucket})
	if err != nil {
		t.Fatalf("reading the configuration: %v", err)
	}
	if len(out.Rules) != 3 {
		t.Fatalf("%d rules, want 3", len(out.Rules))
	}

	history, off, uploads := out.Rules[0], out.Rules[1], out.Rules[2]
	switch {
	case *history.Filter.Prefix != "history/" || history.Status != types.ExpirationStatusEnabled || *history.Expiration.Days != 30:
		t.Fatalf("the expiring rule read back as %+v", history)
	case off.Status != types.ExpirationStatusDisabled:
		t.Fatalf("the disabled rule read back %s", off.Status)
	case uploads.Expiration != nil || uploads.AbortIncompleteMultipartUpload == nil:
		t.Fatalf("the rule that expires nothing read back as %+v", uploads)
	}
}

func status(err error) int {
	httpErr, ok := errors.AsType[interface {
		error
		HTTPStatusCode() int
	}](err)
	if !ok {
		return 0
	}
	return httpErr.HTTPStatusCode()
}

// TestListAnswersAnEmptyPageForMaxKeysZero: zero is a real request, and its answer is an empty
// page that is not truncated — there is no last key to continue from.
func TestListAnswersAnEmptyPageForMaxKeysZero(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	put(t, f, "only")

	out := page(t, f, "", 0, nil)
	if len(out.Contents) != 0 || *out.IsTruncated || out.NextContinuationToken != nil {
		t.Fatalf("max-keys=0 answered %d keys, truncated=%t, token=%v; want an empty, final page", len(out.Contents), *out.IsTruncated, out.NextContinuationToken)
	}
}

func TestListStartsAfterAKeyAndCapsAPageAtAThousand(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	f.mu.Lock()
	for i := range maxPage + 5 {
		f.objects[fmt.Sprintf("k/%04d", i)] = nil
	}
	f.mu.Unlock()

	bucket, prefix, after := f.Bucket(), "k/", "k/0002"
	out, err := f.Client().ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix, StartAfter: &after})
	if err != nil {
		t.Fatalf("listing: %v", err)
	}
	keys := keysOf(out)
	if len(keys) != maxPage || keys[0] != "k/0003" || !*out.IsTruncated {
		t.Fatalf("%d keys from %s, truncated=%t; want %d from the key after start-after, truncated", len(keys), keys[0], *out.IsTruncated, maxPage)
	}

	rest := page(t, f, prefix, 2000, out.NextContinuationToken)
	if got := keysOf(rest); !slices.Equal(got, []string{"k/1003", "k/1004"}) {
		t.Fatalf("the page after the cap holds %q, want the two keys left", got)
	}
}

func TestListRefusesATokenItDidNotIssue(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	put(t, f, "only")

	bucket := f.Bucket()
	for _, token := range []string{"b25seQ==", "fake-not base64"} {
		_, err := f.Client().ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: &bucket, ContinuationToken: &token})
		if status(err) != http.StatusBadRequest {
			t.Errorf("continuing from %q: %v, want a 400", token, err)
		}
	}
}

// TestDeleteObjectsAnswersEachEntry covers the three things an entry can be besides deleted:
// refused through SetFailDelete, refused on a stale ETag, and — under Quiet — deleted unreported.
func TestDeleteObjectsAnswersEachEntry(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	ctx := context.Background()
	bucket := f.Bucket()
	for _, key := range []string{"failing", "stale", "matched", "plain"} {
		put(t, f, key)
	}
	f.SetFailDelete("failing")

	matched := "matched"
	head, err := f.Client().GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &matched})
	if err != nil {
		t.Fatalf("reading %s: %v", matched, err)
	}
	head.Body.Close()

	failing, stale, plain, old := "failing", "stale", "plain", `"stale#0"`
	entries := []types.ObjectIdentifier{{Key: &failing}, {Key: &stale, ETag: &old}, {Key: &matched, ETag: head.ETag}, {Key: &plain}}
	out, err := f.Client().DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: &bucket, Delete: &types.Delete{Objects: entries}})
	if err != nil {
		t.Fatalf("the multi-object delete: %v", err)
	}

	refused := map[string]string{}
	for _, e := range out.Errors {
		refused[*e.Key] = *e.Code
	}
	if len(refused) != 2 || refused[failing] != "AccessDenied" || refused[stale] != "PreconditionFailed" {
		t.Fatalf("refused entries %v, want %s AccessDenied and %s PreconditionFailed", refused, failing, stale)
	}
	if len(out.Deleted) != 2 {
		t.Fatalf("%d entries reported deleted, want the matched and the plain one", len(out.Deleted))
	}
	if got := keysOf(page(t, f, "", 10, nil)); !slices.Equal(got, []string{failing, stale}) {
		t.Fatalf("the bucket holds %q, want the two refused keys", got)
	}

	quiet := true
	out, err = f.Client().DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: &bucket,
		Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: &stale}}, Quiet: &quiet},
	})
	if err != nil || len(out.Deleted) != 0 || len(out.Errors) != 0 {
		t.Fatalf("a quiet delete answered %+v, %v; want nothing reported", out, err)
	}
	if got := keysOf(page(t, f, "", 10, nil)); !slices.Equal(got, []string{failing}) {
		t.Fatalf("the bucket holds %q after the quiet delete, want it applied", got)
	}
}

// TestAHeldDeleteObjectsIsAuthorizedAsItArrived: a denial that lands while the request is parked
// does not reach back to it, as with every other request.
func TestAHeldDeleteObjectsIsAuthorizedAsItArrived(t *testing.T) {
	t.Parallel()

	f := NewS3(t)
	ctx := context.Background()
	bucket, key := f.Bucket(), "runs/accepted"
	put(t, f, key)

	held := f.Hold(func(r *http.Request) bool { return r.Method == http.MethodPost })
	landed := make(chan *s3.DeleteObjectsOutput, 1)
	go func() {
		out, err := f.ClientAs("worker").DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: &bucket,
			Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: &key}}},
		})
		if err != nil {
			t.Errorf("the held multi-object delete: %v", err)
		}
		landed <- out
	}()
	awaitArrival(t, held)

	f.DenyDeletes("worker", "runs/")
	held.Release()
	if out := <-landed; out == nil || len(out.Errors) != 0 || len(out.Deleted) != 1 {
		t.Fatalf("the delete accepted before the denial answered %+v, want it deleted", out)
	}
}

func awaitArrival(t *testing.T, held *Held) {
	t.Helper()

	select {
	case <-held.Arrived():
	case <-time.After(10 * time.Second):
		t.Fatal("no request parked")
	}
}

// TestHoldIsReleasedAtCleanup: a test that fails before its Release must not leave the server's
// Close waiting on a parked request.
func TestHoldIsReleasedAtCleanup(t *testing.T) {
	t.Parallel()

	var held *Held
	t.Run("a test that never releases", func(t *testing.T) {
		f := NewS3(t)
		held = f.Hold(func(*http.Request) bool { return true })
	})

	select {
	case <-held.gate:
	default:
		t.Fatal("the hold outlived the test that made it")
	}
}

// TestMissingKey pins the fake to what Tigris and AWS S3 answer about an object that is not there: 404
// NoSuchKey, to a read and to an update under an ETag alike, and 412 only on request. Nothing is
// written either way.
func TestMissingKey(t *testing.T) {
	ctx := context.Background()
	f := NewS3(t)
	bucket, key, etag := f.Bucket(), "gone", `"etag"`
	code := func(err error) string {
		apiErr, ok := errors.AsType[smithy.APIError](err)
		if !ok {
			t.Fatalf("got %v, want an answer from storage", err)
		}
		return apiErr.ErrorCode()
	}
	update := func() error {
		_, err := f.Client().PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader("x"), IfMatch: &etag})
		return err
	}
	if _, err := f.Client().GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key}); code(err) != "NoSuchKey" {
		t.Errorf("a read answered %v, want NoSuchKey", err)
	}
	if err := update(); code(err) != "NoSuchKey" || status(err) != http.StatusNotFound {
		t.Errorf("an update answered %v, want 404 NoSuchKey", err)
	}
	f.MissingFailsPrecondition = true
	if err := update(); status(err) != http.StatusPreconditionFailed {
		t.Errorf("an update answered %v, want 412", err)
	}
	if _, err := f.Client().GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key}); err == nil {
		t.Error("a refused update wrote the object")
	}
}
