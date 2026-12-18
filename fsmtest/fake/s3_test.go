package fake

import (
	"context"
	"io"
	"net/http"
	"strings"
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
