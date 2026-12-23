package main

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// What a finding about versioning concerns: how the bucket is set, or the reading of it.
const (
	versioningStatus = "status"
	versioningRead   = "read"
)

// checkVersioning refuses a bucket that keeps old versions, whatever else is checked. It is a
// setting rather than behaviour under load, so it is read once from each side, in every mode.
func (d *driver) checkVersioning(here, there side) {
	for _, s := range []side{here, there} {
		d.unlessOver(func() {
			f, detail := judgeVersioning(s.do(request{Op: "versioning"}))
			d.report("versioning off "+s.name, true, f, detail)
		})
	}
}

// judgeVersioning judges what one side read of the bucket's versioning. No refusal to show the
// setting says how the bucket is set, so any is silence, whatever its status, and so is a status
// S3 does not define.
func judgeVersioning(got answer) (findings, string) {
	const detail = "a versioned bucket keeps the old bytes at every overwrite and delete"
	var f findings
	f.control("the versioning configuration was read", got.OK, describe(got))
	switch status := types.BucketVersioningStatus(got.Versioning); {
	case !got.OK:
		f.silence(versioningRead, "the versioning configuration could not be read: %s", describe(got))
	case status == "":
	case status == types.BucketVersioningStatusEnabled:
		f.setting(versioningStatus, "versioning is Enabled, so storage never shrinks: old versions and delete markers accumulate, and Tigris does not support expiration on a bucket with snapshots enabled. Use a bucket without snapshots, versioning or Object Lock")
	case status == types.BucketVersioningStatusSuspended:
		f.setting(versioningStatus, "versioning is Suspended, so the versions it already kept stay, and it can be enabled again. Use a bucket that never had versioning enabled")
	default:
		f.silence(versioningStatus, "versioning is %q, which is no status this probe knows", got.Versioning)
	}
	return f, detail
}

// versioning reads how the bucket is set. A bucket that never had versioning answers a document
// with no status, which the SDK cannot tell from an answer that is no such document, so the
// document is read here.
func (s *store) versioning(ctx context.Context) answer {
	var document []byte
	in := &s3.GetBucketVersioningInput{Bucket: &s.bucket}
	if _, err := s.client.GetBucketVersioning(ctx, in, leaderRouted, keepBody(&document)); err != nil {
		return answer{Status: statusOf(err), Err: errText(err), Now: nowMs()}
	}
	var configuration struct {
		XMLName xml.Name `xml:"VersioningConfiguration"`
		Status  string   `xml:"Status"`
	}
	if err := xml.Unmarshal(document, &configuration); err != nil {
		return unusable("no versioning configuration: %v", err)
	}
	return answer{OK: true, Versioning: configuration.Status, Now: nowMs()}
}

// keepBody copies the response's body to kept and leaves it for the SDK to read as well.
func keepBody(kept *[]byte) func(*s3.Options) {
	keep := func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
		out, metadata, err := next.HandleDeserialize(ctx, in)
		if err != nil {
			return out, metadata, err
		}
		resp, ok := out.RawResponse.(*smithyhttp.Response)
		if !ok {
			return out, metadata, fmt.Errorf("the response is a %T, whose body cannot be read", out.RawResponse)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		*kept = body
		return out, metadata, err
	}
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc("keepBody", keep), middleware.After)
		})
	}
}
