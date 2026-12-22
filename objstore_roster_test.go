package fsm

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/oklog/ulid/v2"
)

// TestEmptyRosterIsAStorageFailure verifies a roster read that answers 200 with no body changes
// nothing. It parses as a queue with no room and nobody admitted, and a heartbeat that wrote that
// back would drop every peer's entry and admit nothing to the queue again: a roster's capacity is
// set only when it is created.
func TestEmptyRosterIsAStorageFailure(t *testing.T) {
	h := newLeaseHarness(t)
	s := h.queueStore("node-a", 30*time.Second, map[string]int{"q": 2})
	peer := h.queueStore("node-b", 30*time.Second, map[string]int{"q": 2})
	ctx := context.Background()

	run := ulid.Make()
	mustAdmit(t, s, "q", run, true)
	if !s.installLease(s.reserveClaim(run), 1, "q") {
		t.Fatal("the lease was not installed")
	}
	mustAdmit(t, peer, "q", ulid.Make(), true)

	s.client = answeringEmpty(s.client, s.queueKey("q"))
	s.heartbeatQueues(ctx)

	q, _, err := peer.getQueue(ctx, "q")
	if err != nil {
		t.Fatalf("getQueue: %v", err)
	}
	if q.GetCapacity() != 2 || len(q.GetJobs()) != 2 {
		t.Errorf("the roster has capacity %d and %d entries after the heartbeat, want 2 and 2", q.GetCapacity(), len(q.GetJobs()))
	}
}

// answeringEmpty is client with every read of key answered 200, under the object's own ETag and
// with no body.
func answeringEmpty(client *s3.Client, key string) *s3.Client {
	inner := client.Options().HTTPClient
	return s3.New(client.Options(), func(o *s3.Options) {
		o.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := inner.Do(req)
			if err != nil || req.Method != http.MethodGet || !strings.HasSuffix(req.URL.Path, key) {
				return resp, err
			}
			resp.Body.Close()
			resp.Body, resp.ContentLength = io.NopCloser(strings.NewReader("")), 0
			return resp, nil
		})
	})
}

// TestAdmissionNeedsItsRoster verifies a run is not taken for admitted by a write that was refused
// because the roster was deleted under it, on a node that does not have the queue configured and so
// cannot make another. It would run outside the queue's capacity, with no entry to count it by.
func TestAdmissionNeedsItsRoster(t *testing.T) {
	h := newLeaseHarness(t)
	configured := h.queueStore("node-a", 30*time.Second, map[string]int{"q": 2})
	unconfigured := h.queueStore("node-b", 30*time.Second, nil)
	mustAdmit(t, configured, "q", ulid.Make(), true)

	roster := configured.queueKey("q")
	h.s3.SetPrePut(func(key string) {
		if key != roster {
			return
		}
		h.s3.SetPrePut(nil)
		if err := configured.deleteObject(context.Background(), roster); err != nil {
			t.Errorf("deleting the roster: %v", err)
		}
	})
	mustAdmit(t, unconfigured, "q", ulid.Make(), false)
	if _, _, err := configured.getQueue(context.Background(), "q"); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("reading the roster: %v, want none: the deletion was not exercised", err)
	}
}
