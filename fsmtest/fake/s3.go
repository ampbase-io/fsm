// Package fake holds in-process doubles for the two external systems fsm talks to: an S3-compatible
// object store and an event bus. Both are what the library's own tests run against, and they let
// a consumer test takeover, cancel and restart against the object storage backend with no bucket.
//
// The package imports nothing from fsm, so fsm's own tests can use it too.
package fake

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// bucket is the one bucket the fake serves.
const bucket = "test-bucket"

// S3 is a minimal path-style S3 server covering the operations the object storage backend uses:
// conditional PUT (If-None-Match: * and If-Match compare-and-swap), GET, DELETE, DeleteObjects,
// paginated ListObjectsV2, and a read of the lifecycle configuration. It answers instantly and
// holds everything in memory. The fault hooks let a test land a write at an exact point inside a
// CAS loop, or fail one operation, instead of racing on timing; Hold parks any request, and
// DenyDeletes and Revoke make what an access key may do part of what the bucket answers.
type S3 struct {
	t       testing.TB
	mu      sync.Mutex
	objects map[string][]byte
	revs    map[string]int

	// Conflicts is the number of conditional PUTs to reject with 409 before accepting. Set it
	// before the writes it should affect.
	Conflicts int

	// LostPuts is the number of conditional PUTs to apply but answer with 409, simulating a
	// write that succeeds server-side while its response is lost.
	LostPuts int

	// ErroredPuts is the number of conditional PUTs to apply but answer with 500, simulating a
	// write that lands while its response fails: the S3 client's own retryer re-sends it, and the
	// re-send meets the object its first attempt wrote.
	ErroredPuts int

	// DeleteConflicts is the number of conditional DELETEs to reject with 409 before accepting,
	// simulating a concurrent conditional write on the key.
	DeleteConflicts int

	// LostDeletes is the number of conditional DELETEs to apply but answer with 409, simulating a
	// removal that succeeds server-side while its response is lost.
	LostDeletes int

	// PageSize caps how many keys one listing page returns, whatever max-keys asks for, so a test
	// can make a handful of objects span several pages. Zero leaves S3's own cap of 1000.
	PageSize int

	denied    map[string][]string
	revoked   map[string]bool
	holds     []*Held
	lifecycle []LifecycleRule

	failDelete string
	failPut    string
	failGet    string
	prePut     func(key string)

	preDelete          func(key string)
	deletes            int
	puts               int
	consistentReads    int
	nonConsistentReads int

	server *httptest.Server
}

// NewS3 starts a fake S3 server for the test and stops it at cleanup.
func NewS3(t testing.TB) *S3 {
	t.Helper()

	f := &S3{t: t, objects: map[string][]byte{}, revs: map[string]int{}}
	f.server = httptest.NewServer(f.Handler(bucket))
	t.Cleanup(f.server.Close)
	return f
}

// URL is the server's endpoint, for a consumer that configures the store by Endpoint.
func (f *S3) URL() string {
	return f.server.URL
}

// Bucket is the name of the one bucket the server holds.
func (f *S3) Bucket() string {
	return bucket
}

// Client returns an S3 client for the server, with static credentials and path-style addressing —
// what ObjectStorageConfig.Client takes. Nothing reads the environment, so tests using it may
// run in parallel.
func (f *S3) Client() *s3.Client {
	return f.ClientAs(ownerKey)
}

// SetFailDelete makes a DELETE of exactly key be refused, to exercise a cleanup that fails partway
// through its deletes; an empty key clears it.
func (f *S3) SetFailDelete(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failDelete = key
}

// SetFailGet arms a key whose reads answer 500, so a caller that must tell a storage failure from
// an answer can be driven down the failing path.
func (f *S3) SetFailGet(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failGet = key
}

// SetFailPut makes a PUT of exactly key be refused, to exercise a multi-object write that fails
// partway through; an empty key clears it.
func (f *S3) SetFailPut(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failPut = key
}

// SetPrePut arms (or, with nil, disarms) a hook that runs just before a PUT is applied, outside
// the server's lock so the hook may itself write through a store. It lets a test land a competing
// write at an exact point inside a CAS loop — the losing attempt has read and mutated, but has not
// yet written.
//
// A hook that blocks holds one of the server's request goroutines, and the server's Close waits
// for it. Release it on every test exit — a deferred sync.OnceFunc, not a line after the
// assertions — or a failed assertion hangs the package to its timeout instead of failing.
func (f *S3) SetPrePut(fn func(key string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prePut = fn
}

// Puts is the number of PUT requests served, conditional or not, accepted or refused.
// SetPreDelete arms (or, with nil, disarms) a hook that runs just before a DELETE is applied,
// outside the server's lock so the hook may itself write through a store. It lets a test hold a
// release at the point where it has read the object it means to remove but has not yet removed it.
//
// A hook that blocks holds one of the server's request goroutines, and the server's Close waits
// for it. Release it on every test exit — a deferred sync.OnceFunc, not a line after the
// assertions — or a failed assertion hangs the package to its timeout instead of failing.
func (f *S3) SetPreDelete(fn func(key string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.preDelete = fn
}

// Deletes is the number of DELETE requests served, conditional or not, accepted or refused.
func (f *S3) Deletes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deletes
}

func (f *S3) Puts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.puts
}

// ConsistentReads is the number of GET and list requests that asked for a consistent read.
func (f *S3) ConsistentReads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.consistentReads
}

// NonConsistentReads is the number of GET and list requests that did not.
func (f *S3) NonConsistentReads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nonConsistentReads
}

// firePrePut invokes the armed hook, if any, with the lock released — the hook is expected to
// drive the store, whose requests need the server's lock in turn.
func (f *S3) firePrePut(key string) {
	f.mu.Lock()
	fn := f.prePut
	f.mu.Unlock()
	if fn != nil {
		fn(key)
	}
}

// etag returns the current ETag for a key; it changes on every accepted write so If-Match
// detects concurrent modification. Callers hold f.mu.
func (f *S3) firePreDelete(key string) {
	f.mu.Lock()
	fn := f.preDelete
	f.mu.Unlock()
	if fn != nil {
		fn(key)
	}
}

func (f *S3) etag(key string) string {
	return fmt.Sprintf("%q", fmt.Sprintf("%s#%d", key, f.revs[key]))
}

// Handler serves the fake for the named bucket, for a consumer that runs its own server.
//
// A request is authorized as it arrives, before any hold parks it: a request accepted under a key
// that is then revoked still completes, as one a real bucket has already accepted does.
func (f *S3) Handler(bucket string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/"+bucket), "/")
		if f.refuses(r, key) {
			accessDenied(w)
			return
		}
		f.park(r)

		switch r.Method {
		case http.MethodPut:
			f.firePrePut(key)
		case http.MethodDelete:
			f.firePreDelete(key)
		}

		f.mu.Lock()
		defer f.mu.Unlock()

		switch r.Method {
		case http.MethodPut:
			f.put(w, r, key)
		case http.MethodDelete:
			f.del(w, r, key)
		case http.MethodGet:
			f.get(w, r, bucket, key)
		case http.MethodPost:
			f.post(w, r)
		default:
			w.WriteHeader(http.StatusNotImplemented)
		}
	})
}

// The fake serves arbitrary configured prefixes. Match whole key components.
func protectedKey(key string) bool {
	for {
		part, rest, more := strings.Cut(key, "/")
		if !more {
			return part == "format" || part == "nodes-epoch"
		}
		if part == "nodes" || part == "runs" {
			return true
		}
		key = rest
	}
}

// put applies a write under its If-None-Match: * or If-Match condition, then the armed faults:
// Conflicts refuses before applying, LostPuts and ErroredPuts refuse after. Callers hold f.mu.
func (f *S3) put(w http.ResponseWriter, r *http.Request, key string) {
	// Tigris cannot enforce destination preconditions by policy. Fail the test
	// even if the caller ignores the error. Copy source conditions do not count.
	ifNoneMatch, ifMatch := r.Header.Get("If-None-Match") == "*", r.Header.Get("If-Match")
	if protectedKey(key) && !ifNoneMatch && (ifMatch == "" || ifMatch == "*") {
		f.t.Errorf("missing destination precondition for %q", key)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.puts++
	if f.failPut != "" && key == f.failPut {
		w.WriteHeader(http.StatusForbidden) // a client error: the SDK's retryer does not stretch the test
		return
	}
	conditional := ifNoneMatch || ifMatch != ""
	if conditional && f.Conflicts > 0 {
		f.Conflicts--
		w.WriteHeader(http.StatusConflict)
		return
	}
	_, exists := f.objects[key]
	if ifNoneMatch && exists {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	if ifMatch != "" && (!exists || ifMatch != f.etag(key)) {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	// S3 stores an object only once its whole body has arrived; a request cut off in flight is
	// refused and leaves what was there. Keeping the bytes that did arrive would let an
	// interrupted write truncate an object no real bucket would have touched.
	body, err := io.ReadAll(r.Body)
	if err != nil || (r.ContentLength >= 0 && int64(len(body)) != r.ContentLength) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.objects[key] = body
	f.revs[key]++
	if conditional && f.LostPuts > 0 {
		f.LostPuts--
		w.WriteHeader(http.StatusConflict)
		return
	}
	if conditional && f.ErroredPuts > 0 {
		f.ErroredPuts--
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("ETag", f.etag(key))
	w.WriteHeader(http.StatusOK)
}

// del removes a key under its If-Match condition, then the armed faults: DeleteConflicts refuses
// before applying, LostDeletes refuses after. A key armed through SetFailDelete is refused
// outright. Callers hold f.mu.
func (f *S3) del(w http.ResponseWriter, r *http.Request, key string) {
	f.deletes++
	if f.failDelete != "" && key == f.failDelete {
		w.WriteHeader(http.StatusForbidden) // a client error: the SDK's retryer does not stretch the test
		return
	}
	conditional := r.Header.Get("If-Match") != ""
	if conditional && f.DeleteConflicts > 0 {
		f.DeleteConflicts--
		w.WriteHeader(http.StatusConflict)
		return
	}
	_, exists := f.objects[key]
	if ifMatch := r.Header.Get("If-Match"); ifMatch != "" && (!exists || ifMatch != f.etag(key)) {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	// The revision outlives the object, so a key deleted and written again gets a new ETag.
	delete(f.objects, key)
	if conditional && f.LostDeletes > 0 {
		f.LostDeletes--
		w.WriteHeader(http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// get answers a lifecycle read, a ListObjectsV2 or a single object read. Callers hold f.mu.
func (f *S3) get(w http.ResponseWriter, r *http.Request, bucket, key string) {
	f.countRead(r)
	if f.failGet != "" && key == f.failGet {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	query := r.URL.Query()
	switch {
	case query.Has("lifecycle"):
		f.readLifecycle(w)
		return
	case query.Get("list-type") == "2":
		f.list(w, bucket, query)
		return
	}
	body, ok := f.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", f.etag(key))
	w.Write(body)
}

// post answers DeleteObjects, the one POST the fake serves. Callers hold f.mu.
func (f *S3) post(w http.ResponseWriter, r *http.Request) {
	if !r.URL.Query().Has("delete") {
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	f.deleteMany(w, r)
}

// deleteMany removes each named key and answers per key, as DeleteObjects does: a key the caller
// may not delete is an AccessDenied entry in a 200, not a refused request. The pre-delete hook and
// the conditional-delete faults belong to single deletes and do not fire here. Callers hold f.mu.
func (f *S3) deleteMany(w http.ResponseWriter, r *http.Request) {
	var asked struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	if err := xml.NewDecoder(r.Body).Decode(&asked); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	type deleted struct {
		Key string `xml:"Key"`
	}
	type failed struct {
		Key     string `xml:"Key"`
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	}
	result := struct {
		XMLName xml.Name  `xml:"DeleteResult"`
		Deleted []deleted `xml:"Deleted"`
		Errors  []failed  `xml:"Error"`
	}{}
	who := accessKey(r)
	for _, object := range asked.Objects {
		f.deletes++
		if (f.failDelete != "" && object.Key == f.failDelete) || f.deniesDelete(who, object.Key) {
			result.Errors = append(result.Errors, failed{Key: object.Key, Code: "AccessDenied", Message: "Access Denied"})
			continue
		}
		delete(f.objects, object.Key)
		result.Deleted = append(result.Deleted, deleted{Key: object.Key})
	}
	w.Header().Set("Content-Type", "application/xml")
	xml.NewEncoder(w).Encode(result)
}

// countRead tallies a read by whether it asked for the leader-routed consistent read. Callers
// hold f.mu.
func (f *S3) countRead(r *http.Request) {
	if r.Header.Get("X-Tigris-Consistent") == "true" {
		f.consistentReads++
		return
	}
	f.nonConsistentReads++
}
