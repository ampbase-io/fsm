package fake

import (
	"encoding/xml"
	"net/http"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ownerKey is the access key Client signs with. Nothing denies or revokes it unless a test names
// it.
const ownerKey = "test"

// ClientAs returns a client signing with accessKey, for a test of what one key may do that another
// may not. The fake identifies a caller by the key ID alone and never verifies a signature.
func (f *S3) ClientAs(accessKey string) *s3.Client {
	return s3.New(s3.Options{
		Region:       "auto",
		BaseEndpoint: aws.String(f.server.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, "test", ""),
	})
}

// DenyDeletes refuses accessKey every delete — single, conditional or as an entry of a
// DeleteObjects — of a key under any of prefixes, whether or not the key exists, as an explicit
// deny of DeleteObject over a broad allow does. Its other requests are untouched.
func (f *S3) DenyDeletes(accessKey string, prefixes ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.denied == nil {
		f.denied = map[string][]string{}
	}
	f.denied[accessKey] = append(f.denied[accessKey], prefixes...)
}

// Revoke refuses every request accessKey signs from now on. A request already parked by Hold was
// authorized when it arrived, and completes.
func (f *S3) Revoke(accessKey string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.revoked == nil {
		f.revoked = map[string]bool{}
	}
	f.revoked[accessKey] = true
}

// Held is a set of requests parked by Hold.
type Held struct {
	match   func(*http.Request) bool
	arrived chan struct{}
	gate    chan struct{}
	release func()
}

// Hold parks every request match accepts — after it is authorized, before it is applied — until
// Release. It is how a test puts a request in flight across something else: a listing page across
// a delete, or an accepted write across the revocation of its key.
//
// A parked request holds one of the server's request goroutines, and the server's Close waits for
// it. Release on every test exit — a deferred call, not a line after the assertions — or a failed
// assertion hangs the package to its timeout instead of failing.
func (f *S3) Hold(match func(*http.Request) bool) *Held {
	h := &Held{
		match: match,
		// Buffered so a request parks without waiting for the test to be watching; 64 is more
		// requests than any one test parks, and a signal past it is dropped rather than blocking.
		arrived: make(chan struct{}, 64),
		gate:    make(chan struct{}),
	}
	h.release = sync.OnceFunc(func() { close(h.gate) })

	f.mu.Lock()
	defer f.mu.Unlock()
	f.holds = append(f.holds, h)
	return h
}

// Arrived receives once for each request that parks.
func (h *Held) Arrived() <-chan struct{} {
	return h.arrived
}

// Release lets every parked request proceed, and stops parking new ones. It may be called more
// than once.
func (h *Held) Release() {
	h.release()
}

// park blocks the request at each hold that accepts it and has not been released.
func (f *S3) park(r *http.Request) {
	f.mu.Lock()
	holds := append([]*Held(nil), f.holds...)
	f.mu.Unlock()

	for _, h := range holds {
		if !h.match(r) {
			continue
		}
		select {
		case <-h.gate:
			continue
		default:
		}
		select {
		case h.arrived <- struct{}{}:
		default:
		}
		<-h.gate
	}
}

// accessKey is the key ID a request was signed with, or empty for an unsigned one.
func accessKey(r *http.Request) string {
	_, credential, signed := strings.Cut(r.Header.Get("Authorization"), "Credential=")
	if !signed {
		return ""
	}
	id, _, _ := strings.Cut(credential, "/")
	return id
}

// refuses reports a request the bucket turns away whole: any from a revoked key, and a single
// delete its key is denied. A DeleteObjects is refused per entry instead, in deleteMany.
func (f *S3) refuses(r *http.Request, key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	who := accessKey(r)
	if f.revoked[who] {
		return true
	}
	return r.Method == http.MethodDelete && f.deniesDelete(who, key)
}

// deniesDelete reports whether who may not delete key. Callers hold f.mu.
func (f *S3) deniesDelete(who, key string) bool {
	for _, prefix := range f.denied[who] {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func accessDenied(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusForbidden)
	xml.NewEncoder(w).Encode(struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
		Message string   `xml:"Message"`
	}{Code: "AccessDenied", Message: "Access Denied"})
}
