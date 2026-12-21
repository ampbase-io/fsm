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

// ClientAs returns a client signing with keyID, for a test of what one key may do that another
// may not. The fake identifies a caller by the key ID alone and never verifies a signature.
func (f *S3) ClientAs(keyID string) *s3.Client {
	return s3.New(s3.Options{
		Region:       "auto",
		BaseEndpoint: aws.String(f.server.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(keyID, "test", ""),
	})
}

// DenyDeletes refuses keyID every delete — single, conditional or as an entry of a
// DeleteObjects — of a key under any of prefixes, whether or not the key exists, as an explicit
// deny of DeleteObject over a broad allow does. Its other requests are untouched.
func (f *S3) DenyDeletes(keyID string, prefixes ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.denied[keyID] = append(f.denied[keyID], prefixes...)
}

// Confine refuses keyID every request that names anything outside prefix: an object elsewhere, a
// listing of another prefix, or the bucket's own configuration. It is a key scoped to one store's
// namespace: valid, and refused wherever that store does not reach.
func (f *S3) Confine(keyID, prefix string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.confined[keyID] = prefix
}

// Revoke refuses every request keyID signs from now on. A request already parked by Hold was
// authorized when it arrived, and completes.
func (f *S3) Revoke(keyID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revoked[keyID] = true
}

// arrivals is how many parked requests Arrived remembers before a test receives them: more than any
// one test parks at once.
const arrivals = 64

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
// it, so the hold is released at the test's cleanup if the test has not released it by then.
func (f *S3) Hold(match func(*http.Request) bool) *Held {
	h := &Held{
		match:   match,
		arrived: make(chan struct{}, arrivals),
		gate:    make(chan struct{}),
	}
	h.release = sync.OnceFunc(func() { close(h.gate) })
	f.t.Cleanup(h.release)

	f.mu.Lock()
	defer f.mu.Unlock()
	f.holds = append(f.holds, h)
	return h
}

// Arrived receives once for each request that parks, for the first 64 a test has not yet received:
// a request parks whether or not anything is watching, so a signal with nowhere to go is dropped.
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

// signer is the key ID a request was signed with, or empty for an unsigned one.
func signer(r *http.Request) string {
	_, credential, signed := strings.Cut(r.Header.Get("Authorization"), "Credential=")
	if !signed {
		return ""
	}
	id, _, _ := strings.Cut(credential, "/")
	return id
}

// refuses reports a request the bucket turns away whole: any from a revoked key, one that names
// something outside what its key is confined to, and a single delete its key is denied. A
// DeleteObjects is refused per entry instead, in acceptBatch.
func (f *S3) refuses(r *http.Request, key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	who := signer(r)
	if f.revoked[who] {
		return true
	}
	if isBatchDelete(r) {
		return false
	}
	if f.outside(who, named(r, key)) {
		return true
	}
	return r.Method == http.MethodDelete && f.deniesDelete(who, key)
}

// named is what a request asks about: its key, or for a listing the prefix it lists. A request
// about the bucket itself names nothing, which is outside every prefix.
func named(r *http.Request, key string) string {
	if key != "" {
		return key
	}
	return r.URL.Query().Get("prefix")
}

// outside reports a name beyond what who is confined to. Callers hold f.mu.
func (f *S3) outside(who, name string) bool {
	prefix, confined := f.confined[who]
	return confined && !strings.HasPrefix(name, prefix)
}

// deniesDelete reports whether who may not delete key. Callers hold f.mu.
func (f *S3) deniesDelete(who, key string) bool {
	if f.outside(who, key) {
		return true
	}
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
