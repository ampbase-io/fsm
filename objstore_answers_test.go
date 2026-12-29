package fsm

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/oklog/ulid/v2"
)

// answersBucketEnv names the real bucket TestBucketAnswers asks, reached through the AWS SDK's
// default configuration (AWS_ENDPOINT_URL_S3, AWS_REGION, credentials). Unset skips it.
const answersBucketEnv = "FSM_ANSWERS_BUCKET"

// answersRecordEnv, set to anything, makes TestBucketAnswers replace the recording with what the
// bucket answers instead of holding the bucket to it.
const answersRecordEnv = "FSM_ANSWERS_RECORD"

// answersRecording is what Tigris answered, by question. The fake is held to it on every run, and a
// real bucket whenever one is asked.
const answersRecording = "testdata/answers-tigris.json"

const (
	// How much an interview asks: see its repeats and rounds.
	answersRepeats = 3
	answersRounds  = 50

	// answersRacers is how many requests contend for one object.
	answersRacers = 16
)

// wireAnswer is one response as it arrived, before the SDK made anything of it: the SDK reads an
// element that is missing and one that is empty the same way.
type wireAnswer struct {
	status int
	header http.Header
	body   []byte
}

// code is the error code the body names, or a note that it names none.
func (a wireAnswer) code() string {
	var doc struct{ Code string }
	if err := xml.Unmarshal(a.body, &doc); err != nil || doc.Code == "" {
		return fmt.Sprintf("no code, %d byte body", len(a.body))
	}
	return doc.Code
}

func (a wireAnswer) String() string {
	if a.status == 0 {
		return "no answer"
	}
	if a.status < 300 {
		return fmt.Sprint(a.status)
	}
	return fmt.Sprintf("%d %s", a.status, a.code())
}

// has reports whether the body holds the element, empty or not.
func (a wireAnswer) has(element string) bool {
	return bytes.Contains(a.body, []byte("<"+element+">")) || bytes.Contains(a.body, []byte("<"+element+"/>"))
}

// holds names which of the elements the body has.
func (a wireAnswer) holds(elements ...string) string {
	held := slices.DeleteFunc(elements, func(element string) bool { return !a.has(element) })
	return fmt.Sprintf("%d with %s", a.status, strings.Join(held, ", "))
}

// wireReply is what became of one request: its own answer on the wire, which is empty if none came, and what
// the SDK made of it. Nothing in it is of any other request.
type wireReply struct {
	wireAnswer
	etag string

	// delivered is the body of a GET as the SDK gave it to the caller, which is what the backend gets. The
	// answer's own body is what was on the wire, whatever the SDK thought of it.
	delivered []byte

	err error
}

// answered reports whether storage answered, and the SDK could read it.
func (r wireReply) answered() bool { return r.status != 0 && (r.err == nil || r.status >= 300) }

// absent reports whether this very request was told there is no such object. A request that failed any
// other way says nothing of the object.
func (r wireReply) absent() bool {
	refusal, ok := errors.AsType[smithy.APIError](r.err)
	return ok && refusal.ErrorCode() == "NoSuchKey" && r.status == http.StatusNotFound
}

// settles reports whether the answer says how the provider behaves: it did as asked, or refused because
// of what the key or the bucket holds, or with a status that is an answer to this one question as well. Any
// other, a 5xx, a 429 or a 409 among them, says that this request failed, and the next one like it may not.
func (r wireReply) settles(also ...int) bool {
	return r.answered() && (r.status < 300 || slices.Contains(append(also, http.StatusNotFound, http.StatusPreconditionFailed), r.status))
}

// routingHeader is what leader-routes a request on Tigris. It is spelled out, and not taken from
// leaderRouted, which is what it is to check.
const routingHeader = "X-Tigris-Consistent"

// wireKey is the context key under which a request carries its wire.
type wireKey struct{}

// wire is what a request meets on its way out: the start it waits for, if it is one of a race, and
// the places for its answer and for the routing it was sent with.
type wire struct {
	start  *start
	answer wireAnswer

	mu      sync.Mutex // the transport writes a request on a goroutine of its own
	routing []string
}

// traced has the transport say which routing headers it writes to the connection. That is below every
// client and middleware, so what one of them took off or put on is seen.
func (w *wire) traced(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(context.WithValue(ctx, wireKey{}, w), &httptrace.ClientTrace{
		GetConn: func(string) { w.sent(nil) }, // the transport may send a request again on another connection
		WroteHeaderField: func(name string, values []string) {
			if strings.EqualFold(name, routingHeader) {
				w.sent(values)
			}
		},
	})
}

func (w *wire) sent(routing []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.routing = slices.Clone(routing)
}

// checkRouting says how the request that was sent differs from the one that was meant.
func (w *wire) checkRouting(routed bool) error {
	var want []string
	if routed {
		want = []string{"true"}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !slices.Equal(w.routing, want) {
		return fmt.Errorf("sent with %s %q, want %q", routingHeader, w.routing, want)
	}
	return nil
}

// start lets the requests of a race go together: each waits at the transport until all are there.
type start struct {
	all      chan struct{}
	patience time.Duration

	mu                      sync.Mutex
	missing, inFlight, peak int
}

func newStart(requests int, patience time.Duration) *start {
	return &start{all: make(chan struct{}), missing: requests, patience: patience}
}

// send makes a request once all are here, and counts how many are under way at once.
func (s *start) send(req *http.Request, next s3.HTTPClient) (*http.Response, error) {
	s.mu.Lock()
	if s.missing--; s.missing == 0 {
		close(s.all)
	}
	s.mu.Unlock()
	select {
	case <-s.all:
	case <-time.After(s.patience):
		return nil, errors.New("not every request of the race came to its start")
	}

	s.count(1)
	defer s.count(-1)
	return next.Do(req)
}

func (s *start) count(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inFlight += n
	s.peak = max(s.peak, s.inFlight)
}

// overlapped says how many requests were under way at the same moment, and fails when no two were:
// those raced nobody.
func (s *start) overlapped() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.peak < 2 {
		return s.peak, fmt.Errorf("%d requests were under way at once, so none raced another", s.peak)
	}
	return s.peak, nil
}

// answerRecorder gives each request made through send its answer as it arrived.
type answerRecorder struct{ next s3.HTTPClient }

func (r answerRecorder) Do(req *http.Request) (*http.Response, error) {
	w, asked := req.Context().Value(wireKey{}).(*wire)
	if !asked {
		return r.next.Do(req)
	}
	do := r.next.Do
	if w.start != nil {
		do = func(req *http.Request) (*http.Response, error) { return w.start.send(req, r.next) }
	}
	resp, err := do(req)
	if err != nil {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	w.answer = wireAnswer{status: resp.StatusCode, header: resp.Header, body: body}
	return resp, nil
}

// recorded is client with its answers recorded, its retries off, since one would hide the first answer, and
// checksums checked as the SDK's default configuration has it, which the backend's own client uses.
func recorded(client *s3.Client) *s3.Client {
	return s3.New(client.Options(), func(o *s3.Options) {
		o.UsePathStyle, o.Retryer = true, aws.NopRetryer{}
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenSupported
		o.DisableLogOutputChecksumValidationSkipped = true
		o.HTTPClient = answerRecorder{next: o.HTTPClient}
	})
}

// interview asks one bucket what the backend rests on, under a prefix of its own, and tallies the
// answers by question.
type interview struct {
	t      testing.TB
	client *s3.Client
	bucket string
	prefix string

	// clean empties the prefix, once, and fails the test if it could not.
	clean func()

	// routed is whether the requests of this half are leader-routed, and routing is its name.
	routed  bool
	routing string

	// repeats is how often each question is asked, and rounds how often an object is written, read, replaced
	// and read again.
	repeats, rounds int

	// start is what the requests of the race under way wait for, or nil.
	start *start

	// answers counts every answer. recorded is what a recording holds of them: the distinct answers
	// to a leader-routed request, the only kind the backend makes.
	answers  map[string]map[string]int
	recorded map[string][]string
}

// newInterview prepares to ask the bucket behind client, under a prefix nothing else uses, and
// empties that prefix when the test ends.
func newInterview(t testing.TB, client *s3.Client, bucket string) *interview {
	i := &interview{
		t: t, bucket: bucket, client: recorded(client),
		prefix:  "fsm-check/" + ulid.Make().String() + "/",
		repeats: answersRepeats, rounds: answersRounds,
		answers:  map[string]map[string]int{},
		recorded: map[string][]string{},
	}
	i.clean = sync.OnceFunc(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		deleted, err := i.sweep(ctx)
		if err != nil {
			t.Errorf("cleaning up after %d deletes: %v", deleted, err)
			return
		}
		t.Logf("deleted %d objects; a listing of %s is empty", deleted, i.prefix)
	})
	t.Cleanup(i.clean)
	return i
}

// run asks every question, with the leader-routing header and without.
func (i *interview) run() {
	defer i.report()
	for _, half := range []struct {
		routing string
		routed  bool
	}{{"routed", true}, {"unrouted", false}} {
		i.routing, i.routed = half.routing, half.routed
		for round := range i.repeats {
			i.settings()
			i.missing(round)
			i.refused(round)
			i.listings(round)
			i.rewritten(round)
			i.races(round)
			i.noBucket()
		}
		for round := range i.rounds {
			i.readsBack("roster", 600, round)
			i.readsBack("manifest", 4096, round)
		}
	}
}

// send makes one request, which must use the context and options it is given, and returns what became of it.
// The request that left has to be routed as was meant, whatever became of it.
func (i *interview) send(ctx context.Context, routed bool, request func(context.Context, *wireReply, ...func(*s3.Options)) error) wireReply {
	i.t.Helper()
	var opts []func(*s3.Options)
	if routed {
		opts = append(opts, leaderRouted)
	}
	w := &wire{start: i.start}
	var r wireReply
	r.err = request(w.traced(ctx), &r, opts...)
	r.wireAnswer = w.answer
	if err := w.checkRouting(routed); err != nil && r.status != 0 {
		i.t.Errorf("a request (%s): %v", i.routing, err)
	}
	return r
}

func (i *interview) key(name string) *string { return aws.String(i.prefix + name) }

// note counts an answer that says how the provider behaves, which is what a recording is of.
func (i *interview) note(question, answer string) {
	i.tally(question, answer)
	if !i.routed || slices.Contains(i.recorded[question], answer) {
		return
	}
	i.recorded[question] = append(i.recorded[question], answer)
	slices.Sort(i.recorded[question])
}

// tally counts an answer without recording it: one about this bucket or this access key.
func (i *interview) tally(question, answer string) {
	question = fmt.Sprintf("%-60s %-8s", question, i.routing)
	if i.answers[question] == nil {
		i.answers[question] = map[string]int{}
	}
	i.answers[question][answer]++
}

// settled fails the test for a request whose answer is none to the question: it got no answer, or one that
// says it failed. Such an answer is never noted, so no recording can hold it.
func (i *interview) settled(question string, r wireReply, also ...int) bool {
	i.t.Helper()
	if !r.settles(also...) {
		i.t.Errorf("%s (%s): %s, which is no answer to it: %v", question, i.routing, r, r.err)
		return false
	}
	return true
}

// ask notes the answer a request was given, and fails the test unless it is one of those the backend
// takes for what it is: a status alone where that is all the backend reads, and a status and code where
// it reads both. With none given the answer is only noted.
func (i *interview) ask(question string, r wireReply, want ...string) {
	i.t.Helper()
	if !i.settled(question, r) {
		return
	}
	got := r.String()
	i.note(question, got)
	if len(want) > 0 && !slices.ContainsFunc(want, func(w string) bool { return got == w || strings.HasPrefix(got, w+" ") }) {
		i.t.Errorf("%s (%s): answered %s, want one of %q", question, i.routing, got, want)
	}
}

func (i *interview) put(name string, body []byte, conditions ...func(*s3.PutObjectInput)) wireReply {
	return i.putTo(i.bucket, *i.key(name), body, conditions...)
}

func (i *interview) putTo(bucket, key string, body []byte, conditions ...func(*s3.PutObjectInput)) wireReply {
	in := &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(body)}
	for _, condition := range conditions {
		condition(in)
	}
	return i.send(i.t.Context(), i.routed, func(ctx context.Context, r *wireReply, opts ...func(*s3.Options)) error {
		out, err := i.client.PutObject(ctx, in, opts...)
		if err != nil {
			return err
		}
		r.etag = aws.ToString(out.ETag)
		return nil
	})
}

func (i *interview) get(name string, routed bool) wireReply {
	return i.getFrom(i.bucket, *i.key(name), routed)
}

// getFrom reads an object to its end, as the backend does: the SDK checks the body as it is read, so a
// GET that failed then has failed.
func (i *interview) getFrom(bucket, key string, routed bool) wireReply {
	return i.send(i.t.Context(), routed, func(ctx context.Context, r *wireReply, opts ...func(*s3.Options)) error {
		out, err := i.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key}, opts...)
		if err != nil {
			return err
		}
		r.etag = aws.ToString(out.ETag)
		r.delivered, err = io.ReadAll(out.Body)
		return errors.Join(err, out.Body.Close())
	})
}

func (i *interview) head(name string) wireReply {
	return i.send(i.t.Context(), i.routed, func(ctx context.Context, _ *wireReply, opts ...func(*s3.Options)) error {
		_, err := i.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &i.bucket, Key: i.key(name)}, opts...)
		return err
	})
}

func (i *interview) list(ctx context.Context, routed bool, in *s3.ListObjectsV2Input) (page *s3.ListObjectsV2Output, _ wireReply) {
	listed := i.send(ctx, routed, func(ctx context.Context, _ *wireReply, opts ...func(*s3.Options)) (err error) {
		page, err = i.client.ListObjectsV2(ctx, in, opts...)
		return err
	})
	return page, listed
}

// pages reads a listing to its end and gives visit each page, with its answer on the wire. Only without an
// error was all of the listing read, each page one that can be believed (unusable): that it held no key says
// nothing otherwise. visit gets a page before it is judged.
func (i *interview) pages(ctx context.Context, routed bool, in *s3.ListObjectsV2Input, visit func(*s3.ListObjectsV2Output, wireReply)) error {
	seen := map[string]bool{}
	for n := 1; ; n++ {
		page, listed := i.list(ctx, routed, in)
		if listed.err != nil || !listed.settles() {
			return fmt.Errorf("page %d: %s: %w", n, listed, listed.err)
		}
		visit(page, listed)
		if err := unusable(page, listed, in); err != nil {
			return fmt.Errorf("page %d is not one the backend uses: %w:\n%s", n, err, listed.body)
		}
		if !*page.IsTruncated {
			return nil
		}
		token := *page.NextContinuationToken
		if seen[token] {
			return fmt.Errorf("page %d repeats a continuation token", n)
		}
		seen[token] = true
		in.ContinuationToken = &token
	}
}

// unusable says why a page cannot be believed: it has to say how many keys it holds and whether there are
// more, and nothing in it may contradict that or be of another listing. It is written apart from the
// backend's usablePage, which is not to vouch for itself.
func unusable(page *s3.ListObjectsV2Output, listed wireReply, in *s3.ListObjectsV2Input) error {
	prefix := aws.ToString(in.Prefix)
	for _, object := range page.Contents {
		if object.Key == nil || !strings.HasPrefix(*object.Key, prefix) {
			return fmt.Errorf("asked for %s, it holds %s", prefix, keyOf(object))
		}
	}
	switch more, token := aws.ToBool(page.IsTruncated), aws.ToString(page.NextContinuationToken); {
	case !listed.has("KeyCount"), page.KeyCount == nil, !listed.has("IsTruncated"), page.IsTruncated == nil:
		return errors.New("it does not say both how many keys it holds and whether there are more")
	case int(*page.KeyCount) != len(page.Contents), len(page.CommonPrefixes) > 0:
		return fmt.Errorf("it counts %d keys and holds %d, and %d common prefixes", *page.KeyCount, len(page.Contents), len(page.CommonPrefixes))
	case more != (token != ""):
		return fmt.Errorf("it says there are more: %t, and its token is %q", more, token)
	case page.Name != nil && *page.Name != *in.Bucket:
		return fmt.Errorf("it is of bucket %q", *page.Name)
	case page.Prefix != nil && *page.Prefix != prefix:
		return fmt.Errorf("it is of prefix %q", *page.Prefix)
	}
	return nil
}

func (i *interview) mustPut(name string, body []byte) string {
	i.t.Helper()
	wrote := i.put(name, body)
	if wrote.err != nil {
		i.t.Fatalf("failed to write %s: %v", name, wrote.err)
	}
	return wrote.etag
}

func onlyIf(etag string) func(*s3.PutObjectInput) {
	return func(in *s3.PutObjectInput) { in.IfMatch = &etag }
}

func onlyIfAbsent(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") }

func (i *interview) delete(name string, etag *string) wireReply {
	return i.deleteFrom(i.t.Context(), i.routed, i.bucket, *i.key(name), etag)
}

func (i *interview) deleteFrom(ctx context.Context, routed bool, bucket, key string, etag *string) wireReply {
	return i.send(ctx, routed, func(ctx context.Context, _ *wireReply, opts ...func(*s3.Options)) error {
		_, err := i.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: etag}, opts...)
		return err
	})
}

// neverWritten is an ETag of the right form that no object here carries.
const neverWritten = `"00000000000000000000000000000000"`

// missing asks for objects that are not there: one never written, and one deleted.
func (i *interview) missing(round int) {
	never, deleted := fmt.Sprintf("never-%s-%d", i.routing, round), fmt.Sprintf("deleted-%s-%d", i.routing, round)
	held := i.mustPut(deleted, []byte("held"))
	i.ask("DELETE If-Match, its etag", i.delete(deleted, &held), "204", "200")
	i.left("GET after a DELETE If-Match, its etag", deleted, nil, "")

	for _, object := range []struct{ kind, name, etag string }{
		{"never written", never, neverWritten},
		{"deleted", deleted, held},
	} {
		i.ask("GET, "+object.kind, i.get(object.name, i.routed), "404 NoSuchKey")
		i.ask("HEAD, "+object.kind, i.head(object.name)) // the backend sends none
		i.ask("PUT If-Match, "+object.kind, i.put(object.name, []byte("new"), onlyIf(object.etag)), "404 NoSuchKey", "412")
		i.stillAbsent("a refused PUT If-Match, "+object.kind, object.name)
		i.ask("DELETE If-Match, "+object.kind, i.delete(object.name, &object.etag), "204", "404 NoSuchKey", "412")
		i.ask("DELETE, "+object.kind, i.delete(object.name, nil), "204")
	}
}

// stillAbsent asks whether a write that was refused left nothing behind all the same.
func (i *interview) stillAbsent(after, name string) {
	i.t.Helper()
	i.ask("GET after "+after, i.get(name, i.routed), "404 NoSuchKey")
}

// refused asks for conditional writes an existing object has to refuse, and reads it after each: an
// answer that says refused does not say the object is as it was.
func (i *interview) refused(round int) {
	name := fmt.Sprintf("existing-%s-%d", i.routing, round)
	first := []byte("first")
	created := i.put(name, first, onlyIfAbsent)
	i.ask("PUT If-None-Match: *, never written", created, "200")
	i.left("GET after a PUT If-None-Match, never written", name, first, created.etag)
	i.ask("PUT If-None-Match: *, existing", i.put(name, []byte("second"), onlyIfAbsent), "412")
	i.readBack("after a refused PUT If-None-Match", name, first, created.etag)
	i.ask("PUT If-Match, existing, another etag", i.put(name, []byte("second"), onlyIf(neverWritten)), "412")
	i.readBack("after a refused PUT If-Match", name, first, created.etag)
	i.ask("DELETE If-Match, existing, another etag", i.delete(name, aws.String(neverWritten)), "412")
	i.readBack("after a refused DELETE If-Match", name, first, created.etag)
	i.ask("HEAD, existing", i.head(name)) // the backend sends none
}

// askedListing is one listing to walk: the pages it asks for and the keys it must hold.
type askedListing struct {
	question string
	under    string
	maxKeys  *int32
	after    string
	want     []string
}

// walk reads a listing and holds it to the keys it is to have, in order. What is recorded is which elements
// each page has.
func (i *interview) walk(l askedListing) {
	i.t.Helper()
	in := &s3.ListObjectsV2Input{Bucket: &i.bucket, Prefix: i.key(l.under), MaxKeys: l.maxKeys}
	if l.after != "" {
		in.StartAfter = i.key(l.under + l.after)
	}
	var keys []string
	if err := i.pages(i.t.Context(), i.routed, in, func(page *s3.ListObjectsV2Output, listed wireReply) {
		last := "last page"
		if aws.ToBool(page.IsTruncated) {
			last = "more to come"
		}
		i.note("LIST "+l.question+", "+last, listed.holds("KeyCount", "IsTruncated", "NextContinuationToken"))
		for _, object := range page.Contents {
			if key, ours := strings.CutPrefix(aws.ToString(object.Key), *in.Prefix); ours {
				keys = append(keys, key)
			}
		}
	}); err != nil {
		i.t.Errorf("LIST %s (%s): %v", l.question, i.routing, err)
		return
	}
	if !slices.Equal(keys, l.want) {
		i.t.Errorf("LIST %s holds %q, want %q", l.question, keys, l.want)
	}
}

// keyOf quotes the key a listing gave an object, or says that it gave none.
func keyOf(object types.Object) string {
	if object.Key == nil {
		return "an object with no key"
	}
	return fmt.Sprintf("%q", *object.Key)
}

func (i *interview) listings(round int) {
	dir := fmt.Sprintf("list-%s-%d/", i.routing, round)
	many := []string{"a", "b", "c", "d", "e"}
	for _, name := range many {
		i.mustPut(dir+"many/"+name, []byte(name))
	}
	i.mustPut(dir+"one/a", []byte("a"))
	odd := []string{"a b", "a!", "a%2F", "a&b", "a+b", "a-b", "a/b", "a0", "aB", "a_b", "a~", "aé", "a日"}
	for _, name := range odd {
		i.mustPut(dir+"odd/"+name, []byte(name))
	}

	for _, l := range []askedListing{
		{question: "empty prefix", under: dir + "none/"},
		{question: "empty prefix, max-keys 1", under: dir + "none/", maxKeys: aws.Int32(1)},
		{question: "one key", under: dir + "one/", want: []string{"a"}},
		{question: "one key, max-keys 1", under: dir + "one/", maxKeys: aws.Int32(1), want: []string{"a"}},
		{question: "five keys", under: dir + "many/", want: many},
		{question: "five keys, max-keys 1", under: dir + "many/", maxKeys: aws.Int32(1), want: many},
		{question: "five keys, max-keys 2", under: dir + "many/", maxKeys: aws.Int32(2), want: many},
		{question: "five keys, max-keys 5", under: dir + "many/", maxKeys: aws.Int32(5), want: many},
		{question: "keys in byte order, max-keys 2", under: dir + "odd/", maxKeys: aws.Int32(2), want: odd},
		{question: "start-after a key, max-keys 2", under: dir + "many/", maxKeys: aws.Int32(2), after: "b", want: many[2:]},
		{question: "start-after no key, max-keys 2", under: dir + "many/", maxKeys: aws.Int32(2), after: "bb", want: many[2:]},
		{question: "start-after the last key", under: dir + "many/", after: "e"},
	} {
		i.walk(l)
	}

	i.describes(dir + "described/")

	if deleted := i.delete(dir+"one/a", nil); deleted.err != nil {
		i.t.Errorf("failed to delete the only key: %v", deleted.err)
	}
	i.walk(askedListing{question: "prefix just emptied", under: dir + "one/"})
}

// describes asks whether a listing gives each object the size and the ETag that its last write was answered
// with: of one just written, one written over, and one with nothing in it.
func (i *interview) describes(dir string) {
	i.t.Helper()
	i.mustPut(dir+"replaced", []byte("before"))
	want := map[string]string{}
	for name, body := range map[string]string{"empty": "", "replaced": "and after", "written": "written"} {
		etag := i.mustPut(dir+name, []byte(body))
		want[name] = fmt.Sprintf("size %d, ETag %s", len(body), etag)
	}
	in := &s3.ListObjectsV2Input{Bucket: &i.bucket, Prefix: i.key(dir)}
	if err := i.pages(i.t.Context(), i.routed, in, func(page *s3.ListObjectsV2Output, _ wireReply) {
		for _, object := range page.Contents {
			name := strings.TrimPrefix(aws.ToString(object.Key), *in.Prefix)
			answer := "the size and ETag of its last PUT"
			if object.Size == nil || object.ETag == nil {
				answer = "no size, or no ETag"
			} else if got := fmt.Sprintf("size %d, ETag %s", *object.Size, *object.ETag); got != want[name] {
				answer = "another size or ETag than its last PUT's"
			}
			i.note("LIST, what it says of an object "+name, answer)
		}
	}); err != nil {
		i.t.Errorf("LIST of described objects (%s): %v", i.routing, err)
	}
}

// readsBack writes an object and replaces it, and reads it after each: what comes back must be
// what was written, and never a 200 with nothing in it.
func (i *interview) readsBack(kind string, size, round int) {
	name := fmt.Sprintf("%s-%s-%d", kind, i.routing, round)
	first, second := bytes.Repeat([]byte("1"), size), bytes.Repeat([]byte("2"), size+1)

	created := i.put(name, first, onlyIfAbsent)
	if created.err != nil {
		i.t.Errorf("failed to create %s: %v", name, created.err)
		return
	}
	i.derived(kind+", created", first, created.etag)
	i.readBack(kind+", after its create", name, first, created.etag)
	replaced := i.put(name, second, onlyIf(created.etag))
	if replaced.err != nil {
		i.t.Errorf("failed to replace %s: %v", name, replaced.err)
		return
	}
	i.derived(kind+", replaced", second, replaced.etag)
	i.readBack(kind+", after an overwrite", name, second, replaced.etag)
}

// derived notes whether an object's ETag is the MD5 of its body, which makes it repeat whenever
// the body does. The backend may rest on neither answer, so it is only noted.
func (i *interview) derived(what string, body []byte, etag string) {
	got := "something else"
	if etag == fmt.Sprintf("%q", fmt.Sprintf("%x", md5.Sum(body))) {
		got = "the MD5 of the body"
	}
	i.note("ETag of "+what, got)
}

// rewritten asks whether an ETag comes back with the bytes it was given for: after an overwrite
// with the same ones, after others in between, and after a delete. And whether a condition on the
// ETag then holds, for a request that read the object before all of that. The backend may rest on
// neither, so nothing is wanted: only the recording says what the answers are. What is wanted is that
// the object is then as the answer says.
func (i *interview) rewritten(round int) {
	name := fmt.Sprintf("rewritten-%s-%d", i.routing, round)
	first := i.mustPut(name, []byte("same"))
	compare := func(question string) {
		got := "another"
		if i.mustPut(name, []byte("same")) == first {
			got = "the first one again"
		}
		i.note("ETag, same bytes "+question, got)
	}
	compare("over themselves")
	i.mustPut(name, []byte("other"))
	compare("after others")
	late := []byte("late")
	replaced := i.put(name, late, onlyIf(first))
	i.ask("PUT If-Match, its bytes back after others", replaced)
	etag := replaced.etag
	if replaced.err != nil {
		late, etag = []byte("same"), first
	}
	i.left("GET after a PUT If-Match, its bytes back after others", name, late, etag)
	if cleared := i.delete(name, nil); cleared.err != nil {
		i.t.Errorf("failed to delete %s: %v", name, cleared.err)
	}
	compare("after a delete")
	deleted := i.delete(name, &first)
	i.ask("DELETE If-Match, its bytes back after a delete", deleted)
	var kept []byte
	if deleted.err != nil {
		kept = []byte("same")
	}
	i.left("GET after a DELETE If-Match, its bytes back after a delete", name, kept, first)
}

// racer is one request of a race. A put writes a body of its own, so what the object holds afterwards
// says whose it is.
type racer struct {
	wireReply
	mine []byte // what a put writes, and nil for a delete
}

// contender is one kind of request in a race for the object of that name, all under one condition.
type contender func(i *interview, name string, r *racer, etag string)

func creates(i *interview, name string, r *racer, _ string) {
	r.wireReply = i.put(name, r.mine, onlyIfAbsent)
}

func swaps(i *interview, name string, r *racer, etag string) {
	r.wireReply = i.put(name, r.mine, onlyIf(etag))
}

func removes(i *interview, name string, r *racer, etag string) {
	r.mine, r.wireReply = nil, i.delete(name, &etag)
}

// answersPatience is how long the requests of a race wait for each other before they start.
const answersPatience = 30 * time.Second

// races has many requests contend for one object under one condition, of which storage may accept
// exactly one: that is what makes a lock, a claim and a FINISH exclusive.
func (i *interview) races(round int) {
	for _, race := range []struct {
		kind     string
		contends []contender
		exists   bool
	}{
		{kind: "creates", contends: []contender{creates}},
		{kind: "swaps", contends: []contender{swaps}, exists: true},
		{kind: "swaps and deletes", contends: []contender{swaps, removes}, exists: true},
	} {
		name, etag := fmt.Sprintf("race-%s-%s-%d", race.kind, i.routing, round), ""
		if race.exists {
			etag = i.mustPut(name, []byte("contended"))
		}
		question := fmt.Sprintf("%d %s at once", answersRacers, race.kind)
		i.raced(question, name, i.race(question, name, etag, race.contends...))
	}
}

// race sends as many requests as there are racers, of the kinds in turn, from one start.
func (i *interview) race(question, name, etag string, contends ...contender) []racer {
	i.t.Helper()
	i.start = newStart(answersRacers, answersPatience)
	racers := make([]racer, answersRacers)
	var running sync.WaitGroup
	for n := range racers {
		racers[n].mine = fmt.Appendf(nil, "racer %d", n)
		running.Go(func() { contends[n%len(contends)](i, name, &racers[n], etag) })
	}
	running.Wait()
	peak, err := i.start.overlapped()
	i.start = nil
	if err != nil {
		i.t.Errorf("%s (%s): %v", question, i.routing, err)
	}
	i.tally(question+", under way at once", fmt.Sprint(peak))
	return racers
}

// raced notes how a race ended: how many requests were accepted, and whether the object is as the one
// winner left it. The second is asked of the object, because a request that was refused may have
// changed it all the same.
func (i *interview) raced(question, name string, racers []racer) {
	i.t.Helper()
	won, err := winners(racers)
	if err != nil {
		i.t.Errorf("%s (%s): %v", question, i.routing, err)
		return
	}
	i.note(question, fmt.Sprintf("%d accepted", len(won)))
	if len(won) != 1 {
		i.t.Errorf("%s (%s): %d accepted, want one", question, i.routing, len(won))
		return
	}
	i.left("GET after "+question, name, won[0].mine, won[0].etag)
}

// winners returns the requests of a race that were accepted. The error says which of the others were not
// refused as a loser may be. Which refusal one gets depends on the order storage took them in, so they
// count as one answer: 412, 409, or, only once a delete won, that there is no such object.
func winners(racers []racer) (won []racer, err error) {
	for _, r := range racers {
		if r.err == nil {
			won = append(won, r)
		}
	}
	deleted := slices.ContainsFunc(won, func(r racer) bool { return r.mine == nil })
	for n, r := range racers {
		switch {
		case r.err == nil, isPreconditionFailed(r.err), isConditionalConflict(r.err):
		case deleted && r.absent():
		default:
			err = errors.Join(err, fmt.Errorf("request %d lost by %s, and a delete won: %t: %w", n, r, deleted, r.err))
		}
	}
	return won, err
}

// asWritten is the answer of an object that is as the accepted write left it.
const asWritten = "as the accepted write left it"

// left asks whether an object is as an accepted write left it: these bytes under this ETag, or, with no
// body, gone. The read is leader-routed however the writes were sent, as it is the state they left that
// is asked for and not what an unrouted read may answer.
func (i *interview) left(question, name string, body []byte, etag string) {
	i.t.Helper()
	read := i.get(name, true)
	if !i.settled(question, read) {
		return
	}
	got := standing(read, body, etag)
	i.note(question, got)
	if got != asWritten {
		i.t.Errorf("%s (%s): %s", question, i.routing, got)
	}
}

// standing says what a read found of an accepted write.
func standing(read wireReply, body []byte, etag string) string {
	switch {
	case body == nil && read.absent():
		return asWritten
	case body == nil:
		return "not seen to be gone after an accepted delete: " + read.String()
	case read.err != nil:
		return read.String()
	case !bytes.Equal(read.delivered, body):
		return "another write's body"
	case read.etag != etag:
		return "the accepted write's body, under another etag"
	}
	return asWritten
}

// noBucket asks a bucket that does not exist, under a name nobody else has, for each request that the
// backend reads a 404 of. None may say that the key is missing: that is the one 404 it takes for an
// absent object (isNoSuchKey).
func (i *interview) noBucket() {
	const noBucketAnswer = "404 NoSuchBucket"
	bucket, never := "fsm-check-"+strings.ToLower(ulid.Make().String()), neverWritten
	_, listed := i.list(i.t.Context(), i.routed, &s3.ListObjectsV2Input{Bucket: &bucket})
	i.ask("GET, no such bucket", i.getFrom(bucket, "absent", i.routed), noBucketAnswer)
	i.ask("LIST, no such bucket", listed, noBucketAnswer)
	i.ask("PUT If-Match, no such bucket", i.putTo(bucket, "absent", []byte("new"), onlyIf(never)), noBucketAnswer)
	i.ask("PUT If-None-Match: *, no such bucket", i.putTo(bucket, "absent", []byte("new"), onlyIfAbsent), noBucketAnswer)
	i.ask("DELETE If-Match, no such bucket", i.deleteFrom(i.t.Context(), i.routed, bucket, "absent", &never), noBucketAnswer)
	i.ask("DELETE, no such bucket", i.deleteFrom(i.t.Context(), i.routed, bucket, "absent", nil), noBucketAnswer)
}

func (i *interview) readBack(what, name string, want []byte, etag string) {
	i.t.Helper()
	read := i.get(name, i.routed)
	if !i.settled("GET "+what, read) {
		return
	}
	got := "what was written"
	switch {
	case read.err != nil:
		got = read.String()
	case len(read.delivered) == 0:
		got = "200 with no body"
	case !bytes.Equal(read.delivered, want):
		got = fmt.Sprintf("another body, %d bytes for %d", len(read.delivered), len(want))
	case read.etag != etag:
		got = "what was written, under another etag"
	}
	i.note("GET "+what, got)
	// Only a leader-routed read is one the backend makes, so only that is held to it.
	if got != "what was written" && i.routed {
		i.t.Errorf("GET %s: %s", what, got)
	}
}

// settings reads what the bucket says of itself, and changes nothing. The answers depend on where the
// bucket is and what the key may read, so no recording holds them.
func (i *interview) settings() {
	var rules int
	lifecycle := i.send(i.t.Context(), i.routed, func(ctx context.Context, _ *wireReply, opts ...func(*s3.Options)) error {
		out, err := i.client.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: &i.bucket}, opts...)
		if err == nil {
			rules = len(out.Rules)
		}
		return err
	})
	i.setting("lifecycle configuration", lifecycle, fmt.Sprintf("with %d rules", rules))

	var constraint types.BucketLocationConstraint
	location := i.send(i.t.Context(), i.routed, func(ctx context.Context, _ *wireReply, opts ...func(*s3.Options)) error {
		out, err := i.client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: &i.bucket}, opts...)
		if err == nil {
			constraint = out.LocationConstraint
		}
		return err
	})
	i.setting("location", location, fmt.Sprintf("with constraint %q", constraint))

	head := i.send(i.t.Context(), i.routed, func(ctx context.Context, _ *wireReply, opts ...func(*s3.Options)) error {
		_, err := i.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &i.bucket}, opts...)
		return err
	})
	var said []string
	for name, values := range head.header {
		if lower := strings.ToLower(name); strings.Contains(lower, "region") || strings.Contains(lower, "tigris") {
			said = append(said, lower+"="+strings.Join(values, ","))
		}
	}
	slices.Sort(said)
	i.setting("HEAD bucket", head, strings.Join(said, " "))
}

// setting counts an answer to a read of the bucket's settings, with what it said if it was given. That the key
// may not read them is an answer too.
func (i *interview) setting(question string, r wireReply, said string) {
	i.t.Helper()
	if !i.settled(question, r, http.StatusForbidden) {
		return
	}
	answer := r.String()
	if r.err == nil && said != "" {
		answer += " " + said
	}
	i.tally(question, answer)
}

// report prints the tally, which is what a note about a bucket quotes.
func (i *interview) report() {
	for _, question := range slices.Sorted(maps.Keys(i.answers)) {
		for _, answer := range slices.Sorted(maps.Keys(i.answers[question])) {
			i.t.Logf("%s  %4d x %s", question, i.answers[question][answer], answer)
		}
	}
}

// sweep deletes every object under the interview's own prefix and returns how many. Without an error the
// prefix is empty: a whole listing said so, and nothing went wrong on the way there.
//
// The bucket's own answer says what to delete, and what the bucket answers is what is being asked. So a page
// that cannot be believed fails the sweep for good, and a key outside the prefix is never deleted, since it is
// somebody else's object. Keys under the prefix are this run's alone, and go whatever page they were on.
func (i *interview) sweep(ctx context.Context) (deleted int, err error) {
	for range 3 {
		found := 0
		in := &s3.ListObjectsV2Input{Bucket: &i.bucket, Prefix: &i.prefix}
		listed := i.pages(ctx, true, in, func(page *s3.ListObjectsV2Output, _ wireReply) {
			for _, object := range page.Contents {
				key := aws.ToString(object.Key)
				if !strings.HasPrefix(key, i.prefix) {
					continue
				}
				found++
				if removed := i.deleteFrom(ctx, true, i.bucket, key, nil); removed.err != nil {
					err = errors.Join(err, fmt.Errorf("failed to delete %s: %w", key, removed.err))
					continue
				}
				deleted++
			}
		})
		if listed != nil {
			err = errors.Join(err, fmt.Errorf("failed to list %s: %w", i.prefix, listed))
			continue
		}
		if found == 0 {
			return deleted, err
		}
	}
	return deleted, errors.Join(err, fmt.Errorf("no whole listing of %s was empty", i.prefix))
}

// holdTo fails the test for every question whose answers are not the ones recorded.
func (i *interview) holdTo(recording map[string][]string) {
	i.t.Helper()
	questions := maps.Clone(recording)
	maps.Copy(questions, i.recorded)
	for _, question := range slices.Sorted(maps.Keys(questions)) {
		if got, want := i.recorded[question], recording[question]; !slices.Equal(got, want) {
			i.t.Errorf("%s: answered %q, and Tigris is recorded as answering %q", question, got, want)
		}
	}
}

func readRecording(t *testing.T) map[string][]string {
	t.Helper()
	raw, err := os.ReadFile(answersRecording)
	if err != nil {
		t.Fatalf("failed to read the recorded answers: %v", err)
	}
	var recording map[string][]string
	if err := json.Unmarshal(raw, &recording); err != nil {
		t.Fatalf("failed to read the recorded answers: %v", err)
	}
	return recording
}

// publish replaces the recording at path with what this interview was answered, if all of it went well: the
// questions, and the emptying of the prefix, which is done first.
func (i *interview) publish(path string) {
	i.t.Helper()
	i.clean()
	if i.t.Failed() {
		i.t.Log("the recording is left as it was")
		return
	}
	if err := replaceRecording(path, i.recorded); err != nil {
		i.t.Errorf("failed to record the answers: %v", err)
	}
}

// replaceRecording puts a recording in the place of the one at path, whole or not at all.
func replaceRecording(path string, recording map[string][]string) error {
	var raw bytes.Buffer
	out := json.NewEncoder(&raw)
	out.SetEscapeHTML(false)
	out.SetIndent("", "  ")
	if err := out.Encode(recording); err != nil {
		return err
	}
	// Beside it, so that the rename stays on one file system.
	draft, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(draft.Name()) // nothing is there once it is renamed
	_, err = draft.Write(raw.Bytes())
	if err := errors.Join(err, draft.Chmod(0o644), draft.Sync(), draft.Close()); err != nil {
		return err
	}
	return os.Rename(draft.Name(), path)
}

// TestFakeAnswersLikeTigris holds the in-memory S3 to what Tigris answered to the same requests.
// Every other test of the object backend believes the fake, so a difference is a fault of the fake:
// correct it there, and never in the recording, which only TestBucketAnswers writes.
func TestFakeAnswersLikeTigris(t *testing.T) {
	f := fake.NewS3(t)
	i := newInterview(t, f.Client(), f.Bucket())
	i.run()
	i.holdTo(readRecording(t))
}

// TestBucketAnswers asks a real bucket the questions the backend's handling of storage rests on,
// and logs every answer. It fails where an answer is not one the backend expects, or not the one
// recorded. It is about what the provider answers and not about consistency between regions, which
// cmd/storageprobe checks. Everything it writes is under one prefix of its own, which it empties.
// Run it with -v:
//
//	FSM_ANSWERS_BUCKET=<bucket> go test -run TestBucketAnswers -v -count=1 .
//
// To record a Tigris bucket's answers anew, add FSM_ANSWERS_RECORD=1. A run that failed, or that could not
// empty its prefix, records nothing.
func TestBucketAnswers(t *testing.T) {
	bucket := os.Getenv(answersBucketEnv)
	if bucket == "" {
		t.Skipf("%s is not set", answersBucketEnv)
	}
	cfg, err := awsconfig.LoadDefaultConfig(t.Context(), awsconfig.WithDefaultRegion("auto"))
	if err != nil {
		t.Fatalf("failed to load AWS config: %v", err)
	}
	i := newInterview(t, s3.NewFromConfig(cfg), bucket)
	i.run()
	if os.Getenv(answersRecordEnv) != "" {
		i.publish(answersRecording)
		return
	}
	i.holdTo(readRecording(t))
}

// strayListing adds a key to every listing that passes through it.
type strayListing struct {
	next s3.HTTPClient
	key  string
}

func (l strayListing) Do(req *http.Request) (*http.Response, error) {
	resp, err := l.next.Do(req)
	if err != nil || req.URL.Query().Get("list-type") != "2" {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	const end = "</ListBucketResult>"
	body = bytes.Replace(body, []byte(end), []byte("<Contents><Key>"+l.key+"</Key></Contents>"+end), 1)
	held := bytes.Count(body, []byte("<Contents>"))
	body = bytes.Replace(body, fmt.Appendf(nil, "<KeyCount>%d</KeyCount>", held-1), fmt.Appendf(nil, "<KeyCount>%d</KeyCount>", held), 1)
	resp.Body, resp.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	resp.Header.Del("Content-Length")
	return resp, nil
}

// everyKey returns the keys of all that a fake holds.
func everyKey(t *testing.T, f *fake.S3) (keys []string) {
	t.Helper()
	bucket := f.Bucket()
	i := &interview{t: t, client: recorded(f.Client()), bucket: bucket}
	if err := i.pages(t.Context(), true, &s3.ListObjectsV2Input{Bucket: &bucket}, func(page *s3.ListObjectsV2Output, _ wireReply) {
		for _, object := range page.Contents {
			keys = append(keys, aws.ToString(object.Key))
		}
	}); err != nil {
		t.Fatalf("failed to list the fake: %v", err)
	}
	return keys
}

// TestSweepDeletesOnlyItsOwn covers a bucket whose listing of the interview's prefix holds an object
// from outside it: that object survives and is reported, and the interview's own are still deleted.
func TestSweepDeletesOnlyItsOwn(t *testing.T) {
	const prefix = "fsm-check/01/"
	for _, stray := range []string{"fsm/runs/somebody", "fsm-check/02/somebody", "fsm-check/01"} {
		t.Run(stray, func(t *testing.T) {
			f := fake.NewS3(t)
			i := &interview{t: t, bucket: f.Bucket(), prefix: prefix, client: recorded(s3.New(f.Client().Options(), func(o *s3.Options) {
				o.HTTPClient = strayListing{next: o.HTTPClient, key: stray}
			}))}
			for _, key := range []string{stray, prefix + "a", prefix + "b"} {
				if _, err := f.Client().PutObject(t.Context(), &s3.PutObjectInput{Bucket: &i.bucket, Key: &key, Body: strings.NewReader(key), IfNoneMatch: aws.String("*")}); err != nil {
					t.Fatalf("failed to write %s: %v", key, err)
				}
			}

			deleted, err := i.sweep(t.Context())
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%q", stray)) {
				t.Errorf("the sweep reports %v, want an error that names %s", err, stray)
			}
			if deleted != 2 {
				t.Errorf("the sweep deleted %d objects, want its own 2", deleted)
			}
			if left := everyKey(t, f); !slices.Equal(left, []string{stray}) {
				t.Errorf("%q are left, want only %s", left, stray)
			}
		})
	}
}

// cutGets fails every GET of an object in transport while cut is set.
type cutGets struct {
	next s3.HTTPClient
	cut  *bool
}

func (c cutGets) Do(req *http.Request) (*http.Response, error) {
	if *c.cut && req.Method == http.MethodGet {
		return nil, errors.New("connection reset")
	}
	return c.next.Do(req)
}

// TestAbsenceIsTheReadsOwnAnswer covers a read after a delete that gets no answer, just after another
// request was told 404 NoSuchKey: it says nothing of the object, which is still there.
func TestAbsenceIsTheReadsOwnAnswer(t *testing.T) {
	f, cut := fake.NewS3(t), false
	client := s3.New(f.Client().Options(), func(o *s3.Options) { o.HTTPClient = cutGets{next: o.HTTPClient, cut: &cut} })
	i := newInterview(t, client, f.Bucket())
	i.mustPut("there", []byte("there"))
	if never := i.get("never", true); !never.absent() || standing(never, nil, "") != asWritten {
		t.Fatalf("a read of a key never written: %s: %v, want it absent", never, never.err)
	}

	cut = true
	read := i.get("there", true)
	cut = false
	if read.answered() || read.absent() || read.String() != "no answer" {
		t.Errorf("a read that failed in transport has the answer %s, want none", read)
	}
	if got := standing(read, nil, ""); got == asWritten {
		t.Error("a read that failed in transport shows the object is gone")
	}
}

// TestLosersOfARace covers what a refused request of a race may be told. That there is no such object
// is a loser's answer only when a delete won.
func TestLosersOfARace(t *testing.T) {
	f := fake.NewS3(t)
	i := newInterview(t, f.Client(), f.Bucket())
	held := i.mustPut("held", []byte("held"))
	put := racer{mine: []byte("new"), wireReply: i.put("held", []byte("new"), onlyIf(held))}
	refused := racer{mine: []byte("late"), wireReply: i.put("held", []byte("late"), onlyIf(held))}
	missing := racer{mine: []byte("late"), wireReply: i.put("never", []byte("late"), onlyIf(held))}
	deleted := racer{wireReply: i.delete("held", &put.etag)}
	unanswered := racer{mine: []byte("late"), wireReply: wireReply{err: errors.New("connection reset")}}

	for _, tc := range []struct {
		name   string
		racers []racer
		want   bool
	}{
		{name: "a put won, a loser is refused", racers: []racer{put, refused}, want: true},
		{name: "a put won, a loser finds nothing", racers: []racer{missing, put}},
		{name: "a delete won, a loser is refused", racers: []racer{deleted, refused}, want: true},
		{name: "a delete won, a loser finds nothing", racers: []racer{missing, deleted}, want: true},
		{name: "nobody won, all find nothing", racers: []racer{missing, missing}},
		{name: "a loser has no answer", racers: []racer{deleted, unanswered}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := winners(tc.racers); (err == nil) != tc.want {
				t.Errorf("winners: %v, want the losers accepted: %t", err, tc.want)
			}
		})
	}
}
