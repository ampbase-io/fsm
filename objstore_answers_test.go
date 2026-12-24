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
	"os"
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
	// answersRepeats is how often each question is asked, answersRounds how often an object is
	// written, read, replaced and read again.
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
	err  error
}

// answered reports whether storage answered, and the SDK could read it.
func (r wireReply) answered() bool { return r.status != 0 && (r.err == nil || r.status >= 300) }

// absent reports whether this very request was told there is no such object. A request that failed any
// other way says nothing of the object.
func (r wireReply) absent() bool {
	refusal, ok := errors.AsType[smithy.APIError](r.err)
	return ok && refusal.ErrorCode() == "NoSuchKey" && r.status == http.StatusNotFound
}

// wireKey is the context key under which a request carries the place for its answer.
type wireKey struct{}

// send makes one request, which must use the context it is given, and returns what became of it.
func send(ctx context.Context, request func(context.Context) (etag *string, err error)) wireReply {
	var r wireReply
	etag, err := request(context.WithValue(ctx, wireKey{}, &r.wireAnswer))
	r.etag, r.err = aws.ToString(etag), err
	return r
}

// answerRecorder gives each request made through send its answer as it arrived.
type answerRecorder struct{ next s3.HTTPClient }

func (r answerRecorder) Do(req *http.Request) (*http.Response, error) {
	resp, err := r.next.Do(req)
	answer, asked := req.Context().Value(wireKey{}).(*wireAnswer)
	if err != nil || !asked {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	*answer = wireAnswer{status: resp.StatusCode, header: resp.Header, body: body}
	return resp, nil
}

// interview asks one bucket what the backend rests on, under a prefix of its own, and tallies the
// answers by question.
type interview struct {
	t      *testing.T
	client *s3.Client
	bucket string
	prefix string

	// opts is the routing the requests carry: leaderRouted, or nothing.
	opts    []func(*s3.Options)
	routing string

	// answers counts every answer. recorded is what a recording holds of them: the distinct answers
	// to a leader-routed request, the only kind the backend makes.
	answers  map[string]map[string]int
	recorded map[string][]string
}

// newInterview prepares to ask the bucket behind client, under a prefix nothing else uses, and
// empties that prefix when the test ends.
func newInterview(t *testing.T, client *s3.Client, bucket string) *interview {
	i := &interview{
		t: t, bucket: bucket,
		prefix:   "fsm-check/" + ulid.Make().String() + "/",
		answers:  map[string]map[string]int{},
		recorded: map[string][]string{},
		// A retry would hide the first answer.
		client: s3.New(client.Options(), func(o *s3.Options) {
			o.UsePathStyle, o.Retryer = true, aws.NopRetryer{}
			o.DisableLogOutputChecksumValidationSkipped = true
			o.HTTPClient = answerRecorder{next: o.HTTPClient}
		}),
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		deleted, err := i.sweep(ctx)
		if err != nil {
			t.Errorf("cleaning up after %d deletes: %v", deleted, err)
			return
		}
		t.Logf("deleted %d objects; a listing of %s is empty", deleted, i.prefix)
	})
	return i
}

// run asks every question, with the leader-routing header and without.
func (i *interview) run() {
	defer i.report()
	for _, routing := range []struct {
		name string
		opts []func(*s3.Options)
	}{
		{"routed", []func(*s3.Options){leaderRouted}},
		{"unrouted", nil},
	} {
		i.routing, i.opts = routing.name, routing.opts
		for round := range answersRepeats {
			i.settings()
			i.missing(round)
			i.refused(round)
			i.listings(round)
			i.rewritten(round)
			i.races(round)
			i.noBucket()
		}
		for round := range answersRounds {
			i.readsBack("roster", 600, round)
			i.readsBack("manifest", 4096, round)
		}
	}
}

func (i *interview) key(name string) *string { return aws.String(i.prefix + name) }

// note counts an answer that says how the provider behaves, which is what a recording is of.
func (i *interview) note(question, answer string) {
	i.tally(question, answer)
	if i.opts == nil || slices.Contains(i.recorded[question], answer) {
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

// ask notes the answer a request was given, and fails the test unless it is one of those the backend
// takes for what it is: a status alone where that is all the backend reads, and a status and code where
// it reads both. With none given the answer is only noted.
func (i *interview) ask(question string, r wireReply, want ...string) {
	i.t.Helper()
	if !r.answered() {
		i.t.Errorf("%s (%s): %s: %v", question, i.routing, r, r.err)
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
	return send(i.t.Context(), func(ctx context.Context) (*string, error) {
		out, err := i.client.PutObject(ctx, in, i.opts...)
		if err != nil {
			return nil, err
		}
		return out.ETag, nil
	})
}

func (i *interview) get(name string, opts ...func(*s3.Options)) wireReply {
	return i.getFrom(i.bucket, *i.key(name), opts...)
}

func (i *interview) getFrom(bucket, key string, opts ...func(*s3.Options)) wireReply {
	return send(i.t.Context(), func(ctx context.Context) (*string, error) {
		out, err := i.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key}, opts...)
		if err != nil {
			return nil, err
		}
		return out.ETag, nil
	})
}

func (i *interview) head(name string) wireReply {
	return send(i.t.Context(), func(ctx context.Context) (*string, error) {
		_, err := i.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &i.bucket, Key: i.key(name)}, i.opts...)
		return nil, err
	})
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
	return i.deleteFrom(i.bucket, *i.key(name), etag)
}

func (i *interview) deleteFrom(bucket, key string, etag *string) wireReply {
	return send(i.t.Context(), func(ctx context.Context) (*string, error) {
		_, err := i.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: etag}, i.opts...)
		return nil, err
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
		i.ask("GET, "+object.kind, i.get(object.name, i.opts...), "404 NoSuchKey")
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
	i.ask("GET after "+after, i.get(name, i.opts...), "404 NoSuchKey")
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

// walk reads every page of a listing, holding each to what the backend refuses a page for: a count
// and a truncation flag on the wire, a count that is the keys it holds, a token exactly when there
// is more, the bucket and prefix it was asked for where it names them, and no token twice.
func (i *interview) walk(l askedListing) {
	i.t.Helper()
	in := &s3.ListObjectsV2Input{Bucket: &i.bucket, Prefix: i.key(l.under), MaxKeys: l.maxKeys}
	if l.after != "" {
		in.StartAfter = i.key(l.under + l.after)
	}
	var keys []string
	seen := map[string]bool{}
	for n := 1; ; n++ {
		var page *s3.ListObjectsV2Output
		listed := send(i.t.Context(), func(ctx context.Context) (_ *string, err error) {
			page, err = i.client.ListObjectsV2(ctx, in, i.opts...)
			return nil, err
		})
		if listed.err != nil {
			i.t.Errorf("LIST %s, page %d: %v", l.question, n, listed.err)
			return
		}
		more, token := aws.ToBool(page.IsTruncated), aws.ToString(page.NextContinuationToken)
		last := "last page"
		if more {
			last = "more to come"
		}
		i.note("LIST "+l.question+", "+last, listed.holds("KeyCount", "IsTruncated", "NextContinuationToken"))
		if !listed.has("KeyCount") || !listed.has("IsTruncated") ||
			int(aws.ToInt32(page.KeyCount)) != len(page.Contents) || more != (token != "") ||
			(page.Name != nil && *page.Name != i.bucket) || (page.Prefix != nil && *page.Prefix != *in.Prefix) {
			i.t.Errorf("LIST %s, page %d is not one the backend uses:\n%s", l.question, n, listed.body)
		}
		for _, object := range page.Contents {
			keys = append(keys, strings.TrimPrefix(aws.ToString(object.Key), *in.Prefix))
		}
		if !more {
			break
		}
		if seen[token] {
			i.t.Errorf("LIST %s, page %d repeats a continuation token", l.question, n)
			return
		}
		seen[token] = true
		in.ContinuationToken = &token
	}
	if !slices.Equal(keys, l.want) {
		i.t.Errorf("LIST %s holds %q, want %q", l.question, keys, l.want)
	}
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

	if deleted := i.delete(dir+"one/a", nil); deleted.err != nil {
		i.t.Errorf("failed to delete the only key: %v", deleted.err)
	}
	i.walk(askedListing{question: "prefix just emptied", under: dir + "one/"})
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

// races has many requests contend for one object under one condition, of which storage may accept
// exactly one: that is what makes a lock, a claim and a FINISH exclusive.
func (i *interview) races(round int) {
	create := func(name string, r *racer, _ string) { r.wireReply = i.put(name, r.mine, onlyIfAbsent) }
	swap := func(name string, r *racer, etag string) { r.wireReply = i.put(name, r.mine, onlyIf(etag)) }
	remove := func(name string, r *racer, etag string) { r.mine, r.wireReply = nil, i.delete(name, &etag) }

	for _, race := range []struct {
		kind     string
		contends []func(name string, r *racer, etag string)
		exists   bool
	}{
		{kind: "creates", contends: []func(string, *racer, string){create}},
		{kind: "swaps", contends: []func(string, *racer, string){swap}, exists: true},
		{kind: "swaps and deletes", contends: []func(string, *racer, string){swap, remove}, exists: true},
	} {
		name, etag := fmt.Sprintf("race-%s-%s-%d", race.kind, i.routing, round), ""
		if race.exists {
			etag = i.mustPut(name, []byte("contended"))
		}
		racers := make([]racer, answersRacers)
		var running sync.WaitGroup
		for n := range racers {
			racers[n].mine = fmt.Appendf(nil, "racer %d", n)
			running.Go(func() { race.contends[n%len(race.contends)](name, &racers[n], etag) })
		}
		running.Wait()
		i.raced(fmt.Sprintf("%d %s at once", answersRacers, race.kind), name, racers)
	}
}

// raced notes how a race ended: how many requests were accepted, and whether the object is as the one
// winner left it. The second is asked of the object, because a request that was refused may have
// changed it all the same.
func (i *interview) raced(question, name string, racers []racer) {
	i.t.Helper()
	won, err := winners(racers)
	if err != nil {
		i.t.Errorf("%s (%s): %v", question, i.routing, err)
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
	read := i.get(name, leaderRouted)
	if !read.answered() {
		i.t.Errorf("%s (%s): %s: %v", question, i.routing, read, read.err)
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
	case !bytes.Equal(read.body, body):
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
	i.ask("GET, no such bucket", i.getFrom(bucket, "absent", i.opts...), noBucketAnswer)
	i.ask("LIST, no such bucket", send(i.t.Context(), func(ctx context.Context) (*string, error) {
		_, err := i.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket}, i.opts...)
		return nil, err
	}), noBucketAnswer)
	i.ask("PUT If-Match, no such bucket", i.putTo(bucket, "absent", []byte("new"), onlyIf(never)), noBucketAnswer)
	i.ask("PUT If-None-Match: *, no such bucket", i.putTo(bucket, "absent", []byte("new"), onlyIfAbsent), noBucketAnswer)
	i.ask("DELETE If-Match, no such bucket", i.deleteFrom(bucket, "absent", &never), noBucketAnswer)
	i.ask("DELETE, no such bucket", i.deleteFrom(bucket, "absent", nil), noBucketAnswer)
}

func (i *interview) readBack(what, name string, want []byte, etag string) {
	i.t.Helper()
	read := i.get(name, i.opts...)
	if !read.answered() {
		i.t.Errorf("GET %s (%s): %s: %v", what, i.routing, read, read.err)
		return
	}
	got := "what was written"
	switch {
	case read.err != nil:
		got = read.String()
	case len(read.body) == 0:
		got = "200 with no body"
	case !bytes.Equal(read.body, want):
		got = fmt.Sprintf("another body, %d bytes for %d", len(read.body), len(want))
	case read.etag != etag:
		got = "what was written, under another etag"
	}
	i.note("GET "+what, got)
	// Only a leader-routed read is one the backend makes, so only that is held to it.
	if got != "what was written" && i.opts != nil {
		i.t.Errorf("GET %s: %s", what, got)
	}
}

// settings reads what the bucket says of itself, and changes nothing. The answers depend on where the
// bucket is and what the key may read, so no recording holds them.
func (i *interview) settings() {
	var rules int
	lifecycle := send(i.t.Context(), func(ctx context.Context) (*string, error) {
		out, err := i.client.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: &i.bucket}, i.opts...)
		if err == nil {
			rules = len(out.Rules)
		}
		return nil, err
	})
	answer := lifecycle.String()
	if lifecycle.err == nil {
		answer = fmt.Sprintf("200 with %d rules", rules)
	}
	i.tally("lifecycle configuration", answer)

	var constraint types.BucketLocationConstraint
	location := send(i.t.Context(), func(ctx context.Context) (*string, error) {
		out, err := i.client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: &i.bucket}, i.opts...)
		if err == nil {
			constraint = out.LocationConstraint
		}
		return nil, err
	})
	answer = location.String()
	if location.err == nil {
		answer = fmt.Sprintf("200 with constraint %q", constraint)
	}
	i.tally("location", answer)

	head := send(i.t.Context(), func(ctx context.Context) (*string, error) {
		_, err := i.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &i.bucket}, i.opts...)
		return nil, err
	})
	said := []string{head.String()}
	for name, values := range head.header {
		if lower := strings.ToLower(name); strings.Contains(lower, "region") || strings.Contains(lower, "tigris") {
			said = append(said, lower+"="+strings.Join(values, ","))
		}
	}
	slices.Sort(said[1:])
	i.tally("HEAD bucket", strings.Join(said, " "))
}

// report prints the tally, which is what a note about a bucket quotes.
func (i *interview) report() {
	for _, question := range slices.Sorted(maps.Keys(i.answers)) {
		for _, answer := range slices.Sorted(maps.Keys(i.answers[question])) {
			i.t.Logf("%s  %4d x %s", question, i.answers[question][answer], answer)
		}
	}
}

// sweep deletes every object under the interview's own prefix and returns how many. An error says
// what may be left, or what the listing had no business holding.
//
// The bucket's own answer says what to delete, and what the bucket answers is what is being asked. So
// a key outside the prefix, which a listing of it must not hold, is never deleted: it is reported,
// and is somebody else's object.
func (i *interview) sweep(ctx context.Context) (deleted int, err error) {
	foreign := map[string]error{}
	var failed error
	for range 3 {
		failed = nil
		found := 0
		pages := s3.NewListObjectsV2Paginator(i.client, &s3.ListObjectsV2Input{Bucket: &i.bucket, Prefix: &i.prefix})
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx, leaderRouted)
			if err != nil {
				failed = errors.Join(failed, fmt.Errorf("failed to list %s: %w", i.prefix, err))
				break
			}
			for _, object := range page.Contents {
				key := aws.ToString(object.Key)
				if !strings.HasPrefix(key, i.prefix) {
					foreign[key] = fmt.Errorf("a listing of %s holds %q, which is not this run's: it was not deleted", i.prefix, key)
					continue
				}
				found++
				if _, err := i.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &i.bucket, Key: &key}, leaderRouted); err != nil {
					failed = errors.Join(failed, fmt.Errorf("failed to delete %s: %w", key, err))
					continue
				}
				deleted++
			}
		}
		if found == 0 {
			return deleted, errors.Join(append(slices.Collect(maps.Values(foreign)), failed)...)
		}
	}
	failed = errors.Join(failed, fmt.Errorf("objects are still listed under %s", i.prefix))
	return deleted, errors.Join(append(slices.Collect(maps.Values(foreign)), failed)...)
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

func writeRecording(t *testing.T, recording map[string][]string) {
	t.Helper()
	var raw bytes.Buffer
	out := json.NewEncoder(&raw)
	out.SetEscapeHTML(false)
	out.SetIndent("", "  ")
	if err := out.Encode(recording); err != nil {
		t.Fatalf("failed to encode the answers: %v", err)
	}
	if err := os.WriteFile(answersRecording, raw.Bytes(), 0o644); err != nil {
		t.Fatalf("failed to record the answers: %v", err)
	}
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
// To record a Tigris bucket's answers anew, add FSM_ANSWERS_RECORD=1. A run that failed records
// nothing.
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
	switch {
	case os.Getenv(answersRecordEnv) == "":
		i.holdTo(readRecording(t))
	case t.Failed():
		t.Log("the recording is left as it was")
	default:
		writeRecording(t, i.recorded)
	}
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
	resp.Body, resp.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	resp.Header.Del("Content-Length")
	return resp, nil
}

// TestSweepDeletesOnlyItsOwn covers a bucket whose listing of the interview's prefix holds an object
// from outside it: that object survives and is reported, and the interview's own are still deleted.
func TestSweepDeletesOnlyItsOwn(t *testing.T) {
	const prefix = "fsm-check/01/"
	for _, stray := range []string{"fsm/runs/somebody", "fsm-check/02/somebody", "fsm-check/01"} {
		t.Run(stray, func(t *testing.T) {
			f := fake.NewS3(t)
			i := &interview{t: t, bucket: f.Bucket(), prefix: prefix, client: s3.New(f.Client().Options(), func(o *s3.Options) {
				o.HTTPClient = strayListing{next: o.HTTPClient, key: stray}
			})}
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
			left, err := f.Client().ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: &i.bucket})
			if err != nil {
				t.Fatalf("failed to list what is left: %v", err)
			}
			if len(left.Contents) != 1 || aws.ToString(left.Contents[0].Key) != stray {
				t.Errorf("%d objects are left, want only %s", len(left.Contents), stray)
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
	if never := i.get("never", leaderRouted); !never.absent() || standing(never, nil, "") != asWritten {
		t.Fatalf("a read of a key never written: %s: %v, want it absent", never, never.err)
	}

	cut = true
	read := i.get("there", leaderRouted)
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
