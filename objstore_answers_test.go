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
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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

// answerRecorder keeps the last answer a client was given.
type answerRecorder struct {
	next s3.HTTPClient

	mu   sync.Mutex
	last wireAnswer
}

func (r *answerRecorder) Do(req *http.Request) (*http.Response, error) {
	resp, err := r.next.Do(req)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))

	r.mu.Lock()
	defer r.mu.Unlock()
	r.last = wireAnswer{status: resp.StatusCode, header: resp.Header, body: body}
	return resp, nil
}

func (r *answerRecorder) answer() wireAnswer {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last
}

// interview asks one bucket what the backend rests on, under a prefix of its own, and tallies the
// answers by question.
type interview struct {
	t      *testing.T
	client *s3.Client
	wire   *answerRecorder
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
	wire := &answerRecorder{}
	i := &interview{
		t: t, wire: wire, bucket: bucket,
		prefix:   "fsm-check/" + ulid.Make().String() + "/",
		answers:  map[string]map[string]int{},
		recorded: map[string][]string{},
		// A retry would hide the first answer.
		client: s3.New(client.Options(), func(o *s3.Options) {
			o.UsePathStyle, o.Retryer = true, aws.NopRetryer{}
			o.DisableLogOutputChecksumValidationSkipped = true
			wire.next, o.HTTPClient = o.HTTPClient, wire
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

// ask notes the answer on the wire to the request just made, and fails the test unless it is one
// of those the backend takes for what it is: a status alone where that is all the backend reads,
// and a status and code where it reads both. With none given the answer is only noted.
func (i *interview) ask(question string, err error, want ...string) {
	i.t.Helper()
	if _, answered := errors.AsType[*awshttp.ResponseError](err); err != nil && !answered {
		i.t.Errorf("%s: no answer: %v", question, err)
		return
	}
	got := i.wire.answer().String()
	i.note(question, got)
	if len(want) > 0 && !slices.ContainsFunc(want, func(w string) bool { return got == w || strings.HasPrefix(got, w+" ") }) {
		i.t.Errorf("%s (%s): answered %s, want one of %q", question, i.routing, got, want)
	}
}

func (i *interview) put(name string, body []byte, conditions ...func(*s3.PutObjectInput)) (etag string, err error) {
	in := &s3.PutObjectInput{Bucket: &i.bucket, Key: i.key(name), Body: bytes.NewReader(body)}
	for _, condition := range conditions {
		condition(in)
	}
	out, err := i.client.PutObject(i.t.Context(), in, i.opts...)
	if err != nil {
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

func (i *interview) mustPut(name string, body []byte) string {
	i.t.Helper()
	etag, err := i.put(name, body)
	if err != nil {
		i.t.Fatalf("failed to write %s: %v", name, err)
	}
	return etag
}

func onlyIf(etag string) func(*s3.PutObjectInput) {
	return func(in *s3.PutObjectInput) { in.IfMatch = &etag }
}

func onlyIfAbsent(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") }

func (i *interview) delete(name string, etag *string) error {
	_, err := i.client.DeleteObject(i.t.Context(), &s3.DeleteObjectInput{Bucket: &i.bucket, Key: i.key(name), IfMatch: etag}, i.opts...)
	return err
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
		_, err := i.client.GetObject(i.t.Context(), &s3.GetObjectInput{Bucket: &i.bucket, Key: i.key(object.name)}, i.opts...)
		i.ask("GET, "+object.kind, err, "404 NoSuchKey")
		_, err = i.client.HeadObject(i.t.Context(), &s3.HeadObjectInput{Bucket: &i.bucket, Key: i.key(object.name)}, i.opts...)
		i.ask("HEAD, "+object.kind, err) // the backend sends none
		_, err = i.put(object.name, []byte("new"), onlyIf(object.etag))
		i.ask("PUT If-Match, "+object.kind, err, "404", "412")
		i.stillAbsent("a refused PUT If-Match, "+object.kind, object.name)
		i.ask("DELETE If-Match, "+object.kind, i.delete(object.name, &object.etag), "204", "404", "412")
		i.ask("DELETE, "+object.kind, i.delete(object.name, nil), "204")
	}
}

// stillAbsent asks whether a write that was refused left nothing behind all the same.
func (i *interview) stillAbsent(after, name string) {
	i.t.Helper()
	_, err := i.client.GetObject(i.t.Context(), &s3.GetObjectInput{Bucket: &i.bucket, Key: i.key(name)}, i.opts...)
	i.ask("GET after "+after, err, "404 NoSuchKey")
}

// refused asks for conditional writes an existing object has to refuse, and reads it after each: an
// answer that says refused does not say the object is as it was.
func (i *interview) refused(round int) {
	name := fmt.Sprintf("existing-%s-%d", i.routing, round)
	first := []byte("first")
	etag, err := i.put(name, first, onlyIfAbsent)
	i.ask("PUT If-None-Match: *, never written", err, "200")
	i.left("GET after a PUT If-None-Match, never written", name, first, etag)
	_, err = i.put(name, []byte("second"), onlyIfAbsent)
	i.ask("PUT If-None-Match: *, existing", err, "412")
	i.readBack("after a refused PUT If-None-Match", name, first, etag)
	_, err = i.put(name, []byte("second"), onlyIf(neverWritten))
	i.ask("PUT If-Match, existing, another etag", err, "412")
	i.readBack("after a refused PUT If-Match", name, first, etag)
	i.ask("DELETE If-Match, existing, another etag", i.delete(name, aws.String(neverWritten)), "412")
	i.readBack("after a refused DELETE If-Match", name, first, etag)
	_, err = i.client.HeadObject(i.t.Context(), &s3.HeadObjectInput{Bucket: &i.bucket, Key: i.key(name)}, i.opts...)
	i.ask("HEAD, existing", err) // the backend sends none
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
		page, err := i.client.ListObjectsV2(i.t.Context(), in, i.opts...)
		if err != nil {
			i.t.Errorf("LIST %s, page %d: %v", l.question, n, err)
			return
		}
		wire, more, token := i.wire.answer(), aws.ToBool(page.IsTruncated), aws.ToString(page.NextContinuationToken)
		last := "last page"
		if more {
			last = "more to come"
		}
		i.note("LIST "+l.question+", "+last, wire.holds("KeyCount", "IsTruncated", "NextContinuationToken"))
		if !wire.has("KeyCount") || !wire.has("IsTruncated") ||
			int(aws.ToInt32(page.KeyCount)) != len(page.Contents) || more != (token != "") ||
			(page.Name != nil && *page.Name != i.bucket) || (page.Prefix != nil && *page.Prefix != *in.Prefix) {
			i.t.Errorf("LIST %s, page %d is not one the backend uses:\n%s", l.question, n, wire.body)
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

	if err := i.delete(dir+"one/a", nil); err != nil {
		i.t.Errorf("failed to delete the only key: %v", err)
	}
	i.walk(askedListing{question: "prefix just emptied", under: dir + "one/"})
}

// readsBack writes an object and replaces it, and reads it after each: what comes back must be
// what was written, and never a 200 with nothing in it.
func (i *interview) readsBack(kind string, size, round int) {
	name := fmt.Sprintf("%s-%s-%d", kind, i.routing, round)
	first, second := bytes.Repeat([]byte("1"), size), bytes.Repeat([]byte("2"), size+1)

	created, err := i.put(name, first, onlyIfAbsent)
	if err != nil {
		i.t.Errorf("failed to create %s: %v", name, err)
		return
	}
	i.derived(kind+", created", first, created)
	i.readBack(kind+", after its create", name, first, created)
	replaced, err := i.put(name, second, onlyIf(created))
	if err != nil {
		i.t.Errorf("failed to replace %s: %v", name, err)
		return
	}
	i.derived(kind+", replaced", second, replaced)
	i.readBack(kind+", after an overwrite", name, second, replaced)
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
	etag, err := i.put(name, late, onlyIf(first))
	i.ask("PUT If-Match, its bytes back after others", err)
	if err != nil {
		late, etag = []byte("same"), first
	}
	i.left("GET after a PUT If-Match, its bytes back after others", name, late, etag)
	if err := i.delete(name, nil); err != nil {
		i.t.Errorf("failed to delete %s: %v", name, err)
	}
	compare("after a delete")
	err = i.delete(name, &first)
	i.ask("DELETE If-Match, its bytes back after a delete", err)
	var kept []byte
	if err != nil {
		kept = []byte("same")
	}
	i.left("GET after a DELETE If-Match, its bytes back after a delete", name, kept, first)
}

// racer is one request of a race. A put writes a body of its own, so what the object holds afterwards
// says whose it is.
type racer struct {
	body []byte // nil for a delete
	etag string // of what it wrote, if it was accepted
	err  error
}

// races has many requests contend for one object under one condition, of which storage may accept
// exactly one: that is what makes a lock, a claim and a FINISH exclusive.
func (i *interview) races(round int) {
	create := func(name string, r *racer, _ string) { r.etag, r.err = i.put(name, r.body, onlyIfAbsent) }
	swap := func(name string, r *racer, etag string) { r.etag, r.err = i.put(name, r.body, onlyIf(etag)) }
	remove := func(name string, r *racer, etag string) { r.body, r.err = nil, i.delete(name, &etag) }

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
			racers[n].body = fmt.Appendf(nil, "racer %d", n)
			running.Go(func() { race.contends[n%len(race.contends)](name, &racers[n], etag) })
		}
		running.Wait()
		i.raced(fmt.Sprintf("%d %s at once", answersRacers, race.kind), name, racers)
	}
}

// raced notes how a race ended: how many requests were accepted, and whether the object is as the one
// winner left it. The second is asked of the object, because a request that was refused may have
// changed it all the same. Which refusal a loser gets depends on the order storage took them in, so
// they count as one answer: 412, 409, or 404 once a delete won.
func (i *interview) raced(question, name string, racers []racer) {
	i.t.Helper()
	var won []racer
	for _, r := range racers {
		switch {
		case r.err == nil:
			won = append(won, r)
		case isPreconditionFailed(r.err), isConditionalConflict(r.err), isNotFound(r.err):
		default:
			i.t.Errorf("%s: %v", question, r.err)
		}
	}
	i.note(question, fmt.Sprintf("%d accepted", len(won)))
	if len(won) != 1 {
		i.t.Errorf("%s: %d accepted, want one", question, len(won))
		return
	}
	i.left("GET after "+question, name, won[0].body, won[0].etag)
}

// left asks whether an object is as an accepted write left it: these bytes under this ETag, or, with no
// body, gone. The read is leader-routed however the writes were sent, as it is the state they left that
// is asked for and not what an unrouted read may answer.
func (i *interview) left(question, name string, body []byte, etag string) {
	i.t.Helper()
	out, err := i.client.GetObject(i.t.Context(), &s3.GetObjectInput{Bucket: &i.bucket, Key: i.key(name)}, leaderRouted)
	wire := i.wire.answer()
	got := "as the accepted write left it"
	switch {
	case body == nil && wire.String() == "404 NoSuchKey":
	case body == nil:
		got = "still there after an accepted delete: " + wire.String()
	case err != nil:
		got = wire.String()
	case !bytes.Equal(wire.body, body):
		got = "another write's body"
	case aws.ToString(out.ETag) != etag:
		got = "the accepted write's body, under another etag"
	}
	i.note(question, got)
	if got != "as the accepted write left it" {
		i.t.Errorf("%s (%s): %s", question, i.routing, got)
	}
}

// noBucket reads from a bucket that does not exist, under a name nobody else has. The answers are
// only noted: what the backend makes of one is not settled here.
func (i *interview) noBucket() {
	bucket := aws.String("fsm-check-" + strings.ToLower(ulid.Make().String()))
	_, err := i.client.GetObject(i.t.Context(), &s3.GetObjectInput{Bucket: bucket, Key: aws.String("absent")}, i.opts...)
	i.ask("GET, no such bucket", err)
	_, err = i.client.ListObjectsV2(i.t.Context(), &s3.ListObjectsV2Input{Bucket: bucket}, i.opts...)
	i.ask("LIST, no such bucket", err)
}

func (i *interview) readBack(what, name string, want []byte, etag string) {
	out, err := i.client.GetObject(i.t.Context(), &s3.GetObjectInput{Bucket: &i.bucket, Key: i.key(name)}, i.opts...)
	wire := i.wire.answer()
	got := "what was written"
	switch {
	case err != nil:
		got = wire.String()
	case len(wire.body) == 0:
		got = "200 with no body"
	case !bytes.Equal(wire.body, want):
		got = fmt.Sprintf("another body, %d bytes for %d", len(wire.body), len(want))
	case aws.ToString(out.ETag) != etag:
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
	lifecycle, err := i.client.GetBucketLifecycleConfiguration(i.t.Context(), &s3.GetBucketLifecycleConfigurationInput{Bucket: &i.bucket}, i.opts...)
	answer := i.wire.answer().String()
	if err == nil {
		answer = fmt.Sprintf("200 with %d rules", len(lifecycle.Rules))
	}
	i.tally("lifecycle configuration", answer)

	location, err := i.client.GetBucketLocation(i.t.Context(), &s3.GetBucketLocationInput{Bucket: &i.bucket}, i.opts...)
	answer = i.wire.answer().String()
	if err == nil {
		answer = fmt.Sprintf("200 with constraint %q", location.LocationConstraint)
	}
	i.tally("location", answer)

	_, _ = i.client.HeadBucket(i.t.Context(), &s3.HeadBucketInput{Bucket: &i.bucket}, i.opts...)
	head := i.wire.answer()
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
