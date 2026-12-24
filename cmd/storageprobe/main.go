// Command storageprobe checks that a bucket gives the guarantees the object backend is built on,
// from two regions at once. It is a deployment prerequisite check, not a test of fsm: it issues
// its own S3 requests rather than going through the backend, so it can compare a conditional
// write that is leader-routed against one that is not.
//
// Run it twice against one bucket, on a machine in each region. The side with no peer address
// serves; the other drives the checks against it over a private network, so every cross-region
// ordering it asserts is a real one.
//
//	FSM_PROBE_BUCKET=<bucket> FSM_PROBE_REGION=<label> storageprobe
//	FSM_PROBE_BUCKET=<bucket> FSM_PROBE_REGION=<label> \
//	  FSM_PROBE_PEER=<host:port> FSM_PROBE_PEER_REGION=<label> storageprobe
//
// Credentials and the endpoint come from the standard AWS environment. The driver exits non-zero
// if any check fails, and names the first few failures of each.
//
// Build it with `go build` from a clean commit and run the binary, on both machines. The report
// records the commit the probe was built from, which the toolchain stamps into a built binary;
// `go run` stamps none, so a run started that way performs and reports every check and approves
// nothing, as does one built from a checkout with uncommitted changes or one whose two sides are
// different builds. An untracked file counts as a change, so keep the binary and the reports out
// of the checkout:
//
//	go build -o /tmp/storageprobe ./cmd/storageprobe
//
// Every run writes a JSON report, approved or not: to FSM_PROBE_REPORT, or with none given to
// storageprobe-<run id>.<result>.json in the working directory, the result being
// approved-format-2, approved-deployment-only or not-approved. A run whose peer is never
// ready leaves one too, refused. A run whose report cannot be written exits non-zero, having
// printed no approval. FSM_PROBE_LABEL is one line of free text recorded in it, such as which
// negative control the run is. The report approves the bucket the run was pointed at, with those
// keys and that prefix. Only "approves_format_2": true is an approval to activate storage
// format 2. No access key id or secret is printed or written; the report identifies each key by the
// start of its id's SHA-256, and both sides must sign with the same keys. A variable that holds one
// of the credentials, or an endpoint with a user or password in it, is refused at the start.
//
// Each side retrieves its credentials once, when it starts, and signs with those until it exits:
// start both processes with credentials that will outlast the run, since they are not refreshed.
// Neither may be restarted during a run. Every answer names the process that gave it, and a run
// answered by more than one on the far side is reported in full and approves nothing.
//
// The driver deletes everything it wrote before it reports, also when it is told to end by SIGINT
// or SIGTERM, which stops the checks and refuses the run. An object it could not delete is named
// in the output and the report. A driver that is killed deletes nothing: remove what is under
// fsm-probe/ and, inside the store's key prefix, under fsm-probe/ there, or a store with no format
// record yet will find the prefix in use and refuse to start.
//
// A check that does not pass says which of three things went wrong, and none of them approves a
// bucket: FAIL, the provider does not do it; NOT-CONFIGURED, the provider can and this bucket is
// not set up so; INCONCLUSIVE, the probe could not tell.
//
// Every run also reads the bucket's versioning, from both sides, and refuses one that has it, or
// had it: storage there never shrinks. On Tigris that is a bucket with snapshots enabled.
//
// FSM_PROBE_PROTECTIONS=require adds the checks of what a bucket's keys and rules must be before
// storage format 2 is activated on it, and they need more than the probe's own credentials, on
// both machines:
//
//	FSM_PROBE_WORKER_ACCESS_KEY_ID, FSM_PROBE_WORKER_SECRET_ACCESS_KEY
//	    the key workers will run with. It must be refused a delete under each permanent prefix
//	    and of each permanent key.
//	FSM_PROBE_REVOKED_ACCESS_KEY_ID, FSM_PROBE_REVOKED_SECRET_ACCESS_KEY
//	    a key that worked and has been revoked. Every request it signs must be refused.
//	FSM_PROBE_KEY_PREFIX
//	    the store's ObjectStorageConfig.Prefix, "fsm/" by default.
//	FSM_PROBE_PERMANENT_PREFIXES
//	    the prefixes under it that nothing may delete from, comma-separated. It may add to
//	    format 2's own, which are fixed here, and may not leave one of them out.
//
// A protection check that was skipped, not sent or not answered withholds the format 2 approval
// like one that failed: an approval says every one of them was seen to hold, from both sides.
//
// The serving side performs whatever its port is asked, as the probe's own key and as the worker
// key, so that port must be reachable only over the private network between the two machines.
//
// The probe never writes under a permanent prefix, and the deletes it sends there name a key that
// does not exist, so a bucket that fails to refuse one loses nothing. A permanent single key, the
// format record or nodes-epoch, cannot be named that way. What is sent at each is one conditional
// delete under an ETag no object carries, as the worker key, and only once this run has shown
// from that side that such a delete removes nothing. So an approval says the worker key was
// refused a conditional delete of those two keys; a plain or a multi-object delete of them is
// never sent, and that they too are refused rests on the policy denying the action whatever
// headers it arrives with.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// casAttempts bounds one counter increment's compare-and-swap loop, as the backend's own
// conditional writes are bounded.
const casAttempts = 60

// The credentials a side holds: the probe's own, and those a request can ask to be sent as.
const (
	probeKey   = "probe"
	workerKey  = "worker"
	revokedKey = "revoked"
)

// What FSM_PROBE_PROTECTIONS may be.
const (
	protectionsRequired = "require"
	protectionsSkipped  = "skip"
)

// keyPair is one of the other credentials, as the environment gave it.
type keyPair struct {
	id     string
	secret string
}

func (k keyPair) unset() bool {
	return k.id == "" && k.secret == ""
}

func (k keyPair) complete() bool {
	return k.id != "" && k.secret != ""
}

// permanentPrefixes is format 2's prefixes that are never deleted from, relative to the store's
// key prefix, and permanentKeys its single keys that never are. The source is the object layout in
// docs/rfc-object-storage-commit-and-discovery-reference.md. fsmtest/fake keeps its own copy for
// the writes it guards, which this command cannot import outside its tests; a test holds the two
// equal. Configuration may add a prefix and can remove neither.
func permanentPrefixes() []string {
	return []string{"runs/", "runs-by-resource/", "runs-by-parent/", "nodes/"}
}

func permanentKeys() []string {
	return []string{"format", "nodes-epoch"}
}

type settings struct {
	region     string
	peer       string
	peerRegion string
	listen     string
	mode       string
	rounds     int

	// burst is how many concurrent increments each side fires at the counter: a deployment's
	// largest simultaneous rollout is the number worth passing.
	burst int

	// lead is how far ahead a simultaneous pair of writes is scheduled: long enough for the far
	// side's request to arrive and park, short enough that clock drift over it is immaterial.
	lead time.Duration

	// protections is "require" to check the bucket's keys and rules, and "skip" otherwise.
	protections string

	// keyPrefix is the store's key namespace, ending in a slash; permanent is the prefixes under
	// it a worker key must not be able to delete from.
	keyPrefix string
	permanent []string

	// keys is the other credentials this side was given, by the name a request asks for them as.
	keys map[string]keyPair

	// label is free text the operator gave the run, such as which negative control it is.
	// reportPath is where the report goes, or empty for a name that carries the result.
	label      string
	reportPath string

	// bucket and endpoint are where it all goes. The endpoint is only for the report: the SDK reads
	// it for itself.
	bucket   string
	endpoint string

	// secrets is every credential this side holds, to keep out of what it prints and writes.
	secrets redactor

	// given is every variable read that is not itself a credential, by name and as it was set.
	given map[string]string
}

// labelLimit bounds FSM_PROBE_LABEL: a label names a run, and is not a place for its output.
const labelLimit = 200

func settingsFromEnv() settings {
	return settingsFrom(os.Getenv)
}

// environ looks a variable up, so settings can be read from something other than the process.
type environ func(name string) string

func (e environ) or(name, def string) string {
	if v := e(name); v != "" {
		return v
	}
	return def
}

func (e environ) positive(name string, def int) int {
	switch v, err := strconv.Atoi(e(name)); {
	case err == nil && v > 0:
		return v
	default:
		return def
	}
}

func (e environ) keyPair(who string) keyPair {
	name := "FSM_PROBE_" + strings.ToUpper(who)
	return keyPair{id: e(name + "_ACCESS_KEY_ID"), secret: e(name + "_SECRET_ACCESS_KEY")}
}

func settingsFrom(env environ) settings {
	keys := map[string]keyPair{workerKey: env.keyPair(workerKey), revokedKey: env.keyPair(revokedKey)}
	secrets := secretsFrom(env, keys)

	// Everything from here on is noted as it is read, so no variable can be left out of the search
	// for one that holds a credential.
	given := map[string]string{}
	e := environ(func(name string) string {
		given[name] = env(name)
		return given[name]
	})
	return settings{
		region:     e.or("FSM_PROBE_REGION", "here"),
		peer:       e("FSM_PROBE_PEER"),
		peerRegion: e.or("FSM_PROBE_PEER_REGION", "there"),
		listen:     e.or("FSM_PROBE_LISTEN", ":8080"),
		mode:       e.or("FSM_PROBE_MODE", "verify"),
		rounds:     e.positive("FSM_PROBE_ROUNDS", 10),
		burst:      e.positive("FSM_PROBE_BURST", 12),
		lead:       1200 * time.Millisecond,

		protections: e.or("FSM_PROBE_PROTECTIONS", protectionsSkipped),
		keyPrefix:   strings.TrimSuffix(e.or("FSM_PROBE_KEY_PREFIX", "fsm/"), "/") + "/",
		permanent:   strings.Split(e.or("FSM_PROBE_PERMANENT_PREFIXES", strings.Join(permanentPrefixes(), ",")), ","),
		keys:        keys,

		label:      secrets.clean(e("FSM_PROBE_LABEL")),
		reportPath: e("FSM_PROBE_REPORT"),
		bucket:     e("FSM_PROBE_BUCKET"),
		endpoint:   e.or(endpointVars()[0], e.or(endpointVars()[1], "(default)")),
		secrets:    secrets,
		given:      given,
	}
}

// endpointVars is the variables the SDK takes S3's endpoint from, the one it prefers first.
func endpointVars() []string {
	return []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"}
}

// exposed refuses a setting that holds one of this side's credentials, by name and never by value.
// Such a setting is a mistake. Redacting it would hide which, and leave the two sides comparing
// something neither can state.
func (cfg settings) exposed() error {
	for _, name := range slices.Sorted(maps.Keys(cfg.given)) {
		if value := cfg.given[name]; cfg.secrets.clean(value) != value {
			return fmt.Errorf("%s contains one of the probe's credentials: that is no value for it", name)
		}
	}
	return nil
}

// endpointUserinfo refuses an endpoint with a user or a password in it: that is a credential, and
// one the probe does not know to redact. One that does not parse may hide them, and is refused too.
func (cfg settings) endpointUserinfo() error {
	for _, name := range endpointVars() {
		if at, err := url.Parse(cfg.given[name]); err != nil || at.User != nil {
			return fmt.Errorf("%s is not a plain URL: it must parse, and carry no user or password", name)
		}
	}
	return nil
}

// validate refuses settings that would quietly check less than was asked for.
func (cfg settings) validate() error {
	// First, because the refusals below quote what they refuse.
	if err := errors.Join(cfg.exposed(), cfg.endpointUserinfo()); err != nil {
		return err
	}
	switch cfg.protections {
	case protectionsSkipped, protectionsRequired:
	default:
		return fmt.Errorf("FSM_PROBE_PROTECTIONS is %q, want skip or require", cfg.protections)
	}
	if cfg.region == cfg.peerRegion {
		return fmt.Errorf("FSM_PROBE_REGION and FSM_PROBE_PEER_REGION are both %q: a check is recorded by the side it ran from, so one side's result would stand for the other's", cfg.region)
	}
	if len(cfg.label) > labelLimit {
		return fmt.Errorf("FSM_PROBE_LABEL is %d bytes, want at most %d: it names the run", len(cfg.label), labelLimit)
	}
	if strings.ContainsFunc(cfg.label, unicode.IsControl) {
		return errors.New("FSM_PROBE_LABEL contains a control character: it is one line of text")
	}
	for who, pair := range cfg.keys {
		if halfSet := !pair.unset() && !pair.complete(); halfSet {
			return fmt.Errorf("the %s key is half set: FSM_PROBE_%s_ACCESS_KEY_ID and FSM_PROBE_%s_SECRET_ACCESS_KEY go together", who, strings.ToUpper(who), strings.ToUpper(who))
		}
	}
	for _, prefix := range cfg.permanent {
		if strings.ContainsAny(prefix, " \t") {
			return fmt.Errorf("FSM_PROBE_PERMANENT_PREFIXES entry %q contains a space: a prefix that names nothing would be reported as unprotected", prefix)
		}
		if !strings.HasSuffix(prefix, "/") {
			return fmt.Errorf("FSM_PROBE_PERMANENT_PREFIXES entry %q is a key, not a prefix ending in a slash: the permanent single keys are fixed, and a delete of any other key is not one the probe will send", prefix)
		}
	}
	for _, mandatory := range permanentPrefixes() {
		if !slices.Contains(cfg.permanent, mandatory) {
			return fmt.Errorf("FSM_PROBE_PERMANENT_PREFIXES leaves out %q: it may add to format 2's permanent prefixes, never remove one", mandatory)
		}
	}
	return nil
}

// request is one operation, performed locally or asked of the far side.
type request struct {
	Op   string `json:"op"`
	Key  string `json:"key"`
	ETag string `json:"etag"`
	Body string `json:"body"`
	N    int    `json:"n"`

	// At is the wall clock to start at, so both sides fire together.
	At int64 `json:"at_ms"`

	// Abort, when set, cancels the operation after that many milliseconds — for a burst, every
	// other increment — so it aborts mid-flight, possibly after its write has landed and before
	// it has seen that it did. This is genuine transport-level ambiguity, not a discarded answer.
	Abort int `json:"abort_ms"`

	// Routed asks for the write itself to be leader-routed, as every read already is. Whether a
	// write needs it too is what this command exists to settle.
	Routed bool `json:"routed"`

	// As names the credentials the operation is sent with: empty for the probe's own, otherwise
	// workerKey or revokedKey.
	As string `json:"as"`

	// Token continues a listing from the page that returned it.
	Token string `json:"token"`
}

type answer struct {
	OK     bool    `json:"ok"`
	Status int     `json:"status"`
	ETag   string  `json:"etag"`
	Body   string  `json:"body"`
	Err    string  `json:"err"`
	Now    int64   `json:"now_ms"`
	Values []int64 `json:"values"`

	// Location is the bucket's location constraint, as this side sees it.
	Location string `json:"location"`

	// Aborted says the injected deadline expired, so the operation was cut off in flight rather
	// than refused. Only this answers the question an aborted write is asked: a 500 or a 412 is a
	// response, and proves nothing about what an interrupted write leaves behind.
	Aborted bool `json:"aborted"`

	// Keys is one page of a listing, in the order the bucket returned it. Truncated says more
	// follow, and Next is the token that continues to them.
	Keys      []string `json:"keys"`
	Truncated bool     `json:"truncated"`
	Next      string   `json:"next"`

	// Rules is the bucket's lifecycle configuration.
	Rules []lifecycleRule `json:"rules"`

	// Versioning is the bucket's versioning status, empty for one that never had it.
	Versioning string `json:"versioning"`

	// Identity is what the answering side is, on the operation that asks where it runs.
	Identity *identity `json:"identity,omitempty"`

	// Instance is the process that answered, on every answer. received is whether one did: an
	// answer the driver made up for a request that got none names no process because there is none.
	Instance string `json:"instance"`
	received bool

	// Silent counts the requests inside a burst that were not answered, and Wrong those storage
	// answered with something no compare-and-swap expects: a refusal other than for losing the
	// race, or a success that holds no counter or no ETag. Both kinds are the storage's fault, so
	// they are one count, and Err says which it was.
	Silent int `json:"silent"`

	// Unseen counts the writes among Silent. Each may have landed and taken a value of the counter
	// that no increment was told of. A read that went unanswered cannot have.
	Unseen int `json:"unseen"`
	Wrong  int `json:"wrong"`

	// Unfinished counts the increments that ended without a value though nothing cut them off.
	Unfinished int `json:"unfinished"`
}

// unanswered reports a request nobody said the outcome of: it never got an answer, or got one
// that only says the server could not deal with it now. It may have been applied or not, so it is
// evidence of nothing. Any other refusal, a 501 included, is an answer.
func (a answer) unanswered() bool {
	if a.OK {
		return false
	}
	switch a.Status {
	case 0, http.StatusRequestTimeout, http.StatusTooManyRequests:
		return true
	case http.StatusNotImplemented:
		return false
	default:
		return a.Status >= http.StatusInternalServerError
	}
}

// unusable is a success that lacks what a success of its kind holds. It keeps the status, so it
// counts as the answer it was, and a wrong one: the SDK reads a body that is not the document
// asked for as an empty document, and an absent header as nothing, without an error for either.
func unusable(format string, args ...any) answer {
	return answer{Status: http.StatusOK, Err: "answered with a success and " + fmt.Sprintf(format, args...), Now: nowMs()}
}

// wentSilent reports a burst that was not answered, or that had a request inside it that was not.
func (a answer) wentSilent() bool {
	return a.unanswered() || a.Silent > 0
}

// lifecycleRule is one lifecycle rule, reduced to what decides whether it can delete an object.
type lifecycleRule struct {
	ID      string `json:"id"`
	Prefix  string `json:"prefix"`
	Enabled bool   `json:"enabled"`
	Expires bool   `json:"expires"`
}

// deletes reports a rule that is on and removes objects.
func (r lifecycleRule) deletes() bool {
	return r.Enabled && r.Expires
}

// leaderRouted routes a request to the leader on Tigris. Other S3 implementations ignore it.
func leaderRouted(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, smithyhttp.SetHeaderValue("X-Tigris-Consistent", "true"))
}

func routing(routed bool) []func(*s3.Options) {
	if !routed {
		return nil
	}
	return []func(*s3.Options){leaderRouted}
}

// statusOf is the status storage answered with, or 0 for no answer. A credential that expired is
// no answer about the operation it signed: storage never got as far as considering it.
func statusOf(err error) int {
	if expired(err) {
		return 0
	}
	var httpErr interface {
		error
		HTTPStatusCode() int
	}
	if errors.As(err, &httpErr) {
		return httpErr.HTTPStatusCode()
	}
	return 0
}

func expired(err error) bool {
	apiErr, ok := errors.AsType[smithy.APIError](err)
	return ok && (apiErr.ErrorCode() == "ExpiredToken" || apiErr.ErrorCode() == "ExpiredTokenException")
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func nowMs() int64 { return time.Now().UnixMilli() }

type store struct {
	client *s3.Client
	bucket string

	// keys holds a client for each of the other credentials this side was given.
	keys map[string]*s3.Client

	// self is what this side reports itself to be, and secrets what it keeps out of every answer.
	self    identity
	secrets redactor
}

// as is the store sending with the named credentials, or false when this side was not given them.
func (s *store) as(who string) (*store, bool) {
	if who == "" {
		return s, true
	}
	client, ok := s.keys[who]
	if !ok {
		return nil, false
	}
	return &store{client: client, bucket: s.bucket}, true
}

func newStore(ctx context.Context, bucket string, keys map[string]keyPair) (*store, error) {
	if bucket == "" {
		return nil, errors.New("FSM_PROBE_BUCKET is not set")
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithDefaultRegion("auto"))
	if err != nil {
		return nil, err
	}
	return storeFrom(ctx, cfg, bucket, keys), nil
}

// storeFrom is a side's store: a client for the probe's own credentials, and one for each of the
// others it was given. The credentials are pinned first, so no client is left on a provider that
// may later give another key.
func storeFrom(ctx context.Context, cfg aws.Config, bucket string, keys map[string]keyPair) *store {
	cfg.Credentials = pinned(ctx, cfg.Credentials)
	s := &store{client: newClient(cfg), bucket: bucket, keys: map[string]*s3.Client{}}
	for who, pair := range keys {
		if pair.unset() {
			continue
		}
		as := cfg.Copy()
		as.Credentials = credentials.NewStaticCredentialsProvider(pair.id, pair.secret, "")
		s.keys[who] = newClient(as)
	}
	return s
}

// newClient is the only way the probe makes a client, because none of them may retry by itself. A
// conditional write that landed and lost its answer is refused when it is sent again, by its own
// first attempt, and that 412 reads as storage breaking its word. So each request is sent once,
// and one that is not answered is silence; the probe's own compare-and-swap loop reads the object
// again before it writes. The retryer is replaced, not told to stop at one attempt, because
// AWS_MAX_ATTEMPTS and a profile's max_attempts would put the attempts back.
func newClient(cfg aws.Config) *s3.Client {
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.Retryer = aws.NopRetryer{}
	})
}

// pinned retrieves once from a provider and gives that for the whole run, so the key a report
// fingerprints is the key that signs every request. Refreshing would switch keys unseen part-way.
// Credentials that expire during the run therefore stay expired and its requests are refused. A
// provider that gives nothing is not asked again either: a later key would be one nobody
// fingerprinted.
func pinned(ctx context.Context, from aws.CredentialsProvider) aws.CredentialsProvider {
	held, err := from.Retrieve(ctx)
	if err != nil {
		return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{}, fmt.Errorf("the probe had no credentials when it started: %w", err)
		})
	}
	return credentials.NewStaticCredentialsProvider(held.AccessKeyID, held.SecretAccessKey, held.SessionToken)
}

// introduce works out what this side is, from the credentials its clients hold, and what it keeps
// out of all it says. It returns the settings holding those credentials too.
func (s *store) introduce(ctx context.Context, cfg settings, endpoint string, b build) settings {
	signing := s.credentials(ctx)
	for _, c := range signing {
		cfg.secrets = cfg.secrets.with(c.AccessKeyID, c.SecretAccessKey, c.SessionToken)
	}
	s.secrets = cfg.secrets
	s.self = identityOf(cfg, newInstance(), s.bucket, endpoint, b, accessKeyIDs(signing))
	return cfg
}

// credentials is what each of this side's clients signs with, by role. It asks the clients and not
// the environment, because the probe's own may come from a profile or a machine's role. One that
// cannot be had is left out, and that side then cannot say which key it used.
func (s *store) credentials(ctx context.Context) map[string]aws.Credentials {
	clients := map[string]*s3.Client{probeKey: s.client}
	maps.Copy(clients, s.keys)

	signing := map[string]aws.Credentials{}
	for role, client := range clients {
		if held, err := client.Options().Credentials.Retrieve(ctx); err == nil {
			signing[role] = held
		}
	}
	return signing
}

func accessKeyIDs(signing map[string]aws.Credentials) map[string]string {
	ids := map[string]string{}
	for role, held := range signing {
		ids[role] = held.AccessKeyID
	}
	return ids
}

// do performs one operation. Every answer names the process that gave it, and none leaves a side
// carrying one of its credentials: only this side knows them, so what it lets out no reader can
// recognise. This is the one way out, for the driver's own side and over the network alike.
func (s *store) do(ctx context.Context, r request) answer {
	a := s.perform(ctx, r)
	a.Instance = s.self.Instance
	return s.secrets.cleanAnswer(a)
}

func (s *store) perform(ctx context.Context, r request) answer {
	if r.At > 0 {
		time.Sleep(time.Until(time.UnixMilli(r.At)))
	}
	if r.Abort > 0 && r.Op != "burst" {
		aborting, stop := context.WithTimeout(ctx, time.Duration(r.Abort)*time.Millisecond)
		defer stop()
		return cutOff(aborting, s.run(aborting, r))
	}
	return s.run(ctx, r)
}

// cutOff marks an answer whose operation the injected deadline ended. One with a status was
// answered, however close behind it the deadline came.
func cutOff(ctx context.Context, a answer) answer {
	a.Aborted = !a.OK && a.Status == 0 && errors.Is(ctx.Err(), context.DeadlineExceeded)
	return a
}

func (s *store) run(ctx context.Context, r request) answer {
	acting, ok := s.as(r.As)
	if !ok {
		return answer{Err: fmt.Sprintf("no %s key is set on this side", r.As), Now: nowMs()}
	}
	if r.ETag == "" && (r.Op == "put-if-match" || r.Op == "delete-if-match") {
		// Sent, it would be an empty condition, which storage may read as none.
		return answer{Err: r.Op + " was given no ETag, so it was not sent", Now: nowMs()}
	}
	switch r.Op {
	case "get":
		return acting.get(ctx, r.Key)
	case "put":
		return acting.put(ctx, r, func(*s3.PutObjectInput) {})
	case "put-if-match":
		return acting.put(ctx, r, func(in *s3.PutObjectInput) { in.IfMatch = aws.String(r.ETag) })
	case "put-if-absent":
		return acting.put(ctx, r, func(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") })
	case "delete":
		return acting.remove(ctx, r)
	case "delete-if-match":
		return acting.removeUnchanged(ctx, r)
	case "delete-batch":
		return acting.removeBatch(ctx, r.Key)
	case "list":
		return acting.list(ctx, r)
	case "lifecycle":
		return acting.lifecycle(ctx)
	case "versioning":
		return acting.versioning(ctx)
	case "burst":
		return acting.burst(ctx, r)
	case "where":
		return acting.where(ctx)
	default:
		return answer{Err: "unknown op " + r.Op, Now: nowMs()}
	}
}

// get always reads leader-routed, as the backend does.
func (s *store) get(ctx context.Context, key string) answer {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key}, leaderRouted)
	if err != nil {
		return answer{Status: statusOf(err), Err: errText(err), Now: nowMs()}
	}
	defer out.Body.Close()

	body, err := io.ReadAll(out.Body)
	if err != nil {
		return answer{Err: errText(err), Now: nowMs()}
	}
	if aws.ToString(out.ETag) == "" {
		return unusable("no ETag")
	}
	return answer{OK: true, ETag: aws.ToString(out.ETag), Body: string(body), Now: nowMs()}
}

func (s *store) put(ctx context.Context, r request, condition func(*s3.PutObjectInput)) answer {
	in := &s3.PutObjectInput{Bucket: &s.bucket, Key: &r.Key, Body: bytes.NewReader([]byte(r.Body))}
	condition(in)
	out, err := s.client.PutObject(ctx, in, routing(r.Routed)...)
	if err != nil {
		return answer{Status: statusOf(err), Err: errText(err), Now: nowMs()}
	}
	if aws.ToString(out.ETag) == "" {
		return unusable("no ETag")
	}
	return answer{OK: true, ETag: aws.ToString(out.ETag), Now: nowMs()}
}

func (s *store) remove(ctx context.Context, r request) answer {
	in := &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &r.Key}
	_, err := s.client.DeleteObject(ctx, in, routing(r.Routed)...)
	return answer{OK: err == nil, Status: statusOf(err), Err: errText(err), Now: nowMs()}
}

// removeUnchanged deletes only while the object is still the one the ETag was read from, as the
// backend's own lock release does.
func (s *store) removeUnchanged(ctx context.Context, r request) answer {
	in := &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &r.Key, IfMatch: &r.ETag}
	_, err := s.client.DeleteObject(ctx, in, routing(r.Routed)...)
	return answer{OK: err == nil, Status: statusOf(err), Err: errText(err), Now: nowMs()}
}

// removeBatch deletes one key through DeleteObjects, which answers per key inside a 200: a policy
// that refuses the single-object call and lets this one through protects nothing.
func (s *store) removeBatch(ctx context.Context, key string) answer {
	in := &s3.DeleteObjectsInput{
		Bucket: &s.bucket,
		Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: &key}}},
	}
	out, err := s.client.DeleteObjects(ctx, in, leaderRouted)
	if err != nil {
		return answer{Status: statusOf(err), Err: errText(err), Now: nowMs()}
	}
	switch {
	case len(out.Errors) > 0:
	case len(out.Deleted) > 0:
		return answer{OK: true, Now: nowMs()}
	default:
		// What became of the key is in the body alone, so without it the status says nothing.
		return answer{Err: "the multi-object delete's answer does not say what became of the key", Now: nowMs()}
	}
	refused := out.Errors[0]
	return answer{
		Status: entryStatus(aws.ToString(refused.Code)),
		Err:    aws.ToString(refused.Code) + ": " + aws.ToString(refused.Message),
		Now:    nowMs(),
	}
}

// entryStatus is the status a DeleteObjects entry's error code would have carried as a response of
// its own. A code it does not know has none, and reads as no answer.
func entryStatus(code string) int {
	switch code {
	case "AccessDenied":
		return http.StatusForbidden
	case "PreconditionFailed":
		return http.StatusPreconditionFailed
	default:
		return 0
	}
}

// list reads one page of a listing, leader-routed as the backend's own listings are.
func (s *store) list(ctx context.Context, r request) answer {
	in := &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &r.Key}
	if r.N > 0 {
		in.MaxKeys = aws.Int32(int32(r.N))
	}
	if r.Token != "" {
		in.ContinuationToken = &r.Token
	}
	out, err := s.client.ListObjectsV2(ctx, in, leaderRouted)
	if err != nil {
		return answer{Status: statusOf(err), Err: errText(err), Now: nowMs()}
	}

	if out.IsTruncated == nil {
		return unusable("a listing that does not say whether it is the whole of it")
	}
	keys := make([]string, 0, len(out.Contents))
	for _, object := range out.Contents {
		if aws.ToString(object.Key) == "" {
			return unusable("a listing with an object that has no key")
		}
		keys = append(keys, aws.ToString(object.Key))
	}
	return answer{
		OK:        true,
		Keys:      keys,
		Truncated: aws.ToBool(out.IsTruncated),
		Next:      aws.ToString(out.NextContinuationToken),
		Now:       nowMs(),
	}
}

// lifecycle reads the bucket's lifecycle rules. A bucket with none answers a 404 of its own code,
// which is an answer; any other 404 is a bucket or an API that is not there, and is not.
func (s *store) lifecycle(ctx context.Context) answer {
	in := &s3.GetBucketLifecycleConfigurationInput{Bucket: &s.bucket}
	switch out, err := s.client.GetBucketLifecycleConfiguration(ctx, in, leaderRouted); {
	case noLifecycle(err):
		return answer{OK: true, Now: nowMs()}
	case err != nil:
		return answer{Status: statusOf(err), Err: errText(err), Now: nowMs()}
	case len(out.Rules) == 0:
		// A bucket with no rules says so with an error. A configuration holding none is what an
		// answer nobody could read looks like, and must not read as a bucket that expires nothing.
		return unusable("a lifecycle configuration that holds no rule")
	default:
		rules := make([]lifecycleRule, 0, len(out.Rules))
		for _, rule := range out.Rules {
			rules = append(rules, reduce(rule))
		}
		return answer{OK: true, Rules: rules, Now: nowMs()}
	}
}

func noLifecycle(err error) bool {
	apiErr, ok := errors.AsType[smithy.APIError](err)
	return ok && apiErr.ErrorCode() == "NoSuchLifecycleConfiguration"
}

// reduce keeps what decides whether a rule can delete an object. A status that is neither of the
// two there are is read as on. Expiring old versions counts: on
// a versioned bucket that is how a record that was overwritten stops being recoverable.
func reduce(rule types.LifecycleRule) lifecycleRule {
	return lifecycleRule{
		ID:      aws.ToString(rule.ID),
		Prefix:  rulePrefix(rule),
		Enabled: rule.Status != types.ExpirationStatusDisabled,
		Expires: rule.Expiration != nil || rule.NoncurrentVersionExpiration != nil,
	}
}

// rulePrefix is where a rule applies, wherever its shape put the prefix. A rule that also filters
// on a tag or a size is read as covering its whole prefix: narrower is not something to rely on.
func rulePrefix(rule types.LifecycleRule) string {
	switch filter := rule.Filter; {
	case filter == nil:
		return aws.ToString(rule.Prefix)
	case filter.And != nil:
		return aws.ToString(filter.And.Prefix)
	default:
		return aws.ToString(filter.Prefix)
	}
}

// where reports the bucket's location type and what this side is talking to, so a result is
// readable against the configuration that produced it and a disagreement between the two ends is
// not mistaken for a storage guarantee.
func (s *store) where(ctx context.Context) answer {
	out, err := s.client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: &s.bucket})
	if err != nil {
		return answer{Err: errText(err), Status: statusOf(err), Identity: &s.self, Now: nowMs()}
	}
	location := string(out.LocationConstraint)
	return answer{
		OK:       true,
		Location: location,
		Body:     fmt.Sprintf("location=%q endpoint=%s", location, s.self.Endpoint),
		Identity: &s.self,
		Now:      nowMs(),
	}
}

// burst fires N concurrent increments at one counter object and reports the value each claimed —
// the shape a cluster-wide epoch counter is read and written in.
func (s *store) burst(ctx context.Context, r request) answer {
	var (
		mu sync.Mutex
		wg sync.WaitGroup

		// The status says the burst itself was run, whatever became of its increments.
		got  = answer{Status: http.StatusOK}
		errs []string
	)
	for i := range r.N {
		wg.Go(func() {
			runCtx, stop := s.deadline(ctx, r, i)
			defer stop()

			value, cost, err := s.increment(runCtx, r.Key, r.Routed)
			mu.Lock()
			defer mu.Unlock()
			got.Silent += cost.silent
			got.Unseen += cost.unseen
			got.Wrong += cost.wrong
			if err != nil {
				if runCtx.Err() == nil {
					got.Unfinished++
				}
				errs = append(errs, err.Error())
				return
			}
			got.Values = append(got.Values, value)
		})
	}
	wg.Wait()
	got.OK, got.Err, got.Now = len(errs) == 0, strings.Join(errs, "; "), nowMs()
	return got
}

func (s *store) deadline(ctx context.Context, r request, i int) (context.Context, context.CancelFunc) {
	if r.Abort == 0 || i%2 == 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, time.Duration(r.Abort)*time.Millisecond)
}

// toll is what one increment met on its way: the requests nobody answered, the writes among them,
// and the wrong answers (answer.Silent, Unseen and Wrong).
type toll struct{ silent, unseen, wrong int }

// increment claims the next counter value, creating the object when absent, and says what that
// cost. A wrong answer ends it: a store that will not do a compare-and-swap is not one to ask
// again.
func (s *store) increment(ctx context.Context, key string, routed bool) (value int64, cost toll, err error) {
	for attempt := range casAttempts {
		if attempt > 0 {
			time.Sleep(time.Duration(10+attempt*5) * time.Millisecond)
		}

		read := s.get(ctx, key)
		if !read.OK && read.Status != http.StatusNotFound {
			if read.unanswered() {
				cost.silent++
			} else {
				cost.wrong++
			}
			return 0, cost, fmt.Errorf("read counter: %s", read.Err)
		}

		claim, next := request{Op: "put-if-absent", Key: key, Body: "1", Routed: routed}, int64(1)
		if read.OK {
			last, err := strconv.ParseInt(strings.TrimSpace(read.Body), 10, 64)
			if err != nil || last < 1 {
				cost.wrong++
				return 0, cost, fmt.Errorf("the counter reads %q, and it only ever holds a number from 1 up", read.Body)
			}
			next = last + 1
			claim = request{Op: "put-if-match", Key: key, ETag: read.ETag, Body: strconv.FormatInt(next, 10), Routed: routed}
		}
		written := s.do(ctx, claim)
		if written.OK {
			return next, cost, nil
		}
		switch {
		case written.unanswered():
			cost.silent++
			cost.unseen++
		case !refusedOnState(written):
			cost.wrong++
			return 0, cost, fmt.Errorf("write counter: %s", written.Err)
		}
	}
	return 0, cost, fmt.Errorf("counter %s: %d attempts exhausted", key, casAttempts)
}

// handler answers one operation at a time on behalf of the driver.
func handler(s *store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /op", func(w http.ResponseWriter, r *http.Request) {
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := json.NewEncoder(w).Encode(s.do(r.Context(), req)); err != nil {
			log.Printf("failed to answer %s: %v", req.Op, err)
		}
	})
	return mux
}

// newPeerClient reaches the far side over connections of its own. Anything in the process may close
// the idle ones of http.DefaultTransport, and a request just written to one loses its answer.
func newPeerClient() *http.Client {
	return &http.Client{
		Timeout:   90 * time.Second,
		Transport: http.DefaultTransport.(*http.Transport).Clone(),
	}
}

// peer is the far side, reached over the private network.
type peer struct {
	addr   string
	client *http.Client

	// expected is set once the far side has been seen ready. Until then it may still be booting,
	// and await is what gives up on it.
	expected bool

	// patience is how long a request may be out before the far side is asked whether it is still
	// there, and how long it is given to say so. A burst may rightly take longer than this; a
	// machine that has gone never answers either.
	patience time.Duration

	// mu guards lost, which is why the far side was given up on, or empty while it has not been.
	mu   sync.Mutex
	lost string
}

const (
	peerPatience = 3 * time.Second

	// peerProbes is how many times a far side is asked before it is given up on. One dropped
	// connection is not a dead peer.
	peerProbes = 3
)

// gone is why the far side was given up on, or empty.
func (p *peer) gone() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lost
}

// watch gives a request up once the far side is gone, so that one sent to a machine that vanished
// costs seconds and not the client's whole timeout.
func (p *peer) watch(ctx context.Context, giveUp context.CancelFunc) {
	ticker := time.NewTicker(p.patience)
	defer ticker.Stop()
	for p.gone() == "" {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.reach(ctx, fmt.Errorf("a request went unanswered for %s", p.patience))
		}
	}
	giveUp()
}

// reach asks whether the far side is still there, and gives it up if nothing there answers at all.
// Any HTTP response shows it is alive: what became of the request that raised the doubt is then
// that request's own silence.
func (p *peer) reach(ctx context.Context, doubt error) {
	for i := range peerProbes {
		if i > 0 {
			time.Sleep(200 * time.Millisecond)
		}
		if p.gone() != "" || p.alive(ctx) {
			return
		}
		// A probe cut short by its caller says nothing about the far side.
		if ctx.Err() != nil {
			return
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lost = fmt.Sprintf("the peer at %s stopped answering: %v", p.addr, doubt)
}

func (p *peer) alive(ctx context.Context) bool {
	ctx, stop := context.WithTimeout(ctx, p.patience)
	defer stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+p.addr+"/", nil)
	if err != nil {
		return false
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return true
}

func (p *peer) do(ctx context.Context, r request) answer {
	if lost := p.gone(); lost != "" {
		return answer{Err: lost}
	}
	body, err := json.Marshal(r)
	if err != nil {
		return answer{Err: err.Error()}
	}
	sending, stop := context.WithCancel(ctx)
	defer stop()
	if p.expected {
		go p.watch(sending, stop)
	}
	req, err := http.NewRequestWithContext(sending, http.MethodPost, "http://"+p.addr+"/op", bytes.NewReader(body))
	if err != nil {
		return answer{Err: err.Error()}
	}

	resp, err := p.client.Do(req)
	if err != nil {
		if p.expected {
			p.reach(ctx, err)
		}
		return answer{Err: err.Error()}
	}
	defer resp.Body.Close()

	var a answer
	if err := json.NewDecoder(resp.Body).Decode(&a); err != nil {
		return answer{Err: err.Error()}
	}
	a.received = true
	return a
}

func say(out io.Writer, format string, args ...any) {
	fmt.Fprintf(out, "probe: "+format+"\n", args...)
}

func (d *driver) say(format string, args ...any) {
	say(d.out, "%s", d.cfg.secrets.clean(fmt.Sprintf(format, args...)))
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	cfg := settingsFromEnv()
	if err := cfg.validate(); err != nil {
		return err
	}
	s, err := newStore(ctx, cfg.bucket, cfg.keys)
	if err != nil {
		return cfg.secrets.cleanErr(err)
	}
	cfg = s.introduce(ctx, cfg, cfg.endpoint, buildInfo())
	// Again, now that a credential from a profile or a machine's role is known too.
	if err := cfg.exposed(); err != nil {
		return err
	}
	if cfg.peer == "" {
		say(os.Stdout, "serving in %s on %s", cfg.region, cfg.listen)
		return cfg.secrets.cleanErr(http.ListenAndServe(cfg.listen, handler(s)))
	}
	ctx, stop := interruptible(ctx)
	defer stop()
	return newDriver(ctx, s, cfg).drive()
}

// interruptible is ctx until the process is told to end. The driver then stops its checks, deletes
// what it wrote and leaves its report. A second signal ends it at once, as either does the serving
// side, which has nothing of its own to delete.
func interruptible(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	return ctx, stop
}
