package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/cenkalti/backoff/v4"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// ObjectStorageConfig configures the S3-compatible object storage backend.
type ObjectStorageConfig struct {
	Bucket   string // S3 bucket name (required)
	Endpoint string // e.g., "https://fly.storage.tigris.dev"
	Region   string // e.g., "auto" for Tigris
	Prefix   string // Key namespace prefix, default "fsm/"

	// Client, when set, is the S3 client used as is — its endpoint, credentials, retryer and
	// middleware are the consumer's, and Endpoint and Region above are ignored. It must address
	// the bucket path-style. When nil, one is built from Endpoint and Region with the SDK's
	// default credential chain and retryer.
	Client *s3.Client

	// MaxObjectBytes is the largest object body the backend reads or writes. Reads enforce the
	// declared Content-Length before allocation and also limit the stream, because compatible
	// storage can omit or misstate it. Default 16 MiB.
	MaxObjectBytes int64

	// MaxListKeys and MaxListPages bound one logical prefix listing. A listing that still has more
	// after either limit fails instead of returning a partial answer. Raise both for prefixes that
	// legitimately contain more records or whose storage returns unusually small pages.
	MaxListKeys  int // Default 1000
	MaxListPages int // Default 16

	// ScanTimeout bounds one periodic resource-lock scan or one archive-record pass, including its
	// listing and record reads. It does not shorten caller-driven discovery queries. Default 5s.
	ScanTimeout time.Duration

	// LeaseTimeout is how long a node's registration stands without a renewal, after which a peer
	// may take its runs. The node stops them itself a tenth earlier. HeartbeatPeriod is how often it
	// renews: at most a third of LeaseTimeout, so that one renewal may fail. From nine tenths up, no
	// renewal is in time and the node stops its runs again and again; New warns of that.
	LeaseTimeout    time.Duration // Default 30s
	HeartbeatPeriod time.Duration // Default 10s, or a third of LeaseTimeout if that is less

	// ClaimInterval is how often the claim loop scans for runs this node can take over.
	ClaimInterval time.Duration // Default LeaseTimeout / 2

	// WaitPollInterval and WaitPollMaxInterval bound the exponential backoff of WaitRun's
	// manifest poll floor.
	WaitPollInterval    time.Duration // Default 100ms
	WaitPollMaxInterval time.Duration // Default 2s

	// ArchiveRetention is how long a completed run's transient objects (events, link under its
	// parent, signals, cancel sentinel) are kept before the archive loop reclaims them and reduces
	// its manifest to a compact record, kept for good; its durable record in history/,
	// runs-by-resource/ and runs-by-parent/ is untouched. A lifecycle rule on history/ must keep
	// objects for longer than this, or the loop writes the expired record again. Default-on
	// at one week — leaving it unset enables deletion, it does not disable it.
	ArchiveRetention time.Duration // Default 7 days

	// ArchiveDisabled opts this node out of the archive loop: no goroutine is started. At least one
	// node of a fleet must run the loop: it alone reclaims a finished run and repairs what a
	// crashed finish left out, and no S3 lifecycle rule may take its place on events/, archive-due/,
	// runs/ or the permanent prefixes. Nor may a rule expire the format record, at format under
	// Prefix: New refuses a prefix that has lost it.
	ArchiveDisabled bool

	// ArchiveInterval is how often the archive pass runs, jittered per node. Default 10m.
	ArchiveInterval time.Duration // Default 10m
}

// client returns the injected S3 client, or builds one from the endpoint and region: the AWS SDK's
// default credential chain, path-style addressing, and the SDK's default retryer.
func (c *ObjectStorageConfig) client(ctx context.Context) (*s3.Client, error) {
	if c.Client != nil {
		return c.Client, nil
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(c.Region))
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if c.Endpoint != "" {
			o.BaseEndpoint = &c.Endpoint
		}
		o.UsePathStyle = true
	}), nil
}

func (c *ObjectStorageConfig) prefix() string {
	if c.Prefix != "" {
		return c.Prefix
	}
	return "fsm/"
}

const (
	defaultMaxObjectBytes int64 = 16 << 20
	defaultMaxListKeys          = 1000
	defaultMaxListPages         = 16
)

func (c *ObjectStorageConfig) maxObjectBytes() int64 {
	if c.MaxObjectBytes > 0 && c.MaxObjectBytes < math.MaxInt64 {
		return c.MaxObjectBytes
	}
	return defaultMaxObjectBytes
}

func (c *ObjectStorageConfig) maxListKeys() int {
	if c.MaxListKeys > 0 {
		return c.MaxListKeys
	}
	return defaultMaxListKeys
}

func (c *ObjectStorageConfig) maxListPages() int {
	if c.MaxListPages > 0 {
		return c.MaxListPages
	}
	return defaultMaxListPages
}

func (c *ObjectStorageConfig) scanTimeout() time.Duration {
	return orDefault(c.ScanTimeout, 5*time.Second)
}

func (c *ObjectStorageConfig) validateResourceLimits() error {
	switch {
	case c.MaxObjectBytes < 0:
		return errors.New("object storage MaxObjectBytes cannot be negative")
	case c.MaxObjectBytes == math.MaxInt64:
		return errors.New("object storage MaxObjectBytes must leave room for an overflow byte")
	case c.MaxListKeys < 0:
		return errors.New("object storage MaxListKeys cannot be negative")
	case c.MaxListPages < 0:
		return errors.New("object storage MaxListPages cannot be negative")
	default:
		return nil
	}
}

// orDefault returns d when set (positive), def otherwise.
func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

func (c *ObjectStorageConfig) leaseTimeout() time.Duration {
	return orDefault(c.LeaseTimeout, 30*time.Second)
}

// skewAllowance is how much of its lease a node leaves unused: how far a peer's clock may run ahead
// of its own, and the stopping of its runs lag, before a peer has a run it is still executing.
func (c *ObjectStorageConfig) skewAllowance() time.Duration {
	return c.leaseTimeout() / 10
}

// heartbeatPeriod is never zero, which no ticker takes, however short the lease.
func (c *ObjectStorageConfig) heartbeatPeriod() time.Duration {
	return orDefault(c.HeartbeatPeriod, max(time.Millisecond, min(10*time.Second, c.leaseTimeout()/3)))
}

func (c *ObjectStorageConfig) claimInterval() time.Duration {
	return orDefault(c.ClaimInterval, c.leaseTimeout()/2)
}

// resumeRetryInterval is how long a node leaves a run it failed to resume before trying again:
// ten lease timeouts, five minutes at the default. The failure is deterministic — the persisted
// bytes do not decode with this code — so nothing is gained by hurrying; the fix is a deploy,
// and the restart retries at once.
func (c *ObjectStorageConfig) resumeRetryInterval() time.Duration {
	return 10 * c.leaseTimeout()
}

func (c *ObjectStorageConfig) waitPollInterval() time.Duration {
	return orDefault(c.WaitPollInterval, 100*time.Millisecond)
}

func (c *ObjectStorageConfig) waitPollMaxInterval() time.Duration {
	return orDefault(c.WaitPollMaxInterval, 2*time.Second)
}

func (c *ObjectStorageConfig) archiveRetention() time.Duration {
	return orDefault(c.ArchiveRetention, 7*24*time.Hour)
}

func (c *ObjectStorageConfig) archiveInterval() time.Duration {
	return orDefault(c.ArchiveInterval, 10*time.Minute)
}

// objectStore implements the Store interface over S3-compatible object storage.
type objectStore struct {
	logger *slog.Logger

	instruments *instruments
	client      *s3.Client
	cfg         *ObjectStorageConfig

	// node identifies this node in run manifests for lease ownership and on run spans as
	// fsm.owner_node. It must be unique per process: of two that share one, the later to register
	// supersedes the other. Read through the nodeID() accessor, which the leaseCoordinator
	// interface exposes.
	node string

	// bus publishes lifecycle events after their durable write and backs WaitRun's completion
	// fast path. Its liveness (busIsLive) gates the publish subject construction and relaxes
	// WaitRun's poll ceiling — with no bus injected it is the no-op and the poll floors stand.
	bus EventBus

	// queues maps a queue name to its configured capacity, seeding the queues/ roster object on
	// first write and gating cluster-wide admission (objstore_queue.go). A queued run naming a
	// queue absent here runs ungated on this node, matching the in-process runner's unknown-queue
	// fallback. Nil when no queues are configured.
	queues map[string]int

	// leases tracks this node's claim on each run: mid-claim (reserved, so concurrent
	// same-store claimers cannot both win) or held at the epoch that every run-mutating
	// manifest CAS re-verifies. Any loss — a fence tripped in Append, the node's registration
	// lost, a release — just drops the entry; the Manager cancels local runs by sweeping for
	// executing runs that no longer hold a lease.
	//
	// The node's registration is one piece of state with them, under one lock, so a slot never
	// outlives the registration it was taken under. registration is nil while the node has none,
	// and retired is why it will never have another. lost wakes the Manager's sweep.
	leaseMu      sync.Mutex
	leases       map[ulid.ULID]lease
	registration *registration
	retired      error
	lost         chan struct{}
	renewSoon    chan struct{} // asks for a renewal now, not at the next tick

	// unadmitted is the queues this node last reported runs without an admission in, under leaseMu.
	unadmitted map[string]struct{}

	// operations counts the storage operations in flight that can write a run's state, under
	// leaseMu; settled is signaled as each ends. Only Close reads them.
	operations int
	settled    *sync.Cond

	// liveness is this node's liveness object as last written or read here, whether or not its
	// registration still stands. registrant is what it names this process by. The renewal goroutine
	// alone uses liveness, and Close once stopRenewing has ended that.
	liveness     nodeRecord
	registrant   []byte
	stopRenewing func(context.Context)

	closing sync.Once

	// finishes records this process's knowledge of run finishes, preserving typed run errors
	// for same-process waiters. An entry is created when appendFinish begins, overwritten with
	// the outcome once the manifest is terminal, and removed if all attempts fail before that;
	// absence means the manifest is all there is. It is a bounded convenience, not state:
	// evicted waiters fall back to the manifest's recorded error.
	finishMu sync.Mutex
	finishes map[ulid.ULID]*runFinish

	// The archive loop's lifecycle. archiveCancel stops it (from Close); archiveDone closes when
	// it has exited, so Close blocks until the in-flight pass returns; archiveCh is a test-only
	// signal that wakes the loop between intervals. (boltStore overloads one archiveCh for both
	// the signal and the done-close; here the two roles are split.) All nil when disabled.
	archiveCancel context.CancelFunc
	archiveDone   chan struct{}
	archiveCh     chan struct{}

	// archivedThrough is the last marker the archive pass handled when it stopped early, where the
	// next one goes on; empty starts at the oldest. In memory only, and only the pass touches it.
	archivedThrough string
}

func newObjectStore(ctx context.Context, logger *slog.Logger, instruments *instruments, cfg *ObjectStorageConfig, nodeID string, bus EventBus, queues map[string]int) (*objectStore, error) {
	// The store reads its own copy: the format check below is of one bucket and prefix, and a caller
	// that changed its config later would otherwise move the store to one nobody checked.
	own := *cfg
	cfg = &own

	if cfg.Bucket == "" {
		return nil, errors.New("object storage bucket is required")
	}
	if err := cfg.validateResourceLimits(); err != nil {
		return nil, err
	}
	if nodeID == "" {
		host, _ := os.Hostname()
		nodeID = host + "-" + ulid.Make().String()
	}

	client, err := cfg.client(ctx)
	if err != nil {
		return nil, err
	}

	s := &objectStore{
		logger:      logger.With("node_id", nodeID),
		instruments: instruments,
		client:      client,
		cfg:         cfg,
		node:        nodeID,
		bus:         busOrNoop(bus),
		queues:      maps.Clone(queues),
		leases:      map[ulid.ULID]lease{},
		lost:        make(chan struct{}, 1),
		renewSoon:   make(chan struct{}, 1),
		registrant:  versionBytes(ulid.Make()),
		finishes:    map[ulid.ULID]*runFinish{},
	}
	s.settled = sync.NewCond(&s.leaseMu)

	// A START's own check does not cover it: a node writes this key before it has any run.
	if key := s.nodeKey(nodeID); len(key) > maxKeyBytes {
		return nil, fmt.Errorf("node id is too long: its %d-byte key exceeds storage's limit of %d", len(key), maxKeyBytes)
	}

	// Before the first goroutine and the first write: a refused store leaves nothing behind.
	if err := s.openFormat(ctx); err != nil {
		return nil, err
	}
	s.warnUnreleasedFormat(ctx)
	s.warnLateHeartbeat(ctx)

	// Before any run is started or claimed: each names the registration it was taken under.
	registering, cancel := context.WithTimeout(ctx, s.nodeTimeout())
	defer cancel()
	if err := s.register(registering); err != nil {
		return nil, err
	}
	s.startRenewing()

	// The archive loop reclaims completed runs past retention. It is store-scoped (it only
	// touches store objects) with its own context so Close can stop it independently of any run.
	if !cfg.ArchiveDisabled {
		archiveCtx, cancel := context.WithCancel(context.Background())
		s.archiveCancel = cancel
		s.archiveDone = make(chan struct{})
		s.archiveCh = make(chan struct{})
		go s.archive(archiveCtx)
	}

	return s, nil
}

// nodeID returns this node's identity, recorded on run spans as fsm.owner_node. It satisfies the
// leaseCoordinator interface so run() can attribute a span without reaching into the store.
func (s *objectStore) nodeID() string {
	return s.node
}

// leaderRouted routes the request to the leader on Tigris. Every request carries it, writes as
// much as reads: across regions a conditional write without it is decided against the writing
// region's own view, so two nodes in two regions both win one compare-and-swap. Other S3
// implementations ignore the header (S3 itself is strongly consistent).
//
// This departs from the object-storage RFC, which describes the header as a read mechanism and
// takes conditional writes to be linearizable per object on their own. They are not, outside the
// bucket's own region.
func leaderRouted(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, smithyhttp.SetHeaderValue("X-Tigris-Consistent", "true"))
}

// --- Key helpers ---

// escapeSegment makes a caller-supplied value safe to embed as a single object key segment.
// Escaping "/" (and friends) prevents a resource id or action from introducing extra key
// hierarchy and breaking the prefix-listing contract. Keys are joined verbatim rather than
// path-cleaned, so segments like ".." remain literal segment names with no traversal semantics.
func escapeSegment(s string) string {
	return url.PathEscape(s)
}

// unescapeSegment reverses escapeSegment when parsing values back out of listed keys.
func unescapeSegment(s string) (string, error) {
	return url.PathUnescape(s)
}

// A key read from a listing is one of the library's only if parsing it and building it again gives
// the same key. Another spelling of the same value (a version in lower case, a "/" not escaped the way
// escapeSegment does) is an object nothing here wrote, and acting on it would be acting on a run by
// way of an object that is not the run's. So every parser of a listed key reads its segments through
// these two.

// canonicalVersion parses a key segment that is a version, spelled as the library spells it.
func canonicalVersion(segment string) (ulid.ULID, error) {
	version, err := ulid.ParseStrict(segment)
	if err != nil {
		return ulid.ULID{}, err
	}
	if version.String() != segment {
		return ulid.ULID{}, fmt.Errorf("%q is not how version %s is written", segment, version)
	}
	return version, nil
}

// canonicalSegment reverses escapeSegment for a segment that escapeSegment wrote.
func canonicalSegment(segment string) (string, error) {
	value, err := unescapeSegment(segment)
	if err != nil {
		return "", err
	}
	if escapeSegment(value) != segment {
		return "", fmt.Errorf("%q is not how %q is written", segment, value)
	}
	return value, nil
}

// key joins the configured prefix and the given segments verbatim. Caller-supplied segments
// must already be escaped with escapeSegment.
func (s *objectStore) key(segments ...string) string {
	parts := make([]string, 0, len(segments)+1)
	parts = append(parts, strings.TrimSuffix(s.cfg.prefix(), "/"))
	parts = append(parts, segments...)
	return strings.Join(parts, "/")
}

func (s *objectStore) eventKey(resourceID, action string, runVersion, eventVersion ulid.ULID) string {
	return s.key("events", escapeSegment(resourceID), escapeSegment(action), runVersion.String(), eventVersion.String())
}

func (s *objectStore) eventPrefix(resourceID, action string, runVersion ulid.ULID) string {
	return s.key("events", escapeSegment(resourceID), escapeSegment(action), runVersion.String()) + "/"
}

// historyDate is the day a run's history is filed under, the one it was started on.
func historyDate(runVersion ulid.ULID) string {
	return ulid.Time(runVersion.Time()).Format(time.DateOnly)
}

func (s *objectStore) historyKey(date string, runVersion ulid.ULID) string {
	return s.key("history", date, runVersion.String())
}

func (s *objectStore) childKey(parent, child ulid.ULID) string {
	return s.key("children", parent.String(), child.String())
}

func (s *objectStore) childPrefix(parent ulid.ULID) string {
	return s.key("children", parent.String()) + "/"
}

// --- Conditional write helpers ---

var errPreconditionFailed = errors.New("precondition failed: object already exists")

// httpStatusError is satisfied by smithy-go response errors, which carry the HTTP status
// code of the failed request. AWS SDK v2 does not expose typed errors for conditional-write
// failures, so classification goes by status code.
type httpStatusError interface {
	error
	HTTPStatusCode() int
}

// hasHTTPStatus reports whether err's chain contains an HTTP response error with the given
// status code.
func hasHTTPStatus(err error, status int) bool {
	httpErr, ok := errors.AsType[httpStatusError](err)
	return ok && httpErr.HTTPStatusCode() == status
}

// isPreconditionFailed checks if an S3 error is a 412 Precondition Failed response.
func isPreconditionFailed(err error) bool {
	return hasHTTPStatus(err, http.StatusPreconditionFailed)
}

// isUpdateRefused reports a write under an ETag that storage refused because the object is no longer
// the one the ETag was read from. When there is no object any more Tigris and S3 say NoSuchKey and
// others 412; either way the object has to be read again.
func isUpdateRefused(err error) bool {
	return isPreconditionFailed(err) || isNoSuchKey(err)
}

// isConditionalConflict checks if an S3 error is a 409 Conflict response. S3 returns 409
// (ConditionalRequestConflict) when concurrent conditional writes race on the same key; the
// request should be retried, after which the winner's object exists and the retry observes 412.
func isConditionalConflict(err error) bool {
	return hasHTTPStatus(err, http.StatusConflict)
}

// isNoSuchKey reports an answer that says there is no object at the key, which is the only 404 that
// does. A missing bucket is one too, to a read, a write and a delete alike, and like a 404 that names
// no code it proves nothing about the object: it is a failure like any other.
func isNoSuchKey(err error) bool {
	api, ok := errors.AsType[smithy.APIError](err)
	return ok && api.ErrorCode() == "NoSuchKey"
}

// isNotFound checks if an S3 error is a 404 Not Found response, whatever it is that was not found: see
// isNoSuchKey.
func isNotFound(err error) bool {
	return hasHTTPStatus(err, http.StatusNotFound)
}

// maxConditionalRetries bounds retries of conditional writes that fail with 409 Conflict.
const maxConditionalRetries = 5

var errEtagMismatch = errors.New("precondition failed: etag mismatch")

// expBackoff builds the exponential backoff shared by the store's retry loops: bounded by the
// caller's wrapper (max retries) or context, never wall-clock. Reset syncs the live interval to
// InitialInterval — NewExponentialBackOff seeds it from the library default, so a caller that
// drives NextBackOff directly (WaitRun) rather than through backoff.Retry would otherwise get
// the default 500ms first interval instead of the one configured here.
func expBackoff(initial, max time.Duration) *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = initial
	b.MaxInterval = max
	b.MaxElapsedTime = 0
	b.Reset()
	return b
}

// retryBackoff returns a context-bound exponential backoff capped at maxRetries, used for the
// transient 409 conflicts and manifest CAS contention that conditional writes hit.
func retryBackoff(ctx context.Context, maxRetries uint64) backoff.BackOff {
	return backoff.WithContext(backoff.WithMaxRetries(expBackoff(50*time.Millisecond, 2*time.Second), maxRetries), ctx)
}

// busPollInsuranceInterval is WaitRun's poll ceiling when a live bus carries the completion
// fast path: the manifest re-read becomes a rare backstop rather than a per-interval cost. It
// is a distinct regime from the poll-only ceiling (waitPollMaxInterval, which callers tune for
// the no-bus case), not an arithmetic scaling of it.
const busPollInsuranceInterval = 30 * time.Second

// waitBackoff returns the backoff pacing WaitRun's manifest polls: bounded only by ctx, so a
// wait outlives any fixed retry budget. A live bus swaps the ceiling for the insurance
// interval; the fast path, not the poll, carries completion.
func (s *objectStore) waitBackoff(ctx context.Context) backoff.BackOff {
	max := s.cfg.waitPollMaxInterval()
	if busIsLive(s.bus) {
		max = busPollInsuranceInterval
	}
	return backoff.WithContext(expBackoff(s.cfg.waitPollInterval(), max), ctx)
}

// putConditional issues a conditional PutObject — set applies the condition header — and retries
// on 409 Conflict, which S3 returns when concurrent conditional writes race on a key. It returns
// the object's new ETag, or the raw PutObject error; callers map a 412 to their own sentinel.
func (s *objectStore) putConditional(ctx context.Context, key string, body []byte, set func(*s3.PutObjectInput)) (string, error) {
	if int64(len(body)) > s.cfg.maxObjectBytes() {
		return "", fmt.Errorf("put object %s: %w: body is %d bytes, limit is %d", key, errObjectTooLarge, len(body), s.cfg.maxObjectBytes())
	}
	var etag string
	op := func() error {
		in := &s3.PutObjectInput{Bucket: &s.cfg.Bucket, Key: &key, Body: bytes.NewReader(body)}
		set(in)
		start := time.Now()
		out, err := s.client.PutObject(ctx, in, leaderRouted)
		s.instruments.observeStorage(ctx, "put", start, err)
		switch {
		case err == nil:
			etag = aws.ToString(out.ETag)
			return nil
		case isConditionalConflict(err):
			s.instruments.casRetry(ctx, "conflict")
			s.logger.DebugContext(ctx, "conditional write conflict, retrying", "key", key)
			return err
		default:
			return backoff.Permanent(err)
		}
	}
	err := backoff.Retry(op, retryBackoff(ctx, maxConditionalRetries))
	return etag, err
}

func ifAbsent(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") }

func ifMatch(etag string) func(*s3.PutObjectInput) {
	return func(in *s3.PutObjectInput) { in.IfMatch = aws.String(etag) }
}

// putIfAbsent writes an object only if it does not already exist (If-None-Match: *), returning
// errPreconditionFailed if it does.
func (s *objectStore) putIfAbsent(ctx context.Context, key string, body []byte) error {
	switch _, err := s.putConditional(ctx, key, body, ifAbsent); {
	case err == nil:
		return nil
	case isPreconditionFailed(err):
		return errPreconditionFailed
	default:
		return fmt.Errorf("put object %s: %w", key, err)
	}
}

// putIfMatch writes an object only if its current ETag matches (If-Match), giving compare-and-
// swap semantics. Returns errEtagMismatch if the object changed since etag was read.
func (s *objectStore) putIfMatch(ctx context.Context, key string, body []byte, etag string) error {
	switch _, err := s.putConditional(ctx, key, body, ifMatch(etag)); {
	case err == nil:
		return nil
	case isUpdateRefused(err):
		return errEtagMismatch
	default:
		return fmt.Errorf("put object %s: %w", key, err)
	}
}

// putIdempotent writes a write-once object, treating an already-existing object (412) as
// success. Used for records a crash-retry may re-issue with identical content.
func (s *objectStore) putIdempotent(ctx context.Context, key string, body []byte) error {
	if err := s.putIfAbsent(ctx, key, body); err != nil && !errors.Is(err, errPreconditionFailed) {
		return err
	}
	return nil
}

// deleteObject removes an object. Deleting a missing key is not an error.
func (s *objectStore) deleteObject(ctx context.Context, key string) error {
	start := time.Now()
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &s.cfg.Bucket,
		Key:    &key,
	}, leaderRouted)
	s.instruments.observeStorage(ctx, "delete", start, err)
	if err != nil {
		return fmt.Errorf("delete object %s: %w", key, err)
	}
	return nil
}

// deleteUnchanged removes an object only while it is still the one etag was read from (If-Match).
// An object replaced or removed since is someone else's, and leaving it is not an error. A 409 is
// a concurrent conditional write on the key, which leaves the object equally unclaimed by this
// caller; a caller that must act on the key re-reads and decides again. A 404 that does not name the
// key (isNoSuchKey) is an error: the object may be there still.
//
// An empty etag is refused rather than sent: an If-Match the storage may read as "any" would turn
// this into the unconditional delete it exists to avoid.
//
// This protects a key only while its content identifies its holder. An etag is a hash of content,
// not an identity: measured against the bucket, an object deleted and written again with the same
// bytes carries the same etag and is removed under it, 10 times in 10. A resource lock holds its
// own run's version, so two runs never write the same bytes and no run can delete another's lock.
// A key whose content can repeat — an empty marker, a fixed sentinel — gets no protection here at
// all, and must not be deleted through this.
func (s *objectStore) deleteUnchanged(ctx context.Context, key, etag string) error {
	if etag == "" {
		return fmt.Errorf("delete object %s: no etag to match", key)
	}

	start := time.Now()
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket:  &s.cfg.Bucket,
		Key:     &key,
		IfMatch: &etag,
	}, leaderRouted)
	s.instruments.observeStorage(ctx, "delete", start, err)
	switch {
	case err == nil, isPreconditionFailed(err), isConditionalConflict(err), isNoSuchKey(err):
		return nil
	default:
		return fmt.Errorf("delete object %s: %w", key, err)
	}
}

// deletePrefix lists every key under prefix and deletes it. Deleting an already-gone key is a
// no-op, so a caller that resumes after a partial previous pass completes idempotently.
func (s *objectStore) deletePrefix(ctx context.Context, prefix string) error {
	keys, err := s.listKeys(ctx, prefix)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.deleteObject(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

var (
	errObjectTooLarge  = errors.New("object exceeds configured size limit")
	errListingTooLarge = errors.New("object listing exceeds configured limit")
)

// getObject reads an object and returns its body and ETag. The error is ErrFsmNotFound only when
// storage says that there is no such key (isNoSuchKey).
func (s *objectStore) getObject(ctx context.Context, key string) ([]byte, string, error) {
	start := time.Now()
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: &s.cfg.Bucket,
		Key:    &key,
	}, leaderRouted)
	// Observe the raw error before it is mapped so not_found classifies correctly.
	s.instruments.observeStorage(ctx, "get", start, err)
	if err != nil {
		if isNoSuchKey(err) {
			return nil, "", ErrFsmNotFound
		}
		return nil, "", fmt.Errorf("get object %s: %w", key, err)
	}
	defer resp.Body.Close()

	body, err := readObjectBody(key, resp.Body, resp.ContentLength, s.cfg.maxObjectBytes())
	if err != nil {
		return nil, "", err
	}

	etag := aws.ToString(resp.ETag)
	return body, etag, nil
}

// readObjectBody distrusts Content-Length in both directions: an oversized declaration is refused
// before allocation, while a missing or falsely small declaration can consume only limit+1 bytes.
func readObjectBody(key string, body io.Reader, contentLength *int64, limit int64) ([]byte, error) {
	if contentLength != nil && *contentLength > limit {
		return nil, fmt.Errorf("read object %s: %w: declared size is %d bytes, limit is %d", key, errObjectTooLarge, *contentLength, limit)
	}

	read, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read object %s: %w", key, err)
	}
	if int64(len(read)) > limit {
		return nil, fmt.Errorf("read object %s: %w: body exceeds %d bytes", key, errObjectTooLarge, limit)
	}
	return read, nil
}

// listKeys returns all object keys under the given prefix in lexicographic order.
func (s *objectStore) listKeys(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	err := s.listPages(ctx, prefix, "", nil, func(page []s3types.Object) bool {
		for _, obj := range page {
			keys = append(keys, aws.ToString(obj.Key))
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	return keys, nil
}

// firstKey is the first key under prefix, or empty when there is none.
//
// A page with no key is not the end while it says there are more: a versioned prefix that was
// emptied can answer with pages of nothing but delete markers. For the same reason the page size is
// storage's own: a page of one could cost a round trip for each marker.
func (s *objectStore) firstKey(ctx context.Context, prefix string) (string, error) {
	var first string
	err := s.listPages(ctx, prefix, "", nil, func(page []s3types.Object) bool {
		if len(page) == 0 {
			return true
		}
		first = aws.ToString(page[0].Key)
		return false
	})
	return first, err
}

// listPages hands visit each page of the listing under prefix, until it returns false or there are
// no more. Every page has to be usable (usablePage), and one that says there are more must not send
// the listing back to where that page started. The SDK's paginator checks neither: it ends the
// listing without an error at a page that does not say where the rest is, which passes a partial
// listing off as a whole one, and asks for a repeated page for ever. One logical listing is also
// bounded by the configured key and page budgets; exhausting either is an error, never a partial
// successful answer.
func (s *objectStore) listPages(ctx context.Context, prefix, after string, pageSize *int32, visit func([]s3types.Object) bool) error {
	in := &s3.ListObjectsV2Input{Bucket: &s.cfg.Bucket, Prefix: &prefix}
	if after != "" {
		in.StartAfter = &after
	}
	keyLimit, pageLimit := s.cfg.maxListKeys(), s.cfg.maxListPages()
	listed := 0
	for pages := 1; ; pages++ {
		remaining := keyLimit - listed
		maxKeys := int32(min(remaining, maxPageKeys))
		if pageSize != nil {
			maxKeys = min(maxKeys, *pageSize)
		}
		in.MaxKeys = &maxKeys

		start := time.Now()
		page, err := s.client.ListObjectsV2(ctx, in, leaderRouted)
		s.instruments.observeStorage(ctx, "list", start, err)
		if err != nil {
			return fmt.Errorf("list objects with prefix %s: %w", prefix, err)
		}
		if err := s.usablePage(page, prefix); err != nil {
			return fmt.Errorf("list objects with prefix %s: unusable answer: %w", prefix, err)
		}
		if len(page.Contents) > remaining {
			return fmt.Errorf("list objects with prefix %s: %w: response exceeds the %d-key limit", prefix, errListingTooLarge, keyLimit)
		}
		listed += len(page.Contents)
		if !visit(page.Contents) || !aws.ToBool(page.IsTruncated) {
			return nil
		}

		next := aws.ToString(page.NextContinuationToken)
		if next == aws.ToString(in.ContinuationToken) {
			return fmt.Errorf("list objects with prefix %s: unusable answer: it says there are more where it started", prefix)
		}
		if listed >= keyLimit {
			return fmt.Errorf("list objects with prefix %s: %w: more than %d keys", prefix, errListingTooLarge, keyLimit)
		}
		if pages >= pageLimit {
			return fmt.Errorf("list objects with prefix %s: %w: more than %d pages", prefix, errListingTooLarge, pageLimit)
		}
		in.ContinuationToken = &next
	}
}

// --- Event operations ---

// appendEvent writes a single event object with create-if-absent semantics.
//
// Idempotency contract: retrying after a crash is only safe when the SAME eventVersion is
// reused for the retry — the write then observes 412 and is treated as already-applied. A
// caller that mints a fresh event version per attempt (as boltStore.Append does today) would
// append a duplicate event under a new key instead. Phase 3's Append must derive the event
// version before the first write attempt and reuse it across retries.
func (s *objectStore) appendEvent(ctx context.Context, resourceID, action string, runVersion, eventVersion ulid.ULID, event *fsmv1.StateEvent) error {
	body, err := proto.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	return s.putIdempotent(ctx, s.eventKey(resourceID, action, runVersion, eventVersion), body)
}

// listRunEvents lists all events for a run in chronological order (ULID lexicographic order).
//
// Cost: one GET per event body (object storage has no batch GET), fetched scanFanout at
// a time — linear in run length. This is intended for audit/history views and crash
// reconciliation only; resume must read the run manifest instead, which materializes the same
// state in a single GET (see the "Resumability" section of the object storage RFC).
//
// Any failure to read or decode an event fails the whole listing: a silently dropped event
// would misrepresent the run's history to reconciliation, which could re-execute a completed
// transition.
func (s *objectStore) listRunEvents(ctx context.Context, resourceID, action string, runVersion ulid.ULID) ([]*fsmv1.StateEvent, error) {
	keys, err := s.listKeys(ctx, s.eventPrefix(resourceID, action, runVersion))
	if err != nil {
		return nil, err
	}

	events, err := fanOut(keys, func(key string) (*fsmv1.StateEvent, error) {
		body, _, err := s.getObject(ctx, key)
		if err != nil {
			return nil, err
		}
		var event fsmv1.StateEvent
		if err := proto.Unmarshal(body, &event); err != nil {
			return nil, fmt.Errorf("unmarshal event %s: %w", key, err)
		}
		return &event, nil
	})
	if err != nil {
		return nil, err
	}
	return events, nil
}

// --- History operations ---

// writeHistory writes a history record for a completed run.
// Idempotent — duplicate writes are silently ignored.
func (s *objectStore) writeHistory(ctx context.Context, runVersion ulid.ULID, history *fsmv1.HistoryEvent) error {
	if err := s.createHistory(ctx, runVersion, history); err != nil && !errors.Is(err, errPreconditionFailed) {
		return err
	}
	return nil
}

// createHistory writes the run's history record, or returns errPreconditionFailed when it has one.
func (s *objectStore) createHistory(ctx context.Context, runVersion ulid.ULID, history *fsmv1.HistoryEvent) error {
	body, err := proto.Marshal(history)
	if err != nil {
		return fmt.Errorf("marshal history: %w", err)
	}

	date := historyDate(runVersion)
	return s.putIfAbsent(ctx, s.historyKey(date, runVersion), body)
}

// readHistory reads the history record for a completed run. A record of any other run is an error,
// never an answer.
func (s *objectStore) readHistory(ctx context.Context, runVersion ulid.ULID) (*fsmv1.HistoryEvent, error) {
	date := historyDate(runVersion)
	key := s.historyKey(date, runVersion)

	body, _, err := s.getObject(ctx, key)
	if err != nil {
		return nil, err
	}

	var history fsmv1.HistoryEvent
	if err := proto.Unmarshal(body, &history); err != nil {
		return nil, fmt.Errorf("unmarshal history: %w", err)
	}
	if err := checkHistory(runVersion, &history); err != nil {
		return nil, err
	}
	return &history, nil
}

// --- Children operations ---

// writeChild links a child to its parent for as long as the child is not finished.
// Idempotent — duplicate writes are silently ignored.
func (s *objectStore) writeChild(ctx context.Context, parent, child ulid.ULID) error {
	return s.putIdempotent(ctx, s.childKey(parent, child), []byte(child.String()))
}

// listChildren returns the children still linked to parent. A link is written before the run
// exists, so it may name one that never did: see linkedChildren.
func (s *objectStore) listChildren(ctx context.Context, parent ulid.ULID) ([]ulid.ULID, error) {
	return s.listVersions(ctx, s.childPrefix(parent))
}

// listVersions lists a prefix whose keys are each a run version and nothing more. Any other key
// fails the listing, and is reported.
func (s *objectStore) listVersions(ctx context.Context, prefix string) ([]ulid.ULID, error) {
	keys, err := s.listKeys(ctx, prefix)
	if err != nil {
		return nil, err
	}

	versions := make([]ulid.ULID, 0, len(keys))
	for _, key := range keys {
		version, err := canonicalVersion(strings.TrimPrefix(key, prefix))
		if err != nil {
			s.reportMalformedKey(ctx, key, err)
			return nil, fmt.Errorf("malformed key %s: %w", key, err)
		}
		versions = append(versions, version)
	}
	return versions, nil
}

// reportMalformedKey logs and counts a listed key that is not one the library writes, which is left
// as it is.
func (s *objectStore) reportMalformedKey(ctx context.Context, key string, err error) {
	s.violation(ctx, violationKey, "a listed key is not one the library writes, leaving it", "error", err, "key", key)
}
