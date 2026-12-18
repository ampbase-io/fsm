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
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// casAttempts bounds one counter increment's compare-and-swap loop, as the backend's own
// conditional writes are bounded.
const casAttempts = 60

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
}

func settingsFromEnv() settings {
	return settings{
		region:     env("FSM_PROBE_REGION", "here"),
		peer:       os.Getenv("FSM_PROBE_PEER"),
		peerRegion: env("FSM_PROBE_PEER_REGION", "there"),
		listen:     env("FSM_PROBE_LISTEN", ":8080"),
		mode:       env("FSM_PROBE_MODE", "verify"),
		rounds:     envInt("FSM_PROBE_ROUNDS", 10),
		burst:      envInt("FSM_PROBE_BURST", 12),
		lead:       1200 * time.Millisecond,
	}
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envInt(name string, def int) int {
	switch v, err := strconv.Atoi(os.Getenv(name)); {
	case err == nil && v > 0:
		return v
	default:
		return def
	}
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

func statusOf(err error) int {
	var httpErr interface {
		error
		HTTPStatusCode() int
	}
	if errors.As(err, &httpErr) {
		return httpErr.HTTPStatusCode()
	}
	return 0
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
}

func newStore(ctx context.Context, bucket string) (*store, error) {
	if bucket == "" {
		return nil, errors.New("FSM_PROBE_BUCKET is not set")
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithDefaultRegion("auto"))
	if err != nil {
		return nil, err
	}
	return &store{
		client: s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true }),
		bucket: bucket,
	}, nil
}

func (s *store) do(ctx context.Context, r request) answer {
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

// cutOff marks an answer whose operation the injected deadline ended.
func cutOff(ctx context.Context, a answer) answer {
	a.Aborted = !a.OK && errors.Is(ctx.Err(), context.DeadlineExceeded)
	return a
}

func (s *store) run(ctx context.Context, r request) answer {
	switch r.Op {
	case "get":
		return s.get(ctx, r.Key)
	case "put":
		return s.put(ctx, r, func(*s3.PutObjectInput) {})
	case "put-if-match":
		return s.put(ctx, r, func(in *s3.PutObjectInput) { in.IfMatch = aws.String(r.ETag) })
	case "put-if-absent":
		return s.put(ctx, r, func(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") })
	case "delete":
		return s.remove(ctx, r)
	case "delete-if-match":
		return s.removeUnchanged(ctx, r)
	case "burst":
		return s.burst(ctx, r)
	case "where":
		return s.where(ctx)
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
	return answer{OK: true, ETag: aws.ToString(out.ETag), Body: string(body), Now: nowMs()}
}

func (s *store) put(ctx context.Context, r request, condition func(*s3.PutObjectInput)) answer {
	in := &s3.PutObjectInput{Bucket: &s.bucket, Key: &r.Key, Body: bytes.NewReader([]byte(r.Body))}
	condition(in)
	out, err := s.client.PutObject(ctx, in, routing(r.Routed)...)
	if err != nil {
		return answer{Status: statusOf(err), Err: errText(err), Now: nowMs()}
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

// where reports the bucket's location type and what this side is talking to, so a result is
// readable against the configuration that produced it and a disagreement between the two ends is
// not mistaken for a storage guarantee.
func (s *store) where(ctx context.Context) answer {
	out, err := s.client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: &s.bucket})
	if err != nil {
		return answer{Err: errText(err), Status: statusOf(err), Now: nowMs()}
	}
	location := string(out.LocationConstraint)
	return answer{
		OK:       true,
		Location: location,
		Body:     fmt.Sprintf("location=%q endpoint=%s", location, env("AWS_ENDPOINT_URL_S3", "(default)")),
		Now:      nowMs(),
	}
}

// burst fires N concurrent increments at one counter object and reports the value each claimed —
// the shape a cluster-wide epoch counter is read and written in.
func (s *store) burst(ctx context.Context, r request) answer {
	var (
		mu     sync.Mutex
		values []int64
		errs   []string
		wg     sync.WaitGroup
	)
	for i := range r.N {
		wg.Go(func() {
			runCtx, stop := s.deadline(ctx, r, i)
			defer stop()

			value, err := s.increment(runCtx, r.Key, r.Routed)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err.Error())
				return
			}
			values = append(values, value)
		})
	}
	wg.Wait()
	return answer{OK: len(errs) == 0, Values: values, Err: strings.Join(errs, "; "), Now: nowMs()}
}

func (s *store) deadline(ctx context.Context, r request, i int) (context.Context, context.CancelFunc) {
	if r.Abort == 0 || i%2 == 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, time.Duration(r.Abort)*time.Millisecond)
}

// increment claims the next counter value, creating the object when absent.
func (s *store) increment(ctx context.Context, key string, routed bool) (int64, error) {
	for attempt := range casAttempts {
		if attempt > 0 {
			time.Sleep(time.Duration(10+attempt*5) * time.Millisecond)
		}

		read := s.get(ctx, key)
		switch {
		case read.Status == http.StatusNotFound:
			if created := s.do(ctx, request{Op: "put-if-absent", Key: key, Body: "1", Routed: routed}); created.OK {
				return 1, nil
			}
			continue
		case !read.OK:
			return 0, fmt.Errorf("read counter: %s", read.Err)
		}

		last, err := strconv.ParseInt(strings.TrimSpace(read.Body), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("counter body %q: %w", read.Body, err)
		}
		next := strconv.FormatInt(last+1, 10)
		if written := s.do(ctx, request{Op: "put-if-match", Key: key, ETag: read.ETag, Body: next, Routed: routed}); written.OK {
			return last + 1, nil
		}
	}
	return 0, fmt.Errorf("counter %s: %d attempts exhausted", key, casAttempts)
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

// peer is the far side, reached over the private network.
type peer struct {
	addr   string
	client *http.Client
}

func (p *peer) do(ctx context.Context, r request) answer {
	body, err := json.Marshal(r)
	if err != nil {
		return answer{Err: err.Error()}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+p.addr+"/op", bytes.NewReader(body))
	if err != nil {
		return answer{Err: err.Error()}
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return answer{Err: err.Error()}
	}
	defer resp.Body.Close()

	var a answer
	if err := json.NewDecoder(resp.Body).Decode(&a); err != nil {
		return answer{Err: err.Error()}
	}
	return a
}

func say(format string, args ...any) {
	fmt.Printf("probe: "+format+"\n", args...)
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	cfg := settingsFromEnv()
	s, err := newStore(ctx, os.Getenv("FSM_PROBE_BUCKET"))
	if err != nil {
		return err
	}
	if cfg.peer == "" {
		say("serving in %s on %s", cfg.region, cfg.listen)
		return http.ListenAndServe(cfg.listen, handler(s))
	}
	return drive(ctx, s, cfg)
}
