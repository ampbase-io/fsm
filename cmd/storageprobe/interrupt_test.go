package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// asProbe is the variable that makes this test binary the probe itself, for a test that needs a
// process to send a signal to.
const asProbe = "FSM_PROBE_TEST_PROCESS"

// TestProbeProcess is the probe when another test starts it, and nothing otherwise.
func TestProbeProcess(t *testing.T) {
	if os.Getenv(asProbe) == "" {
		return
	}
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	os.Exit(0)
}

// underStorePrefix is what the bucket holds where a store would find it.
func underStorePrefix(t *testing.T, s3 *fake.S3) []string {
	t.Helper()

	var found []string
	for key := range wholeBucket(t, s3) {
		if strings.HasPrefix(key, "fsm/") {
			found = append(found, key)
		}
	}
	return found
}

// TestSignalledProbeCleansUp runs the probe as a process and signals it while one of its own
// objects sits under the store's key prefix. Told to end, it deletes everything it wrote and
// leaves a refused report. Killed, it can do neither, and what it leaves is under its own corner
// of the prefix alone.
func TestSignalledProbeCleansUp(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		signal syscall.Signal
		tidy   bool
	}{
		{signal: syscall.SIGTERM, tidy: true},
		{signal: syscall.SIGINT, tidy: true},
		{signal: syscall.SIGKILL},
	} {
		t.Run(tc.signal.String(), func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			protect(s3)
			far := storeOn(s3, network(t))
			far.self = builtIn("two")

			// The near side has rehearsed its delete, and left the object, by the time the far side
			// is asked to.
			process := make(chan *os.Process, 1)
			var held atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if bytes.Contains(body, []byte("rehearsal-two")) && held.Load() == 0 {
					held.Store(int64(len(underStorePrefix(t, s3))))
					if err := (<-process).Signal(tc.signal); err != nil {
						t.Errorf("failed to signal the probe: %v", err)
					}
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				handler(far).ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)

			report := filepath.Join(t.TempDir(), "report.json")
			var out bytes.Buffer
			probe := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestProbeProcess$")
			probe.Stdout, probe.Stderr = &out, &out
			// Nothing of this process's own environment, which may hold real credentials.
			probe.Env = []string{
				asProbe + "=1", "HOME=" + t.TempDir(),
				"AWS_ENDPOINT_URL_S3=" + aws.ToString(s3.Client().Options().BaseEndpoint), "AWS_REGION=auto",
				"AWS_ACCESS_KEY_ID=tid_own", "AWS_SECRET_ACCESS_KEY=tsec_own",
				"FSM_PROBE_BUCKET=" + s3.Bucket(), "FSM_PROBE_REGION=one", "FSM_PROBE_PEER_REGION=two",
				"FSM_PROBE_PEER=" + strings.TrimPrefix(server.URL, "http://"),
				"FSM_PROBE_ROUNDS=1", "FSM_PROBE_BURST=2", "FSM_PROBE_REPORT=" + report,
				"FSM_PROBE_PROTECTIONS=" + protectionsRequired,
				"FSM_PROBE_WORKER_ACCESS_KEY_ID=" + fakeWorker, "FSM_PROBE_WORKER_SECRET_ACCESS_KEY=tsec_worker",
				"FSM_PROBE_REVOKED_ACCESS_KEY_ID=" + fakeRevoked, "FSM_PROBE_REVOKED_SECRET_ACCESS_KEY=tsec_revoked",
			}
			if err := probe.Start(); err != nil {
				t.Fatalf("failed to start the probe: %v", err)
			}
			process <- probe.Process
			err := probe.Wait()
			if held.Load() == 0 {
				t.Fatalf("the probe held nothing under the store's prefix when it was signalled, so this shows nothing (%v):\n%s", err, out.String())
			}

			if !tc.tidy {
				left := underStorePrefix(t, s3)
				if len(left) == 0 || slices.ContainsFunc(left, func(key string) bool { return !strings.HasPrefix(key, "fsm/fsm-probe/") }) {
					t.Errorf("a killed probe left %q, want its own objects under fsm/fsm-probe/", left)
				}
				return
			}
			if after := wholeBucket(t, s3); len(after) != 0 {
				t.Errorf("the probe left %d objects: %v\n%s", len(after), after, out.String())
			}
			if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 3 {
				t.Errorf("the probe ended with %v, want its own refusal", err)
			}
			assertInterrupted(t, report)
		})
	}
}

// assertInterrupted reads the report of a run that was told to end: refused for that, as
// inconclusive, with nothing left behind and nothing blamed on the bucket.
func assertInterrupted(t *testing.T, path string) {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the interrupted run left no report: %v", err)
	}
	var report runReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("the report does not parse: %v", err)
	}
	if report.Result != resultRefused || !slices.ContainsFunc(report.Refusals, func(why string) bool {
		return strings.HasPrefix(why, string(unclear)) && strings.Contains(why, "the run was interrupted")
	}) {
		t.Errorf("the report says %q, refused for %q", report.Result, report.Refusals)
	}
	if len(report.LeftBehind) != 0 {
		t.Errorf("the report says these were left: %q", report.LeftBehind)
	}
	for _, c := range report.Checks {
		if c.Verdict == fails || c.Verdict == misconfigured && c.Kind != kindEligibility {
			t.Errorf("%s is %s on a run that was interrupted: %v", c.Name, c.Verdict, c.Findings)
		}
	}
}

// TestRunLeavesNothingBehind: a run that finished, one refused for a peer that died with objects
// of the probe's under the store's prefix, and one interrupted at any point each leave the bucket
// as they found it.
func TestRunLeavesNothingBehind(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		// ends is what becomes of the run when the far side is sent this request.
		dies, interrupted string
	}{
		{name: "finished"},
		{name: "peer died", dies: "rehearsal-two"},
		{name: "interrupted at the start", interrupted: "/ping"},
		{name: "interrupted waiting for a peer that is not there", interrupted: "/ping", dies: "/ping"},
		{name: "interrupted in a storage check", interrupted: "/recreate-two"},
		{name: "interrupted in a protection check", interrupted: "worker-control-two"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s3 := fake.NewS3(t)
			protect(s3)
			near, far := storeOn(s3, network(t)), storeOn(s3, network(t))
			near.self, far.self = builtIn("one"), builtIn("two")

			ctx, interrupt := context.WithCancel(t.Context())
			defer interrupt()
			var dead atomic.Bool
			var late atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if ctx.Err() != nil {
					late.Add(1)
				}
				if tc.interrupted != "" && bytes.Contains(body, []byte(tc.interrupted)) {
					// Before the request is carried out, so that a run that did not wait for it would
					// have cleaned up by the time it lands.
					interrupt()
					time.Sleep(200 * time.Millisecond)
					r = r.WithContext(context.WithoutCancel(r.Context()))
				}
				if dead.Load() || tc.dies != "" && bytes.Contains(body, []byte(tc.dies)) {
					dead.Store(true)
					panic(http.ErrAbortHandler)
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				handler(far).ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)

			d := newDriver(ctx, near, settings{
				region: "one", peerRegion: "two", peer: strings.TrimPrefix(server.URL, "http://"),
				mode: "verify", rounds: 1, burst: 2, lead: time.Millisecond, protections: protectionsRequired,
				keyPrefix: "fsm/", permanent: permanentPrefixes(), reportPath: filepath.Join(t.TempDir(), "report.json"),
			})
			d.out = io.Discard
			began := time.Now()
			if err := d.drive(); err == nil {
				t.Error("the run was approved, on a fake whose location type is not eligible")
			}
			if after := wholeBucket(t, s3); len(after) != 0 {
				t.Errorf("the run left %d objects: %v", len(after), after)
			}
			if tc.interrupted == "" {
				return
			}
			if n := late.Load(); n != 0 {
				t.Errorf("%d requests were sent to the peer after the interruption", n)
			}
			if slices.ContainsFunc(d.outcomes, func(o outcome) bool { return o.check == lifecycle().from("two") }) {
				t.Error("the checks went on after the interruption")
			}
			assertInterrupted(t, d.cfg.reportPath)
			if took := time.Since(began); took > visibleCap/2 {
				t.Errorf("the interrupted run took %s to end", took)
			}
		})
	}
}

// TestCleanupSaysWhatItLeft: a delete whose answer is lost is sent again, one that is refused is
// not and its key is named, and storage that has stopped answering is not waited out key by key.
func TestCleanupSaysWhatItLeft(t *testing.T) {
	t.Parallel()

	refusedKey, lostOnce := "fsm/fsm-probe/refused", "fsm/fsm-probe/lost-once"
	asked := map[string]int{}
	d := &driver{out: io.Discard, written: []string{"plain", refusedKey, lostOnce}}
	d.cleanUp(side{do: func(r request) answer {
		asked[r.Key]++
		switch {
		case r.Key == refusedKey:
			return answer{Status: http.StatusForbidden, Err: "denied"}
		case r.Key == lostOnce && asked[r.Key] == 1:
			return answer{Err: "connection reset"}
		default:
			return answer{OK: true}
		}
	}})
	if want := []string{refusedKey}; !slices.Equal(d.left, want) || asked[lostOnce] != 2 || asked[refusedKey] != 1 {
		t.Errorf("left %q after asking %v, want %q left", d.left, asked, want)
	}

	silent := &driver{out: io.Discard}
	for i := range 50 {
		silent.written = append(silent.written, fmt.Sprintf("key-%d", i))
	}
	sent := 0
	silent.cleanUp(side{do: func(request) answer {
		sent++
		return answer{Err: "connection refused"}
	}})
	if len(silent.left) != 50 || sent != cleanUpMisses*cleanUpTries {
		t.Errorf("%d of 50 keys reported as left after %d requests, want all after %d", len(silent.left), sent, cleanUpMisses*cleanUpTries)
	}
}
