package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"google.golang.org/protobuf/proto"
)

// ready is a fixture converted and verified, with a probe's approval from just before the verification.
type ready struct {
	stored   *fake.S3
	verified verifyReport
	approved map[string]any
}

func readyFrom(t *testing.T, name string) *ready {
	t.Helper()
	stored, inventory := convertedFrom(t, load(t, name))
	path := filepath.Join(t.TempDir(), "verified")
	if out, err := command(t, stored, "verify", "-inventory", inventory, "-report", path); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	r := &ready{stored: stored}
	if err := readReport(path, &r.verified); err != nil {
		t.Fatal(err)
	}
	started, err := time.Parse(time.RFC3339, r.verified.Started)
	if err != nil {
		t.Fatal(err)
	}
	r.verified.SourceTaken = started.Add(-2 * time.Hour).Format(time.RFC3339)
	side := map[string]any{"bucket": stored.Bucket(), "key_prefix": "fsm"}
	r.approved = map[string]any{
		"schema": probeSchema, "result": "APPROVED: storage format 2", "approves_format_2": true,
		"run":   map[string]any{"started": started.Add(-time.Hour), "finished": started.Add(-time.Minute), "key_prefix": "fsm"},
		"sides": []any{side, side},
	}
	return r
}

func (r *ready) activate(t *testing.T, args ...string) error {
	t.Helper()
	dir := t.TempDir()
	for name, report := range map[string]any{"verified": r.verified, "approved": r.approved} {
		body, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	args = append([]string{"-verified", filepath.Join(dir, "verified"), "-approved", filepath.Join(dir, "approved"), "-development"}, args...)
	_, err := command(t, r.stored, "activate", args...)
	return err
}

func (r *ready) state(t *testing.T) fsmv1.StorageFormat_State {
	t.Helper()
	var record fsmv1.StorageFormat
	if err := proto.Unmarshal(dump(t, r.stored)[formatKey], &record); err != nil {
		t.Fatal(err)
	}
	return record.GetState()
}

const migratingState, activeState = fsmv1.StorageFormat_STATE_MIGRATING, fsmv1.StorageFormat_STATE_ACTIVE

// TestActivate activates a store by one write, which the library then starts on, and again to no effect.
func TestActivate(t *testing.T) {
	t.Parallel()
	r := readyFrom(t, "start_stopped")
	if err := r.activate(t); err == nil || !strings.Contains(err.Error(), "-excluded 4") || r.state(t) != migratingState {
		t.Fatalf("with nobody accepting the excluded versions: %v", err)
	}
	before, puts := dump(t, r.stored), r.stored.Puts()
	for range 2 {
		if err := r.activate(t, "-excluded", "4"); err != nil {
			t.Fatal(err)
		}
	}
	if r.state(t) != activeState || r.stored.Puts() != puts+1 || len(dump(t, r.stored)) != len(before) {
		t.Errorf("state %s after %d writes", r.state(t), r.stored.Puts()-puts)
	}
	var logged lockedBuffer
	_, stop := openLibrary(t, r.stored, &logged)
	stop()
}

// TestActivationAnswerLost: the write that landed is found to have, and one that did not is an error.
func TestActivationAnswerLost(t *testing.T) {
	t.Parallel()
	for _, landed := range []bool{true, false} {
		r := readyFrom(t, "complete_lost")
		b := readerOf(r.stored)
		b.client = transport(func(req *http.Request) (*http.Response, error) {
			if isWrite(req) {
				if landed {
					answer, err := http.DefaultClient.Do(req)
					if err != nil {
						return nil, err
					}
					answer.Body.Close()
				}
				return nil, errors.New("no answer")
			}
			return http.DefaultClient.Do(req)
		}).client(b.client)
		var approved probeReport
		body, err := json.Marshal(r.approved)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, &approved); err != nil {
			t.Fatal(err)
		}
		a := &activation{bucketWriter: &bucketWriter{bucketReader: b}, verified: &r.verified, approved: &approved, tool: toolCommit(), development: true}
		if err := a.run(t.Context()); (err == nil) != landed || (r.state(t) == activeState) != landed {
			t.Errorf("a write that landed %t: %v, and the store is %s", landed, err, r.state(t))
		}
	}
}

// TestActivateRefuses changes one thing the activation rests on. The store stays as it was.
func TestActivateRefuses(t *testing.T) {
	t.Parallel()
	run := func(r *ready) map[string]any { return r.approved["run"].(map[string]any) }
	for name, change := range map[string]func(*testing.T, *ready){
		"a refused verification":   func(_ *testing.T, r *ready) { r.verified.Result = resultRefused },
		"a finding":                func(_ *testing.T, r *ready) { r.verified.Findings = []finding{{Problem: missingKey}} },
		"a check left out":         func(_ *testing.T, r *ready) { r.verified.Checks = r.verified.Checks[1:] },
		"a check cut short":        func(_ *testing.T, r *ready) { r.verified.Checks[0].Examined-- },
		"another bucket verified":  func(_ *testing.T, r *ready) { r.verified.Bucket = "other" },
		"another prefix verified":  func(_ *testing.T, r *ready) { r.verified.Prefix = "other/" },
		"another tool":             func(_ *testing.T, r *ready) { r.verified.Tool = "0123456" },
		"another report":           func(_ *testing.T, r *ready) { r.verified.Schema = reportSchema },
		"another migration":        func(_ *testing.T, r *ready) { r.verified.Migration = "01MB0000000000000000000001" },
		"versions excluded unsaid": func(_ *testing.T, r *ready) { r.verified.Excluded = 1 },
		"a store changed since":    func(t *testing.T, r *ready) { extra("locks/a/b/c", "x")(t, nil, r.stored) },
		"no approval":              func(_ *testing.T, r *ready) { r.approved["approves_format_2"] = false },
		"a report of another kind": func(_ *testing.T, r *ready) { r.approved["schema"] = "x" },
		"another prefix approved":  func(_ *testing.T, r *ready) { run(r)["key_prefix"] = "other" },
		"another bucket approved": func(_ *testing.T, r *ready) {
			r.approved["sides"] = []any{map[string]any{"bucket": "other"}, map[string]any{"bucket": "other"}}
		},
		"one side":                func(_ *testing.T, r *ready) { r.approved["sides"] = r.approved["sides"].([]any)[:1] },
		"an approval from before": func(_ *testing.T, r *ready) { run(r)["started"] = time.Now().Add(-3 * time.Hour) },
		"no time of the source":   func(_ *testing.T, r *ready) { r.verified.SourceTaken = "" },
		"another result":          func(_ *testing.T, r *ready) { r.approved["result"] = "NOT APPROVED" },
		"a refusal":               func(_ *testing.T, r *ready) { r.approved["refusals"] = []string{"x"} },
		"exclusions not summed up": func(_ *testing.T, r *ready) {
			i := slices.IndexFunc(r.verified.Checks, func(c checkResult) bool { return c.Check == checkExcluded })
			r.verified.Checks[i].Owed, r.verified.Checks[i].Examined = 4, 4
		},
		"an approval from after":    func(_ *testing.T, r *ready) { run(r)["finished"] = time.Now().Add(time.Hour) },
		"an approval that is going": func(_ *testing.T, r *ready) { delete(run(r), "finished") },
		"no format record":          func(t *testing.T, r *ready) { gone("format", "")(t, nil, r.stored) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := readyFrom(t, "finished")
			change(t, r)
			if err := r.activate(t); err == nil {
				t.Error("it was activated")
			}
			if state := r.state(t); state == activeState {
				t.Errorf("the store is %s", state)
			}
		})
	}
}

// TestActivateNeedsACleanBuild: a report of a tool nobody can name again is none to rest on, outside development.
func TestActivateNeedsACleanBuild(t *testing.T) {
	t.Parallel()
	r := readyFrom(t, "complete_lost")
	for _, tool := range []string{unknownCommit, "0123456 with uncommitted changes"} {
		r.verified.Tool = tool
		a := &activation{bucketWriter: &bucketWriter{bucketReader: readerOf(r.stored)}, verified: &r.verified, tool: tool}
		if err := a.checkVerified(); err == nil {
			t.Errorf("a build of %s was accepted", tool)
		}
	}
}
