package inventory

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"testing"
	"time"

	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/protobuf/proto"
)

// TestDrained asks of stores v0.1.1 wrote, and of a drained one with a single thing added, whether anything
// is left to run. What -drained answers is that alone: a conversion may be stopped by a store that is drained,
// and by nothing in one that is not.
func TestDrained(t *testing.T) {
	t.Parallel()
	const run = "01MB02SR08F822227K7GE8RNFD"
	entry, err := proto.Marshal(&format1v1.QueueFile{Capacity: 1, Jobs: []*format1v1.QueueJob{{RunVersion: []byte(run)}}})
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		fixture string
		change  func(*testing.T, *fixture)
		result  string
		left    []string // nil is drained
	}{
		"finished":          {fixture: "finished", result: resultClean},
		"finished, refused": {fixture: "finished", change: alterManifest("parent", func(m *format1v1.RunManifest) { m.Error = "x" }), result: resultRefused},
		"a lock":            {fixture: "finished", change: put("locks/req/queued/job", run), result: resultClean, left: []string{"locks/req/queued/job with run " + run}},
		"a queue entry":     {fixture: "finished", change: put("queues/other", string(entry)), result: resultClean, left: []string{"queues/other with run " + run}},
		"an unusable lock":  {fixture: "finished", change: put("locks/req/a/job", "x"), result: resultRefused, left: []string{"locks/req/a/job, which cannot be read"}},
		"an unknown key":    {fixture: "finished", change: put("runs/x", "x"), result: resultRefused, left: []string{"runs/x, which cannot be read"}},
		"an unfinished run": {fixture: "complete_lost", change: alterManifest("lost", func(m *format1v1.RunManifest) {
			m.Status, m.EndEventKey, m.CompletedAt, m.LatestResponse = format1v1.RunState_RUN_STATE_RUNNING, nil, 0, nil
		}), result: resultRefused, left: []string{"runs/01MB03EF7GQB740MNM3F77RE6B"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := load(t, tc.fixture)
			if tc.change != nil {
				tc.change(t, f)
			}
			r := f.report(t, 2*time.Hour)
			if r.Result != tc.result || r.Drained != (tc.left == nil) || !slices.Equal(r.Left, tc.left) {
				t.Errorf("result %s, drained %t, left %q, findings %v; want %s, left %q", r.Result, r.Drained, r.Left, r.Findings, tc.result, tc.left)
			}

			stored := f.store(t)
			err := runCommand(t, stored.Client(), "-drained", "-bucket", stored.Bucket())
			if want := tc.left != nil; errors.Is(err, errNotDrained) != want || (err != nil) != want {
				t.Errorf("-drained ends with %v, want a refusal: %t", err, want)
			}
		})
	}

	// Without the flag the exit status is about a conversion, as it was.
	stored := load(t, "unfinished").store(t)
	if err := runCommand(t, stored.Client(), "-bucket", stored.Bucket()); err != nil {
		t.Errorf("without -drained: %v", err)
	}
	if err := runCommand(t, stored.Client(), "-drained", "-bucket", stored.Bucket(), "-prefix", "none/"); err == nil {
		t.Error("a prefix with nothing in it passes for a drained store")
	}
}

func runCommand(t *testing.T, client *s3.Client, args ...string) error {
	t.Helper()
	args = append([]string{"inventory", "-report", filepath.Join(t.TempDir(), "report")}, args...)
	return Run(t.Context(), args, io.Discard, func(context.Context, string) (*s3.Client, error) { return client, nil })
}
