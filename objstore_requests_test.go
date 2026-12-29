package fsm

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/oklog/ulid/v2"
)

// tally counts requests by what each costs.
func tally(sent []string) requests {
	var r requests
	for _, request := range sent {
		switch op, _, _ := strings.Cut(request, " "); op {
		case "PUT":
			r.puts++
		case "GET":
			r.gets++
		case "LIST":
			r.lists++
		case "DELETE":
			r.deletes++
		}
	}
	return r
}

// TestRequestsOfARun holds each way a run can go to the requests it sends, from its START to the end of
// its FINISH and in the archive pass after that. A request more is a cost to every run, so it takes a
// reason and a change here.
func TestRequestsOfARun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	start := func(t *testing.T, s *objectStore, run Run, unowned bool) Run {
		t.Helper()
		run.ID, run.StartVersion, run.Action, run.TypeName = "counted", ulid.Make(), deployKey.action, deployKey.typeName
		if err := appendStartedWith(s, &run, &startRecord{Resource: []byte("{}"), Transitions: []string{"created", "done"}, Unowned: unowned}); err != nil {
			t.Fatal(err)
		}
		return run
	}
	claim := func(t *testing.T, s *objectStore, run Run) Run {
		t.Helper()
		claimed, err := s.claimRuns(ctx, []fsmKey{deployKey})
		if err != nil || len(claimed) != 1 {
			t.Fatalf("claimed %d runs, %v, want 1", len(claimed), err)
		}
		run.token = claimed[0].resource.token
		return run
	}
	// execute is what the run loop sends for a run that is dispatched.
	execute := func(t *testing.T, s *objectStore, run Run, transitions int) {
		t.Helper()
		if err := s.SetRunning(ctx, run); err != nil {
			t.Fatal(err)
		}
		for range transitions {
			if err := appendComplete(s, run); err != nil {
				t.Fatal(err)
			}
		}
		if err := appendFinished(s, run); err != nil {
			t.Fatal(err)
		}
	}

	for _, tc := range []struct {
		name string
		// drive takes a run from its START to the end of its FINISH on s. other shares its bucket.
		drive func(t *testing.T, s, other *objectStore) Run

		run     requests
		archive requests
	}{
		{
			name: "one transition",
			drive: func(t *testing.T, s, _ *objectStore) Run {
				run := start(t, s, Run{}, false)
				execute(t, s, run, 1)
				return run
			},
			run:     requests{puts: 11, deletes: 1},
			archive: requests{puts: 1, gets: 3, lists: 2, deletes: 5},
		},
		{
			name: "three transitions",
			drive: func(t *testing.T, s, _ *objectStore) Run {
				run := start(t, s, Run{}, false)
				execute(t, s, run, 3)
				return run
			},
			run:     requests{puts: 15, deletes: 1},
			archive: requests{puts: 1, gets: 3, lists: 2, deletes: 7},
		},
		{
			name: "a child",
			drive: func(t *testing.T, s, _ *objectStore) Run {
				run := start(t, s, Run{Parent: ulid.Make()}, false)
				execute(t, s, run, 1)
				return run
			},
			run:     requests{puts: 13, deletes: 2},
			archive: requests{puts: 2, gets: 3, lists: 2, deletes: 6},
		},
		{
			name: "queued",
			drive: func(t *testing.T, s, _ *objectStore) Run {
				run := claim(t, s, start(t, s, Run{Queue: "jobs"}, true))
				execute(t, s, run, 1)
				return run
			},
			run:     requests{puts: 14, gets: 5, lists: 1, deletes: 1},
			archive: requests{puts: 1, gets: 3, lists: 2, deletes: 5},
		},
		{
			name: "canceled before it began",
			drive: func(t *testing.T, s, _ *objectStore) Run {
				run := start(t, s, Run{}, true)
				if _, err := s.requestCancel(ctx, run.StartVersion, errors.New("stop")); err != nil {
					t.Fatal(err)
				}
				if err := s.cancelPending(ctx, run.StartVersion, errors.New("stop")); err != nil {
					t.Fatal(err)
				}
				return run
			},
			run:     requests{puts: 10, gets: 4, lists: 1, deletes: 1},
			archive: requests{puts: 1, gets: 3, lists: 2, deletes: 4},
		},
		{
			name: "canceled while it runs",
			drive: func(t *testing.T, s, _ *objectStore) Run {
				run := start(t, s, Run{}, false)
				if err := s.SetRunning(ctx, run); err != nil {
					t.Fatal(err)
				}
				if _, err := s.requestCancel(ctx, run.StartVersion, errors.New("stop")); err != nil {
					t.Fatal(err)
				}
				run.fsmErr = RunErr{Err: halt(&CancelError{Reason: "stop"}), State: "created"}
				if _, err := s.Append(ctx, run, finishEvent(run, "done")); err != nil {
					t.Fatal(err)
				}
				return run
			},
			run:     requests{puts: 10, gets: 1, deletes: 2},
			archive: requests{puts: 1, gets: 3, lists: 2, deletes: 4},
		},
		{
			name: "taken over after a transition",
			drive: func(t *testing.T, s, other *objectStore) Run {
				run := start(t, other, Run{}, false)
				if err := other.SetRunning(ctx, run); err != nil {
					t.Fatal(err)
				}
				if err := appendComplete(other, run); err != nil {
					t.Fatal(err)
				}
				other.Close()
				execute(t, s, claim(t, s, run), 1)
				return run
			},
			run:     requests{puts: 8, gets: 4, lists: 1, deletes: 1},
			archive: requests{puts: 1, gets: 3, lists: 2, deletes: 6},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newLeaseHarness(t)
			s, wire, _ := h.countedStore("node-a")
			other := h.store("node-b", 0)

			opened := len(wire.requests())
			run := tc.drive(t, s, other)
			sent := wire.requests()[opened:]
			if got := tally(sent); got != tc.run {
				t.Errorf("the run sent %+v, want %+v:\n%s", got, tc.run, strings.Join(sent, "\n"))
			}

			ageRun(t, s, run.StartVersion, pastRetention)
			marker := markerOf(t, s, run.StartVersion)
			before := len(wire.requests())
			if result, err := visit(s, marker); result != archiveCompacted {
				t.Fatalf("the pass made %q of the run: %v", result, err)
			}
			sent = wire.requests()[before:]
			if got := tally(sent); got != tc.archive {
				t.Errorf("the archive pass sent %+v, want %+v:\n%s", got, tc.archive, strings.Join(sent, "\n"))
			}
		})
	}
}
