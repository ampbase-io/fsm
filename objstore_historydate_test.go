package fsm

import (
	"os"
	"os/exec"
	"testing"
	"time"
	_ "time/tzdata" // so that a zone is known wherever the test runs
)

// TestHistoryDateIsUTC runs itself again in processes of other time zones: every node has to look for a
// run's history where any other filed it.
func TestHistoryDateIsUTC(t *testing.T) {
	const child = "FSM_TEST_HISTORY_DATE"
	if os.Getenv(child) == "" {
		for _, zone := range []string{"UTC", "America/Los_Angeles", "Pacific/Kiritimati"} {
			cmd := exec.Command(os.Args[0], "-test.run=^TestHistoryDateIsUTC$")
			cmd.Env = append(os.Environ(), "TZ="+zone, child+"="+zone)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("in %s: %v\n%s", zone, err, out)
			}
		}
		return
	}

	if zone := os.Getenv(child); time.Local.String() != zone {
		t.Fatalf("the process is in %s, want %s", time.Local, zone)
	}
	for _, at := range []string{"2026-12-29T00:30:00Z", "2026-12-29T23:30:00Z"} {
		started, err := time.Parse(time.RFC3339, at)
		if err != nil {
			t.Fatal(err)
		}
		if date := historyDate(testULID(t, uint64(started.UnixMilli()))); date != "2026-12-29" {
			t.Errorf("a run started at %s has its history under %s", at, date)
		}
	}
}
