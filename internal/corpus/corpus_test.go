package corpus

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

var reintroduce = flag.Bool("reintroduce", false, "put each defect back and see its tests fail")

// library is the module the defects are of.
var library = experiment{dir: "../..", timeout: 3 * time.Minute}

// TestCorpusApplies verifies every row can be put back: its text is there once, and so are the
// top-level tests that catch it, or that hold the subtest that does. It compiles nothing.
func TestCorpusApplies(t *testing.T) {
	if err := checkRoster(defects, roster); err != nil {
		t.Error(err)
	}
	tests := declaredTests(t)
	for _, d := range defects {
		if _, err := library.apply(d.edits); err != nil {
			t.Errorf("%s: %v", d.id, err)
		}
		for _, w := range d.caught {
			if name, _, _ := strings.Cut(w.test, "/"); !tests[name] {
				t.Errorf("%s: there is no %s", d.id, w.test)
			}
		}
	}
}

// TestCorpus puts each defect back by itself and verifies that each of its witnesses, run alone, fails for it and
// passes without it.
func TestCorpus(t *testing.T) {
	if !*reintroduce {
		t.Skip("run with -reintroduce")
	}
	for _, d := range defects {
		t.Run(d.id, func(t *testing.T) {
			t.Parallel()
			if d.waits != "" {
				t.Skipf("the fix is in %s", d.waits)
			}
			files, err := library.apply(d.edits)
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range d.caught {
				t.Run(w.test, func(t *testing.T) {
					t.Parallel()
					if err := library.catches(t, files, w); err != nil {
						t.Errorf("%s: %v", d.what, err)
					}
				})
			}
		})
	}
}

// checkRoster holds the rows to the roster, which lists them a second time: each row in its place, from the pull
// request it is from, and waiting only if the roster says so. So no change to the rows alone can drop one, give
// its number to another defect, or stop putting it back.
func checkRoster(rows []defect, roster string) error {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	listed := strings.Split(strings.TrimSpace(roster), "\n")
	for i := range max(len(rows), len(listed)) {
		switch {
		case i >= len(rows):
			fail("the roster has %q, and there is no such row", listed[i])
			continue
		case i >= len(listed):
			fail("%s is not in the roster", rows[i].id)
			continue
		}
		d := rows[i]
		is := d.id + " " + d.from
		if d.waits != "" {
			is += " waits"
		}
		if is != listed[i] {
			fail("row %d is %q, and the roster has %q", i+1, is, listed[i])
		}
		if want := fmt.Sprintf("R%d", i+1); d.id != want {
			fail("row %d is %s, want %s", i+1, d.id, want)
		}
		if waiting, empty := d.waits != "", len(d.edits) == 0 && len(d.caught) == 0; waiting != empty {
			fail("%s waits for %q, with %d edits and %d witnesses", d.id, d.waits, len(d.edits), len(d.caught))
		}
		if d.waits == "" && (len(d.edits) == 0 || len(d.caught) == 0) {
			fail("%s has %d edits and %d witnesses", d.id, len(d.edits), len(d.caught))
		}
		seen := map[string]bool{}
		for _, w := range d.caught {
			if w.says == "" {
				fail("%s: %s may fail for any reason", d.id, w.test)
			}
			if seen[w.test] {
				fail("%s: %s is there twice", d.id, w.test)
			}
			seen[w.test] = true
		}
	}
	return errors.Join(errs...)
}

var testDecl = regexp.MustCompile(`(?m)^func (Test\w+)\(t \*testing\.T\)`)

func declaredTests(t *testing.T) map[string]bool {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(library.dir, "*_test.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no tests in the root package: %v", err)
	}
	tests := map[string]bool{}
	for _, file := range files {
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range testDecl.FindAllSubmatch(body, -1) {
			tests[string(m[1])] = true
		}
	}
	return tests
}
