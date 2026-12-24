package corpus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// experiment is where tests are run: a module and how long one of its test binaries may take.
type experiment struct {
	dir     string
	timeout time.Duration
}

// apply returns the files the edits change, by their path from the module's root, as they leave them.
func (x experiment) apply(edits []edit) (map[string]string, error) {
	files := map[string]string{}
	for _, e := range edits {
		if _, read := files[e.file]; !read {
			body, err := os.ReadFile(filepath.Join(x.dir, e.file))
			if err != nil {
				return nil, err
			}
			files[e.file] = string(body)
		}
		if n := strings.Count(files[e.file], e.old); n != 1 {
			return nil, fmt.Errorf("%s has this %d times, want once:\n%s", e.file, n, e.old)
		}
		if e.old == e.new {
			return nil, fmt.Errorf("%s is left as it is by the edit of:\n%s", e.file, e.old)
		}
		files[e.file] = strings.Replace(files[e.file], e.old, e.new, 1)
	}
	return files, nil
}

// catches shows that the witness passes over the source as it is, and that with files in place of its own it
// fails saying what it should.
func (x experiment) catches(t *testing.T, files map[string]string, w witness) error {
	t.Helper()
	sound, err := x.run(t, nil, w.test)
	if err == nil {
		err = sound.passes(w)
	}
	if err != nil {
		return fmt.Errorf("without the defect: %w", err)
	}
	broken, err := x.run(t, files, w.test)
	if err == nil {
		err = broken.fails(w)
	}
	if err != nil {
		return fmt.Errorf("with the defect: %w", err)
	}
	return nil
}

// tell runs a test binary and prints the status it exited with, if that is not one that tests end with. The go
// command says 1 for all of them.
const tell = `sh -c '"$0" "$@"; s=$?; [ $s -le 1 ] || echo "exit status $s"; exit $s'`

// run runs one test or subtest, and nothing beside it, over the source with files in place of its own.
func (x experiment) run(t *testing.T, files map[string]string, test string) (verdict, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), x.timeout+10*time.Minute) // which leaves time to build
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-json", "-count=1", "-timeout="+x.timeout.String(), "-exec="+tell,
		"-overlay="+x.overlay(t, files), "-run="+only(test), ".")
	cmd.Dir = x.dir
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	exit, failed := errors.AsType[*exec.ExitError](err)
	switch {
	case failed && exit.ExitCode() >= 0:
		return judge(out, stderr.String(), exit.ExitCode())
	case err != nil:
		return verdict{}, fmt.Errorf("the go command did not run to its end: %w\n%s", err, stderr.String())
	}
	return judge(out, stderr.String(), 0)
}

// only is the -run pattern that selects a test, or a subtest and those it is in, and no other.
func only(test string) string {
	names := strings.Split(test, "/")
	for i, name := range names {
		names[i] = "^" + regexp.QuoteMeta(name) + "$"
	}
	return strings.Join(names, "/")
}

// overlay writes files and the go command's description of what they replace, and returns its path.
func (x experiment) overlay(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	replace := map[string]string{}
	for name, body := range files {
		path, err := filepath.Abs(filepath.Join(x.dir, name))
		if err != nil {
			t.Fatal(err)
		}
		replace[path] = filepath.Join(dir, name)
		if err := os.WriteFile(replace[path], []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	description, err := json.Marshal(map[string]any{"Replace": replace})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "overlay.json")
	if err := os.WriteFile(path, description, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// verdict is what a run of the go command came to, once all of it is known to have gone as a run does that ends
// by itself.
type verdict struct {
	passed bool
	tests  map[string]*outcome
}

// outcome is how one test ended, and what it said with t.Error or t.Fatal itself: neither what a subtest of it
// said nor what it only logged.
type outcome struct {
	result string
	errors []string
}

// passes reports whether the run passed, the witness in it.
func (v verdict) passes(w witness) error {
	switch got := v.tests[w.test]; {
	case got == nil:
		return fmt.Errorf("%s did not run", w.test)
	case got.result != "pass":
		return fmt.Errorf("%s: %s, saying %q", w.test, got.result, got.errors)
	case !v.passed:
		return fmt.Errorf("the run failed, though %s passed", w.test)
	}
	return nil
}

// fails reports whether the run failed, the witness in it, and the witness itself said what it should.
func (v verdict) fails(w witness) error {
	switch got := v.tests[w.test]; {
	case got == nil:
		return fmt.Errorf("%s did not run", w.test)
	case got.result != "fail":
		return fmt.Errorf("%s: %s", w.test, got.result)
	case v.passed:
		return fmt.Errorf("the run passed, though %s failed", w.test)
	case !slices.ContainsFunc(got.errors, func(said string) bool { return strings.Contains(said, w.says) }):
		return fmt.Errorf("%s failed without saying %q itself, but %q", w.test, w.says, got.errors)
	}
	return nil
}

// event is a line of go test -json, as cmd/test2json has it.
type event struct {
	Action, Package, Test, Output, OutputType, FailedBuild string
}

// aborted is how a line begins that a test binary, or the go command for it, prints when it did not come to its
// end, or when what it did cannot be believed.
var aborted = []string{"panic: ", "fatal error: ", "signal: ", "exit status ", "WARNING: DATA RACE", "*** Test killed"}

// judge reads what go test -json printed and how it exited. It returns no verdict, but an error, for anything
// that is not a run of one package to its end, whatever its tests had said by then.
//
// The test binary prints PASS or FAIL for all of it as its last act. A test that panicked, called os.Exit or ran
// out of time does not get there, though the go command reports the package as failed all the same.
func judge(stream []byte, stderr string, exit int) (verdict, error) {
	if said := complaints(stderr); said != "" {
		return verdict{}, fmt.Errorf("the go command said:\n%s", said)
	}
	if len(stream) == 0 || stream[len(stream)-1] != '\n' {
		return verdict{}, errors.New("the output is cut off")
	}

	v := verdict{tests: map[string]*outcome{}}
	var pkg, final, end string // the package, the binary's own word and the go command's
	var build strings.Builder
	for line := range strings.Lines(string(stream)) {
		var e event
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return verdict{}, fmt.Errorf("go test printed %q: %w", line, err)
		}
		if strings.HasPrefix(e.Action, "build-") {
			build.WriteString(e.Output)
			continue
		}
		if e.FailedBuild != "" || build.Len() > 0 {
			return verdict{}, fmt.Errorf("the source does not build:\n%s", build.String())
		}
		switch {
		case end != "":
			return verdict{}, fmt.Errorf("there is more after the end of the package: %q", line)
		case pkg == "" && e.Action == "start":
			pkg = e.Package
			continue
		case pkg == "" || e.Package != pkg:
			return verdict{}, fmt.Errorf("%q is not of a package that was started", line)
		}
		for _, sign := range aborted {
			if strings.HasPrefix(e.Output, sign) {
				return verdict{}, fmt.Errorf("the run was ended from within, by %q in %q", strings.TrimSpace(e.Output), e.Test)
			}
		}
		if e.Test == "" {
			switch {
			case e.Action == "output" && e.OutputType == "frame" && (e.Output == "PASS\n" || e.Output == "FAIL\n"):
				final = strings.ToLower(strings.TrimSpace(e.Output))
			case e.Action != "output":
				end = e.Action
			}
			continue
		}
		if err := v.add(e); err != nil {
			return verdict{}, err
		}
	}
	if build.Len() > 0 {
		return verdict{}, fmt.Errorf("the source does not build:\n%s", build.String())
	}
	return v, v.close(final, end, exit)
}

// add takes in an event of a test.
func (v *verdict) add(e event) error {
	got := v.tests[e.Test]
	switch {
	case e.Action == "run" && got == nil:
		v.tests[e.Test] = &outcome{}
		return nil
	case e.Action == "run", got == nil, got.result != "":
		return fmt.Errorf("%s of %s, which is not under way", e.Action, e.Test)
	}
	switch {
	case e.Action == "pass" || e.Action == "fail" || e.Action == "skip":
		got.result = e.Action
	case e.OutputType == "error":
		got.errors = append(got.errors, e.Output)
	case e.OutputType == "error-continue" && len(got.errors) > 0:
		got.errors[len(got.errors)-1] += e.Output
	}
	return nil
}

// close holds the ways in which a run says how it ended to each other.
func (v *verdict) close(final, end string, exit int) error {
	failed := 0
	for name, got := range v.tests {
		if got.result == "" {
			return fmt.Errorf("%s did not finish", name)
		}
		if got.result == "fail" {
			failed++
		}
	}
	switch {
	case end == "":
		return errors.New("the package has no end")
	case final == "":
		return fmt.Errorf("the test binary did not come to its end, and the package is %q with exit status %d", end, exit)
	case final == "pass" && end == "pass" && exit == 0 && failed == 0:
		v.passed = true
		return nil
	case final == "fail" && end == "fail" && exit == 1 && failed > 0:
		return nil
	}
	return fmt.Errorf("the test binary says %s, the package %s, exit status %d, and %d tests failed", final, end, exit, failed)
}

// complaints is what the go command said on stderr, but for the modules it had to download first.
func complaints(stderr string) string {
	var said strings.Builder
	for line := range strings.Lines(stderr) {
		if !strings.HasPrefix(line, "go: downloading ") {
			said.WriteString(line)
		}
	}
	return said.String()
}
