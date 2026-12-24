package corpus

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var reintroduce = flag.Bool("reintroduce", false, "put each defect back and see its tests fail")

const root = "../.."

// TestCorpusApplies verifies every row can be put back: its text is there once, and so are the tests
// that catch it. It compiles nothing.
func TestCorpusApplies(t *testing.T) {
	tests := declaredTests(t)
	for i, d := range defects {
		if want := fmt.Sprintf("R%d", i+1); d.id != want {
			t.Errorf("row %d is %s, want %s: a row keeps its number, and none is dropped", i+1, d.id, want)
		}
		if d.waits != "" {
			if len(d.edits) != 0 || len(d.caught) != 0 {
				t.Errorf("%s waits for %s and has edits", d.id, d.waits)
			}
			continue
		}
		if len(d.edits) == 0 || len(d.caught) == 0 {
			t.Errorf("%s has %d edits and %d tests", d.id, len(d.edits), len(d.caught))
		}
		if _, err := d.apply(); err != nil {
			t.Errorf("%s: %v", d.id, err)
		}
		for _, w := range d.caught {
			if name, _, _ := strings.Cut(w.test, "/"); !tests[name] {
				t.Errorf("%s: there is no %s", d.id, w.test)
			}
			if w.says == "" {
				t.Errorf("%s: %s may fail for any reason", d.id, w.test)
			}
		}
	}
}

// TestCorpus puts each defect back by itself and verifies that its tests fail, saying what they should.
func TestCorpus(t *testing.T) {
	if !*reintroduce {
		t.Skip("run with -reintroduce")
	}

	var all []witness
	for _, d := range defects {
		all = append(all, d.caught...)
	}
	for name, got := range run(t, nil, all) {
		if got.result != "pass" {
			t.Fatalf("%s without any defect: %s\n%s", name, got.result, got.output)
		}
	}

	for _, d := range defects {
		t.Run(d.id, func(t *testing.T) {
			t.Parallel()
			if d.waits != "" {
				t.Skipf("the fix is in %s", d.waits)
			}
			files, err := d.apply()
			if err != nil {
				t.Fatal(err)
			}
			results := run(t, files, d.caught)
			for _, w := range d.caught {
				switch got := results[w.test]; {
				case got.result != "fail":
					t.Errorf("%s: with this put back, %s: %s\n%s", d.what, w.test, got.result, got.output)
				case !strings.Contains(got.output, w.says):
					t.Errorf("%s failed without saying %q\n%s", w.test, w.says, got.output)
				}
			}
		})
	}
}

// apply returns the files the defect changes, by their path from the root, as it leaves them.
func (d defect) apply() (map[string]string, error) {
	files := map[string]string{}
	for _, e := range d.edits {
		if _, read := files[e.file]; !read {
			body, err := os.ReadFile(filepath.Join(root, e.file))
			if err != nil {
				return nil, err
			}
			files[e.file] = string(body)
		}
		if n := strings.Count(files[e.file], e.old); n != 1 {
			return nil, fmt.Errorf("%s has this %d times, want once:\n%s", e.file, n, e.old)
		}
		files[e.file] = strings.Replace(files[e.file], e.old, e.new, 1)
	}
	return files, nil
}

type outcome struct {
	result, output string
}

// run runs the tests over the source with files in place of its own. A test that did not run to its
// end, one that hung included, is neither a pass nor a fail. Source that does not build is fatal.
func run(t *testing.T, files map[string]string, tests []witness) map[string]outcome {
	t.Helper()
	names := make([]string, len(tests))
	results := map[string]outcome{}
	for i, w := range tests {
		names[i], _, _ = strings.Cut(w.test, "/")
		results[w.test] = outcome{result: "did not finish"}
	}
	cmd := exec.Command("go", "test", "-json", "-count=1", "-timeout=3m",
		"-overlay="+overlay(t, files), "-run=^("+strings.Join(names, "|")+")$", ".")
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, _ := cmd.Output() // a failing test is an error here too

	var build strings.Builder
	lines := bufio.NewScanner(bytes.NewReader(out))
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		var event struct{ Action, Test, Output string }
		if err := json.Unmarshal(lines.Bytes(), &event); err != nil {
			t.Fatalf("go test printed %q: %v", lines.Text(), err)
		}
		if event.Action == "build-output" {
			build.WriteString(event.Output)
		}
		for name, got := range results {
			switch {
			case event.Action == "output" && (event.Test == name || strings.HasPrefix(event.Test, name+"/")):
				got.output += event.Output
			case event.Test == name && slices.Contains([]string{"pass", "fail", "skip"}, event.Action):
				got.result = event.Action
			}
			results[name] = got
		}
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	if said := complaints(stderr.String()); build.Len() > 0 || said != "" {
		t.Fatalf("the source does not build:\n%s%s", build.String(), said)
	}
	return results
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

// overlay writes files and the go command's description of what they replace, and returns its path.
func overlay(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	replace := map[string]string{}
	for name, body := range files {
		path, err := filepath.Abs(filepath.Join(root, name))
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

var testDecl = regexp.MustCompile(`(?m)^func (Test\w+)\(t \*testing\.T\)`)

func declaredTests(t *testing.T) map[string]bool {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(root, "*_test.go"))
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
