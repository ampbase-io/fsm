package main

import (
	"cmp"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// history is a clone with one commit on its base, and what builds more.
type history struct {
	repo
	t    *testing.T
	base string
	head string // of the pull request, if that is not what is checked out
}

func newHistory(t *testing.T) *history {
	t.Helper()
	h := &history{repo: repo(t.TempDir()), t: t}
	h.run("init", "-q")
	h.run("config", "user.name", "test")
	h.run("config", "user.email", "test@example.invalid")
	h.run("config", "commit.gpgsign", "false")
	h.write("store.go", "package p\n")
	h.write("other.go", "package p\n")
	h.write(watchedFile, "# a comment\nstore.go\n")
	first := h.commit()
	h.compared(first)
	h.base = h.commit()
	return h
}

func (h *history) run(args ...string) string {
	h.t.Helper()
	out, err := h.git(args...)
	if err != nil {
		h.t.Fatal(err)
	}
	return strings.TrimSpace(out)
}

func (h *history) write(path, text string) {
	h.t.Helper()
	path = filepath.Join(string(h.repo), path)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		h.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		h.t.Fatal(err)
	}
}

func (h *history) compared(at string) {
	h.t.Helper()
	h.write(readmeFile, "# Model\n\n**Last compared with the Go code at `"+at+"`** (some day).\n")
}

func (h *history) commit() string {
	h.t.Helper()
	h.run("add", "-A")
	h.run("commit", "-q", "--allow-empty", "-m", "change")
	return h.run("rev-parse", "HEAD")
}

func (h *history) check(body string) error {
	h.t.Helper()
	pr := pullRequest{Body: body}
	pr.Base.SHA, pr.Head.SHA = h.base, cmp.Or(h.head, h.run("rev-parse", "HEAD"))
	_, err := check(h.repo, pr)
	return err
}

func TestCheck(t *testing.T) {
	const statement = "Fixes it.\n\nModel: unaffected — only a log line moved\n"

	tests := map[string]struct {
		change func(h *history)
		body   string
		stale  string // part of the failure, or empty when the check passes
	}{
		"nothing watched changed": {
			change: func(h *history) { h.write("other.go", "package q\n"); h.commit() },
		},
		"changed, and compared since": {
			change: func(h *history) { h.write("store.go", "package q\n"); h.compared(h.commit()); h.commit() },
		},
		"changed, with a statement": {
			change: func(h *history) { h.write("store.go", "package q\n"); h.commit() },
			body:   statement,
		},
		"changed, with neither": {
			change: func(h *history) { h.write("store.go", "package q\n"); h.commit() },
			body:   "Fixes it.",
			stale:  "names the commit that it named before",
		},
		"changed again after the comparison": {
			change: func(h *history) {
				h.write("store.go", "package q\n")
				h.compared(h.commit())
				h.write("store.go", "package r\n")
				h.commit()
			},
			stale: "these have changed since: store.go",
		},
		"compared with a commit nobody has": {
			change: func(h *history) {
				h.write("store.go", "package q\n")
				h.compared(strings.Repeat("ab", 20))
				h.commit()
			},
			stale: "is no commit of this pull request",
		},
		"the line is gone": {
			change: func(h *history) { h.write("store.go", "package q\n"); h.write(readmeFile, "# Model\n"); h.commit() },
			stale:  "no such line",
		},
		"taken off the list and changed": {
			change: func(h *history) { h.write("store.go", "package q\n"); h.write(watchedFile, ""); h.commit() },
			stale:  "store.go",
		},
		"renamed": {
			change: func(h *history) { h.run("mv", "store.go", "moved.go"); h.commit() },
			stale:  "store.go",
		},
		"put back to what was compared": { // the base changed it, with a statement
			change: func(h *history) {
				h.write("store.go", "package q\n")
				h.base = h.commit()
				h.write("store.go", "package p\n")
				h.commit()
			},
			stale: "names the commit that it named before",
		},
		"put back, and compared": {
			change: func(h *history) {
				h.write("store.go", "package q\n")
				h.base = h.commit()
				h.write("store.go", "package p\n")
				h.compared(h.commit())
				h.commit()
			},
		},
		"on a branch older than the list": {
			change: func(h *history) {
				h.run("rm", "-q", watchedFile)
				branched := h.commit()
				h.write(watchedFile, "store.go\n")
				h.base = h.commit()
				h.run("checkout", "-q", branched)
				h.write("store.go", "package q\n")
				h.commit()
			},
			stale: "store.go",
		},
		"on a branch older than its place on the list": {
			change: func(h *history) {
				branched := h.run("rev-parse", "HEAD")
				h.write(watchedFile, "store.go\nother.go\n")
				h.base = h.commit()
				h.run("checkout", "-q", branched)
				h.write("other.go", "package q\n")
				h.commit()
			},
			stale: "other.go",
		},
		"listed on a base that the event does not know": { // what is checked out is the merge
			change: func(h *history) {
				h.write("other.go", "package q\n")
				h.head = h.commit()
				h.write(watchedFile, "store.go\nother.go\n")
				h.commit()
			},
			stale: "other.go",
		},
		"listed by the pull request alone, with something else checked out": {
			change: func(h *history) {
				h.write("other.go", "package q\n")
				h.write(watchedFile, "store.go\nother.go\n")
				h.head = h.commit()
				h.run("checkout", "-q", h.base)
			},
			stale: "other.go",
		},
		"taken off the list by both sides since they parted": {
			change: func(h *history) {
				branched := h.run("rev-parse", "HEAD")
				h.write(watchedFile, "other.go\n")
				h.base = h.commit()
				h.run("checkout", "-q", branched)
				h.write(watchedFile, "other.go\n")
				h.write("store.go", "package q\n")
				h.commit()
			},
			stale: "store.go",
		},
		"with a list that tells git to pass over it": {
			change: func(h *history) {
				h.write("store.go", "package q\n")
				h.write(watchedFile, "store.go\n:(exclude)store.go\n")
				h.commit()
			},
			stale: "store.go",
		},
		"changed against one of two merge bases": {
			change: func(h *history) {
				start := h.run("rev-parse", "HEAD")
				h.write("store.go", "package q\n")
				h.write("a", "a")
				one := h.commit()
				h.run("checkout", "-q", start)
				h.write("b", "b")
				two := h.commit()
				h.run("merge", "-q", "-m", "one side", one)
				h.base = h.run("rev-parse", "HEAD")
				h.run("checkout", "-q", one)
				h.run("merge", "-q", "-m", "the other", two)
				h.commit()
				if bases := h.run("merge-base", "--all", h.base, "HEAD"); strings.Count(bases, "\n") != 1 {
					h.t.Fatalf("merge bases %q, want two", bases)
				}
			},
			stale: "store.go",
		},
		"the base moved on, and changed it": {
			change: func(h *history) {
				h.write("store.go", "package q\n")
				branched := h.commit() // merged with a statement, so the README names an older commit
				h.write("store.go", "package r\n")
				h.base = h.commit()
				h.run("checkout", "-q", branched)
				h.write("other.go", "package q\n")
				h.commit()
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHistory(t)
			tt.change(h)
			err := h.check(tt.body)
			if tt.stale == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if _, ok := errors.AsType[*staleError](err); !ok || !strings.Contains(err.Error(), tt.stale) {
				t.Fatalf("got %v, want a stale model for %q", err, tt.stale)
			}
		})
	}
}

// TestCheckCannotTell verifies the check fails, and not as a stale model, where it has nothing to go by.
func TestCheckCannotTell(t *testing.T) {
	const statement = "Model: unaffected — only a log line moved"
	tests := map[string]struct {
		change func(h *history)
		says   string
	}{
		"no list anywhere": {
			change: func(h *history) { h.run("rm", "-q", watchedFile); h.base = h.commit(); h.commit() },
			says:   "nothing was checked",
		},
		"a list of nothing": {
			change: func(h *history) { h.write(watchedFile, "# a comment\n"); h.base = h.commit(); h.commit() },
			says:   "nothing was checked",
		},
		"a base that is not in the clone": {
			change: func(h *history) { h.base = strings.Repeat("ab", 20) },
			says:   "find where the pull request branched",
		},
		"no commit in common": {
			change: func(h *history) { h.run("checkout", "-q", "--orphan", "apart"); h.commit() },
			says:   "find where the pull request branched",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHistory(t)
			tt.change(h)
			err := h.check(statement)
			if _, stale := errors.AsType[*staleError](err); stale || err == nil || !strings.Contains(err.Error(), tt.says) {
				t.Fatalf("got %v, want a failure that says %q", err, tt.says)
			}
		})
	}
}

// TestIgnoredStatementIsSaid verifies the failure says of a statement in the description why it does not count.
func TestIgnoredStatementIsSaid(t *testing.T) {
	h := newHistory(t)
	h.write("store.go", "package q\n")
	h.commit()
	if err := h.check("One.\nModel: unaffected — a comment"); err == nil || !strings.Contains(err.Error(), "does not count: it has no blank line before it") {
		t.Fatalf("got %v, want it to say what is wrong with the line", err)
	}
}

func TestUnaffected(t *testing.T) {
	const line = "Model: unaffected — a comment"
	const markup, noBlank, noReason = "markup above it", "no blank line", "no reason"
	tests := map[string]struct {
		body    string
		ignored string // why the line in it does not count, or empty when it does
	}{
		"a line of its own":             {"One.\n\n" + line + "\n\nTwo.", ""},
		"as the web form sends it":      {"One.\r\n\r\n" + line + "\r\n", ""},
		"a hyphen for the dash":         {"Model: unaffected - a comment", ""},
		"over two lines":                {line + "\nand no more", ""},
		"after a code block":            {"```go\nx < y\n\n<pre>\n```\n\n" + line, ""},
		"after a block of tildes":       {"~~~\n```\n~~~\n\n" + line, ""},
		"after two blocks":              {"```\n```\n\n```\n```\n\n" + line, ""},
		"after a comment mark in code":  {"~~~html\n<!--\n~~~\n\n" + line, ""},
		"below a comment":               {"<!-- One. -->\n" + line, ""},
		"after a comment over lines":    {"One.\n<!-- Two -> three.\n\n```\n<pre>\n-->\n\n" + line, ""},
		"after signs that mark nothing": {"a ` b, a < b, x <- y, ~~z~~\n\n" + line, ""},
		"after a quotation of it":       {"> " + line + "\n\n" + line, ""},
		"with one that is ignored":      {"One.\n" + line + "\n\n" + line, ""},

		"below other text":                 {"One.\n" + line, noBlank},
		"below a quotation":                {"> One:\n" + line, noBlank},
		"in code over lines":               {"`\n" + line + "\n`", noBlank},
		"in a code block":                  {"```\n\n" + line + "\n```", markup},
		"in the third block":               {"```\n```\n\n```\n\n" + line, markup},
		"in a longer fence":                {"````\n```\n\n" + line, markup},
		"in one that goes on":              {"```\n ```\n\n```\n\n" + line, markup}, // the second ends it
		"after a fence with text":          {"```\n``` x\n\n" + line, markup},
		"after a split fence":              {"~~~text\n~~~ ~~~\n\n" + line, markup},
		"in a fence of a list":             {"- ```\n\n" + line, markup},
		"in a comment":                     {"<!-- write\n\n" + line + "\n-->", markup},
		"in a second comment":              {"<!-- a --> <!-- b\n\n" + line, markup},
		"after no end of one":              {"<!-- a -- b\n--!>\n<pre>\n-->\n\n" + line, markup},
		"after one that ends as it begins": {"<!-->\n```\n-->\n\n" + line, markup},
		"after a comment in text":          {"One <!-- two --> three.\n\n" + line, markup},
		"in an element":                    {"<details>\n\n" + line + "\n\n</details>", markup},
		"after the end of one":             {"</del>\n\n" + line, markup},
		"in CDATA":                         {"<![CDATA[\n\n" + line, markup},
		"in an instruction":                {"<?x\n\n" + line, markup},

		"a reason without a word": {"Model: unaffected — ...", noReason},
		"a blank one":             {"Model: unaffected —  ", noReason},
		"the form not filled in":  {"Model: unaffected — The reason.", noReason},
		"its placeholder":         {"Model: unaffected — `<why>`", noReason},
		"and escaped":             {"Model: unaffected — &lt;why&gt;", noReason},
		"a reason in a comment":   {"Model: unaffected — <!-- A -> B is only an example -->", noReason},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, ignored := unaffected(tt.body)
			if tt.ignored == "" && (got != "a comment" || ignored != "") {
				t.Errorf("got %q, ignored for %q, want the reason", got, ignored)
			}
			if tt.ignored != "" && (got != "" || !strings.Contains(ignored, tt.ignored)) {
				t.Errorf("got %q, ignored for %q, want none, for %q", got, ignored, tt.ignored)
			}
		})
	}

	for name, body := range map[string]string{
		"quoted":            "> " + line,
		"in a list":         "- " + line,
		"indented":          "One.\n\n    " + line,
		"as inline code":    "`" + line + "`",
		"within a sentence": "I say " + line,
		"something else":    "Model: affected — a comment",
		"empty":             "",
	} {
		t.Run(name, func(t *testing.T) {
			if got, ignored := unaffected(body); got != "" || ignored != "" {
				t.Errorf("got %q, ignored for %q, want no such line", got, ignored)
			}
		})
	}
	if got, _ := unaffected("Model: unaffected — $(touch x); `y` \"z\""); got != "$(touch x); `y` \"z\"" {
		t.Errorf("got %q, want the reason as it was written", got)
	}
}

func TestReadEvent(t *testing.T) {
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	shas := `"base": {"sha": "` + base + `"}, "head": {"sha": "` + head + `"}`
	want := pullRequest{Body: "said"}
	want.Base.SHA, want.Head.SHA = base, head
	silent := want
	silent.Body = ""

	tests := map[string]struct {
		event string
		want  pullRequest // the zero one for an error
	}{
		"a pull request": {`{"action": "edited", "pull_request": {"body": "said", "draft": true, ` + shas + `}}`, want},
		"with no body":   {`{"pull_request": {"body": null, ` + shas + `}}`, silent},
		"a push":         {`{"ref": "refs/heads/main", "after": "abc"}`, pullRequest{}},
		"a merge queue":  {`{"merge_group": {"head_sha": "` + head + `"}}`, pullRequest{}},
		"without a base": {`{"pull_request": {"body": "said", "head": {"sha": "` + head + `"}}}`, pullRequest{}},
		"an option":      {`{"pull_request": {"base": {"sha": "--all"}, "head": {"sha": "` + head + `"}}}`, pullRequest{}},
		"not JSON":       {`said`, pullRequest{}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "event.json")
			if err := os.WriteFile(path, []byte(tt.event), 0o644); err != nil {
				t.Fatal(err)
			}
			got, err := readEvent(path)
			if got != tt.want || (err != nil) != (tt.want == pullRequest{}) {
				t.Errorf("got %+v, %v, want %+v", got, err, tt.want)
			}
		})
	}
}

// TestWatchedFilesHoldTheGuards holds the list to what the models say they are of: every function that a guard
// table names has a file on it, and so does every file that a model names.
func TestWatchedFilesHoldTheGuards(t *testing.T) {
	const root = "../../.."
	text, err := os.ReadFile(filepath.Join(root, watchedFile))
	if err != nil {
		t.Fatal(err)
	}
	watched := parseWatched(string(text))
	for _, file := range watched {
		if _, err := os.Stat(filepath.Join(root, file)); err != nil {
			t.Errorf("%s lists a file that is not there: %v", watchedFile, err)
		}
	}

	declared := functions(t, root)
	guards := guardFunctions(t, root)
	if len(guards) == 0 {
		t.Fatal("found no guard table")
	}
	for _, name := range guards {
		files := declared[name]
		if len(files) == 0 {
			t.Errorf("a guard table names %s, and no Go file declares it", name)
			continue
		}
		if !slices.ContainsFunc(files, func(f string) bool { return slices.Contains(watched, f) }) {
			t.Errorf("a guard table names %s, of %s, which %s does not list", name, strings.Join(files, " and "), watchedFile)
		}
	}

	models, err := filepath.Glob(filepath.Join(root, "docs/spec/*.tla"))
	if err != nil || len(models) == 0 {
		t.Fatalf("found no model: %v", err)
	}
	named := regexp.MustCompile(`[a-z0-9_]+\.go\b`)
	for _, model := range models {
		text, err := os.ReadFile(model)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range named.FindAllString(string(text), -1) {
			if !strings.HasSuffix(file, "_test.go") && !slices.Contains(watched, file) {
				t.Errorf("%s names %s, which %s does not list", filepath.Base(model), file, watchedFile)
			}
		}
	}
}

// functions maps each function and method of the root package to the files that declare one of that name.
func functions(t *testing.T, root string) map[string][]string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	declared := make(map[string][]string)
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok {
				declared[fn.Name.Name] = append(declared[fn.Name.Name], filepath.Base(path))
			}
		}
	}
	return declared
}

// guardFunctions reads the second column, "In the code", of the table that each README of a model has under
// "What allows each step".
func guardFunctions(t *testing.T, root string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, "docs/spec/*.md"))
	if err != nil {
		t.Fatal(err)
	}
	quoted := regexp.MustCompile("`([A-Za-z]+)`")
	var names []string
	for _, path := range paths {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		_, section, _ := strings.Cut(string(text), "\n## What allows each step\n")
		section, _, _ = strings.Cut(section, "\n## ")
		for line := range strings.Lines(section) {
			cells := strings.Split(line, "|")
			if len(cells) < 4 {
				continue
			}
			for _, m := range quoted.FindAllStringSubmatch(cells[2], -1) {
				names = append(names, m[1])
			}
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}
