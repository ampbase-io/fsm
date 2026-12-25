package main

import (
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
	pr.Base.SHA, pr.Head.SHA = h.base, h.run("rev-parse", "HEAD")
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
			stale:  "these have changed since: store.go",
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

func TestUnaffected(t *testing.T) {
	tests := map[string]struct{ body, want string }{
		"a line of its own":        {"One.\n\nModel: unaffected — a comment\n\nTwo.", "a comment"},
		"as the web form sends it": {"One.\r\n\r\nModel: unaffected — a comment\r\n", "a comment"},
		"a hyphen for the dash":    {"Model: unaffected - a comment", "a comment"},
		"shell in the reason":      {"Model: unaffected — $(touch x); `y` \"z\"", "$(touch x); `y` \"z\""},
		"after a code block":       {"```\nx\n```\n\nModel: unaffected — a comment", "a comment"},
		"no reason":                {"Model: unaffected —", ""},
		"a blank reason":           {"Model: unaffected —   \n", ""},
		"a reason without a word":  {"Model: unaffected — ...", ""},
		"the form not filled in":   {"Model: unaffected — the reason", ""},
		"its placeholder":          {"Model: unaffected — <reason>", ""},
		"in a comment":             {"<!-- write\nModel: unaffected — a comment\n-->", ""},
		"in an open comment":       {"<!-- write\nModel: unaffected — a comment", ""},
		"in a code block":          {"```\nModel: unaffected — a comment\n```", ""},
		"in a block of tildes":     {"~~~text\n```\nModel: unaffected — a comment\n~~~", ""},
		"in an open code block":    {"```\nModel: unaffected — a comment", ""},
		"as inline code":           {"`Model: unaffected — a comment`", ""},
		"in code over lines":       {"`\nModel: unaffected — a comment\n`", ""},
		"in code of two backticks": {"see ``a ` b\nModel: unaffected — a comment\n``", ""},
		"after an odd backtick":    {"a ` b\n\nModel: unaffected — a comment", "a comment"},
		"after a quotation":        {"> One.\n\nModel: unaffected — a comment", "a comment"},
		"below a comment":          {"<!-- One. -->\nModel: unaffected — a comment", "a comment"},
		"over two lines":           {"Model: unaffected — a comment\nand no more", "a comment"},
		"below other text":         {"One.\nModel: unaffected — a comment", ""},
		"below a quotation":        {"> One:\nModel: unaffected — a comment", ""},
		"below an escape":          {"a \\` b\nModel: unaffected — a comment", ""},
		"quoted":                   {"> Model: unaffected — a comment", ""},
		"within a sentence":        {"I say Model: unaffected — a comment", ""},
		"something else":           {"Model: affected — a comment", ""},
		"empty":                    {"", ""},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := unaffected(tt.body); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestReadEvent(t *testing.T) {
	tests := map[string]struct {
		event string
		want  *pullRequest
	}{
		"a push":         {`{"ref": "refs/heads/main", "after": "abc"}`, nil},
		"a pull request": {`{"action": "edited", "pull_request": {"body": "said", "draft": true}}`, &pullRequest{Body: "said"}},
		"with no body":   {`{"pull_request": {"body": null}}`, &pullRequest{}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "event.json")
			if err := os.WriteFile(path, []byte(tt.event), 0o644); err != nil {
				t.Fatal(err)
			}
			got, err := readEvent(path)
			if err != nil {
				t.Fatal(err)
			}
			if (got == nil) != (tt.want == nil) || got != nil && *got != *tt.want {
				t.Errorf("got %+v, want %+v", got, tt.want)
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
