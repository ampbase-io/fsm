// Command fresh fails a pull request that changes what the TLA+ models describe and says nothing of the
// models. docs/spec/README.md, "Keeping it in step", has the rule and what this cannot catch.
//
// It reads the pull request from the event GitHub wrote for the job (GITHUB_EVENT_PATH). The description is
// anyone's text: it is parsed here and never reaches a shell.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
)

const (
	watchedFile = "docs/spec/watched.txt"
	readmeFile  = "docs/spec/README.md"
)

func main() {
	pr, err := readEvent(os.Getenv("GITHUB_EVENT_PATH"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "fresh:", err)
		os.Exit(2)
	}
	if pr == nil {
		fmt.Println("Not a pull request: nothing to check.")
		return
	}
	said, err := check(repo("."), *pr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(said)
}

type pullRequest struct {
	Body string
	Base struct{ SHA string }
	Head struct{ SHA string }
}

// readEvent returns nil for an event that is of no pull request, such as a push to main.
func readEvent(path string) (*pullRequest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the event: %w", err)
	}
	var event struct {
		PullRequest *pullRequest `json:"pull_request"`
	}
	if err := json.Unmarshal(b, &event); err != nil {
		return nil, fmt.Errorf("read the event: %w", err)
	}
	return event.PullRequest, nil
}

// staleError is a pull request that has to say something of the models.
type staleError struct {
	touched []string
	why     string
}

func (e *staleError) Error() string {
	return fmt.Sprintf(`This pull request changes files that the TLA+ models describe (%s):
  %s

It needs one of two things, and has neither:

1. Compare the change with the models, correct them if they differ, and put the commit you compared after
   "Last compared with the Go code at" in %s. That commit has to have these files as the
   pull request has them now.
   Here: %s.

2. If the change means nothing to the models, write a line of this form in the pull request's description,
   outside code blocks and comments, with your reason:

Model: unaffected — the reason

Editing the description runs this check again.`, watchedFile, strings.Join(e.touched, "\n  "), readmeFile, e.why)
}

// check says why the pull request passes, or answers a staleError.
func check(r repo, pr pullRequest) (string, error) {
	from, err := r.git("merge-base", pr.Base.SHA, pr.Head.SHA)
	if err != nil {
		return "", err
	}
	from = strings.TrimSpace(from)

	watched, err := watchedIn(r, from, pr.Head.SHA)
	if err != nil {
		return "", err
	}
	touched, err := changed(r, watched, from, pr.Head.SHA)
	switch {
	case err != nil:
		return "", err
	case len(touched) == 0:
		return "Nothing that the models describe has changed.", nil
	}

	if reason := unaffected(pr.Body); reason != "" {
		return fmt.Sprintf("The pull request says that the models are unaffected: %q", reason), nil
	}

	at, stale, err := compared(r, watched, pr.Head.SHA)
	switch {
	case err != nil:
		return "", err
	case stale != "":
		return "", &staleError{touched: touched, why: stale}
	}
	return fmt.Sprintf("The models were compared with %s, which has these files as they are.", at), nil
}

// watchedIn is the list before the change and after it, so that taking a file off the list hides nothing.
func watchedIn(r repo, revs ...string) ([]string, error) {
	var watched []string
	for _, rev := range revs {
		text, err := r.show(rev, watchedFile)
		if err != nil {
			return nil, err
		}
		watched = append(watched, parseWatched(text)...)
	}
	slices.Sort(watched)
	return slices.Compact(watched), nil
}

func parseWatched(text string) []string {
	var files []string
	for line := range strings.Lines(text) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			files = append(files, line)
		}
	}
	return files
}

// changed lists the files that differ between two commits. A rename is a file gone and another made.
func changed(r repo, files []string, from, to string) ([]string, error) {
	if len(files) == 0 {
		return nil, nil
	}
	out, err := r.git(append([]string{"diff", "--name-only", "--no-renames", "-z", from, to, "--"}, files...)...)
	if err != nil {
		return nil, err
	}
	return strings.FieldsFunc(out, func(c rune) bool { return c == 0 }), nil
}

var comparedWith = regexp.MustCompile("(?m)^\\*\\*Last compared with the Go code at `([0-9a-f]{40})`")

// compared returns the commit the README says the models were compared with, or why that is not enough.
func compared(r repo, watched []string, head string) (at, stale string, err error) {
	readme, err := r.show(head, readmeFile)
	if err != nil {
		return "", "", err
	}
	m := comparedWith.FindStringSubmatch(readme)
	if m == nil {
		return "", "the README has no such line with a full commit id", nil
	}
	at = m[1]
	if _, err := r.git("cat-file", "-e", at+"^{commit}"); err != nil {
		return "", at + " is no commit of this pull request or of what it is based on", nil
	}
	since, err := changed(r, watched, at, head)
	switch {
	case err != nil:
		return "", "", err
	case len(since) > 0:
		return "", fmt.Sprintf("%s was compared, and these have changed since: %s", at, strings.Join(since, ", ")), nil
	}
	return at, "", nil
}

var (
	comment   = regexp.MustCompile(`(?s)<!--.*?(-->|\z)`)
	fence     = regexp.MustCompile("^ {0,3}(```+|~~~+)")
	statement = regexp.MustCompile(`^Model: unaffected (?:—|–|-) (.*)$`)
	letter    = regexp.MustCompile(`\pL`)
	backticks = regexp.MustCompile("`+")
)

// unaffected returns the reason a description gives for the models being unaffected, or "". A line in a
// comment or in code is somebody showing the form, and so is the form with nothing filled in.
func unaffected(body string) string {
	body = comment.ReplaceAllString(strings.ReplaceAll(body, "\r\n", "\n"), "")
	open := ""      // the fence of the code block the line is in
	paragraph := "" // what comes before the line in its paragraph
	for line := range strings.SplitSeq(body, "\n") {
		before := paragraph
		paragraph += line + "\n"
		if strings.TrimSpace(line) == "" {
			paragraph = ""
		}
		if m := fence.FindStringSubmatch(line); m != nil {
			switch {
			case open == "":
				open = m[1]
			case strings.HasPrefix(m[1], open) && strings.Trim(line, " "+open[:1]) == "":
				open = ""
			}
			paragraph = ""
			continue
		}
		if open != "" || inCode(before) {
			continue
		}
		m := statement.FindStringSubmatch(strings.TrimRight(line, " \t"))
		if m == nil {
			continue
		}
		reason := strings.TrimSpace(m[1])
		if !letter.MatchString(reason) || strings.EqualFold(reason, "the reason") || strings.EqualFold(reason, "<reason>") {
			continue
		}
		return reason
	}
	return ""
}

// inCode reports whether a text leaves an inline code span open: one ends at as many backticks as began it.
func inCode(text string) bool {
	open := ""
	for _, ticks := range backticks.FindAllString(text, -1) {
		switch open {
		case "":
			open = ticks
		case ticks:
			open = ""
		}
	}
	return open != ""
}

// repo is a clone, by its directory.
type repo string

func (r repo) git(args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = string(r)
	out, err := cmd.Output()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		return "", fmt.Errorf("git %s: %w: %s", args[0], err, strings.TrimSpace(string(exit.Stderr)))
	}
	if err != nil {
		return "", fmt.Errorf("git %s: %w", args[0], err)
	}
	return string(out), nil
}

// show is a file at a commit, and empty if there is none.
func (r repo) show(rev, path string) (string, error) {
	listed, err := r.git("ls-tree", "--name-only", rev, "--", path)
	if err != nil || listed == "" {
		return "", err
	}
	return r.git("show", rev+":"+path)
}
