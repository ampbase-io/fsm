// Command fresh fails a pull request that changes what the TLA+ models describe and says nothing of the
// models. docs/spec/README.md, "Keeping it in step", has the rule and what this cannot catch.
//
// It reads the pull request from the event GitHub wrote for the job (GITHUB_EVENT_PATH). The description is
// anyone's text: it is parsed here and never reaches a shell.
//
// It passes for one of three reasons: no listed file differs, the description says so and why, or the README names
// another commit than before, which has the files as they are. Whatever it cannot tell is a failure.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"maps"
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
	said, err := check(repo("."), pr)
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

var commitID = regexp.MustCompile(`^[0-9a-f]{40}$`)

// readEvent answers an error for an event that is of no pull request: whatever sent it was not checked.
func readEvent(path string) (pullRequest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return pullRequest{}, fmt.Errorf("read the event: %w", err)
	}
	var event struct {
		PullRequest pullRequest `json:"pull_request"`
	}
	if err := json.Unmarshal(b, &event); err != nil {
		return pullRequest{}, fmt.Errorf("read the event: %w", err)
	}
	pr := event.PullRequest
	if !commitID.MatchString(pr.Base.SHA) || !commitID.MatchString(pr.Head.SHA) {
		return pullRequest{}, errors.New("the event names no pull request with a base and a head")
	}
	return pr, nil
}

// staleError is a pull request that has to say something of the models.
type staleError struct {
	touched []string
	why     string
	ignored string // a statement that the description has, and why it does not count
}

func (e *staleError) Error() string {
	return fmt.Sprintf(`This pull request changes files that the TLA+ models describe (%s):
  %s

It needs one of two things, and has neither:

1. Compare the change with the models, correct them if they differ, and put the commit you compared after
   "Last compared with the Go code at" in %s. That commit has to have these files as the
   pull request has them now, and to be another than the README named before.
   Here: %s.

2. If the change means nothing to the models, write a line of this form in the pull request's description,
   with your reason. It has to be a paragraph of its own, with a blank line before it, outside code blocks,
   comments and HTML elements. At the top of the description it is outside all of them:

Model: unaffected — the reason
%s
Editing the description runs this check again.`, watchedFile, strings.Join(e.touched, "\n  "), readmeFile, e.why, e.ignored)
}

// check says why the pull request passes, or answers a staleError.
func check(r repo, pr pullRequest) (string, error) {
	// A branch that merged its base more than once may have several, and a change may show against one alone.
	out, err := r.git("merge-base", "--all", pr.Base.SHA, pr.Head.SHA)
	if err != nil {
		return "", fmt.Errorf("find where the pull request branched: %w", err)
	}
	from := strings.Fields(out)

	watched, err := watchedIn(r, append(from, pr.Base.SHA, pr.Head.SHA, "HEAD")...)
	if err != nil {
		return "", err
	}
	var touched []string
	for _, rev := range from {
		files, err := changed(r, watched, rev, pr.Head.SHA)
		if err != nil {
			return "", err
		}
		touched = append(touched, files...)
	}
	slices.Sort(touched)
	if touched = slices.Compact(touched); len(touched) == 0 {
		return fmt.Sprintf("None of the %d files that the models describe has changed.", len(watched)), nil
	}

	reason, ignored := unaffected(pr.Body)
	if reason != "" {
		return fmt.Sprintf("The pull request says that the models are unaffected: %q", reason), nil
	}

	at, stale, err := compared(r, watched, from, pr.Head.SHA)
	switch {
	case err != nil:
		return "", err
	case stale != "":
		return "", &staleError{touched: touched, why: stale, ignored: ignored}
	}
	return fmt.Sprintf("The models were compared with %s, which has these files as they are.", at), nil
}

// watchedIn is every file that the list has at one of the commits. Before the change and after it, so that taking a
// file off the list hides nothing. And on the base as it is now, and in what is checked out, which is the pull request
// merged into its base: a branch may be older than the list, or than a file's place on it.
func watchedIn(r repo, revs ...string) ([]string, error) {
	var watched []string
	for _, rev := range revs {
		text, err := r.show(rev, watchedFile)
		if err != nil {
			return nil, err
		}
		watched = append(watched, parseWatched(text)...)
	}
	if len(watched) == 0 {
		return nil, fmt.Errorf("%s lists no file, at the pull request or at its base: nothing was checked", watchedFile)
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

// changed lists the files that differ between two commits. A rename is a file gone and another made. A line of the list
// is a path and nothing else: git would take ":(exclude)store.go" for a wish to hear nothing of that file.
func changed(r repo, files []string, from, to string) ([]string, error) {
	args := []string{"--literal-pathspecs", "diff-tree", "-r", "--name-only", "-z", from, to, "--"}
	out, err := r.git(append(args, files...)...)
	if err != nil {
		return nil, err
	}
	return strings.FieldsFunc(out, func(c rune) bool { return c == 0 }), nil
}

var comparedWith = regexp.MustCompile("(?m)^\\*\\*Last compared with the Go code at `([0-9a-f]{40})`")

// compared returns the commit the README says the models were compared with, or why that is not enough. The commit that
// it named before is not: a file may be put back to what it was then, and nobody has looked at that.
func compared(r repo, watched, from []string, head string) (at, stale string, err error) {
	readme, err := r.show(head, readmeFile)
	if err != nil {
		return "", "", err
	}
	m := comparedWith.FindStringSubmatch(readme)
	if m == nil {
		return "", "the README has no such line with a full commit id", nil
	}
	at = m[1]
	for _, rev := range from {
		before, err := r.show(rev, readmeFile)
		if err != nil {
			return "", "", err
		}
		if m := comparedWith.FindStringSubmatch(before); m != nil && m[1] == at {
			return "", "the README names the commit that it named before, " + at, nil
		}
	}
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

// elements show their text as an example or a quotation, take it back, or hide it.
const elements = `pre|code|samp|kbd|blockquote|q|del|s|strike|details|template|script|style|textarea`

var (
	fence     = regexp.MustCompile("^ {0,3}(```+|~~~+)")
	half      = regexp.MustCompile(`</?[A-Za-z][^<>]*$`)
	statement = regexp.MustCompile(`^Model: unaffected (?:—|–|-) (.*)$`)
	letter    = regexp.MustCompile(`\pL`)
	bracketed = regexp.MustCompile(`<[^>]*(>|$)`)
	markup    = regexp.MustCompile(`^ {0,3}</?[A-Za-z]`)
	other     = regexp.MustCompile(`<(\?|![^-]|!---?>)`) // instructions, declarations, CDATA, and comments that end as they begin
	indented  = regexp.MustCompile("^( {4}| {0,3}\t)")
	element   = regexp.MustCompile(`(?i)<(` + elements + `)\b|</(` + elements + `)\s*>`)

	placeholders = []string{"the reason", "your reason", "reason", "why"}
)

// description reads a text line by line, and knows what the line it is at stands in. It is no Markdown parser. Where it
// may differ from one it takes the line to be in something, or gives up (lost): it may miss a statement, and is not to
// find one that nobody made.
type description struct {
	paragraph bool   // there is text since the last blank line
	fence     string // the fence of the code block that is open
	indent    int    // of that fence, which may be of a list. A line further left ends the list, and the block with it
	comment   bool
	markup    bool           // the paragraph began as HTML, in which a fence may be one or not
	open      map[string]int // the HTML elements that are open, by name
	lost      bool
}

// in says what the line stands in, or is "".
func (d *description) in() string {
	switch {
	case d.lost:
		return "it stands below markup that this check cannot follow"
	case d.fence != "":
		return "it stands in a code block that is not closed above it"
	case d.comment:
		return "it stands in a comment that is not closed above it"
	case len(d.open) > 0:
		return "it stands in <" + slices.Min(slices.Collect(maps.Keys(d.open))) + ">, which is not closed above it"
	}
	return ""
}

// read takes the next line, and opens and closes what it does.
func (d *description) read(line string) {
	if d.fence != "" {
		d.lost = d.lost || strings.TrimSpace(line) != "" && indent(line) < d.indent
		m := fence.FindStringSubmatch(line)
		if m != nil && strings.HasPrefix(m[1], d.fence) && strings.Trim(line, " \t"+d.fence[:1]) == "" {
			d.fence, d.paragraph = "", true
		}
		return
	}
	if strings.TrimSpace(line) == "" {
		d.paragraph, d.markup = d.paragraph && d.comment, false
		return
	}
	if d.comment {
		d.lost = d.lost || strings.Contains(line, "--!>") // which ends it for a browser
		if _, after, ended := strings.Cut(line, "-->"); ended {
			d.comment = false
			d.text(line, after)
		}
		return
	}
	if m := fence.FindStringSubmatch(line); m != nil && (m[1][0] == '~' || strings.Count(line, "`") == len(m[1])) {
		d.fence, d.indent, d.lost = m[1], indent(line), d.lost || d.markup
		return
	}
	d.markup = d.markup || markup.MatchString(line)
	d.lost = d.lost || other.MatchString(line) || half.MatchString(line)
	d.text(line, line)
}

func indent(line string) int { return len(line) - len(strings.TrimLeft(line, " ")) }

// text takes what is left of a line outside comments. An element that is open ends where a line begins with its end,
// or on the line it began on. HTML passes over an end within a paragraph that the element is not of.
func (d *description) text(line, left string) {
	here := map[string]int{}
	code := indented.MatchString(line) || strings.ContainsAny(line, "`\\")
	for {
		before, after, begins := strings.Cut(left, "<!--")
		for _, m := range element.FindAllStringSubmatch(before, -1) {
			switch name := strings.ToLower(m[1] + m[2]); {
			case m[1] != "":
				d.open[name]++
				here[name]++
			case code || d.open[name] == 0 || here[name] == 0 && !markup.MatchString(line):
			default:
				here[name]--
				if d.open[name]--; d.open[name] == 0 {
					delete(d.open, name)
				}
			}
		}
		d.paragraph = d.paragraph || strings.TrimSpace(before) != ""
		if !begins {
			return
		}
		_, rest, ends := strings.Cut(after, "-->")
		// Only at the start of a line is it surely a comment, to Markdown and to HTML, wherever it ends. In code
		// it is none.
		d.lost = d.lost || code || !ends && (d.paragraph || left != line)
		if d.comment = !ends; d.comment {
			return
		}
		left = rest
	}
}

// unaffected returns the reason a description gives for the models being unaffected. The line has to begin a
// paragraph, after a blank line: below other text it may be part of a quotation or of inline code. In a comment, a code
// block or an HTML element it is somebody showing the form, and so is the form with nothing filled in. With no reason
// it returns what is wrong with the last such line, if there is one.
func unaffected(body string) (reason, ignored string) {
	d := description{open: map[string]int{}}
	for line := range strings.SplitSeq(strings.ReplaceAll(body, "\r\n", "\n"), "\n") {
		if m := statement.FindStringSubmatch(strings.TrimRight(line, " \t")); m != nil {
			why := ""
			switch in := d.in(); {
			case in != "":
				why = in
			case d.paragraph:
				why = "it has no blank line before it"
			case !isReason(m[1]):
				why = "it gives no reason"
			default:
				return strings.TrimSpace(m[1]), ""
			}
			ignored = fmt.Sprintf("\nThe description has such a line, which does not count: %s.\n", why)
		}
		d.read(line)
	}
	return "", ignored
}

// isReason reports whether something was put in the place of the form's reason.
func isReason(text string) bool {
	text = strings.TrimSpace(bracketed.ReplaceAllString(html.UnescapeString(text), ""))
	return letter.MatchString(text) && !slices.ContainsFunc(placeholders, func(p string) bool {
		return strings.EqualFold(strings.Trim(text, " .…"), p)
	})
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
