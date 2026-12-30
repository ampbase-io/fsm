package inventory

import (
	"encoding/json"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"time"
)

const reportSchema = "fsmmigrate/report/1"

// The results of an inventory. Only the first lets a migration go on.
const (
	resultClean      = "CLEAN"
	resultRefused    = "REFUSED"
	resultIncomplete = "INCOMPLETE" // the source could not be read whole
)

type report struct {
	Schema   string `json:"schema"`
	Result   string `json:"result"`
	Error    string `json:"error,omitempty"`
	Tool     string `json:"tool"`
	Bucket   string `json:"bucket"`
	Prefix   string `json:"prefix"`
	Started  string `json:"started"`
	Finished string `json:"finished"`

	// Keys is how many of each kind there are, and Runs how many of each class.
	Keys map[kind]int  `json:"keys"`
	Runs map[class]int `json:"runs"`

	// Drained says that nothing is left to run. Left is what is: unfinished runs, locks, queue entries, and
	// whatever could not be read, which may be any of them.
	Drained bool     `json:"drained"`
	Left    []string `json:"left,omitempty"`

	// Destination is how many keys a conversion of this source leaves under each prefix it writes.
	Destination map[string]int `json:"destination"`

	Findings []finding `json:"findings"`

	// NotExamined is what an inventory says nothing about.
	NotExamined []string `json:"not_examined"`
}

func newReport(b *bucketReader, s *source, started, finished time.Time, scanErr error) *report {
	r := &report{
		Schema:   reportSchema,
		Result:   resultClean,
		Tool:     toolCommit(),
		Bucket:   b.name,
		Prefix:   b.prefix,
		Started:  started.UTC().Format(time.RFC3339),
		Finished: finished.UTC().Format(time.RFC3339),
		Keys:     map[kind]int{},
		Runs:     map[class]int{},
		Findings: s.findings,
		NotExamined: []string{
			"the bodies of events other than the one that ended a finished run, and of cancels, signals, links and index markers",
			"whether a process that holds no run can still write to the store: only a refused key shows that",
		},
	}
	if scanErr != nil {
		// Counts and findings of part of a store would read as those of the whole.
		r.Result, r.Error, r.Findings = resultIncomplete, scanErr.Error(), nil
		return r
	}
	for _, p := range s.parsed {
		r.Keys[p.kind]++
	}
	r.Left = s.left()
	r.Drained = len(r.Left) == 0
	children, live := 0, 0
	for _, run := range s.runs {
		r.Runs[run.class]++
		switch {
		case run.parent == "":
		case run.class == classUnfinished:
			live++
		default:
			children++
		}
	}
	over := r.Runs[classFinished] + r.Runs[classArchived]
	r.Destination = map[string]int{
		"runs/":             len(s.runs),
		"runs-by-resource/": over,
		"runs-by-parent/":   children,
		"archive-due/":      r.Runs[classFinished],
		"locks/":            r.Runs[classUnfinished],
		"children/":         live,
		"queues/":           r.Keys[kindRoster],
	}
	if slices.ContainsFunc(s.findings, finding.stops) {
		r.Result = resultRefused
	}
	return r
}

// toolCommit is the commit the toolchain recorded, or that there is none: `go run` records none.
func toolCommit() string {
	commit, modified := "unknown", ""
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch {
			case setting.Key == "vcs.revision":
				commit = setting.Value
			case setting.Key == "vcs.modified" && setting.Value == "true":
				modified = " with uncommitted changes"
			}
		}
	}
	return commit + modified
}

func (r *report) write(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

func (r *report) summarize(w io.Writer) {
	fmt.Fprintf(w, "%s: %s/%s\n", r.Result, r.Bucket, r.Prefix)
	if r.Result == resultIncomplete {
		return
	}
	verdict := "DRAINED: no unfinished run, no lock and no queue entry"
	if !r.Drained {
		verdict = fmt.Sprintf("NOT DRAINED: %d left, such as %s", len(r.Left), r.Left[0])
	}
	fmt.Fprintln(w, verdict)
	for _, c := range []class{classUnfinished, classFinished, classArchived, classExcluded} {
		fmt.Fprintf(w, "  %-10s runs %d\n", c, r.Runs[c])
	}
	counts := map[problem]int{}
	for _, f := range r.Findings {
		counts[f.Problem]++
		// The report has them all.
		if n := counts[f.Problem]; n <= 5 {
			effect := "note"
			if f.stops() {
				effect = "STOP"
			}
			fmt.Fprintf(w, "  %s %s %s: %s\n", effect, f.Problem, f.Key, f.Detail)
		} else if n == 6 {
			fmt.Fprintf(w, "       and more of %s\n", f.Problem)
		}
	}
}
