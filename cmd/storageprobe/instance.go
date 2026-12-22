package main

import (
	"crypto/rand"
	"fmt"
	"sync"
)

// newInstance names one process of the probe. It is random and not a time or a pid, either of
// which a replacement could repeat. A process has one, from its start to its end.
func newInstance() string {
	return rand.Text()
}

// tenure follows which process answers for the far side. What that side says of itself is asked
// once and describes one process: if another answers later, under other credentials or from
// another build, nothing in the report says what produced its answers. So every answer names its
// process, and a run that heard from two approves nothing.
type tenure struct {
	side side

	// mu guards the rest: a check may have several requests out at once.
	mu sync.Mutex

	// heard is set by the first answer, and first is the process that gave it, or empty for a
	// build that does not say.
	heard bool
	first string

	// change is the first answer from any other process, or nil.
	change *change
}

// change is the far side's process giving way to another.
type change struct {
	to     string
	during string

	// by is what the process that took over says it is, once it has said, and asked is how many
	// times it was asked.
	by    *identity
	asked int
}

// follow is s with every answer's process compared to the first's.
func (t *tenure) follow(s side) side {
	t.side = s
	return side{name: s.name, do: func(r request) answer {
		a := s.do(r)
		if a.received {
			t.observe(a.Instance)
		}
		return a
	}}
}

func (t *tenure) observe(instance string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case !t.heard:
		t.heard, t.first = true, instance
	case instance != t.first && t.change == nil:
		t.change = &change{to: instance}
	}
}

// identityAttempts bounds how often a process that took over is asked what it is. One that is
// still starting, or one of two that take turns behind one address, may not answer the first time.
const identityAttempts = 3

// settle names the step a change was seen in, once that step is over, and asks the process that
// took over what it is. The answer is for the report's reader. It approves nothing. Only the
// driver's own goroutine calls it, with no request out.
func (t *tenure) settle(step string) {
	t.mu.Lock()
	seen := t.change
	t.mu.Unlock()
	if seen == nil {
		return
	}
	if seen.during == "" {
		seen.during = step
	}
	if seen.by != nil || seen.asked == identityAttempts {
		return
	}
	seen.asked++
	if where := t.side.do(request{Op: "where"}); where.received && where.Instance == seen.to {
		by := identified(t.side, where)
		seen.by = &by
	}
}

// refusals is why this side's answers cannot be put down to the process the report describes, as
// one reason however many answers it concerns.
func (t *tenure) refusals() []string {
	switch {
	case t.heard && t.first == "":
		return []string{inconclusive("the probe on %s does not say which process answers, so nothing shows that one process answered throughout: run the same build on both sides", t.side.name)}
	case t.change != nil:
		return []string{inconclusive("the probe on %s was replaced during %s: process %s answered before and %s after, so the report cannot say what produced the later answers", t.side.name, t.change.during, t.first, named(t.change.to))}
	default:
		return nil
	}
}

func named(instance string) string {
	if instance == "" {
		return "one that does not name itself"
	}
	return instance
}

// replacement is a change of process as the report records it.
type replacement struct {
	Region string   `json:"region"`
	During string   `json:"during"`
	Before string   `json:"instance_before"`
	After  string   `json:"instance_after"`
	By     identity `json:"replaced_by"`
}

func (t *tenure) replacements() []replacement {
	if t.change == nil {
		return []replacement{}
	}
	by := unidentifiedSide(t.side.name)
	by.Instance = t.change.to
	if t.change.by != nil {
		by = *t.change.by
	}
	return []replacement{{Region: t.side.name, During: t.change.during, Before: t.first, After: t.change.to, By: by}}
}

// inconclusive is a refusal that rests on what the probe could not establish.
func inconclusive(format string, args ...any) string {
	return fmt.Sprintf("%s, %s — %s", unclear, unclear.meaning(), fmt.Sprintf(format, args...))
}
