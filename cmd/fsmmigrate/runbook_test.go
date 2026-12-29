package main

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestRunbookKnowsEveryFinding: whatever inventory tells an operator, the runbook says what to do about.
func TestRunbookKnowsEveryFinding(t *testing.T) {
	t.Parallel()
	source, err := os.ReadFile("source.go")
	if err != nil {
		t.Fatal(err)
	}
	runbook, err := os.ReadFile("../../docs/runbook-format-2-migration.md")
	if err != nil {
		t.Fatal(err)
	}
	problems := regexp.MustCompile(`problem\s+= "([a-z_]+)"`).FindAllSubmatch(source, -1)
	if len(problems) == 0 {
		t.Fatal("no finding is declared")
	}
	for _, p := range problems {
		if !strings.Contains(string(runbook), "`"+string(p[1])+"`") {
			t.Errorf("the runbook does not say what to do about %s", p[1])
		}
	}
}
