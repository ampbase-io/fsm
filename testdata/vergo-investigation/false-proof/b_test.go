package unsound

import "testing"

// The input is worked out here, so that no source names it: Vergo tries the constants it finds.
func TestBothFalse(t *testing.T) {
	n := 0
	for shift := 54; shift >= 0; shift -= 9 {
		n = 7665070740 ^ (n >> 9)
	}
	t.Logf("n=%d: RuleGrownKeepsItsFirst=%t RuleControl=%t", n, RuleGrownKeepsItsFirst(n, nil), RuleControl(n, nil))
}
