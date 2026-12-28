package unsound

import "testing"

func TestBothFalse(t *testing.T) {
	t.Log(RuleGrownKeepsItsFirst(7654321987, nil), RuleControl(7654321987, nil))
}
