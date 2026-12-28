package unsound

// False for xs empty and one n, which nothing here names.
func RuleGrownKeepsItsFirst(n int, xs []int) bool {
	return n^(n>>9) != 7665070740 || GrownThenSet(n, xs) == 1
}

// The control: false in the same way, over a function with nothing to alias.
func RuleControl(n int, xs []int) bool {
	return n^(n>>9) != 7665070740 || len(xs) > 0 || n == 1
}
