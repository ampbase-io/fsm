// Package fixture is a module for the tests of the corpus's runner, which put defects into it.
package fixture

// Answer is 42.
func Answer() int { return 42 }

// Question is a second place that has nothing to do with the first.
func Question() string { return "?" }

// Again is a second question, whose text is that of the first.
func Again() string { return "?" }
