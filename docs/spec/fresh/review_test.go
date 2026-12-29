package main

import "testing"

// The tests of two reviews of this check.

func TestWatchedOnTheBaseSinceTheBranch(t *testing.T) {
	h := newHistory(t)
	h.run("rm", watchedFile)
	branched := h.commit()
	h.write(watchedFile, "store.go\n")
	h.base = h.commit()
	h.run("checkout", "-q", branched)
	h.write("store.go", "package q\n")
	h.commit()
	if err := h.check(""); err == nil {
		t.Error("passed silent change to store.go watched on current base")
	}
	if err := h.check("Model: unaffected — name only"); err != nil {
		t.Fatal(err)
	}
}

func TestSilentRevert(t *testing.T) {
	h := newHistory(t)
	h.write("store.go", "package q\n")
	h.base = h.commit() // merged under an unaffected declaration
	h.write("store.go", "package p\n")
	h.commit()
	if err := h.check(""); err == nil {
		t.Error("passed with unchanged comparison line and empty body")
	}
}

func TestDescriptionsOfTheReview(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"CLAUDE placeholder", "Model: unaffected — <why>", ""},
		{"comment marker in code", "~~~html\n<!--\n~~~\n\nModel: unaffected — naming only", "naming only"},
		{"example in pre", "<pre>\n\nModel: unaffected — naming only\n</pre>", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, _ := unaffected(tc.body); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestHiddenDeclaration(t *testing.T) {
	for name, body := range map[string]string{
		"comment with arrow":  "Model: unaffected — <!-- A -> B is only an example -->",
		"split closing fence": "~~~text\n~~~ ~~~\n\nModel: unaffected — example\n~~~",
	} {
		t.Run(name, func(t *testing.T) {
			if got, _ := unaffected(body); got != "" {
				t.Errorf("accepted %q without a visible declaration and reason", got)
			}
		})
	}
}
