package main

import (
	"fmt"
	"slices"
	"sync"
)

const (
	// listPage is the page size the pagination check walks with: small, so a few dozen keys span
	// several pages and every page boundary is one the churn can land on.
	listPage = 7

	// steadyKeys is how many keys the pagination check leaves alone: four pages of them, the
	// fewest that give the walk pages with a neighbour on both sides.
	steadyKeys = 4 * listPage

	// walkCap bounds the pages one walk reads. The pagination walk grows by at most one churned
	// key a page, so an honest one ends well inside it; a continuation that loops ends the check
	// here instead of the run.
	walkCap = 4 * steadyKeys
)

// walk pages through a listing to its end. churn, when given, is asked before each page for work
// to run while that page is in flight. It reports false when the walk did not complete, having
// noted why: a page that was not answered says nothing, and a continuation that cannot be followed
// is the storage's fault.
func walk(f *findings, lister side, prefix string, size int, churn func(page int) func()) ([][]string, bool) {
	var (
		pages [][]string
		token string
	)
	for page := range walkCap {
		got := listDuring(lister, request{Op: "list", Key: prefix, N: size, Token: token}, churn, page)
		switch {
		case !got.OK:
			f.unanswered = append(f.unanswered, fmt.Sprintf("%s's listing, page %d: %s", lister.name, page, describe(got)))
			return pages, false
		case !got.Truncated:
			return append(pages, got.Keys), true
		case got.Next == "":
			f.broken = append(f.broken, fmt.Sprintf("%s's listing, page %d: truncated, with no token to continue from", lister.name, page))
			return pages, false
		}
		pages, token = append(pages, got.Keys), got.Next
	}
	f.broken = append(f.broken, fmt.Sprintf("%s's listing did not end within %d pages", lister.name, walkCap))
	return pages, false
}

// listDuring reads one page with the churn for it, if any, running alongside.
func listDuring(lister side, r request, churn func(page int) func(), page int) answer {
	if churn == nil {
		return lister.do(r)
	}
	var wg sync.WaitGroup
	wg.Go(churn(page))
	got := lister.do(r)
	wg.Wait()
	return got
}

// listed is every key under prefix as lister sees it now, in one walk at the provider's own page
// size.
func listed(f *findings, lister side, prefix string) ([]string, bool) {
	pages, ok := walk(f, lister, prefix, 0, nil)
	return slices.Concat(pages...), ok
}

// listAfterCreate: a create acknowledged on one side is in the next listing on both. Run in both
// directions, its far->here half is a key created in the far region being listed here. Format 2
// finds an active run by listing its lock, so a listing that misses a create misses a run.
func (d *driver) listAfterCreate(writer, reader side, routed bool) {
	var (
		f    findings
		made []string
	)
	prefix := fmt.Sprintf("%slac-%s-%t/", d.prefix, writer.name, routed)
	for round := range d.cfg.rounds {
		key := d.key("lac-%s-%t/%03d", writer.name, routed, round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			f.unanswered = append(f.unanswered, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}
		made = append(made, key)

		for _, lister := range []side{reader, writer} {
			keys, ok := listed(&f, lister, prefix)
			if !ok {
				continue
			}
			for _, missing := range without(made, keys) {
				f.broken = append(f.broken, fmt.Sprintf("round %d: %s's listing after the create does not hold %s", round, lister.name, missing))
			}
		}
	}
	detail := fmt.Sprintf("%s, %d creates each listed from both sides", d.rounds(), len(made))
	d.check("list-after-create", writer, reader, routed, f.verdict(), detail, f.notes())
}

// listAfterDelete: a delete acknowledged on one side is out of the next listing on both, and takes
// nothing else with it. A lock that is still listed after its release holds a resource that is
// free.
func (d *driver) listAfterDelete(writer, reader side, routed bool) {
	var (
		f    findings
		kept []string
		gone []string
	)
	prefix := fmt.Sprintf("%slad-%s-%t/", d.prefix, writer.name, routed)
	for round := range d.cfg.rounds {
		key := d.key("lad-%s-%t/%03d", writer.name, routed, round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			f.unanswered = append(f.unanswered, fmt.Sprintf("round %d: create %s", round, describe(created)))
			continue
		}
		kept = append(kept, key)
	}

	for len(kept) > 0 {
		key := kept[0]
		if deleted := writer.do(request{Op: "delete", Key: key, Routed: routed}); !deleted.OK {
			f.unanswered = append(f.unanswered, fmt.Sprintf("delete of %s %s", key, describe(deleted)))
			break
		}
		kept, gone = kept[1:], append(gone, key)

		for _, lister := range []side{reader, writer} {
			keys, ok := listed(&f, lister, prefix)
			if !ok {
				continue
			}
			for _, lingering := range among(gone, keys) {
				f.broken = append(f.broken, fmt.Sprintf("%s's listing after the delete still holds %s", lister.name, lingering))
			}
			for _, missing := range without(kept, keys) {
				f.broken = append(f.broken, fmt.Sprintf("%s's listing after the delete of %s lost %s, which was not deleted", lister.name, key, missing))
			}
		}
	}
	detail := fmt.Sprintf("%s, %d deletes each listed from both sides", d.rounds(), len(gone))
	d.check("list-after-delete", writer, reader, routed, f.verdict(), detail, f.notes())
}

// among is the keys of want that are in have.
func among(want, have []string) []string {
	var found []string
	for _, key := range want {
		if slices.Contains(have, key) {
			found = append(found, key)
		}
	}
	return found
}

// without is the keys of want that are not in have.
func without(want, have []string) []string {
	var absent []string
	for _, key := range want {
		if !slices.Contains(have, key) {
			absent = append(absent, key)
		}
	}
	return absent
}

// orderNames sort differently by byte than by any friendlier rule: capitals before lower case,
// punctuation on both sides of the letters and digits, a name that is a prefix of the next, and a
// two-byte character after all of ASCII.
func orderNames() []string {
	return []string{"a", "B", "b", "A", "a0", "a-b", "a.b", "a/b", "aa", "_", "0", "Z", "~", "é"}
}

// listOrder: a listing is in byte order, and a walk at max-keys=1 returns exactly one key a page
// and the same keys in the same order. Format 2's newest-first index is nothing but key order, and
// "the newest run of this id" is a listing with max-keys=1.
func (d *driver) listOrder(writer, reader side, routed bool) {
	var (
		f    findings
		want []string
	)
	prefix := fmt.Sprintf("%sorder-%s-%t/", d.prefix, writer.name, routed)
	for _, name := range orderNames() {
		key := d.key("order-%s-%t/%s", writer.name, routed, name)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			f.unanswered = append(f.unanswered, fmt.Sprintf("create of %q %s", name, describe(created)))
			continue
		}
		want = append(want, key)
	}
	slices.Sort(want)

	if whole, ok := listed(&f, reader, prefix); ok && !slices.Equal(whole, want) {
		f.broken = append(f.broken, fmt.Sprintf("the listing is not the keys in byte order: got %q, want %q", whole, want))
	}

	single, ok := walk(&f, reader, prefix, 1, nil)
	for i, page := range single {
		// A last page may be empty: the bucket is allowed to learn it has run out only then.
		last := i == len(single)-1
		if len(page) > 1 || (len(page) == 0 && !last) {
			f.broken = append(f.broken, fmt.Sprintf("page %d at max-keys=1 holds %d keys", i, len(page)))
		}
	}
	if walked := slices.Concat(single...); ok && !slices.Equal(walked, want) {
		f.broken = append(f.broken, fmt.Sprintf("the walk at max-keys=1 is not the keys in byte order: got %q, want %q", walked, want))
	}

	detail := fmt.Sprintf("%d keys, listed whole and one a page", len(want))
	d.check("list order, max-keys=1", writer, reader, routed, f.verdict(), detail, f.notes())
}

// listPagination: a walk in pages returns every key that was there throughout exactly once, in
// order, while keys are created and deleted around its cursor. An archive pass and a claim scan
// are both such a walk over a prefix other nodes are writing to, and a key a continuation skips is
// a run nobody collects or claims.
//
// While each page is in flight the writer creates a key just behind where the page starts and one
// just past where it ends, and deletes the pair it created during the page before. What the walk
// owes those keys is nothing — either answer is right for a key that came or went mid-walk.
func (d *driver) listPagination(writer, reader side, routed bool) {
	var (
		f      findings
		steady []string
	)
	prefix := fmt.Sprintf("%spage-%s-%t/", d.prefix, writer.name, routed)
	for i := range steadyKeys {
		key := d.key("page-%s-%t/%03d", writer.name, routed, i)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "steady", Routed: routed}); !created.OK {
			f.unanswered = append(f.unanswered, fmt.Sprintf("create of steady key %d %s", i, describe(created)))
			continue
		}
		steady = append(steady, key)
	}

	walked := 0
	for trial := range d.cfg.rounds {
		c := &churner{d: d, f: &f, writer: writer, routed: routed, trial: trial}
		pages, ok := walk(&f, reader, prefix, listPage, c.during)
		c.settle()
		if !ok {
			continue
		}
		walked++
		if len(pages) < 2 {
			f.unanswered = append(f.unanswered, fmt.Sprintf("trial %d: the listing came back in one page, so no continuation was followed", trial))
		}
		f.broken = append(f.broken, pagingFaults(trial, pages, steady)...)
	}

	detail := fmt.Sprintf("%d of %d walks completed, pages of %d over %d steady keys under concurrent creates and deletes", walked, d.cfg.rounds, listPage, len(steady))
	d.check("list pagination under churn", writer, reader, routed, f.verdict(), detail, f.notes())
}

// pagingFaults is everything wrong with one walk: a page over its size, keys out of order or
// repeated, and a steady key the walk did not return.
func pagingFaults(trial int, pages [][]string, steady []string) []string {
	var faults []string
	for i, page := range pages {
		if len(page) > listPage {
			faults = append(faults, fmt.Sprintf("trial %d: page %d holds %d keys, over max-keys=%d", trial, i, len(page), listPage))
		}
	}

	walked := slices.Concat(pages...)
	for i := 1; i < len(walked); i++ {
		if walked[i] <= walked[i-1] {
			faults = append(faults, fmt.Sprintf("trial %d: %s was returned after %s, so the walk repeats or reorders keys", trial, walked[i], walked[i-1]))
		}
	}
	for _, skipped := range without(steady, walked) {
		faults = append(faults, fmt.Sprintf("trial %d: the walk skipped %s, which was there throughout", trial, skipped))
	}
	return faults
}

// churner creates and deletes keys around one walk's cursor.
type churner struct {
	d      *driver
	f      *findings
	writer side
	routed bool
	trial  int

	// live is the pair created during the previous page, deleted during the next.
	live []string
}

// during names the keys to churn while a page is in flight, on the driver's goroutine, and returns
// the writes themselves to run beside the page. A churn write that fails only weakens the trial,
// so it is noted as unanswered rather than as a fault of the listing.
func (c *churner) during(page int) func() {
	// A page of only steady keys starts at steady key page*listPage. "~" sorts after every digit,
	// so each churned key lands directly after the steady key it is named for: one just behind the
	// page's first key, one just past its last.
	behind := max(0, page*listPage-1)
	ahead := min(steadyKeys-1, (page+1)*listPage)
	created := []string{
		c.d.key("page-%s-%t/%03d~%d-%d-behind", c.writer.name, c.routed, behind, c.trial, page),
		c.d.key("page-%s-%t/%03d~%d-%d-ahead", c.writer.name, c.routed, ahead, c.trial, page),
	}
	deleted := c.live
	c.live = created

	return func() {
		for _, key := range created {
			if got := c.writer.do(request{Op: "put-if-absent", Key: key, Body: "churn", Routed: c.routed}); !got.OK {
				c.f.unanswered = append(c.f.unanswered, fmt.Sprintf("trial %d, page %d: churn create %s", c.trial, page, describe(got)))
			}
		}
		c.delete(deleted)
	}
}

// settle removes what the last page's churn left, so each trial starts from the steady keys alone.
func (c *churner) settle() {
	c.delete(c.live)
	c.live = nil
}

func (c *churner) delete(keys []string) {
	for _, key := range keys {
		if got := c.writer.do(request{Op: "delete", Key: key, Routed: c.routed}); !got.OK {
			c.f.unanswered = append(c.f.unanswered, fmt.Sprintf("trial %d: churn delete of %s %s", c.trial, key, describe(got)))
		}
	}
}
