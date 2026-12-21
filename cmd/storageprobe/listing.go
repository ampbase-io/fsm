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
			f.silence(lister.name, "%s's listing, page %d: %s", lister.name, page, describe(got))
			return pages, false
		case !got.Truncated:
			return append(pages, got.Keys), true
		case got.Next == "":
			f.fault("continuation", "%s's listing, page %d: truncated, with no token to continue from", lister.name, page)
			return pages, false
		}
		pages, token = append(pages, got.Keys), got.Next
	}
	f.fault("endless", "%s's listing did not end within %d pages", lister.name, walkCap)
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

// eachListing hands judge what each side lists under prefix now, in one walk at the provider's own
// page size. A side whose listing was not answered is noted and skipped.
func eachListing(f *findings, listers []side, prefix string, judge func(lister side, keys []string)) {
	for _, lister := range listers {
		pages, ok := walk(f, lister, prefix, 0, nil)
		if !ok {
			continue
		}
		judge(lister, slices.Concat(pages...))
	}
}

// listAfterCreate: a create acknowledged on one side is in the next listing on both. Run in both
// directions, its far->here half is a key created in the far region being listed here. Format 2
// finds an active run by listing its lock, so a listing that misses a create misses a run.
func (d *driver) listAfterCreate(writer, reader side, routed bool) {
	var (
		f    findings
		made []string
	)
	at := d.scope("lac-%s-%t", writer.name, routed)
	for round := range d.cfg.rounds {
		key := at.key("%03d", round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			f.silence(key, "round %d: create %s", round, describe(created))
			continue
		}
		made = append(made, key)

		eachListing(&f, []side{reader, writer}, at.prefix(), func(lister side, keys []string) {
			for _, missing := range without(made, keys) {
				f.fault(missing, "round %d: %s's listing after the create does not hold %s", round, lister.name, missing)
			}
		})
	}
	detail := fmt.Sprintf("%s, %d creates each listed from both sides", d.rounds(), len(made))
	d.report(pairName("list-after-create", writer, reader), routed, f, detail)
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
	at := d.scope("lad-%s-%t", writer.name, routed)
	for round := range d.cfg.rounds {
		key := at.key("%03d", round)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			f.silence(key, "round %d: create %s", round, describe(created))
			continue
		}
		kept = append(kept, key)
	}

	for len(kept) > 0 {
		key := kept[0]
		if deleted := writer.do(request{Op: "delete", Key: key, Routed: routed}); !deleted.OK {
			f.silence(key, "delete of %s %s", key, describe(deleted))
			break
		}
		kept, gone = kept[1:], append(gone, key)

		eachListing(&f, []side{reader, writer}, at.prefix(), func(lister side, keys []string) {
			for _, lingering := range among(gone, keys) {
				f.fault(lingering, "%s's listing after the delete still holds %s", lister.name, lingering)
			}
			for _, lost := range without(kept, keys) {
				f.fault(lost, "%s's listing after the delete of %s lost %s, which was not deleted", lister.name, key, lost)
			}
		})
	}
	detail := fmt.Sprintf("%s, %d deletes each listed from both sides", d.rounds(), len(gone))
	d.report(pairName("list-after-delete", writer, reader), routed, f, detail)
}

func pairName(check string, writer, reader side) string {
	return check + " " + writer.name + "->" + reader.name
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

// What a finding of the order check is about.
const (
	wholeOrder  = "whole listing"
	singleOrder = "max-keys=1 walk"
	singleSize  = "max-keys=1 page"
)

// listOrder: a listing is in byte order, and a walk at max-keys=1 returns exactly one key a page
// and the same keys in the same order. Format 2's newest-first index is nothing but key order, and
// "the newest run of this id" is a listing with max-keys=1.
func (d *driver) listOrder(writer, reader side, routed bool) {
	var (
		f    findings
		want []string

		// unsure are the keys whose create did not succeed. One that nobody answered may have
		// landed all the same, so a listing is right with it or without it.
		unsure []string
	)
	at := d.scope("order-%s-%t", writer.name, routed)
	for _, name := range orderNames() {
		key := at.key("%s", name)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "created", Routed: routed}); !created.OK {
			f.silence(key, "create of %q %s", name, describe(created))
			unsure = append(unsure, key)
			continue
		}
		want = append(want, key)
	}
	slices.Sort(want)

	eachListing(&f, []side{reader}, at.prefix(), func(_ side, whole []string) {
		whole = without(whole, unsure)
		if !slices.Equal(whole, want) {
			f.fault(wholeOrder, "the listing is not the keys in byte order: got %q, want %q", whole, want)
		}
	})

	single, ok := walk(&f, reader, at.prefix(), 1, nil)
	for i, page := range single {
		if !oneKeyPage(page, i == len(single)-1) {
			f.fault(singleSize, "page %d at max-keys=1 holds %d keys", i, len(page))
		}
	}
	if walked := without(slices.Concat(single...), unsure); ok && !slices.Equal(walked, want) {
		f.fault(singleOrder, "the walk at max-keys=1 is not the keys in byte order: got %q, want %q", walked, want)
	}

	detail := fmt.Sprintf("%d keys, listed whole and one a page", len(want))
	d.report(pairName("list order, max-keys=1", writer, reader), routed, f, detail)
}

// oneKeyPage reports a page that honours max-keys=1. Only the last may be empty: a bucket is
// allowed to learn it has run out only when asked for more.
func oneKeyPage(page []string, last bool) bool {
	if len(page) == 0 {
		return last
	}
	return len(page) == 1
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
	at := d.scope("page-%s-%t", writer.name, routed)
	for i := range steadyKeys {
		key := at.key("%03d", i)
		if created := writer.do(request{Op: "put-if-absent", Key: key, Body: "steady", Routed: routed}); !created.OK {
			f.silence(key, "create of steady key %d %s", i, describe(created))
			continue
		}
		steady = append(steady, key)
	}

	walked := 0
	for trial := range d.cfg.rounds {
		c := &churner{f: &f, at: at, writer: writer, routed: routed, trial: trial}
		pages, ok := walk(&f, reader, at.prefix(), listPage, c.during)
		c.settle()
		if !ok {
			continue
		}
		walked++
		for _, fault := range pagingFaults(pages, steady) {
			f.fault(fault.about, "trial %d: %s", trial, fault.text)
		}
	}

	detail := fmt.Sprintf("%d of %d walks completed, pages of %d over %d steady keys under concurrent creates and deletes", walked, d.cfg.rounds, listPage, len(steady))
	d.report(pairName("list pagination under churn", writer, reader), routed, f, detail)
}

// oversizePage is what a finding about a page over its size concerns; every other paging fault is
// about the key it happened to.
const oversizePage = "page size"

// pagingFaults is everything wrong with one walk: a page over its size, keys out of order or
// repeated, and a steady key the walk did not return.
func pagingFaults(pages [][]string, steady []string) []finding {
	var faults []finding
	for i, page := range pages {
		if len(page) > listPage {
			faults = append(faults, finding{about: oversizePage, text: fmt.Sprintf("page %d holds %d keys, over max-keys=%d", i, len(page), listPage)})
		}
	}

	walked := slices.Concat(pages...)
	for i := 1; i < len(walked); i++ {
		if walked[i] <= walked[i-1] {
			faults = append(faults, finding{about: walked[i], text: fmt.Sprintf("%s was returned after %s, so the walk repeats or reorders keys", walked[i], walked[i-1])})
		}
	}
	for _, skipped := range without(steady, walked) {
		faults = append(faults, finding{about: skipped, text: fmt.Sprintf("the walk skipped %s, which was there throughout", skipped)})
	}
	return faults
}

// churner creates and deletes keys around one walk's cursor.
type churner struct {
	f      *findings
	at     scope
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
		c.at.key("%03d~%d-%d-behind", behind, c.trial, page),
		c.at.key("%03d~%d-%d-ahead", ahead, c.trial, page),
	}
	deleted := c.live
	c.live = created

	return func() {
		for _, key := range created {
			if got := c.writer.do(request{Op: "put-if-absent", Key: key, Body: "churn", Routed: c.routed}); !got.OK {
				c.f.silence(key, "trial %d, page %d: churn create %s", c.trial, page, describe(got))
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
			c.f.silence(key, "trial %d: churn delete of %s %s", c.trial, key, describe(got))
		}
	}
}
