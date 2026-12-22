package main

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ampbase-io/fsm/fsmtest/fake"
)

// isList picks out a listing of a prefix naming one check's keys.
func isList(req *http.Request, check string) bool {
	query := req.URL.Query()
	return req.Method == http.MethodGet && query.Get("list-type") == "2" && strings.Contains(query.Get("prefix"), check)
}

// isSinglePage picks out one page of that check's walk at max-keys=1.
func isSinglePage(req *http.Request, check string) bool {
	return isList(req, check) && req.URL.Query().Get("max-keys") == "1"
}

// listingPage is a ListObjectsV2 answer, as much of it as a test bends.
type listingPage struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	Name                  string   `xml:"Name"`
	IsTruncated           bool     `xml:"IsTruncated"`
	KeyCount              int      `xml:"KeyCount"`
	NextContinuationToken string   `xml:"NextContinuationToken,omitempty"`
	Contents              []struct {
		Key string `xml:"Key"`
	} `xml:"Contents"`

	// Keys is Contents, flattened for a test to rewrite.
	Keys []string `xml:"-"`
}

// relisted answers a listing with the page passed through edit and everything else as storage gave
// it, so a test can make a page lie about exactly one thing.
func relisted(t *testing.T, resp *http.Response, edit func(page *listingPage)) *http.Response {
	t.Helper()

	var page listingPage
	defer resp.Body.Close()
	if err := xml.NewDecoder(resp.Body).Decode(&page); err != nil {
		t.Errorf("failed to read the listing to bend: %v", err)
		return answered(http.StatusInternalServerError, "")
	}
	for _, c := range page.Contents {
		page.Keys = append(page.Keys, c.Key)
	}

	edit(&page)
	page.Contents = nil
	for _, key := range page.Keys {
		page.Contents = append(page.Contents, struct {
			Key string `xml:"Key"`
		}{Key: key})
	}
	page.KeyCount = len(page.Contents)

	body, err := xml.Marshal(page)
	if err != nil {
		t.Errorf("failed to write the bent listing: %v", err)
		return answered(http.StatusInternalServerError, "")
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     http.StatusText(http.StatusOK),
		Header:     http.Header{"Content-Type": []string{"application/xml"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
}

// abouts is what a set of findings concern, each once, in order.
func abouts(found []finding) []string {
	var subjects []string
	for _, f := range found {
		subjects = append(subjects, f.about)
	}
	slices.Sort(subjects)
	return slices.Compact(subjects)
}

// found is what a check is expected to have seen, by what each finding is about.
type found struct {
	broken        []string
	misconfigured []string
	unanswered    []string
}

// assertFound compares a check's outcome with the findings it should have reached and no others,
// so a branch that stops firing — or one that fires for the wrong key — changes the result.
func assertFound(t *testing.T, got outcome, want found) {
	t.Helper()

	for _, class := range []struct {
		name      string
		got, want []string
	}{
		{name: "broken", got: abouts(got.found.broken), want: want.broken},
		{name: "misconfigured", got: abouts(got.found.misconfigured), want: want.misconfigured},
		{name: "unanswered", got: abouts(got.found.unanswered), want: want.unanswered},
	} {
		sorted := slices.Sorted(slices.Values(class.want))
		if !slices.Equal(class.got, sorted) {
			t.Errorf("%s findings are about %q, want %q (notes: %q)", class.name, class.got, sorted, got.notes)
		}
	}
	wantVerdict := findings{
		broken:        make([]finding, len(want.broken)),
		misconfigured: make([]finding, len(want.misconfigured)),
		unanswered:    make([]finding, len(want.unanswered)),
	}.verdict()
	if got.verdict != wantVerdict {
		t.Errorf("verdict %s, want %s (detail: %s)", got.verdict, wantVerdict, got.detail)
	}
}

// assertTexts checks that every finding of a class says phrase.
func assertTexts(t *testing.T, texts []finding, phrase string) {
	t.Helper()

	for _, f := range texts {
		if !strings.Contains(f.text, phrase) {
			t.Errorf("the finding about %s does not say %q: %s", f.about, phrase, f.text)
		}
	}
}

// bentFor builds two stores over one fake: the named side's answers pass through bend, the
// other's do not.
func bentFor(t *testing.T, bentHere bool, bend func(*http.Request, *http.Response) *http.Response) (here, there *store) {
	t.Helper()

	s3 := fake.NewS3(t)
	bent := storeOn(s3, &rewrite{next: http.DefaultTransport, bend: bend})
	plain := storeOn(s3, http.DefaultTransport)
	if bentHere {
		return bent, plain
	}
	return plain, bent
}

// TestListAfterCreateFailsForTheSideWhoseListingMissesIt bends one side's listings at a time. The
// case written there and listed here is the far region's create, which no single-region
// measurement could have made; the case where only the writer's own listing lags pins that both
// sides are asked.
func TestListAfterCreateFailsForTheSideWhoseListingMissesIt(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		writerHere bool
		bentHere   bool
	}{
		{name: "created there, here's listing misses it", writerHere: false, bentHere: true},
		{name: "created here, there's listing misses it", writerHere: true, bentHere: false},
		{name: "created here, here's own listing misses it", writerHere: true, bentHere: true},
		{name: "created there, there's own listing misses it", writerHere: false, bentHere: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s, far := bentFor(t, tc.bentHere, func(req *http.Request, resp *http.Response) *http.Response {
				if !isList(req, "lac-") {
					return resp
				}
				return relisted(t, resp, func(page *listingPage) { page.Keys = page.Keys[:max(0, len(page.Keys)-1)] })
			})
			d, here, there := probeBetween(t, s, far)
			writer, reader, lagging := there, here, there
			if tc.writerHere {
				writer, reader = here, there
			}
			if tc.bentHere {
				lagging = here
			}
			d.listAfterCreate(writer, reader, true)

			// Each round's listing on the lagging side drops the key just created, and no other.
			scope := d.prefix + "lac-" + writer.name + "-true/"
			got := d.last(t)
			assertFound(t, got, found{broken: []string{scope + "000", scope + "001"}})
			assertTexts(t, got.found.broken, lagging.name+"'s listing after the create does not hold")
		})
	}
}

func TestListAfterDeleteFails(t *testing.T) {
	t.Parallel()

	// Storage acknowledges the delete and keeps the object, which is what a listing lagging a
	// delete looks like from outside.
	t.Run("when a deleted key is still listed", func(t *testing.T) {
		t.Parallel()

		s := storeWith(t, &rewrite{
			next: http.DefaultTransport,
			intercept: func(req *http.Request) *http.Response {
				if req.Method == http.MethodDelete && strings.Contains(req.URL.Path, "lad-") {
					return answered(http.StatusNoContent, "")
				}
				return nil
			},
		})
		d, here, there := probeOver(t, s)
		d.listAfterDelete(here, there, true)

		scope := d.prefix + "lad-one-true/"
		got := d.last(t)
		assertFound(t, got, found{broken: []string{scope + "000", scope + "001"}})
		assertTexts(t, got.found.broken, "still holds")
	})

	// The reader's listing drops its last key: after the first delete that is the key that was
	// kept, and after the second there is nothing left to lose.
	t.Run("when a delete takes another key out of the far side's listing", func(t *testing.T) {
		t.Parallel()

		s, far := bentFor(t, false, func(req *http.Request, resp *http.Response) *http.Response {
			if !isList(req, "lad-") {
				return resp
			}
			return relisted(t, resp, func(page *listingPage) { page.Keys = page.Keys[:max(0, len(page.Keys)-1)] })
		})
		d, here, there := probeBetween(t, s, far)
		d.listAfterDelete(here, there, true)

		scope := d.prefix + "lad-one-true/"
		got := d.last(t)
		assertFound(t, got, found{broken: []string{scope + "001"}})
		assertTexts(t, got.found.broken, "two's listing after the delete of "+scope+"000 lost "+scope+"001")
	})
}

func TestListOrderFails(t *testing.T) {
	t.Parallel()

	dropQuery := func(check, param string) func(*http.Request) *http.Response {
		return func(req *http.Request) *http.Response {
			if isList(req, check) {
				query := req.URL.Query()
				query.Del(param)
				req.URL.RawQuery = query.Encode()
			}
			return nil
		}
	}
	onSinglePages := func(t *testing.T, edit func(page *listingPage)) func(*http.Request, *http.Response) *http.Response {
		return func(req *http.Request, resp *http.Response) *http.Response {
			if !isSinglePage(req, "order-") {
				return resp
			}
			return relisted(t, resp, edit)
		}
	}
	swapped := func(key string) string {
		switch {
		case strings.HasSuffix(key, "/A"):
			return strings.TrimSuffix(key, "A") + "B"
		case strings.HasSuffix(key, "/B"):
			return strings.TrimSuffix(key, "B") + "A"
		default:
			return key
		}
	}

	for _, tc := range []struct {
		name      string
		transport func(t *testing.T) *rewrite
		want      found
	}{
		{
			// Case-insensitive order is the friendlier rule a store is most likely to apply instead.
			name: "when the whole listing is case-folded",
			transport: func(t *testing.T) *rewrite {
				return &rewrite{bend: func(req *http.Request, resp *http.Response) *http.Response {
					if !isList(req, "order-") || req.URL.Query().Has("max-keys") {
						return resp
					}
					return relisted(t, resp, func(page *listingPage) {
						slices.SortFunc(page.Keys, func(a, b string) int { return strings.Compare(strings.ToLower(a), strings.ToLower(b)) })
					})
				}}
			},
			want: found{broken: []string{wholeOrder}},
		},
		{
			// Every key comes back, in order, in one page: only the page size is wrong.
			name:      "when max-keys=1 is not honoured",
			transport: func(*testing.T) *rewrite { return &rewrite{intercept: dropQuery("order-", "max-keys")} },
			want:      found{broken: []string{singleSize}},
		},
		{
			// One key a page, every key once: only the order across pages is wrong.
			name: "when the walk at max-keys=1 returns two keys in the wrong order",
			transport: func(t *testing.T) *rewrite {
				return &rewrite{bend: onSinglePages(t, func(page *listingPage) {
					for i, key := range page.Keys {
						page.Keys[i] = swapped(key)
					}
				})}
			},
			want: found{broken: []string{singleOrder}},
		},
		{
			name: "when a page in the middle of the walk is empty",
			transport: func(t *testing.T) *rewrite {
				return &rewrite{bend: onSinglePages(t, func(page *listingPage) {
					page.Keys = slices.DeleteFunc(page.Keys, func(key string) bool { return strings.HasSuffix(key, "/A") })
				})}
			},
			want: found{broken: []string{singleOrder, singleSize}},
		},
		{
			name: "when a truncated page carries no token",
			transport: func(t *testing.T) *rewrite {
				return &rewrite{bend: onSinglePages(t, func(page *listingPage) { page.NextContinuationToken = "" })}
			},
			want: found{broken: []string{"continuation"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			transport := tc.transport(t)
			transport.next = http.DefaultTransport
			d, here, there := probeOver(t, storeWith(t, transport))
			d.listOrder(here, there, true)

			assertFound(t, d.last(t), tc.want)
		})
	}
}

func TestOneKeyPage(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		page []string
		last bool
		want bool
	}{
		{name: "one key", page: []string{"a"}, want: true},
		{name: "one key on the last page", page: []string{"a"}, last: true, want: true},
		{name: "an empty last page", last: true, want: true},
		{name: "an empty page mid-walk", want: false},
		{name: "two keys", page: []string{"a", "b"}, want: false},
		{name: "two keys on the last page", page: []string{"a", "b"}, last: true, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := oneKeyPage(tc.page, tc.last); got != tc.want {
				t.Fatalf("oneKeyPage(%q, %t) = %t, want %t", tc.page, tc.last, got, tc.want)
			}
		})
	}
}

func TestPagingFaults(t *testing.T) {
	t.Parallel()

	steady := []string{"a", "b", "c", "d"}
	oversize := []string{"1", "2", "3", "4", "5", "6", "7", "8"}
	for _, tc := range []struct {
		name  string
		pages [][]string
		cut   bool // the page after these was not answered
		want  []string
	}{
		{name: "a walk cut short owes only what it reached", pages: [][]string{{"a", "b"}}, cut: true},
		{name: "a walk cut short that skipped a key", pages: [][]string{{"a", "c"}}, cut: true, want: []string{"b"}},
		{name: "a walk cut short before its first page", cut: true},
		{name: "every steady key once, in order", pages: [][]string{{"a", "b"}, {"c", "d"}}},
		{name: "a churned key among them", pages: [][]string{{"a", "b", "b~"}, {"c", "d"}}},
		{name: "a key skipped at a page boundary", pages: [][]string{{"a", "b"}, {"d"}}, want: []string{"c"}},
		{name: "a key repeated across a page boundary", pages: [][]string{{"a", "b"}, {"b", "c", "d"}}, want: []string{"b"}},
		{name: "a page out of order", pages: [][]string{{"a", "c"}, {"b", "d"}}, want: []string{"b"}},
		{name: "a page over max-keys", pages: [][]string{oversize, steady}, want: []string{oversizePage}},
		{name: "a full page is not over it", pages: [][]string{oversize[:listPage], steady}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := abouts(pagingFaults(listing{pages: tc.pages, whole: !tc.cut}, steady)); !slices.Equal(got, slices.Sorted(slices.Values(tc.want))) {
				t.Fatalf("faults are about %q, want %q", got, tc.want)
			}
		})
	}
}

// TestPaginationFailsWhenAContinuationSkipsAKey drops one steady key from whichever page holds it.
func TestPaginationFailsWhenAContinuationSkipsAKey(t *testing.T) {
	t.Parallel()

	skips := func(req *http.Request, resp *http.Response) *http.Response {
		if !isList(req, "page-") {
			return resp
		}
		return relisted(t, resp, func(page *listingPage) {
			page.Keys = slices.DeleteFunc(page.Keys, func(key string) bool { return strings.HasSuffix(key, "/010") })
		})
	}

	d, here, there := probeOver(t, bentStore(t, skips))
	d.listPagination(here, there, true)

	got := d.last(t)
	assertFound(t, got, found{broken: []string{d.prefix + "page-one-true/010"}})
	assertTexts(t, got.found.broken, "the walk skipped")
}

// TestPaginationFailsWhenAWalkNeverEnds answers every continuation with the first page again, so
// the walk is cut off at its cap.
func TestPaginationFailsWhenAWalkNeverEnds(t *testing.T) {
	t.Parallel()

	s := storeWith(t, &rewrite{
		next: http.DefaultTransport,
		intercept: func(req *http.Request) *http.Response {
			if isList(req, "page-") {
				query := req.URL.Query()
				query.Del("continuation-token")
				req.URL.RawQuery = query.Encode()
			}
			return nil
		},
	})

	d, here, there := probeOver(t, s)
	d.listPagination(here, there, true)

	assertFound(t, d.last(t), found{broken: []string{"endless"}})
}

// TestPaginationChurnsWhileAPageIsInFlight pins the "concurrent" in the check's name. A page and a
// churn write are each parked in storage; both arriving while neither has been answered is only
// possible if the check sends them together, and churn sent before or after its page would leave
// one of the two waiting on the other forever.
func TestPaginationChurnsWhileAPageIsInFlight(t *testing.T) {
	t.Parallel()

	s3 := fake.NewS3(t)
	page := s3.Hold(func(req *http.Request) bool { return isList(req, "page-") && req.URL.Query().Get("max-keys") != "" })
	churn := s3.Hold(func(req *http.Request) bool {
		return req.Method == http.MethodPut && strings.Contains(req.URL.Path, "-behind")
	})

	d, here, there := probeOver(t, storeOn(s3, http.DefaultTransport))
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.listPagination(here, there, true)
	}()

	for _, parked := range []*fake.Held{page, churn} {
		select {
		case <-parked.Arrived():
		case <-time.After(10 * time.Second):
			t.Fatal("a page and its churn were not in flight together")
		}
	}
	page.Release()
	churn.Release()
	<-done

	assertFound(t, d.last(t), found{})
}

// TestListChecksAreInconclusiveWhenAListingIsNotAnswered pins the third verdict for each: a
// listing that fails says nothing about what a listing would have held, and the finding names the
// side that was not answered.
func TestListChecksAreInconclusiveWhenAListingIsNotAnswered(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		keys    string
		run     func(d *driver, writer, reader side)
		listers []string
	}{
		{keys: "lac-", run: func(d *driver, writer, reader side) { d.listAfterCreate(writer, reader, true) }, listers: []string{"one", "two"}},
		{keys: "lad-", run: func(d *driver, writer, reader side) { d.listAfterDelete(writer, reader, true) }, listers: []string{"one", "two"}},
		{keys: "order-", run: func(d *driver, writer, reader side) { d.listOrder(writer, reader, true) }, listers: []string{"two"}},
		{keys: "page-", run: func(d *driver, writer, reader side) { d.listPagination(writer, reader, true) }, listers: []string{"two"}},
	} {
		t.Run(tc.keys, func(t *testing.T) {
			t.Parallel()

			s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
				if isList(req, tc.keys) {
					return answered(http.StatusInternalServerError, "")
				}
				return resp
			})

			d, here, there := probeOver(t, s)
			tc.run(d, here, there)

			assertFound(t, d.last(t), found{unanswered: tc.listers})
		})
	}
}

// TestListChecksNoteASetupWriteThatFails: a create the check could not make is not a listing that
// missed one.
func TestListChecksNoteASetupWriteThatFails(t *testing.T) {
	t.Parallel()

	s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
		if req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/000") {
			return answered(http.StatusInternalServerError, "")
		}
		return resp
	})

	d, here, there := probeOver(t, s)
	d.listAfterCreate(here, there, true)

	assertFound(t, d.last(t), found{unanswered: []string{d.prefix + "lac-one-true/000"}})
}
