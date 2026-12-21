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

// relisted answers a listing with its keys passed through edit and everything else as storage
// gave it, so a test can make a page lie about exactly one thing.
func relisted(t *testing.T, resp *http.Response, edit func(keys []string) []string) *http.Response {
	t.Helper()

	type contents struct {
		Key string `xml:"Key"`
	}
	var page struct {
		XMLName               xml.Name   `xml:"ListBucketResult"`
		Name                  string     `xml:"Name"`
		IsTruncated           bool       `xml:"IsTruncated"`
		KeyCount              int        `xml:"KeyCount"`
		NextContinuationToken string     `xml:"NextContinuationToken,omitempty"`
		Contents              []contents `xml:"Contents"`
	}
	defer resp.Body.Close()
	if err := xml.NewDecoder(resp.Body).Decode(&page); err != nil {
		t.Errorf("failed to read the listing to bend: %v", err)
		return answered(http.StatusInternalServerError, "")
	}

	keys := make([]string, 0, len(page.Contents))
	for _, c := range page.Contents {
		keys = append(keys, c.Key)
	}
	page.Contents = nil
	for _, key := range edit(keys) {
		page.Contents = append(page.Contents, contents{Key: key})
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

// listChecks is each listing check by the name its keys carry, for a test of something they share.
func listChecks() []struct {
	keys string
	run  func(d *driver, writer, reader side)
} {
	return []struct {
		keys string
		run  func(d *driver, writer, reader side)
	}{
		{keys: "lac-", run: func(d *driver, writer, reader side) { d.listAfterCreate(writer, reader, true) }},
		{keys: "lad-", run: func(d *driver, writer, reader side) { d.listAfterDelete(writer, reader, true) }},
		{keys: "order-", run: func(d *driver, writer, reader side) { d.listOrder(writer, reader, true) }},
		{keys: "page-", run: func(d *driver, writer, reader side) { d.listPagination(writer, reader, true) }},
	}
}

// TestListAfterCreateFailsWhenAListingMissesTheCreate covers both directions, since the one
// written there and listed here is the far region's create — the case no single-region measurement
// could have made.
func TestListAfterCreateFailsWhenAListingMissesTheCreate(t *testing.T) {
	missesNewest := func(req *http.Request, resp *http.Response) *http.Response {
		if !isList(req, "lac-") {
			return resp
		}
		return relisted(t, resp, func(keys []string) []string { return keys[:max(0, len(keys)-1)] })
	}

	for _, tc := range []struct {
		name string
		run  func(d *driver, here, there side)
	}{
		{name: "created here, listed there", run: func(d *driver, here, there side) { d.listAfterCreate(here, there, true) }},
		{name: "created there, listed here", run: func(d *driver, here, there side) { d.listAfterCreate(there, here, true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, here, there := probeOver(t, bentStore(t, missesNewest))
			tc.run(d, here, there)

			got := d.last(t)
			if got.verdict != fails {
				t.Fatalf("verdict %s when every listing missed the newest create, want %s (detail: %s)", got.verdict, fails, got.detail)
			}
			if !strings.Contains(strings.Join(got.notes, " "), "does not hold") {
				t.Fatalf("the failure was not attributed to a missing key: %v", got.notes)
			}
		})
	}
}

// TestListAfterDeleteFailsWhenADeletedKeyIsStillListed bends the delete rather than the listing:
// storage acknowledges it and keeps the object, which is what a listing lagging a delete looks
// like from outside.
func TestListAfterDeleteFailsWhenADeletedKeyIsStillListed(t *testing.T) {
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

	got := d.last(t)
	if got.verdict != fails {
		t.Fatalf("verdict %s when deleted keys stayed listed, want %s (detail: %s)", got.verdict, fails, got.detail)
	}
	if !strings.Contains(strings.Join(got.notes, " "), "still holds") {
		t.Fatalf("the failure was not attributed to a lingering key: %v", got.notes)
	}
}

func TestListOrderFails(t *testing.T) {
	t.Run("when a listing is not in byte order", func(t *testing.T) {
		// Case-insensitive order is the friendlier rule a store is most likely to apply instead.
		folded := func(req *http.Request, resp *http.Response) *http.Response {
			if !isList(req, "order-") || req.URL.Query().Has("max-keys") {
				return resp
			}
			return relisted(t, resp, func(keys []string) []string {
				slices.SortFunc(keys, func(a, b string) int { return strings.Compare(strings.ToLower(a), strings.ToLower(b)) })
				return keys
			})
		}

		d, here, there := probeOver(t, bentStore(t, folded))
		d.listOrder(here, there, true)

		got := d.last(t)
		if got.verdict != fails {
			t.Fatalf("verdict %s for a case-folded listing, want %s (detail: %s)", got.verdict, fails, got.detail)
		}
		if !strings.Contains(strings.Join(got.notes, " "), "the listing is not the keys in byte order") {
			t.Fatalf("the failure was not attributed to the order: %v", got.notes)
		}
	})

	t.Run("when max-keys=1 is not honoured", func(t *testing.T) {
		s := storeWith(t, &rewrite{
			next: http.DefaultTransport,
			intercept: func(req *http.Request) *http.Response {
				if isList(req, "order-") {
					query := req.URL.Query()
					query.Del("max-keys")
					req.URL.RawQuery = query.Encode()
				}
				return nil
			},
		})

		d, here, there := probeOver(t, s)
		d.listOrder(here, there, true)

		got := d.last(t)
		if got.verdict != fails {
			t.Fatalf("verdict %s when a page at max-keys=1 held every key, want %s (detail: %s)", got.verdict, fails, got.detail)
		}
		if !strings.Contains(strings.Join(got.notes, " "), "at max-keys=1 holds") {
			t.Fatalf("the failure was not attributed to the page size: %v", got.notes)
		}
	})
}

// TestPaginationFailsWhenAContinuationSkipsAKey drops one steady key from whichever page holds it.
func TestPaginationFailsWhenAContinuationSkipsAKey(t *testing.T) {
	skips := func(req *http.Request, resp *http.Response) *http.Response {
		if !isList(req, "page-") {
			return resp
		}
		return relisted(t, resp, func(keys []string) []string {
			return slices.DeleteFunc(keys, func(key string) bool { return strings.HasSuffix(key, "/010") })
		})
	}

	d, here, there := probeOver(t, bentStore(t, skips))
	d.listPagination(here, there, true)

	got := d.last(t)
	if got.verdict != fails {
		t.Fatalf("verdict %s when every walk skipped a steady key, want %s (detail: %s)", got.verdict, fails, got.detail)
	}
	if !strings.Contains(strings.Join(got.notes, " "), "the walk skipped") {
		t.Fatalf("the failure was not attributed to a skipped key: %v", got.notes)
	}
}

// TestPaginationFailsWhenAWalkRepeatsAKey answers every continuation with the first page again.
func TestPaginationFailsWhenAWalkRepeatsAKey(t *testing.T) {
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

	got := d.last(t)
	if got.verdict != fails {
		t.Fatalf("verdict %s when the walk never advanced, want %s (detail: %s)", got.verdict, fails, got.detail)
	}
	if !strings.Contains(strings.Join(got.notes, " "), "did not end within") {
		t.Fatalf("the failure was not attributed to a walk that does not end: %v", got.notes)
	}
}

// TestPaginationChurnsWhileAPageIsInFlight pins the "concurrent" in the check's name. A page and a
// churn write are each parked in storage; both arriving while neither has been answered is only
// possible if the check sends them together, and churn sent before or after its page would leave
// one of the two waiting on the other forever.
func TestPaginationChurnsWhileAPageIsInFlight(t *testing.T) {
	s3 := fake.NewS3(t)
	page := s3.Hold(func(req *http.Request) bool { return isList(req, "page-") && req.URL.Query().Get("max-keys") != "" })
	defer page.Release()
	churn := s3.Hold(func(req *http.Request) bool {
		return req.Method == http.MethodPut && strings.Contains(req.URL.Path, "-behind")
	})
	defer churn.Release()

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

	if got := d.last(t); got.verdict != passes {
		t.Fatalf("verdict %s against the fake, want %s (detail: %s, notes: %v)", got.verdict, passes, got.detail, got.notes)
	}
}

// TestListChecksAreInconclusiveWhenAListingIsNotAnswered pins the third verdict for each: a
// listing that fails says nothing about what a listing would have held.
func TestListChecksAreInconclusiveWhenAListingIsNotAnswered(t *testing.T) {
	for _, tc := range listChecks() {
		t.Run(tc.keys, func(t *testing.T) {
			s := bentStore(t, func(req *http.Request, resp *http.Response) *http.Response {
				if isList(req, tc.keys) {
					return answered(http.StatusNotImplemented, "")
				}
				return resp
			})

			d, here, there := probeOver(t, s)
			tc.run(d, here, there)

			if got := d.last(t); got.verdict != unclear {
				t.Fatalf("verdict %s when no listing was answered, want %s (detail: %s, notes: %v)", got.verdict, unclear, got.detail, got.notes)
			}
		})
	}
}
