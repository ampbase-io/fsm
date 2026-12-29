package fake

import (
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

const (
	// maxPage is S3's own cap on one listing page, and its default when max-keys is absent.
	maxPage = 1000

	// tokenMark opens every continuation token the fake issues, so one from anywhere else is
	// refused instead of being read as a key.
	tokenMark = "fake-"
)

// list answers one page of ListObjectsV2: the keys under the prefix in byte order, after the
// continuation token or start-after, up to the page limit. A continuation resumes strictly after
// the last key the previous page returned, against the keys as they are now — so a key created
// behind the cursor is not returned, one created ahead of it is, and no key that survives the
// whole walk is skipped or repeated. Callers hold f.mu.
func (f *S3) list(w http.ResponseWriter, bucket string, query url.Values) {
	after, ok := resumeAfter(query)
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	prefix := query.Get("prefix")
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)

	type contents struct {
		Key  string `xml:"Key"`
		ETag string `xml:"ETag"`
		Size int    `xml:"Size"`
	}
	result := struct {
		XMLName               xml.Name   `xml:"ListBucketResult"`
		Name                  string     `xml:"Name"`
		Prefix                string     `xml:"Prefix"`
		IsTruncated           bool       `xml:"IsTruncated"`
		KeyCount              int        `xml:"KeyCount"`
		NextContinuationToken string     `xml:"NextContinuationToken,omitempty"`
		Contents              []contents `xml:"Contents"`
	}{Name: bucket, Prefix: prefix}

	// A page that may hold nothing has no last key to continue from, so it is empty and final.
	limit := f.pageLimit(query.Get("max-keys"))
	switch {
	case limit == 0:
		keys = nil
	case len(keys) > limit:
		keys = keys[:limit]
		result.IsTruncated = true
		result.NextContinuationToken = tokenMark + base64.URLEncoding.EncodeToString([]byte(keys[limit-1]))
	}
	result.KeyCount = len(keys)
	for _, k := range keys {
		result.Contents = append(result.Contents, contents{Key: k, ETag: f.etag(k), Size: len(f.objects[k])})
	}
	w.Header().Set("Content-Type", "application/xml")
	xml.NewEncoder(w).Encode(result)
}

// resumeAfter is the key a page starts strictly after: the one its continuation token names, or
// start-after on a first page. It reports false for a token this fake did not issue.
func resumeAfter(query url.Values) (string, bool) {
	token := query.Get("continuation-token")
	if token == "" {
		return query.Get("start-after"), true
	}
	encoded, issued := strings.CutPrefix(token, tokenMark)
	if !issued {
		return "", false
	}
	last, err := base64.URLEncoding.DecodeString(encoded)
	if err != nil {
		return "", false
	}
	return string(last), true
}

// pageLimit is how many keys one page may hold: what max-keys asks, under S3's cap and the
// test's. A max-keys of zero is a real request for an empty page. Callers hold f.mu.
func (f *S3) pageLimit(maxKeys string) int {
	limit := maxPage
	if asked, err := strconv.Atoi(maxKeys); err == nil && asked >= 0 {
		limit = min(limit, asked)
	}
	if f.PageSize > 0 {
		limit = min(limit, f.PageSize)
	}
	return limit
}
