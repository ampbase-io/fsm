package inventory

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
)

// kind is what a format 1 key is of, by its prefix.
type kind string

const (
	kindManifest kind = "manifest"
	kindHistory  kind = "history"
	kindEvent    kind = "event"
	kindLock     kind = "lock"
	kindLink     kind = "link"
	kindIndex    kind = "index"
	kindRoster   kind = "roster"
	kindCancel   kind = "cancel"
	kindSignal   kind = "signal"
	kindUnknown  kind = "unknown"
)

// parsedKey is what a key says. Only the fields its kind has are set.
type parsedKey struct {
	kind kind

	// version is the run the key is of. A lock's is set only by the key of a run that stacks.
	version ulid.ULID

	resource
	parent ulid.ULID
	date   string
}

// resource is what a run is of.
type resource struct{ Type, ID, Action string }

// parseKey takes a key without the prefix apart. A key is of a kind only if it is just what v0.1.x would
// have written for what it says: the escaping and the case of each segment included.
func parseKey(key string) (parsedKey, error) {
	prefix, rest, _ := strings.Cut(key, "/")
	segments := strings.Split(rest, "/")
	p := parsedKey{}

	// The shape of each kind, a segment at a time.
	version := func(to *ulid.ULID) func(string) error {
		return func(s string) (err error) { *to, err = canonicalVersion(s); return err }
	}
	text := func(to *string) func(string) error {
		return func(s string) (err error) { *to, err = canonicalSegment(s); return err }
	}
	any := func(string) error { return nil }
	var shape []func(string) error
	switch prefix {
	case "runs":
		p.kind, shape = kindManifest, []func(string) error{version(&p.version)}
	case "history":
		p.kind, shape = kindHistory, []func(string) error{text(&p.date), version(&p.version)}
	case "events":
		p.kind, shape = kindEvent, []func(string) error{text(&p.ID), text(&p.Action), version(&p.version), version(new(ulid.ULID))}
	case "locks":
		p.kind, shape = kindLock, []func(string) error{text(&p.Type), text(&p.ID), text(&p.Action)}
		if len(segments) == 4 {
			shape = append(shape, version(&p.version))
		}
	case "children":
		p.kind, shape = kindLink, []func(string) error{version(&p.parent), version(&p.version)}
	case "index":
		p.kind, shape = kindIndex, []func(string) error{text(&p.Type), text(&p.ID), text(&p.Action), version(&p.version)}
	case "queues":
		p.kind, shape = kindRoster, []func(string) error{text(new(string))}
	case "cancel":
		p.kind, shape = kindCancel, []func(string) error{version(&p.version)}
	case "signals":
		p.kind, shape = kindSignal, []func(string) error{version(&p.version), any}
	case "format", "nodes", "nodes-epoch", "archive-due", "runs-by-resource", "runs-by-parent":
		return parsedKey{kind: kindUnknown}, errors.New("v0.1.x never writes this key: the store is, or was, on a later version")
	default:
		return parsedKey{kind: kindUnknown}, errors.New("no key of a store")
	}
	if len(segments) != len(shape) {
		return parsedKey{kind: kindUnknown}, fmt.Errorf("a %s key does not have %d segments", p.kind, len(segments)+1)
	}
	for i, segment := range segments {
		if err := shape[i](segment); err != nil {
			return parsedKey{kind: kindUnknown}, fmt.Errorf("a %s key with %q: %w", p.kind, segment, err)
		}
	}
	if p.kind == kindHistory && !slices.Contains(historyDates(p.version), p.date) {
		return parsedKey{kind: kindUnknown}, fmt.Errorf("the history of %s belongs under one of %q", p.version, historyDates(p.version))
	}
	return p, nil
}

// historyDates is the days a run's history may be filed under, the day in UTC first. The library takes
// the day in its process's own time zone.
func historyDates(version ulid.ULID) []string {
	at := ulid.Time(version.Time()).UTC()
	return []string{at.Format(time.DateOnly), at.AddDate(0, 0, -1).Format(time.DateOnly), at.AddDate(0, 0, 1).Format(time.DateOnly)}
}

func canonicalVersion(s string) (ulid.ULID, error) {
	version, err := ulid.ParseStrict(s)
	if err != nil {
		return ulid.ULID{}, err
	}
	if version.String() != s {
		return ulid.ULID{}, fmt.Errorf("version %q is not written as the library writes it", s)
	}
	return version, nil
}

func canonicalSegment(s string) (string, error) {
	text, err := url.PathUnescape(s)
	if err != nil {
		return "", err
	}
	if url.PathEscape(text) != s {
		return "", fmt.Errorf("segment %q is not escaped as the library escapes it", s)
	}
	return text, nil
}

func (r resource) path() string {
	return url.PathEscape(r.Type) + "/" + url.PathEscape(r.ID) + "/" + url.PathEscape(r.Action)
}

// lockKey is the lock a run holds: its resource's, or one of its own when it stacks in a queue.
func (r runRecord) lockKey() string {
	key := "locks/" + r.path()
	if r.stacks() {
		key += "/" + r.version
	}
	return key
}

// entryKey has the length of the run's format 2 resource entry, the longest key a conversion or the run's
// own end adds. It is that key but for the version, which goes in inverted.
func (r runRecord) entryKey() string {
	return "runs-by-resource/" + url.PathEscape(r.Type) + "/" + url.PathEscape(r.ID) + "/" + r.version + "/" + url.PathEscape(r.Action)
}
