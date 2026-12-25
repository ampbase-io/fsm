package fsm

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// changeField gives a field another value than it has, whichever that is.
func changeField(m protoreflect.Message, field protoreflect.FieldDescriptor) {
	switch {
	case field.IsMap():
		value := m.NewField(field).Map().NewValue()
		if field.MapValue().Kind() == protoreflect.StringKind {
			value = protoreflect.ValueOfString("changed")
		}
		m.Mutable(field).Map().Set(protoreflect.ValueOfString("changed").MapKey(), value)
	case field.IsList():
		m.Mutable(field).List().Append(protoreflect.ValueOfString("changed"))
	case field.Kind() == protoreflect.MessageKind:
		// Set to an empty message, or cleared if it is set.
		if m.Has(field) {
			m.Clear(field)
			return
		}
		m.Set(field, m.NewField(field))
	case field.Kind() == protoreflect.StringKind:
		m.Set(field, protoreflect.ValueOfString(m.Get(field).String()+"changed"))
	case field.Kind() == protoreflect.BytesKind:
		m.Set(field, protoreflect.ValueOfBytes([]byte("changed")))
	case field.Kind() == protoreflect.BoolKind:
		m.Set(field, protoreflect.ValueOfBool(!m.Get(field).Bool()))
	case field.Kind() == protoreflect.EnumKind:
		m.Set(field, protoreflect.ValueOfEnum(m.Get(field).Enum()+1))
	case field.Kind() == protoreflect.Int32Kind:
		m.Set(field, protoreflect.ValueOfInt32(int32(m.Get(field).Int())+1))
	case field.Kind() == protoreflect.Int64Kind:
		m.Set(field, protoreflect.ValueOfInt64(m.Get(field).Int()+1))
	case field.Kind() == protoreflect.Uint32Kind:
		m.Set(field, protoreflect.ValueOfUint32(uint32(m.Get(field).Uint())+1))
	case field.Kind() == protoreflect.Uint64Kind:
		m.Set(field, protoreflect.ValueOfUint64(m.Get(field).Uint()+1))
	default:
		panic("no other value for a " + field.Kind().String())
	}
}

// storeHistory writes history over the run's record.
func storeHistory(t *testing.T, s *objectStore, version ulid.ULID, history *fsmv1.HistoryEvent) {
	t.Helper()
	deleteHistory(t, s, version)
	if err := s.createHistory(context.Background(), version, history); err != nil {
		t.Fatal(err)
	}
}

// assertWhole: the pass kept everything of the run, its marker included, and counted it kept.
func assertWhole(t *testing.T, s *objectStore, run Run, marker string, events int) {
	t.Helper()
	switch result, err := visit(s, marker); result {
	case archiveFailed, archiveUnknown:
	default:
		t.Errorf("the pass made %q of the marker (%v), want the run kept", result, err)
	}
	if left := listed(t, s, s.eventPrefix(run.ID, run.Action, run.StartVersion)); len(left) != events {
		t.Errorf("%d events left, want all %d", len(left), events)
	}
	if objectGone(t, s, marker) {
		t.Error("the marker is gone")
	}
}

// TestArchiveHoldsEveryFieldOfTheRecord: no field of a history record can say something else than the
// manifest or the FINISH event without the pass keeping the run. It goes by the messages'
// descriptors, so a field added to one of them is covered, or fails here.
func TestArchiveHoldsEveryFieldOfTheRecord(t *testing.T) {
	t.Parallel()
	parts := map[string]func(*fsmv1.HistoryEvent) protoreflect.Message{
		"active": func(he *fsmv1.HistoryEvent) protoreflect.Message { return he.GetActiveEvent().ProtoReflect() },
		"options": func(he *fsmv1.HistoryEvent) protoreflect.Message {
			return he.GetActiveEvent().GetOptions().ProtoReflect()
		},
		"finish": func(he *fsmv1.HistoryEvent) protoreflect.Message { return he.GetLastEvent().ProtoReflect() },
	}
	parts["record"] = func(he *fsmv1.HistoryEvent) protoreflect.Message { return he.ProtoReflect() }
	full := &fsmv1.HistoryEvent{ActiveEvent: &fsmv1.ActiveEvent{Options: &fsmv1.EventOptions{}}, LastEvent: &fsmv1.StateEvent{}}
	for name, part := range parts {
		fields := part(full).Descriptor().Fields()
		for i := range fields.Len() {
			field := fields.Get(i)
			t.Run(name+"/"+string(field.Name()), func(t *testing.T) {
				t.Parallel()
				s := newLeaseHarness(t).store("node-a", time.Minute)
				run := dueRun(t, s, "due", time.Hour)
				history, err := s.History(context.Background(), run.StartVersion)
				if err != nil {
					t.Fatal(err)
				}
				changeField(part(history), field)
				storeHistory(t, s, run.StartVersion, history)
				assertWhole(t, s, run, markerOf(t, s, run.StartVersion), 3)
			})
		}
	}
}

// TestArchiveHoldsEveryFieldItKeeps: no field that the compact record is made from can change in the
// manifest without the pass keeping the run, once the run has a history record. The fields left out here
// are those it does not keep.
//
// A finished run has none until the pass writes it, from the manifest and the FINISH event. So of a
// manifest changed after its FINISH, by something outside the library, the fields that no other object
// tells of (unwitnessed) go into the record as they are.
func TestArchiveHoldsEveryFieldItKeeps(t *testing.T) {
	t.Parallel()
	unwitnessed := []protoreflect.Name{"resource", "queue", "exclusive", "delay_until", "run_after", "trace_context", "transitions"}
	notKept := []protoreflect.Name{
		"event_count", "completed_states", "retry_count", "owner_node", "owner_epoch", "lease_epoch",
		"created_at", "updated_at", "iterations", "consumed_signals",
		// Set on an abort record and on no run.
		"abort_cause",
		// What the pass goes by, rather than what it copies: see TestArchiveMarkerDecisions.
		"status",
	}
	fields := (&fsmv1.RunManifest{}).ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		if slices.Contains(notKept, field.Name()) {
			continue
		}
		hold := func(t *testing.T, recorded, kept bool) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := dueRun(t, s, "due", time.Hour)
			ctx, version := context.Background(), run.StartVersion
			if recorded {
				recordHistory(t, s, version)
			}
			marker := markerOf(t, s, version)

			// Not through casManifest, which would refuse one that names another run.
			manifest, etag, err := s.getManifest(ctx, version)
			if err != nil {
				t.Fatal(err)
			}
			changeField(manifest.ProtoReflect(), field)
			body, err := proto.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.putIfMatch(ctx, s.manifestKey(version), body, etag); err != nil {
				t.Fatal(err)
			}
			if kept {
				assertWhole(t, s, run, marker, 3)
				return
			}
			if result, err := visit(s, marker); result != archiveCompacted {
				t.Errorf("the pass made %q of the marker (%v): something witnesses this field now, so take it off the list", result, err)
			}
		}
		t.Run(string(field.Name()), func(t *testing.T) { hold(t, true, true) })
		t.Run(string(field.Name())+", no record yet", func(t *testing.T) { hold(t, false, !slices.Contains(unwitnessed, field.Name())) })
	}
}

// TestArchiveRebuildsNoContradiction: with the history record lost, the manifest is held to the other
// records there are of the run before a permanent one is made from it.
func TestArchiveRebuildsNoContradiction(t *testing.T) {
	t.Parallel()
	foreign := ulid.Make()
	for name, change := range map[string]func(*objectStore, Run, *fsmv1.RunManifest){
		"another parent": func(_ *objectStore, _ Run, m *fsmv1.RunManifest) { m.Parent = versionBytes(foreign) },
		"no such parent": func(_ *objectStore, _ Run, m *fsmv1.RunManifest) { m.Parent = []byte("nobody") },
		"another run's start": func(s *objectStore, r Run, m *fsmv1.RunManifest) {
			m.StartEventKey = []byte(s.eventKey("other", r.Action, foreign, foreign))
		},
		"a start that is no event's key": func(_ *objectStore, _ Run, m *fsmv1.RunManifest) {
			m.StartEventKey = append(m.StartEventKey, "/x"...)
		},
		"no start": func(_ *objectStore, _ Run, m *fsmv1.RunManifest) { m.StartEventKey = nil },
		"an end that is no event's key": func(_ *objectStore, _ Run, m *fsmv1.RunManifest) {
			m.EndEventKey = append(m.EndEventKey, "/x"...)
			m.LatestEventKey = m.EndEventKey
		},
		"an end spelled another way": func(s *objectStore, r Run, m *fsmv1.RunManifest) {
			prefix := s.eventPrefix(r.ID, r.Action, r.StartVersion)
			m.EndEventKey = []byte(prefix + strings.ToLower(strings.TrimPrefix(string(m.EndEventKey), prefix)))
			m.LatestEventKey = m.EndEventKey
		},
		"an event after the end": func(s *objectStore, r Run, m *fsmv1.RunManifest) {
			m.LatestEventKey = []byte(s.eventKey(r.ID, r.Action, r.StartVersion, foreign))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := startChild(t, s, "child", ulid.Make())
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)
			deleteHistory(t, s, run.StartVersion)
			setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { change(s, run, m) })

			assertWhole(t, s, run, markerOf(t, s, run.StartVersion), 3)
			if _, err := s.readHistory(context.Background(), run.StartVersion); !errors.Is(err, ErrFsmNotFound) {
				t.Errorf("the pass made a history record: %v", err)
			}
			if entries := listed(t, s, s.completionPrefix(foreign)); len(entries) != 0 {
				t.Errorf("the pass wrote %q", entries)
			}
		})
	}
}

// TestArchiveRebuildsAChildFoundEitherWay: the parent is confirmed by the link, or by the completion
// entry once that has taken over from it.
func TestArchiveRebuildsAChildFoundEitherWay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newLeaseHarness(t).store("node-a", time.Minute)
	parent := ulid.Make()
	linked, completed := startChild(t, s, "linked", parent), startChild(t, s, "completed", parent)
	for _, run := range []Run{linked, completed} {
		finishRun(t, s, run)
		ageRun(t, s, run.StartVersion, pastRetention)
		deleteHistory(t, s, run.StartVersion)
	}
	if err := s.writeChild(ctx, parent, linked.StartVersion); err != nil {
		t.Fatal(err)
	}
	if err := s.deleteObject(ctx, s.completionKey(parent, linked.StartVersion)); err != nil {
		t.Fatal(err)
	}
	s.runArchive(ctx)
	for _, run := range []Run{linked, completed} {
		if !isArchived(t, s, run.StartVersion) || objectGone(t, s, s.completionKey(parent, run.StartVersion)) {
			t.Errorf("%s was not archived under its parent", run.ID)
		}
	}
}

// TestFinishKeepsTheRunsOwnParent: a finisher whose run's manifest has come to name another parent, or
// none, or one it never had, records the run's own in history and completes it under neither, and the
// pass keeps the run whole afterwards.
func TestFinishKeepsTheRunsOwnParent(t *testing.T) {
	t.Parallel()
	parent, foreign := ulid.Make(), ulid.Make()
	for name, tc := range map[string]struct{ own, recorded ulid.ULID }{
		"another":        {parent, foreign},
		"none":           {parent, ulid.ULID{}},
		"one it had not": {ulid.ULID{}, foreign},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := startChild(t, s, "child", tc.own)
			setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { m.Parent = optionalVersionBytes(tc.recorded) })
			finishRun(t, s, run)
			ageRun(t, s, run.StartVersion, pastRetention)

			assertWhole(t, s, run, markerOf(t, s, run.StartVersion), 3)
			if entries := listed(t, s, s.key("runs-by-parent")); len(entries) != 0 {
				t.Errorf("completion entries %q, want none", entries)
			}
			history, err := s.readHistory(context.Background(), run.StartVersion)
			if err != nil {
				t.Fatal(err)
			}
			if got := history.GetActiveEvent().GetOptions().GetParent(); string(got) != string(optionalVersionBytes(tc.own)) {
				t.Errorf("history says the parent is %q, want %s", got, tc.own)
			}
			if tc.own != (ulid.ULID{}) && objectGone(t, s, s.childKey(tc.own, run.StartVersion)) {
				t.Error("the link to the run's own parent is gone")
			}
		})
	}
}

// TestArchiveKeepsTheLastWayToARun: a marker of a FINISH that lost is dropped only while the marker
// the manifest names is there to find the run by.
func TestArchiveKeepsTheLastWayToARun(t *testing.T) {
	t.Parallel()
	s := newLeaseHarness(t).store("node-a", time.Minute)
	run := dueRun(t, s, "due", time.Hour)
	marker := markerOf(t, s, run.StartVersion)
	setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { m.CompletionStamp++ })
	assertWhole(t, s, run, marker, 3)
}

// TestListedKeysAreTheLibrarysOwn: a listed key that spells a key of the library's in another way is
// left where it is and reported, by every reader that lists.
func TestListedKeysAreTheLibrarysOwn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	lower := func(prefix, key string) string { return prefix + strings.ToLower(strings.TrimPrefix(key, prefix)) }

	// parse reads one key as its reader does, and returns whether it is taken for the library's.
	marker := func(s *objectStore, key string) bool { return s.parseMarker(key).malformed == nil }
	lock := func(s *objectStore, key string) bool { _, err := s.parseLockKey(key); return err == nil }
	entry := func(s *objectStore, key string) bool {
		_, err := entryVersion(key, s.runEntryPrefix("orderReq", "a/b"))
		return err == nil
	}
	version, parent := ulid.Make(), ulid.Make()
	for name, tc := range map[string]struct {
		parse func(*objectStore, string) bool
		key   func(*objectStore) string
		other map[string]func(s *objectStore, key string) string
	}{
		"marker": {marker, func(s *objectStore) string { return s.archiveDueKey(12345, version) }, map[string]func(*objectStore, string) string{
			"wider":     func(s *objectStore, key string) string { return strings.Replace(key, "due/", "due/0", 1) },
			"narrower":  func(s *objectStore, key string) string { return strings.Replace(key, "due/0", "due/", 1) },
			"lower":     func(s *objectStore, key string) string { return lower(s.archiveDuePrefix(), key) },
			"longer":    func(s *objectStore, key string) string { return key + "/" },
			"no stamp":  func(s *objectStore, key string) string { return s.archiveDuePrefix() + version.String() },
			"deeper":    func(s *objectStore, key string) string { return strings.Replace(key, "due/", "due//", 1) },
			"with sign": func(s *objectStore, key string) string { return strings.Replace(key, "due/0", "due/+", 1) },
		}},
		"stacking lock": {lock, func(s *objectStore) string {
			return s.lockKey(Run{TypeName: "a type", ID: "a/b", Action: "c d", Queue: "q", StartVersion: version})
		}, map[string]func(*objectStore, string) string{
			"lower": func(s *objectStore, key string) string {
				return strings.Replace(key, version.String(), strings.ToLower(version.String()), 1)
			},
			"longer":         func(s *objectStore, key string) string { return key + "/" },
			"escaped lower":  func(s *objectStore, key string) string { return strings.Replace(key, "a%2Fb", "a%2fb", 1) },
			"type unescaped": func(s *objectStore, key string) string { return strings.Replace(key, "a%20type", "a type", 1) },
			"over-escaped":   func(s *objectStore, key string) string { return strings.Replace(key, "c%20d", "%63%20d", 1) },
		}},
		"resource entry": {entry, func(s *objectStore) string { return s.runEntryKey("orderReq", "a/b", "c d", version) }, map[string]func(*objectStore, string) string{
			"lower": func(s *objectStore, key string) string {
				inverted := invertVersion(version).String()
				return strings.Replace(key, inverted, strings.ToLower(inverted), 1)
			},
			"longer":       func(s *objectStore, key string) string { return key + "/" },
			"over-escaped": func(s *objectStore, key string) string { return strings.Replace(key, "c%20d", "%63%20d", 1) },
			"unescaped":    func(s *objectStore, key string) string { return strings.Replace(key, "c%20d", "c d", 1) },
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			key := tc.key(s)
			if !tc.parse(s, key) {
				t.Errorf("%s is the library's and was refused", key)
			}
			for spelled, other := range tc.other {
				if alias := other(s, key); alias == key || tc.parse(s, alias) {
					t.Errorf("%s: %s was taken for the library's", spelled, alias)
				}
			}
		})
	}

	// These are read by their listing, which has to count them as well.
	aliases := []func(key string) string{
		func(key string) string {
			return key[:strings.LastIndex(key, "/")+1] + strings.ToLower(key[strings.LastIndex(key, "/")+1:])
		},
		func(key string) string { return key + "/x" },
		func(key string) string { i := strings.LastIndex(key, "/") + 1; return key[:i] + "x/" + key[i:] },
	}
	for name, tc := range map[string]struct {
		key  func(*objectStore, Run) string
		read func(*objectStore, Run) (found bool, err error)
		// refused is a listing that answers with an error rather than without the key.
		refused bool
	}{
		"cancel": {func(s *objectStore, r Run) string { return s.cancelKey(r.StartVersion) }, func(s *objectStore, _ Run) (bool, error) {
			cancels, err := s.pendingCancellations(ctx)
			return len(cancels) != 0, err
		}, false},
		"signal": {func(s *objectStore, r Run) string { return s.signalKey(r.StartVersion, version.String()) }, func(s *objectStore, r Run) (bool, error) {
			ids, err := s.pendingSignalIDs(ctx, r.StartVersion)
			return len(ids) != 0, err
		}, false},
		"link": {func(s *objectStore, r Run) string { return s.childKey(parent, r.StartVersion) }, func(s *objectStore, _ Run) (bool, error) {
			children, err := s.Children(ctx, parent)
			return len(children) != 0, err
		}, true},
		"completion": {func(s *objectStore, r Run) string { return s.completionKey(parent, r.StartVersion) }, func(s *objectStore, _ Run) (bool, error) {
			children, err := s.Children(ctx, parent)
			return len(children) != 0, err
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, alias := range aliases {
				s, _, reader := newLeaseHarness(t).countedStore("node-a")
				run := startRun(t, s, "live")
				key := alias(tc.key(s, run))
				if err := s.putIfAbsent(ctx, key, nil); err != nil {
					t.Fatal(err)
				}
				if found, err := tc.read(s, run); found || (err != nil) != tc.refused {
					t.Errorf("over %s the reader found it: %t, and answered %v", key, found, err)
				}
				if got := counterValue(t, collect(t, reader), "fsm.object_storage.violations", attrViolation, violationKey); got != 1 {
					t.Errorf("%s was counted %d times, want once", key, got)
				}
				if objectGone(t, s, key) {
					t.Errorf("%s is gone", key)
				}
			}
		})
	}
}

// TestClaimScanLeavesALockSpelledAnotherWay: a lock old enough to be reaped as one no START finished is
// left alone when its key is not one the library writes.
func TestClaimScanLeavesALockSpelledAnotherWay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newLeaseHarness(t).store("node-a", 10*time.Second)
	run := Run{ID: "a/b", Action: "deploy", TypeName: "orderReq", StartVersion: ulid.MustNew(ulid.Timestamp(time.Now().Add(-time.Hour)), nil)}
	body, err := lockBody(run)
	if err != nil {
		t.Fatal(err)
	}
	key := s.lockKey(run)
	alias := strings.Replace(key, "a%2Fb", "a%2fb", 1)
	for _, k := range []string{key, alias} {
		if err := s.putIfAbsent(ctx, k, body); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.scanLocks(ctx, s.locksPrefix()); err != nil {
		t.Fatal(err)
	}
	if !objectGone(t, s, key) || objectGone(t, s, alias) {
		t.Errorf("reaped the stale lock: %t, and the one that is not the library's: %t; want only the first", objectGone(t, s, key), objectGone(t, s, alias))
	}
}

// TestSignalMarkerHoldsItsOwnSignal: a marker whose body is another signal is not read as either.
func TestSignalMarkerHoldsItsOwnSignal(t *testing.T) {
	t.Parallel()
	s := newLeaseHarness(t).store("node-a", time.Minute)
	run := startRun(t, s, "signaled")
	sig := recordTestSignal(t, s, run, "advance")
	body, err := proto.Marshal(sig)
	if err != nil {
		t.Fatal(err)
	}
	other := ulid.Make().String()
	if err := s.putIfAbsent(context.Background(), s.signalKey(run.StartVersion, other), body); err != nil {
		t.Fatal(err)
	}
	if got, err := s.signal(context.Background(), run.StartVersion, other); err == nil {
		t.Errorf("signal %s was read as %s", other, got.GetId())
	}
}

// TestOldestDueIsWhatAPassKnows: the gauge moves only on what a pass can tell. One that ends before it
// has come round to the oldest marker leaves the value there is, one that comes round to it reports
// it, and only a whole round that met nothing reports 0.
func TestOldestDueIsWhatAPassKnows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newLeaseHarness(t)
	h.s3.PageSize = 1
	s, wire, reader := h.countedStore("node-a")
	reported := func() int64 {
		return collect(t, reader)["fsm.archive.oldest_due"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value
	}
	const unset = int64(-1)
	retained := int64(s.cfg.archiveRetention().Seconds())
	// A marker of a run that is still live stays, whatever pass visits it.
	plant := func(overdue int64) string {
		t.Helper()
		run := startRun(t, s, ulid.Make().String())
		key := s.archiveDueKey(time.Now().Unix()-retained-overdue, run.StartVersion)
		if err := s.putIfAbsent(ctx, key, nil); err != nil {
			t.Fatal(err)
		}
		return key
	}
	about := func(want int64) bool { got := reported(); return got >= want && got < want+60 }
	old, young := plant(7200), plant(3600)

	// Out of time from the start, so each pass ends after one page.
	interval := s.cfg.ArchiveInterval
	s.cfg.ArchiveInterval = time.Nanosecond
	s.instruments.archiveOldestDue(ctx, unset)
	s.archivedThrough = old
	s.runArchive(ctx)
	if got := reported(); got != unset {
		t.Errorf("a pass that ended at the younger marker reported %d", got)
	}
	s.archivedThrough = ""
	s.runArchive(ctx)
	if !about(7200) {
		t.Errorf("a pass that ended at the oldest marker reported %d, want its 7200", reported())
	}
	s.cfg.ArchiveInterval = interval

	s.archivedThrough = old
	s.runArchive(ctx)
	if !about(7200) {
		t.Errorf("a pass that came round reported %d, want the older marker's 7200", reported())
	}

	// The first listing goes on from the position and meets the younger marker; the second fails.
	list := "LIST " + s.archiveDuePrefix()
	lists := func() (n int) {
		for _, request := range wire.requests() {
			if request == list {
				n++
			}
		}
		return n
	}
	s.instruments.archiveOldestDue(ctx, unset)
	s.archivedThrough = old
	sent := lists()
	wire.on(list, sent+2, answers(http.StatusForbidden, ""))
	s.runArchive(ctx)
	if got := reported(); got != unset || lists() != sent+2 {
		t.Errorf("a pass that could not list the oldest markers reported %d after %d listings, want none after 2", got, lists()-sent)
	}

	for _, key := range []string{old, young} {
		if err := s.deleteObject(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	s.archivedThrough = old
	s.runArchive(ctx)
	if got := reported(); got != 0 {
		t.Errorf("a whole round that met nothing reported %d, want 0", got)
	}
}

// TestArchiveReportsAContradictionOncePerPass: a run kept because its records contradict each other is
// counted and logged at Error by each pass that meets it, once, and stays in the backlog, also when a
// FINISH that lost has left the run a second marker.
func TestArchiveReportsAContradictionOncePerPass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, _, reader := newLeaseHarness(t).countedStore("node-a")
	logs := &logCapture{}
	s.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelError}))
	run := dueRun(t, s, "due", time.Hour)
	marker := markerOf(t, s, run.StartVersion)
	history, err := s.History(ctx, run.StartVersion)
	if err != nil {
		t.Fatal(err)
	}
	history.LastEvent.State = "other"
	storeHistory(t, s, run.StartVersion, history)
	lost := s.archiveDueKey(s.parseMarker(marker).stamp+1, run.StartVersion)
	if err := s.putIfAbsent(ctx, lost, nil); err != nil {
		t.Fatal(err)
	}

	for pass := int64(1); pass <= 3; pass++ {
		s.runArchive(ctx)
		metrics := collect(t, reader)
		if got := counterValue(t, metrics, "fsm.object_storage.violations", attrViolation, violationRecord); got != pass {
			t.Errorf("after %d passes it was counted %d times", pass, got)
		}
		if got := logs.lines(); len(got) != int(pass) {
			t.Errorf("after %d passes it was logged %d times: %q", pass, len(got), got)
		}
		if got := metrics["fsm.archive.oldest_due"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value; got < 3600 {
			t.Errorf("the backlog is %d s old, want the run's marker in it", got)
		}
	}
	if objectGone(t, s, marker) || isArchived(t, s, run.StartVersion) {
		t.Error("the run was not kept")
	}
}
