package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"

	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

// finding is something an operator has to know of the source.
type finding struct {
	Problem problem `json:"problem"`
	Key     string  `json:"key"`
	Detail  string  `json:"detail"`
}

type problem string

// What stops the migration, until an operator has resolved it.
const (
	unknownKey     problem = "unknown_key"
	unusable       problem = "unusable_record"
	contradicts    problem = "contradiction"
	strayEnd       problem = "another_end_left"
	conflicting    problem = "two_unfinished_runs"
	leased         problem = "unexpired_lease"
	changed        problem = "deleted_while_read"
	keyTooLong     problem = "key_too_long"
	notInventoried problem = "not_as_inventoried"
)

// What does not stop it.
const (
	responseLost   problem = "response_not_on_finish"
	responseNewer  problem = "response_newer_on_finish"
	noCompletion   problem = "no_completion_time"
	noFinishEvent  problem = "finish_event_gone"
	unrecorded     problem = "finish_and_history_gone"
	lockMissing    problem = "lock_missing"
	lockToDelete   problem = "lock_to_delete"
	markerOrphaned problem = "cancel_or_signal_of_no_run"
	excludedStart  problem = "to_be_excluded"
	historyZone    problem = "history_not_under_utc_date"
)

var reportedOnly = []problem{responseLost, responseNewer, noCompletion, noFinishEvent, unrecorded, lockMissing, lockToDelete, markerOrphaned, excludedStart, historyZone}

// stops says whether a finding stops the migration. One nobody has listed does.
func (f finding) stops() bool { return !slices.Contains(reportedOnly, f.Problem) }

// maxKeyBytes is S3's limit on an object key.
const maxKeyBytes = 1024

// source is a format 1 store as it was read.
type source struct {
	prefix string
	now    time.Time

	objects []object
	keys    []string
	parsed  map[string]parsedKey

	mu         sync.Mutex
	runs       map[ulid.ULID]runRecord
	capacities map[string]int32     // of each roster
	unread     map[ulid.ULID]bool   // versions with a manifest or a history that could not be used
	locks      map[string]ulid.ULID // holder, by key
	findings   []finding
}

func (s *source) found(p problem, key, format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.findings = append(s.findings, finding{Problem: p, Key: key, Detail: fmt.Sprintf(format, args...)})
}

// scan reads the store. The error is of a store that could not be read whole, about which nothing else is
// then said; what is wrong with a store that was is in its findings.
func scan(ctx context.Context, b *bucketReader, now time.Time) (*source, error) {
	s := &source{
		prefix: b.prefix,
		now:    now,
		parsed: map[string]parsedKey{},
		runs:   map[ulid.ULID]runRecord{},
		unread: map[ulid.ULID]bool{},
		locks:  map[string]ulid.ULID{},

		capacities: map[string]int32{},
	}
	var err error
	if s.objects, err = b.objects(ctx); err != nil {
		return s, err
	}
	for _, o := range s.objects {
		s.keys = append(s.keys, o.Key)
	}

	if len(s.keys) == 0 {
		return s, fmt.Errorf("nothing is stored under %s in %s: is that the store's prefix?", b.prefix, b.name)
	}

	manifests := map[ulid.ULID]string{}
	histories := map[ulid.ULID][]string{}
	var others []string
	for _, key := range s.keys {
		p, err := parseKey(key)
		if err != nil {
			s.found(unknownKey, key, "%v", err)
		}
		s.parsed[key] = p
		switch p.kind {
		case kindManifest:
			manifests[p.version] = key
		case kindHistory:
			histories[p.version] = append(histories[p.version], key)
		case kindLock, kindRoster:
			others = append(others, key)
		}
	}

	versions := slices.Collect(maps.Keys(manifests))
	for version := range histories {
		if _, ok := manifests[version]; !ok {
			versions = append(versions, version)
		}
	}
	if err := each(ctx, versions, func(ctx context.Context, version ulid.ULID) error {
		manifest, ok := manifests[version]
		if !ok {
			return s.readHistories(ctx, b, version, histories[version], nil)
		}
		return s.readManifest(ctx, b, version, manifest, histories[version])
	}); err != nil {
		return s, err
	}
	if err := each(ctx, others, func(ctx context.Context, key string) error { return s.readOther(ctx, b, key) }); err != nil {
		return s, err
	}

	s.relate()
	slices.SortFunc(s.findings, func(a, b finding) int {
		return cmp.Or(cmp.Compare(a.Problem, b.Problem), cmp.Compare(a.Key, b.Key), cmp.Compare(a.Detail, b.Detail))
	})
	return s, nil
}

// read gets and decodes a record. It answers false for one that cannot be used, which it has reported.
func (s *source) read(ctx context.Context, b *bucketReader, key string, into proto.Message, check func() error) (bool, error) {
	body, err := b.get(ctx, key)
	switch {
	case errors.Is(err, errGone):
		s.found(changed, key, "a process is writing to the store")
		return false, nil
	case err != nil:
		return false, err
	}
	if err = decode(body, into); err == nil {
		err = check()
	}
	if err != nil {
		s.found(unusable, key, "%v", err)
		return false, nil
	}
	return true, nil
}

func (s *source) keep(version ulid.ULID, r runRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs[version] = r
}

// cannotUse notes a version some record of which cannot be used: it is a run, or was, and not a START to exclude.
func (s *source) cannotUse(version ulid.ULID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unread[version] = true
}

func (s *source) readManifest(ctx context.Context, b *bucketReader, version ulid.ULID, key string, histories []string) error {
	var m format1v1.RunManifest
	usable, err := s.read(ctx, b, key, &m, func() error { return checkManifest(s.prefix, version.String(), &m) })
	if err != nil {
		return err
	}
	if !usable {
		s.cannotUse(version)
		return s.readHistories(ctx, b, version, histories, nil)
	}
	r := manifestRecord(version.String(), &m)
	s.keep(version, r)

	if r.class == classFinished && m.GetCompletedAt() == 0 {
		s.found(noCompletion, key, "it does not say when the run ended, which v0.1.x always does")
	}
	if r.class == classUnfinished {
		if expiry := time.UnixMilli(m.GetLeaseExpiry()); m.GetOwnerNode() != "" && expiry.After(s.now) {
			s.found(leased, key, "node %q holds it until %s", m.GetOwnerNode(), expiry.UTC().Format(time.RFC3339))
		}
		for _, h := range histories {
			s.found(contradicts, h, "a history record of a run that has not finished")
		}
		return nil
	}

	finish, err := s.readFinish(ctx, b, key, &m)
	if err != nil {
		return err
	}
	return s.readHistories(ctx, b, version, histories, &ended{manifest: &m, key: key, finish: finish})
}

// ended is a finished run's manifest, and the event that ended it if that is still there.
type ended struct {
	manifest *format1v1.RunManifest
	key      string
	finish   *format1v1.StateEvent
}

func (s *source) readFinish(ctx context.Context, b *bucketReader, manifestKey string, m *format1v1.RunManifest) (*format1v1.StateEvent, error) {
	key := strings.TrimPrefix(string(m.GetEndEventKey()), s.prefix)
	if _, listed := s.parsed[key]; !listed {
		// Beside a live fleet the run may have finished since the listing, so storage is asked.
		switch _, err := b.get(ctx, key); {
		case errors.Is(err, errGone):
			s.found(noFinishEvent, manifestKey, "%s does not exist", m.GetEndEventKey())
			return nil, nil
		case err != nil:
			return nil, err
		}
	}
	var e format1v1.StateEvent
	usable, err := s.read(ctx, b, key, &e, func() error {
		return checkFinish(string(m.GetRunVersion()), resource{m.GetResourceType(), m.GetResourceId(), m.GetAction()}, &e)
	})
	if err != nil || !usable {
		return nil, err
	}
	s.checkEnd(key, m, &e)
	return &e, nil
}

// checkEnd holds the FINISH of an event or a history record to the manifest. v0.1.x puts no response on
// the FINISH of a halted run, whose manifest may have one. A run that succeeded may have a later one on its
// FINISH: v0.1.x went on past a COMPLETE that storage refused, and only that would have put it in the manifest.
func (s *source) checkEnd(key string, m *format1v1.RunManifest, e *format1v1.StateEvent) {
	s.endedAs(m, e)
	halted := m.GetError() != "" || m.GetHaltKind() != format1v1.HaltKind_HALT_KIND_UNSPECIFIED
	switch {
	case !sameEnd(m, e):
		s.found(contradicts, key, "it ends run %s otherwise than the manifest does", m.GetRunVersion())
	case halted && e.Response == nil && m.LatestResponse != nil:
		s.found(responseLost, key, "run %s halted after a response of %d bytes, which only its manifest has", m.GetRunVersion(), len(m.GetLatestResponse()))
	case e.Response == nil && m.LatestResponse != nil:
		s.found(contradicts, key, "run %s succeeded, and only its manifest has the response", m.GetRunVersion())
	case (e.Response == nil) != (m.LatestResponse == nil) || string(e.GetResponse()) != string(m.GetLatestResponse()):
		s.found(responseNewer, key, "run %s ended with a response its manifest does not have", m.GetRunVersion())
	}
}

// endedAs notes how a finished run ended, which its converted manifest has to say.
func (s *source) endedAs(m *format1v1.RunManifest, e *format1v1.StateEvent) {
	version := ulid.MustParse(string(m.GetRunVersion())) // checkManifest has parsed it
	s.mu.Lock()
	defer s.mu.Unlock()
	run := s.runs[version]
	run.finalState, run.response = e.GetState(), digestOf(e.Response)
	s.runs[version] = run
}

// readHistories reads a run's history record, of which there may be one under each of two dates: nodes in
// different time zones file it differently.
func (s *source) readHistories(ctx context.Context, b *bucketReader, version ulid.ULID, histories []string, of *ended) error {
	if of != nil && of.finish == nil && len(histories) == 0 {
		s.found(unrecorded, of.key, "nothing but the manifest tells how the run ended")
		if err := s.checkLeft(ctx, b, version, of.manifest); err != nil {
			return err
		}
	}

	var first *format1v1.HistoryEvent
	for _, key := range histories {
		if date := s.parsed[key].date; date != historyDates(version)[0] {
			s.found(historyZone, key, "format 2 looks under the UTC date, where a conversion copies it")
		}
		var h format1v1.HistoryEvent
		usable, err := s.read(ctx, b, key, &h, func() error { return checkHistory(s.prefix, version.String(), &h) })
		if err != nil {
			return err
		}
		if !usable {
			s.cannotUse(version)
			continue
		}
		switch {
		case first == nil:
			first = &h
		case !proto.Equal(first, &h):
			s.found(contradicts, key, "run %s has two history records that differ", version)
		}
		if of == nil {
			continue
		}
		switch {
		case !proto.Equal(h.GetActiveEvent(), started(of.manifest)):
			s.found(contradicts, key, "it disagrees with the manifest on how run %s was started, or which event ended it", version)
		case of.finish != nil && !proto.Equal(h.GetLastEvent(), of.finish):
			s.found(contradicts, key, "it does not hold the event that ended run %s", version)
		case of.finish == nil:
			s.checkEnd(key, of.manifest, h.GetLastEvent())
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, known := s.runs[version]; !known && first != nil && !s.unread[version] {
		s.runs[version] = historyRecord(version.String(), first)
	}
	return nil
}

// checkLeft goes over the events of a finished run that lost its FINISH and its history. Format 2 rebuilds the
// history from the manifest, and does not while another FINISH is there, or the CANCEL of another outcome: it
// cannot tell whose is right, and would keep the run unarchived for good.
func (s *source) checkLeft(ctx context.Context, b *bucketReader, version ulid.ULID, m *format1v1.RunManifest) error {
	for _, key := range s.keys {
		if p := s.parsed[key]; p.kind != kindEvent || p.version != version {
			continue
		}
		var e format1v1.StateEvent
		usable, err := s.read(ctx, b, key, &e, func() error { return nil })
		if err != nil {
			return err
		}
		finish, cancel := e.GetType() == format1v1.EventType_EVENT_TYPE_FINISH, e.GetType() == format1v1.EventType_EVENT_TYPE_CANCEL
		if usable && (finish || cancel && !sameEnd(m, &e)) {
			s.found(strayEnd, key, "run %s lost the event that ended it and its history, and this one tells an end too", version)
		}
	}
	return nil
}

// readOther reads a lock or a roster.
func (s *source) readOther(ctx context.Context, b *bucketReader, key string) error {
	p := s.parsed[key]
	if p.kind == kindRoster {
		var q format1v1.QueueFile
		_, err := s.read(ctx, b, key, &q, func() error { return nil })
		s.mu.Lock()
		defer s.mu.Unlock()
		s.capacities[key] = q.GetCapacity()
		return err
	}

	body, err := b.get(ctx, key)
	switch {
	case errors.Is(err, errGone):
		s.found(changed, key, "a process is writing to the store")
		return nil
	case err != nil:
		return err
	}
	holder, err := canonicalVersion(string(body))
	if err == nil && p.version != (ulid.ULID{}) && p.version != holder {
		err = fmt.Errorf("its key names %s and its body %s", p.version, holder)
	}
	if err != nil {
		s.found(unusable, key, "%v", err)
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.locks[key] = holder
	return nil
}

// relate holds the records to each other, once all have been read. Nothing is read after it.
func (s *source) relate() {
	s.relateLocks()
	s.relateVersions()
	for _, r := range s.runs {
		if n := len(s.prefix) + len(r.entryKey()); n > maxKeyBytes {
			s.found(keyTooLong, r.entryKey(), "run %s needs this entry, %d bytes with the prefix, and storage's limit is %d", r.version, n, maxKeyBytes)
		}
	}
}

func (s *source) relateLocks() {
	unfinished := map[string][]runRecord{} // by the lock each has to hold
	for _, r := range s.runs {
		if r.class == classUnfinished {
			unfinished[r.lockKey()] = append(unfinished[r.lockKey()], r)
		}
	}
	for key, runs := range unfinished {
		holder, held := s.locks[key]
		switch {
		case len(runs) > 1:
			slices.SortFunc(runs, func(a, b runRecord) int { return cmp.Compare(a.version, b.version) })
			var about []string
			for _, r := range runs {
				about = append(about, r.about)
			}
			by := "nobody"
			if held {
				by = holder.String()
			}
			s.found(conflicting, key, "held by %s. %s", by, strings.Join(about, "; "))
		case held && holder.String() != runs[0].version, !held && s.parsed[key].kind == "":
			s.found(lockMissing, key, "run %s has not finished and holds no lock", runs[0].version)
		}
	}
	for key, holder := range s.locks {
		r, known := s.runs[holder]
		at := s.parsed[key]
		switch {
		case s.unread[holder]:
			// Reported, and to be resolved first.
		case known && r.resource != at.resource:
			s.found(contradicts, key, "it names run %s, which is of %s", holder, r.path())
		case known && r.class == classUnfinished && r.lockKey() != key:
			s.found(contradicts, key, "it names run %s, whose lock is %s", holder, r.lockKey())
		case !known || r.class != classUnfinished:
			s.found(lockToDelete, key, "it names run %s, which is not running", holder)
		}
	}
}

// relateVersions goes over what names a run: its events, links, lock, cancel and signals. A version named
// by an event, a link or a lock, and with no record of a run, is one to exclude.
func (s *source) relateVersions() {
	excluded := map[ulid.ULID]string{}
	names := func(version ulid.ULID, key string) {
		if _, known := s.runs[version]; !known && !s.unread[version] && excluded[version] == "" {
			excluded[version] = key
		}
	}
	for key, holder := range s.locks {
		names(holder, key)
	}
	for _, key := range s.keys {
		p := s.parsed[key]
		r, known := s.runs[p.version]
		switch p.kind {
		case kindEvent:
			if known && (r.ID != p.ID || r.Action != p.Action) {
				s.found(contradicts, key, "run %s is of %s", p.version, r.path())
			}
			names(p.version, key)
		case kindLink:
			if known && r.parent != p.parent.String() {
				s.found(contradicts, key, "run %s names the parent %q", p.version, r.parent)
			}
			names(p.version, key)
		}
	}
	for version, key := range excluded {
		s.runs[version] = runRecord{version: version.String(), class: classExcluded}
		s.found(excludedStart, key, "run %s left this and no record. It may have run, if its history has expired", version)
	}
	for _, key := range s.keys {
		p := s.parsed[key]
		if _, known := s.runs[p.version]; !known && !s.unread[p.version] && (p.kind == kindCancel || p.kind == kindSignal) {
			s.found(markerOrphaned, key, "nothing else is stored of run %s", p.version)
		}
	}
}
