package main

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	format1v1 "github.com/ampbase-io/fsm/gen/fsm/format1/v1"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// class is what becomes of a run version.
type class string

const (
	classUnfinished class = "unfinished"
	classFinished   class = "finished"
	classArchived   class = "archived" // a history record and no manifest
	classExcluded   class = "excluded" // objects of a START and no record of a run
)

// runRecord is what is kept of a run once its records have been read.
type runRecord struct {
	version string
	class   class
	resource
	parent    string
	queue     string
	exclusive bool

	// Of a manifest only: its fencing token, its completion time, a digest of what a conversion leaves alone, and
	// how it ended, by the event that ended it if that is left.
	leaseEpoch, completedAt    int64
	kept, finalState, response string

	// about is for whoever has to choose between two runs.
	about string
}

func (r runRecord) stacks() bool { return r.queue != "" && !r.exclusive }

// maxLeaseEpoch is the last fencing token storage format 2 lets a manifest have, and none can be claimed at.
const maxLeaseEpoch = math.MaxInt64 - 1

// decode reads a record strictly: an empty body parses as a record with nothing in it, and a field v0.1.x
// does not define is evidence that something else wrote it.
func decode(body []byte, into proto.Message) error {
	if len(body) == 0 {
		return errors.New("the object is empty")
	}
	if err := proto.Unmarshal(body, into); err != nil {
		return err
	}
	if hasUnknown(into.ProtoReflect()) {
		return errors.New("it has a field v0.1.x does not define")
	}
	return nil
}

func hasUnknown(m protoreflect.Message) bool {
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsMap(), field.Kind() != protoreflect.MessageKind:
		case field.IsList():
			for i := range value.List().Len() {
				found = found || hasUnknown(value.List().Get(i).Message())
			}
		default:
			found = hasUnknown(value.Message())
		}
		return !found
	})
	return found
}

// checkManifest is what is wrong with a manifest on its own, whatever else is stored of the run.
func checkManifest(prefix, version string, m *format1v1.RunManifest) error {
	terminal := m.GetStatus() == format1v1.RunState_RUN_STATE_COMPLETE
	switch status := m.GetStatus(); {
	case string(m.GetRunVersion()) != version:
		return fmt.Errorf("it names run %q", m.GetRunVersion())
	case !terminal && status != format1v1.RunState_RUN_STATE_PENDING && status != format1v1.RunState_RUN_STATE_RUNNING:
		return fmt.Errorf("it is in state %s, which v0.1.x never writes", status)
	case terminal == (len(m.GetEndEventKey()) == 0):
		return fmt.Errorf("it is in state %s and its end event is %q", status, m.GetEndEventKey())
	case terminal && !bytes.Equal(m.GetEndEventKey(), m.GetLatestEventKey()):
		return fmt.Errorf("it ended with %q and its last event is %q", m.GetEndEventKey(), m.GetLatestEventKey())
	case m.GetLeaseEpoch() < 0 || m.GetLeaseEpoch() >= maxLeaseEpoch:
		return fmt.Errorf("no claim can follow its fencing token, %d", m.GetLeaseEpoch())
	case m.GetCompletedAt() < 0:
		return fmt.Errorf("it was completed at %d", m.GetCompletedAt())
	}
	if err := checkVersions(m.GetParent(), m.GetRunAfter()); err != nil {
		return err
	}
	run := resource{m.GetResourceType(), m.GetResourceId(), m.GetAction()}
	keys := [][]byte{m.GetStartEventKey(), m.GetLatestEventKey()}
	return checkEventKeys(prefix, version, run, keys)
}

// checkVersions refuses a named run, a parent or a dependency, that is no version.
func checkVersions(named ...[]byte) error {
	for _, v := range named {
		if len(v) == 0 {
			continue
		}
		if _, err := canonicalVersion(string(v)); err != nil {
			return fmt.Errorf("it names the run %q: %w", v, err)
		}
	}
	return nil
}

// checkEventKeys refuses events that are not of the run, under this prefix. Records hold whole keys, so
// a store copied to another prefix fails here.
func checkEventKeys(prefix, version string, of resource, keys [][]byte) error {
	for _, full := range keys {
		key, ours := strings.CutPrefix(string(full), prefix)
		p, err := parseKey(key)
		if !ours || err != nil || p.kind != kindEvent || p.version.String() != version || p.ID != of.ID || p.Action != of.Action {
			return fmt.Errorf("its event key %q is not one of the run's under %s", full, prefix)
		}
	}
	return nil
}

// ends is what of an outcome a manifest and an event both record.
type ends interface {
	GetError() string
	GetHaltKind() format1v1.HaltKind
	GetErrorState() string
}

func sameEnd(a, b ends) bool {
	return a.GetError() == b.GetError() && a.GetHaltKind() == b.GetHaltKind() && a.GetErrorState() == b.GetErrorState()
}

// checkHistory is what is wrong with a history record on its own.
func checkHistory(prefix, version string, h *format1v1.HistoryEvent) error {
	active := h.GetActiveEvent()
	if string(active.GetStartVersion()) != version {
		return fmt.Errorf("it is of run %q", active.GetStartVersion())
	}
	run := resource{h.GetLastEvent().GetResourceType(), active.GetResourceId(), active.GetAction()}
	if err := checkFinish(version, run, h.GetLastEvent()); err != nil {
		return err
	}
	if err := checkVersions(active.GetOptions().GetParent(), active.GetOptions().GetRunAfter()); err != nil {
		return err
	}
	return checkEventKeys(prefix, version, run, [][]byte{active.GetStartEvent(), active.GetEndEvent()})
}

// checkFinish refuses an event that is not the run's FINISH.
func checkFinish(version string, of resource, e *format1v1.StateEvent) error {
	switch {
	case e.GetType() != format1v1.EventType_EVENT_TYPE_FINISH:
		return fmt.Errorf("the event that ended it is of type %s", e.GetType())
	case string(e.GetRunVersion()) != version || of != resource{e.GetResourceType(), e.GetId(), e.GetAction()}:
		return errors.New("the event that ended it is another run's")
	}
	return nil
}

// started is the part of a history record a finish writes from the manifest.
func started(m *format1v1.RunManifest) *format1v1.ActiveEvent {
	return &format1v1.ActiveEvent{
		StartEvent:   m.GetStartEventKey(),
		StartVersion: m.GetRunVersion(),
		EndEvent:     m.GetEndEventKey(),
		Action:       m.GetAction(),
		ResourceId:   m.GetResourceId(),
		Resource:     m.GetResource(),
		Transitions:  m.GetTransitions(),
		Options: &format1v1.EventOptions{
			DelayUntil: m.GetDelayUntil(),
			RunAfter:   m.GetRunAfter(),
			Queue:      m.GetQueue(),
			Exclusive:  m.GetExclusive(),
			Parent:     m.GetParent(),
		},
		TraceContext: m.GetTraceContext(),
	}
}

func manifestRecord(version string, m *format1v1.RunManifest) runRecord {
	r := runRecord{
		version:   version,
		class:     classUnfinished,
		resource:  resource{m.GetResourceType(), m.GetResourceId(), m.GetAction()},
		parent:    string(m.GetParent()),
		queue:     m.GetQueue(),
		exclusive: m.GetExclusive(),

		leaseEpoch:  m.GetLeaseEpoch(),
		completedAt: m.GetCompletedAt(),
		kept:        keptOf(m),
		response:    digestOf(m.LatestResponse),
	}
	if m.GetStatus() == format1v1.RunState_RUN_STATE_COMPLETE {
		r.class = classFinished
	}

	done := "none"
	if states := m.GetCompletedStates(); len(states) > 0 {
		done = states[len(states)-1]
	}
	r.about = fmt.Sprintf("run %s: %s, last completed transition %s, owner %q, fencing token %d, created %s, updated %s", version,
		m.GetStatus(), done, m.GetOwnerNode(), m.GetLeaseEpoch(), clock(m.GetCreatedAt()), clock(m.GetUpdatedAt()))
	return r
}

func clock(seconds int64) string { return time.Unix(seconds, 0).UTC().Format(time.RFC3339) }

func historyRecord(version string, h *format1v1.HistoryEvent) runRecord {
	active := h.GetActiveEvent()
	return runRecord{
		version:   version,
		class:     classArchived,
		resource:  resource{h.GetLastEvent().GetResourceType(), active.GetResourceId(), active.GetAction()},
		parent:    string(active.GetOptions().GetParent()),
		queue:     active.GetOptions().GetQueue(),
		exclusive: active.GetOptions().GetExclusive(),
	}
}
