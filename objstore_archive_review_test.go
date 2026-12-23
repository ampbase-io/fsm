package fsm

import (
	"context"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/oklog/ulid/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"
)

func TestReview111MarkerAlias(t *testing.T) {
	ctx := context.Background()
	s := newLeaseHarness(t).store("node-a", time.Minute)
	run := startRun(t, s, "fresh")
	finishRun(t, s, run)
	m := mustManifest(t, s, run.StartVersion)
	key := s.archiveDuePrefix() + "0" + markerOf(t, s, run.StartVersion)[len(s.archiveDuePrefix()):]
	if err := s.putIdempotent(ctx, key, nil); err != nil {
		t.Fatal(err)
	}
	s.runArchive(ctx)
	if isArchived(t, s, run.StartVersion) {
		t.Errorf("fresh run compacted before retention via %s; event count now %d", key, len(listed(t, s, s.eventPrefix(m.GetResourceId(), m.GetAction(), run.StartVersion))))
	}
}

func TestReview111ContradictoryHistory(t *testing.T) {
	for _, what := range []string{"start", "resource", "parent"} {
		t.Run(what, func(t *testing.T) {
			ctx := context.Background()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			run := dueRun(t, s, "due", time.Hour)
			v := run.StartVersion
			history, err := s.History(ctx, v)
			if err != nil {
				t.Fatal(err)
			}
			switch what {
			case "start":
				history.ActiveEvent.StartEvent = []byte(s.eventKey("other", "deploy", ulid.Make(), ulid.Make()))
			case "resource":
				history.ActiveEvent.Resource = nil
			case "parent":
				history.ActiveEvent.Options.Parent = versionBytes(ulid.Make())
			}
			key := s.historyKey(historyDate(v), v)
			_, etag, err := s.getObject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			b, err := proto.Marshal(history)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.putIfMatch(ctx, key, b, etag); err != nil {
				t.Fatal(err)
			}
			result, err := visit(s, markerOf(t, s, v))
			if result != archiveFailed || err == nil {
				t.Errorf("disagreement on %s: result=%s err=%v events left=%d", what, result, err, len(listed(t, s, s.eventPrefix(run.ID, run.Action, v))))
			}
		})
	}
}

func TestReview111WrongParent(t *testing.T) {
	s := newLeaseHarness(t).store("node-a", time.Minute)
	run := dueRun(t, s, "due", time.Hour)
	foreign := ulid.Make()
	setManifest(t, s, run.StartVersion, func(m *fsmv1.RunManifest) { m.Parent = versionBytes(foreign) })
	result, err := visit(s, markerOf(t, s, run.StartVersion))
	_, _, getErr := s.getObject(context.Background(), s.completionKey(foreign, run.StartVersion))
	if getErr == nil {
		t.Errorf("result=%s err=%v wrote permanent completion under unrelated parent", result, err)
	}
}

func TestReview111OldestDueAfterWrap(t *testing.T) {
	ctx := context.Background()
	h := newLeaseHarness(t)
	h.s3.PageSize = 1
	s := h.store("node-a", time.Minute)
	reader := sdkmetric.NewManualReader()
	inst, err := newInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("fsm"))
	if err != nil {
		t.Fatal(err)
	}
	s.instruments = inst
	first := dueRun(t, s, "first", time.Hour)
	cutoff := time.Now().Add(-s.cfg.archiveRetention()).Unix()
	live := startRun(t, s, "still-active")
	blocked := s.archiveDueKey(cutoff-3600, live.StartVersion)
	if err := s.putIfAbsent(ctx, blocked, nil); err != nil {
		t.Fatal(err)
	}
	pass := &archivePass{cutoff: cutoff, deadline: time.Now().Add(time.Minute), left: 1, results: map[archiveResult]int{}}
	done, err := s.visitMarkers(ctx, pass, "", s.archiveDueKey(cutoff, lastVersion))
	if done || err != nil || !isArchived(t, s, first.StartVersion) {
		t.Fatalf("first page: done=%v err=%v", done, err)
	}
	s.runArchive(ctx)
	if left := listed(t, s, s.archiveDuePrefix()); len(left) != 1 || left[0] != blocked {
		t.Fatalf("remaining markers %v", left)
	}
	got := collect(t, reader)["fsm.archive.oldest_due"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value
	if got < 3600 {
		t.Errorf("oldest_due=%d, one marker still overdue by at least 3600 seconds", got)
	}
}
