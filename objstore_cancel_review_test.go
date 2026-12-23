package fsm

import (
	"context"
	"errors"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"github.com/oklog/ulid/v2"
)

func TestReview111CancelParent(t *testing.T) {
	for _, mode := range []string{"unchanged", "replaced", "cleared"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			s := newLeaseHarness(t).store("node-a", time.Minute)
			parent, other := ulid.Make(), ulid.Make()
			run := startChild(t, s, "child", parent)
			v := run.StartVersion
			if mode != "unchanged" {
				setManifest(t, s, v, func(m *fsmv1.RunManifest) {
					m.Parent = nil
					if mode == "replaced" {
						m.Parent = versionBytes(other)
					}
				})
			}
			err := s.cancelOwnedRun(ctx, run.token, errors.New("stop"))
			if mode == "unchanged" && err != nil {
				t.Fatal(err)
			}
			if manifestTerminal(mustManifest(t, s, v)) {
				ageRun(t, s, v, pastRetention)
				s.runArchive(ctx)
			}
			children, err := s.Children(ctx, other)
			if err != nil {
				t.Fatal(err)
			}
			if len(children) != 0 {
				t.Errorf("unrelated parent now has children %v", children)
			}
			if archived := isArchived(t, s, v); archived != (mode == "unchanged") {
				t.Errorf("archived=%v after %s parent", archived, mode)
			}
		})
	}
}
