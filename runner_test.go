package fsm

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
)

type waitingStore struct {
	Store
	closed chan struct{}
}

func (s waitingStore) admissionClosed() <-chan struct{} { return s.closed }
func (s waitingStore) stopAccepting()                   { close(s.closed) }

func (waitingStore) WaitRun(ctx context.Context, _ ulid.ULID) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestShutdownInterruptsWait(t *testing.T) {
	for name, opts := range map[string]startOptions{
		"delay":      {until: time.Now().Add(time.Hour)},
		"dependency": {runAfter: ulid.Make()},
	} {
		t.Run(name, func(t *testing.T) {
			s := waitingStore{closed: make(chan struct{})}
			m := &Manager{store: s, logger: slog.Default()}
			r := runnerFromOpts(&opts, m)
			ack := make(chan struct{})
			accepted := make(chan bool, 1)
			go func() {
				accepted <- r.Run(t.Context(), m.logger, ack, func() { t.Error("ran during shutdown") })
			}()
			<-ack
			s.stopAccepting()
			select {
			case ran := <-accepted:
				if ran {
					t.Fatal("reported a skipped run as accepted")
				}
			case <-time.After(time.Second):
				t.Fatal("shutdown did not interrupt wait")
			}
		})
	}
}
