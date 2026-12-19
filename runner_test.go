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
	ctx               context.Context
	stopAcceptingFunc context.CancelFunc
}

func (s waitingStore) waitContext() context.Context { return s.ctx }
func (s waitingStore) stopAccepting()               { s.stopAcceptingFunc() }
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
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := waitingStore{ctx: ctx, stopAcceptingFunc: cancel}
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
