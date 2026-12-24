package fsm

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestReview121DeadlineBeforeCallback(t *testing.T) {
	for name, late := range map[string]bool{"on-time": false, "late": true} {
		t.Run(name, func(t *testing.T) {
			h := newNodeHarness(t)
			s := h.self
			run := startRun(t, s, "deadline")
			if !s.beginExecution(run.token) {
				t.Fatal("begin")
			}
			defer s.endExecution(run.token)
			reg := s.currentRegistration()
			fired, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			// Model a timer goroutine that is runnable but has not entered invalidate.
			s.leaseMu.Lock()
			reg.lapse.Stop()
			reg.lapse = time.AfterFunc(time.Until(reg.until), func() {
				close(fired)
				<-release
				s.lapse(reg)
				close(done)
			})
			s.leaseMu.Unlock()
			h.next(putSelf, func(req *http.Request, send sender) (*http.Response, error) {
				resp, err := send(req)
				if late {
					// Make the previous deadline fall while the renewal reply is in flight.
					s.extendRegistration(time.Now())
					<-fired
				}
				return resp, err
			})
			s.maintain(context.Background())
			close(release)
			if late {
				<-done
			}
			if got := s.holds(run.token); got == late {
				t.Errorf("late=%v: original acquisition still held=%v, slot=%v", late, got, slot(s, run.StartVersion))
			}
		})
	}
}

func TestReview121ShortLease(t *testing.T) {
	s := &objectStore{cfg: &ObjectStorageConfig{LeaseTimeout: 2 * time.Nanosecond}}
	if got := s.cfg.heartbeatPeriod(); got <= 0 {
		t.Fatalf("default heartbeat %v would panic in time.NewTicker", got)
	}
}
