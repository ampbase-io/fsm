package fsm

import (
	"context"
	"errors"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
)

// archiveNow has the backend archive a finished run at once. An object run has to be past its
// retention first.
func archiveNow(t *testing.T, m *Manager, version ulid.ULID) {
	t.Helper()
	switch s := m.store.(type) {
	case *objectStore:
		ageRun(t, s, version, pastRetention)
		s.runArchive(context.Background())
	case *boltStore:
		s.archiveCh <- struct{}{}
		eventually(t, 10*time.Second, func() bool {
			var left int
			s.db.View(func(tx *bbolt.Tx) error {
				left = tx.Bucket(archiveBucket).Stats().KeyN
				return nil
			})
			return left == 0
		}, "the run was not archived")
	default:
		t.Fatalf("no way to archive on %T", s)
	}
}

// TestRunResultIsTheLastResponse verifies a run's result is the last response a transition recorded,
// however the run ended, and that archiving the run changes neither it nor its history.
func TestRunResultIsTheLastResponse(t *testing.T) { runBackends(t, testRunResultIsTheLastResponse) }

func testRunResultIsTheLastResponse(t *testing.T, b *backend) {
	const first, second = `{"Status":"first"}`, `{"Status":"second"}`
	type body = func(ctx context.Context) (*Response[orderResp], error)

	responds := func(status string) body {
		return func(context.Context) (*Response[orderResp], error) {
			return NewResponse(&orderResp{Status: status}), nil
		}
	}
	halts := func(resp *Response[orderResp], err error) body {
		return func(context.Context) (*Response[orderResp], error) { return resp, err }
	}
	boom := errors.New("boom")

	for _, tc := range []struct {
		name          string
		first, second body
		cancel        bool
		halted        bool
		want          []byte
	}{
		{name: "succeeded", first: responds("first"), second: responds("second"), want: []byte(second)},
		{name: "aborted", first: responds("first"), second: halts(nil, Abort(boom)), halted: true, want: []byte(first)},
		{name: "unrecoverable", first: responds("first"), second: halts(nil, NewUnrecoverableUserError(boom)), halted: true, want: []byte(first)},
		{
			name:  "aborted, with a response beside the error",
			first: responds("first"), second: halts(NewResponse(&orderResp{Status: "second"}), Abort(boom)),
			halted: true, want: []byte(first),
		},
		{
			name:  "canceled",
			first: responds("first"),
			second: func(ctx context.Context) (*Response[orderResp], error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			cancel: true, halted: true, want: []byte(first),
		},
		{name: "aborted, after no response", first: halts(nil, nil), second: halts(nil, Abort(boom)), halted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			// Every subtest shares the backend, and BoltDB admits one manager at a time.
			m, stop := b.newManager(nil)
			defer stop()

			entered := make(chan struct{}, 1)
			start, _, err := m.Register[orderReq, orderResp]("result").
				Start("one", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					return tc.first(ctx)
				}).
				To("two", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
					select {
					case entered <- struct{}{}:
					default:
					}
					return tc.second(ctx)
				}).
				End("done").
				Build(ctx)
			if err != nil {
				t.Fatalf("failed to build FSM: %v", err)
			}
			version, err := start(ctx, "result-1", NewRequest(&orderReq{}, &orderResp{}))
			if err != nil {
				t.Fatalf("failed to start FSM: %v", err)
			}
			if tc.cancel {
				<-entered
				if err := m.Cancel(ctx, version, "stop"); err != nil {
					t.Fatalf("Cancel: %v", err)
				}
			}
			if err := m.Wait(ctx, version); (err != nil) != tc.halted {
				t.Fatalf("Wait = %v, want a halt: %t", err, tc.halted)
			}
			eventually(t, 5*time.Second, func() bool { _, running := m.executing(version); return !running },
				"the finished run's goroutine did not return")

			check := func(when string) {
				t.Helper()
				if result, err := m.RunResult(ctx, version); err != nil || !sameResponse(result, tc.want) {
					t.Errorf("%s RunResult = %q, %v; want %q", when, result, err, tc.want)
				}
				he, err := m.History(ctx, version)
				if err != nil {
					t.Fatalf("%s History: %v", when, err)
				}
				if got := he.GetLastEvent().GetResponse(); !sameResponse(got, tc.want) {
					t.Errorf("%s History's FINISH response = %q, want %q", when, got, tc.want)
				}
				admin := &adminServer{m: m}
				resp, err := admin.Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: version.String()}))
				if err != nil {
					t.Fatalf("%s the RPC Wait: %v", when, err)
				}
				if got := resp.Msg.GetResult(); string(got) != string(tc.want) {
					t.Errorf("%s the RPC Wait's result = %q, want %q", when, got, tc.want)
				}
				if halted := resp.Msg.GetError() != ""; halted != tc.halted {
					t.Errorf("%s the RPC Wait's error = %q, want one: %t", when, resp.Msg.GetError(), tc.halted)
				}
			}
			check("before archival,")
			archiveNow(t, m, version)
			check("after archival,")
		})
	}
}

// TestRunResultOfAReusedRequest verifies a run that records no response has none, though the request
// it was started with had carried an earlier run's.
func TestRunResultOfAReusedRequest(t *testing.T) { runBackends(t, testRunResultOfAReusedRequest) }

func testRunResultOfAReusedRequest(t *testing.T, b *backend) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	m, _ := b.newManager(nil)

	boom := Abort(errors.New("boom"))
	start, _, err := m.Register[orderReq, orderResp]("reused").
		Start("one", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			switch req.Run().ID {
			case "responds":
				return NewResponse(&orderResp{Status: "ok"}), nil
			case "halts":
				return nil, boom
			}
			return nil, nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	request := NewRequest(&orderReq{}, &orderResp{})
	for _, tc := range []struct {
		id      string
		outcome error
		want    []byte
	}{
		{id: "responds", want: []byte(`{"Status":"ok"}`)},
		{id: "halts", outcome: boom},
		{id: "says nothing"},
	} {
		version, err := start(ctx, tc.id, request)
		if err != nil {
			t.Fatalf("failed to start %q: %v", tc.id, err)
		}
		if err := m.Wait(ctx, version); !errors.Is(err, tc.outcome) {
			t.Fatalf("Wait for %q = %v, want %v", tc.id, err, tc.outcome)
		}
		// The next start writes to the request this run's goroutine reads.
		eventually(t, 5*time.Second, func() bool { _, running := m.executing(version); return !running },
			"the finished run's goroutine did not return")
		if result, err := m.RunResult(ctx, version); err != nil || !sameResponse(result, tc.want) {
			t.Errorf("RunResult of %q = %q, %v; want %q", tc.id, result, err, tc.want)
		}
	}
}
