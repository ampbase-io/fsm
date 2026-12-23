package fsm

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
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

// expireHistory has the backend forget an archived run's history record.
func expireHistory(t *testing.T, m *Manager, version ulid.ULID) {
	t.Helper()
	date := ulid.Time(version.Time()).Format(time.DateOnly)
	switch s := m.store.(type) {
	case *objectStore:
		if err := s.deleteObject(context.Background(), s.historyKey(date, version)); err != nil {
			t.Fatal(err)
		}
	case *boltStore:
		if err := s.history.Update(func(tx *bbolt.Tx) error {
			return tx.Bucket(bytes.Join([][]byte{historyBucket, []byte(date)}, keySeparator)).Delete([]byte(version.String()))
		}); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("no history to expire on %T", s)
	}
}

// TestRunResultNotFound verifies a run whose result nothing can tell any more is told apart from one
// that recorded none, and from one still going.
func TestRunResultNotFound(t *testing.T) { runBackends(t, testRunResultNotFound) }

func testRunResultNotFound(t *testing.T, b *backend) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	m, _ := b.newManager(nil)

	entered, release := make(chan struct{}, 1), make(chan struct{})
	start, _, err := m.Register[orderReq, orderResp]("forgotten").
		Start("one", func(ctx context.Context, _ *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil, ctx.Err()
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	version, err := start(ctx, "forgotten-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}

	recordedNone := func(when string) {
		t.Helper()
		if result, err := m.RunResult(ctx, version); err != nil || result != nil {
			t.Errorf("RunResult of a run %s = %q, %v; want none and no error", when, result, err)
		}
	}
	<-entered
	recordedNone("still going")
	close(release)
	if err := m.Wait(ctx, version); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	eventually(t, 5*time.Second, func() bool { _, running := m.executing(version); return !running },
		"the finished run's goroutine did not return")
	recordedNone("that finished")
	archiveNow(t, m, version)
	recordedNone("that was archived")

	expireHistory(t, m, version)
	if result, err := m.RunResult(ctx, version); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("RunResult of a run whose history has expired = %q, %v; want %v", result, err, ErrFsmNotFound)
	}
	if result, err := m.RunResult(ctx, ulid.Make()); !errors.Is(err, ErrFsmNotFound) {
		t.Errorf("RunResult of a run that never was = %q, %v; want %v", result, err, ErrFsmNotFound)
	}
}

// TestRunResultBeforeTheFinish verifies a BoltDB run whose FINISH is still to be written is not reported
// unknown, neither canceled before it began, when its waiters are released first, nor with no row.
func TestRunResultBeforeTheFinish(t *testing.T) {
	ctx := context.Background()
	m := newTestManager(t)
	s := m.store.(*boltStore)

	run := Run{ID: "canceled", StartVersion: ulid.Make(), Action: "deploy", TypeName: "orderReq"}
	if _, err := s.Start(ctx, run, &fsmv1.StateEvent{
		Type: fsmv1.EventType_EVENT_TYPE_START, Id: run.ID, ResourceType: run.TypeName, Action: run.Action,
	}, &startRecord{Resource: []byte("{}"), Transitions: []string{"one", "done"}}); err != nil {
		t.Fatal(err)
	}
	cause := &CancelError{Reason: "stop"}
	if _, err := s.takePending(run.StartVersion, RunErr{Err: halt(cause), State: cancelBeforeExecState}); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitRun(ctx, run.StartVersion); !isHalt(err) {
		t.Fatalf("WaitRun = %v, want the cancel", err)
	}
	if result, err := s.RunResult(ctx, run.StartVersion); err != nil || result != nil {
		t.Errorf("RunResult = %q, %v; want none and no error", result, err)
	}
	admin := &adminServer{m: &Manager{logger: s.logger, store: s}}
	switch resp, err := admin.Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: run.StartVersion.String()})); {
	case err != nil:
		t.Errorf("the RPC Wait: %v", err)
	case resp.Msg.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_CANCELED || resp.Msg.GetErrorState() != cancelBeforeExecState:
		t.Errorf("the RPC Wait = %v, want the cancel and its state", resp.Msg)
	}

	// Nor does another run's entry that cannot be read hide it, though it leaves an unknown run unsettled.
	for damage, value := range map[string]string{"no message": "\xff", "no version": ""} {
		if err := s.db.Update(func(tx *bbolt.Tx) error {
			return tx.Bucket(activeBucket).Put([]byte("a"), []byte(value))
		}); err != nil {
			t.Fatal(err)
		}
		if result, err := s.RunResult(ctx, run.StartVersion); err != nil || result != nil {
			t.Errorf("beside an entry with %s RunResult = %q, %v; want none and no error", damage, result, err)
		}
		if result, err := s.RunResult(ctx, ulid.Make()); err == nil || errors.Is(err, ErrFsmNotFound) {
			t.Errorf("beside an entry with %s RunResult of an unknown run = %q, %v; want the failure to read it", damage, result, err)
		}
	}

	// Nor is one a restart, or a resume that failed, left out of the index.
	if err := s.ForgetRun(run); err != nil {
		t.Fatal(err)
	}
	if result, err := s.RunResult(ctx, run.StartVersion); err != nil || result != nil {
		t.Errorf("with no row RunResult = %q, %v; want none and no error", result, err)
	}
}

// forgetful is a store that forgets a run once it has told a waiter how it ended.
type forgetful struct{ Store }

func (forgetful) recordedOutcome(context.Context, ulid.ULID) (RunErr, error) {
	return RunErr{}, ErrFsmNotFound
}

// TestRPCWaitAfterHistoryExpires verifies the RPC Wait answers how a run ended, the state it halted in
// included, for as long as Wait itself does, though its history has expired; and that after a
// restart both answer from the compact record where there is one, and not-found where there is not.
func TestRPCWaitAfterHistoryExpires(t *testing.T) { runBackends(t, testRPCWaitAfterHistoryExpires) }

func testRPCWaitAfterHistoryExpires(t *testing.T, b *backend) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	m, stop := b.newManager(nil)
	start, _, err := m.Register[orderReq, orderResp]("expired").
		Start("one", func(_ context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			if req.Run().ID == "halted" {
				return nil, Abort(errors.New("boom"))
			}
			return NewResponse(&orderResp{Status: "ok"}), nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	want := map[string]*fsmv1.WaitResponse{
		"succeeded": {},
		"halted":    {Error: "boom", HaltKind: fsmv1.HaltKind_HALT_KIND_ABORT, ErrorState: "one"},
	}
	versions := map[string]ulid.ULID{}
	for id := range want {
		version, err := start(ctx, id, NewRequest(&orderReq{}, &orderResp{}))
		if err != nil {
			t.Fatalf("failed to start FSM: %v", err)
		}
		if err := m.Wait(ctx, version); err != nil && !isHalt(err) {
			t.Fatalf("Wait: %v", err)
		}
		eventually(t, 5*time.Second, func() bool { _, running := m.executing(version); return !running },
			"the finished run's goroutine did not return")
		archiveNow(t, m, version)
		expireHistory(t, m, version)
		versions[id] = version
	}

	// Another run's entry that cannot be read is no reason to withhold what is known of these.
	if s, ok := m.store.(*boltStore); ok {
		if err := s.db.Update(func(tx *bbolt.Tx) error {
			return tx.Bucket(activeBucket).Put([]byte("a"), []byte("\xff"))
		}); err != nil {
			t.Fatal(err)
		}
	}

	rpcWait := func(m *Manager, version ulid.ULID) (*fsmv1.WaitResponse, error) {
		resp, err := (&adminServer{m: m}).Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: version.String()}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}
	for id, version := range versions {
		if got, err := rpcWait(m, version); err != nil || !proto.Equal(got, want[id]) {
			t.Errorf("the RPC Wait of the run that %s = %v, %v; want %v", id, got, err, want[id])
		}
	}

	forgot := &Manager{logger: m.logger, store: forgetful{m.store}}
	stateless := &fsmv1.WaitResponse{Error: "boom", HaltKind: fsmv1.HaltKind_HALT_KIND_ABORT}
	if got, err := rpcWait(forgot, versions["halted"]); err != nil || !proto.Equal(got, stateless) {
		t.Errorf("the RPC Wait of a run forgotten meanwhile = %v, %v; want %v", got, err, stateless)
	}

	stop()
	restarted, _ := b.newManager(nil)
	_, compacts := restarted.store.(*objectStore)
	for id, version := range versions {
		waitErr := restarted.Wait(ctx, version)
		got, err := rpcWait(restarted, version)
		if compacts {
			// The compact record has the outcome for good.
			if outcomeKind(waitErr) != want[id].GetHaltKind() || err != nil || !proto.Equal(got, want[id]) {
				t.Errorf("after a restart Wait of the run that %s = %v, and the RPC's %v, %v; want %v", id, waitErr, got, err, want[id])
			}
			continue
		}
		if !errors.Is(waitErr, ErrFsmNotFound) || connect.CodeOf(err) != connect.CodeNotFound {
			t.Errorf("after a restart Wait of the run that %s = %v, and the RPC's %v, %v; want not-found", id, waitErr, got, err)
		}
	}
}
