package fsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"go.etcd.io/bbolt"
)

// storageWords is what a client must never be told: storage's text names buckets, keys and requests.
const storageWords = "PutObject https://bucket.internal: request 7F3A"

// failingStore answers every call an RPC makes with err, or with a run that ended as an outcome storage
// put its words in.
type failingStore struct {
	Store
	err     error
	outcome error
}

func (s failingStore) Start(context.Context, Run, *fsmv1.StateEvent, *startRecord) (ulid.ULID, error) {
	return ulid.ULID{}, s.err
}
func (s failingStore) WaitRun(context.Context, ulid.ULID) error {
	if s.outcome != nil {
		return s.outcome
	}
	return s.err
}
func (s failingStore) RunResult(context.Context, ulid.ULID) ([]byte, error) { return nil, s.err }
func (s failingStore) recordedOutcome(context.Context, ulid.ULID) (RunErr, error) {
	return RunErr{Err: s.outcome, State: "last"}, s.err
}
func (s failingStore) cancelPending(context.Context, ulid.ULID, error) error { return s.err }

func (s failingStore) requestCancel(context.Context, ulid.ULID, error) (*CancelError, error) {
	return nil, s.err
}
func (s failingStore) settleRun(context.Context, SettleRequest) (string, error) { return "", s.err }
func (s failingStore) liveRun(context.Context, ulid.ULID) (Run, error)          { return Run{}, s.err }
func (s failingStore) Runs(context.Context, string, string, int) ([]ulid.ULID, error) {
	return nil, s.err
}
func (s failingStore) ListActive(context.Context) ([]runSnapshot, error) {
	return []runSnapshot{{Error: RunErr{Err: s.outcome}}}, s.err
}
func (s failingStore) History(context.Context, ulid.ULID) (*fsmv1.HistoryEvent, error) {
	if s.err != nil {
		return nil, s.err
	}
	event := &fsmv1.StateEvent{}
	RunErr{Err: s.outcome, State: "last"}.stamp(event)
	return &fsmv1.HistoryEvent{LastEvent: event}, nil
}

// rpcs is every method of the service that asks the store for something.
func rpcs(admin *adminServer) map[string]func(context.Context) (fmt.Stringer, error) {
	version := ulid.Make().String()
	return map[string]func(context.Context) (fmt.Stringer, error){
		"Start": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.Start(ctx, connect.NewRequest(&fsmv1.StartRequest{TypeName: "orderReq", Action: "told", Id: "order-1", Resource: []byte("{}")})))
		},
		"Wait": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.Wait(ctx, connect.NewRequest(&fsmv1.WaitRequest{Version: version})))
		},
		"Cancel": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.Cancel(ctx, connect.NewRequest(&fsmv1.CancelRequest{Version: version})))
		},
		"Settle": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.Settle(ctx, connect.NewRequest(&fsmv1.SettleRequest{Version: version, TypeName: "orderReq", Id: "order-1", Reason: "why", Confirmation: confirmed})))
		},
		"Signal": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.Signal(ctx, connect.NewRequest(&fsmv1.SignalRequest{Version: version, Name: "s"})))
		},
		"Runs": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.Runs(ctx, connect.NewRequest(&fsmv1.RunsRequest{Id: "order-1"})))
		},
		"History": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.History(ctx, connect.NewRequest(&fsmv1.HistoryRequest{RunVersion: version})))
		},
		"ListActive": func(ctx context.Context) (fmt.Stringer, error) {
			return msgOf(admin.ListActive(ctx, connect.NewRequest(&fsmv1.ListActiveRequest{})))
		},
	}
}

func msgOf[T any](resp *connect.Response[T], err error) (fmt.Stringer, error) {
	if err != nil {
		return nil, err
	}
	return any(resp.Msg).(fmt.Stringer), nil
}

// TestRPCTellsNoStorageWords fails every handler with an error that has storage's words in it, alone and
// behind each error the handlers know. The client gets none of them, whichever it is, and the code still
// tells the errors apart. What the client is not told of a failure is logged.
func TestRPCTellsNoStorageWords(t *testing.T) { runBackends(t, testRPCTellsNoStorageWords) }

func testRPCTellsNoStorageWords(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	// failing serves a Manager of its own over m's store, whose calls fail as the store given says.
	failing := func(store failingStore, logger *slog.Logger) *adminServer {
		store.Store = m.store
		of := &Manager{
			store: store, fsms: map[fsmKey]*fsm{}, instruments: m.instruments, tracer: m.tracer, logger: logger,
			done: make(chan struct{}), running: map[ulid.ULID]runHandle{},
		}
		if _, _, err := of.Register[orderReq, orderResp]("told").
			Start("last", func(context.Context, *Request[orderReq, orderResp]) (*Response[orderResp], error) { return nil, nil }).
			End("done").Build(context.Background()); err != nil {
			t.Fatal(err)
		}
		return &adminServer{m: of}
	}
	words := errors.New(storageWords)
	version := ulid.Make()
	behind := func(known error) error { return fmt.Errorf("%w: %w", known, words) }
	aborted := &fsmv1.RunManifest{RunVersion: versionBytes(version), Error: storageWords}

	failures := map[string]struct {
		err  error
		only map[string]connect.Code // the handlers that know the error; any other answers internal
	}{
		"nothing known":       {words, map[string]connect.Code{"Wait": connect.CodeUnavailable}},
		"canceled before":     {behind(errCanceledBefore), answeredBy(connect.CodeUnavailable, "Cancel", "Wait")},
		"no run":              {behind(ErrFsmNotFound), answeredBy(connect.CodeNotFound, "Wait", "Cancel", "Settle", "Signal", "History")},
		"history unavailable": {behind(ErrHistoryUnavailable), map[string]connect.Code{"History": connect.CodeFailedPrecondition, "Wait": connect.CodeUnavailable}},
		"another's record":    {behind(errRecordMismatch), answeredBy(connect.CodeDataLoss, "Wait", "History")},
		"shut down":           {behind(ErrShutdown), withCode(answeredBy(connect.CodeUnavailable, "Start", "Cancel", "Settle", "Signal"), "Wait", connect.CodeUnavailable)},
		"superseded":          {behind(ErrNodeSuperseded), withCode(answeredBy(connect.CodeUnavailable, "Start", "Cancel", "Settle", "Signal"), "Wait", connect.CodeUnavailable)},
		"already running":     {behind(&AlreadyRunningError{Version: version}), map[string]connect.Code{"Start": connect.CodeAlreadyExists, "Wait": connect.CodeUnavailable}},
		"start unknown":       {&StartUnknownError{Version: version, Err: words}, map[string]connect.Code{"Start": connect.CodeUnknown, "Wait": connect.CodeUnavailable}},
		"settle refused":      {&settleRefusal{reason: "a reason", cause: words}, map[string]connect.Code{"Settle": connect.CodeFailedPrecondition, "Wait": connect.CodeUnavailable}},
		"resource held":       {behind(errResourceHeld), map[string]connect.Code{"Wait": connect.CodeUnavailable}},
		"too large":           {fmt.Errorf("%w: %w", bbolt.ErrKeyTooLarge, words), map[string]connect.Code{"Start": connect.CodeInvalidArgument, "Wait": connect.CodeUnavailable}},
		"start aborted":       {&startAborted{record: aborted, cause: words}, answeredBy(connect.CodeAborted, "Start", "Wait")},
	}
	for name, failure := range failures {
		var logged bytes.Buffer
		admin := failing(failingStore{err: failure.err}, slog.New(slog.NewTextHandler(&logged, nil)))
		for rpc, call := range rpcs(admin) {
			logged.Reset()
			_, err := call(context.Background())
			want, known := failure.only[rpc]
			if !known {
				want = connect.CodeInternal
			}
			if connect.CodeOf(err) != want {
				t.Errorf("%s, %s: %v, want code %s", rpc, name, err, want)
			}
			if err != nil && strings.Contains(err.Error(), storageWords) {
				t.Errorf("%s, %s: the client is told %q", rpc, name, err)
			}
			if held := strings.Contains(fmt.Sprint(err), errResourceHeld.Error()); held != (name == "resource held" && rpc == "Start") {
				t.Errorf("%s, %s: the client is told %q", rpc, name, err)
			}
			if name == "nothing known" && !strings.Contains(logged.String(), storageWords) {
				t.Errorf("%s: what failed is not logged", rpc)
			}
		}
	}

	// A run that halted because storage refused its transition's end has the refusal as its outcome.
	outcome := halt(&UnrecordableError{err: words})
	admin := failing(failingStore{outcome: outcome}, m.logger)
	for _, rpc := range []string{"Wait", "History", "ListActive"} {
		resp, err := rpcs(admin)[rpc](context.Background())
		if err != nil {
			t.Errorf("%s of an unrecordable run: %v", rpc, err)
			continue
		}
		if text := resp.String(); strings.Contains(text, storageWords) || !strings.Contains(text, "cannot be recorded") {
			t.Errorf("%s of an unrecordable run answers %s", rpc, text)
		}
	}
}

func answeredBy(code connect.Code, handlers ...string) map[string]connect.Code {
	all := make(map[string]connect.Code, len(handlers))
	for _, handler := range handlers {
		all[handler] = code
	}
	return all
}

func withCode(all map[string]connect.Code, handler string, code connect.Code) map[string]connect.Code {
	all[handler] = code
	return all
}
