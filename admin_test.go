package fsm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/ampbase-io/fsm/gen/fsm/v1/fsmv1connect"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
)

// altReq is a second request type sharing an action with orderReq, so the action-only lookup's
// ambiguity check has something to trip on.
type altReq struct{ Name string }

// echoFSM registers a single-transition FSM that echoes the request Name into the response
// Status, so control-API tests can start it opaquely and assert the returned result.
func echoFSM(t *testing.T, m *Manager, action string) {
	t.Helper()

	_, _, err := m.Register[orderReq, orderResp](action).
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return NewResponse(&orderResp{Status: "ok:" + req.Msg.Name}), nil
		}).
		End("done").
		Build(context.Background())
	if err != nil {
		t.Fatalf("failed to build %s FSM: %v", action, err)
	}
}

// startReq builds an opaque StartRequest for the orderReq/orderResp FSMs, marshaling the request
// with the JSON codec those types resolve to.
func startReq(t *testing.T, action, id, name string) *connect.Request[fsmv1.StartRequest] {
	t.Helper()

	resource, err := json.Marshal(orderReq{Name: name})
	if err != nil {
		t.Fatalf("failed to marshal request: %v", err)
	}
	return connect.NewRequest(&fsmv1.StartRequest{
		TypeName: "orderReq",
		Action:   action,
		Id:       id,
		Resource: resource,
	})
}

// TestControlStartWait covers the opaque Start → Wait round trip against both backends: a client
// with only serialized bytes submits a run, the worker persists then executes it (via the claim
// loop under the object backend, locally under BoltDB), and Wait returns the W result inline.
func TestControlStartWait(t *testing.T) { runBackends(t, testControlStartWait) }

func testControlStartWait(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	echoFSM(t, m, "control-start")
	admin := &adminServer{m: m}

	startResp, err := admin.Start(ctx, startReq(t, "control-start", "start-1", "hello"))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	version, err := ulid.Parse(startResp.Msg.GetVersion())
	if err != nil {
		t.Fatalf("Start returned an invalid version %q: %v", startResp.Msg.GetVersion(), err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	waitResp, err := admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: version.String()}))
	if err != nil {
		t.Fatalf("Wait failed: %v", err)
	}
	if waitResp.Msg.GetError() != "" {
		t.Fatalf("run completed with error: %s", waitResp.Msg.GetError())
	}
	if waitResp.Msg.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED || waitResp.Msg.GetErrorState() != "" {
		t.Fatalf("expected no halt reported for a successful run, got %v in %q", waitResp.Msg.GetHaltKind(), waitResp.Msg.GetErrorState())
	}

	var got orderResp
	if err := json.Unmarshal(waitResp.Msg.GetResult(), &got); err != nil {
		t.Fatalf("failed to decode result %q: %v", waitResp.Msg.GetResult(), err)
	}
	if got.Status != "ok:hello" {
		t.Fatalf("expected result status ok:hello, got %q", got.Status)
	}
}

// TestControlStartAlreadyRunning verifies persist-then-ack idempotency on the run id: a second
// Start for an active id is rejected with CodeAlreadyExists and carries the existing version as a
// StartResponse error detail, from the resource lock alone — no execution need have begun.
func TestControlStartAlreadyRunning(t *testing.T) { runBackends(t, testControlStartAlreadyRunning) }

func testControlStartAlreadyRunning(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	var (
		entered = make(chan struct{}, 1)
		block   = make(chan struct{})
	)
	blockingFSM(t, m, "control-dup", entered, block)
	defer close(block)
	admin := &adminServer{m: m}

	first, err := admin.Start(ctx, startReq(t, "control-dup", "dup-1", "a"))
	if err != nil {
		t.Fatalf("first Start failed: %v", err)
	}

	_, err = admin.Start(ctx, startReq(t, "control-dup", "dup-1", "b"))
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeAlreadyExists {
		t.Fatalf("expected CodeAlreadyExists, got %v", err)
	}

	existing, ok := startDetailVersion(connErr)
	if !ok {
		t.Fatal("expected the existing version in the error detail")
	}
	if existing != first.Msg.GetVersion() {
		t.Fatalf("expected existing version %s, got %s", first.Msg.GetVersion(), existing)
	}
}

// TestControlCancel covers cancellation through the RPC ingress: a durable cancel drives the run
// to a terminal state whose Wait reports the cause.
func TestControlCancel(t *testing.T) { runBackends(t, testControlCancel) }

func testControlCancel(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	var (
		entered = make(chan struct{}, 1)
		block   = make(chan struct{})
	)
	blockingFSM(t, m, "control-cancel", entered, block)
	defer close(block)
	admin := &adminServer{m: m}

	startResp, err := admin.Start(ctx, startReq(t, "control-cancel", "cancel-1", "x"))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	version := startResp.Msg.GetVersion()

	// Wait until the run is actually executing so the cancel reaches a live context.
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("run never started executing")
	}

	const cause = "operator requested"
	if _, err := admin.Cancel(ctx, connect.NewRequest(&fsmv1.CancelRequest{Version: version, Cause: cause})); err != nil {
		t.Fatalf("Cancel failed: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	waitResp, err := admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: version}))
	if err != nil {
		t.Fatalf("Wait failed: %v", err)
	}
	if waitResp.Msg.GetError() != cause {
		t.Fatalf("expected cancel cause %q, got %q", cause, waitResp.Msg.GetError())
	}
	if len(waitResp.Msg.GetResult()) != 0 {
		t.Fatalf("expected no result for a canceled run, got %q", waitResp.Msg.GetResult())
	}
}

// TestControlRunsHistory covers the Runs and History reads: a completed run is enumerable by
// resource id and its terminal record — including the W result — is retrievable by version.
func TestControlRunsHistory(t *testing.T) { runBackends(t, testControlRunsHistory) }

func testControlRunsHistory(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	echoFSM(t, m, "control-runs")
	admin := &adminServer{m: m}

	startResp, err := admin.Start(ctx, startReq(t, "control-runs", "runs-1", "z"))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	version := startResp.Msg.GetVersion()

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: version})); err != nil {
		t.Fatalf("Wait failed: %v", err)
	}

	runsResp, err := admin.Runs(ctx, connect.NewRequest(&fsmv1.RunsRequest{Id: "runs-1"}))
	if err != nil {
		t.Fatalf("Runs failed: %v", err)
	}
	if !contains(runsResp.Msg.GetVersions(), version) {
		t.Fatalf("expected run %s in %v", version, runsResp.Msg.GetVersions())
	}

	histResp, err := admin.History(ctx, connect.NewRequest(&fsmv1.HistoryRequest{RunVersion: version}))
	if err != nil {
		t.Fatalf("History failed: %v", err)
	}
	var got orderResp
	if err := json.Unmarshal(histResp.Msg.GetLastEvent().GetResponse(), &got); err != nil {
		t.Fatalf("failed to decode history result: %v", err)
	}
	if got.Status != "ok:z" {
		t.Fatalf("expected history result ok:z, got %q", got.Status)
	}
}

// TestControlResultUnchangedByFinalizer verifies the W result a Wait caller receives is the last
// transition's response and is not reshaped by an End finalizer that mutates req.W — finalizers
// run for their side effects — and that both backends agree (the object backend serves it from
// the terminal manifest, BoltDB from the FINISH record).
func TestControlResultUnchangedByFinalizer(t *testing.T) {
	runBackends(t, testControlResultUnchangedByFinalizer)
}

func testControlResultUnchangedByFinalizer(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	_, _, err := m.Register[orderReq, orderResp]("control-final").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return NewResponse(&orderResp{Status: "from-transition"}), nil
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			req.W.Msg.Status = "from-finalizer"
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}
	admin := &adminServer{m: m}

	startResp, err := admin.Start(ctx, startReq(t, "control-final", "final-1", "x"))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	waitResp, err := admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: startResp.Msg.GetVersion()}))
	if err != nil {
		t.Fatalf("Wait failed: %v", err)
	}

	var got orderResp
	if err := json.Unmarshal(waitResp.Msg.GetResult(), &got); err != nil {
		t.Fatalf("failed to decode result %q: %v", waitResp.Msg.GetResult(), err)
	}
	if got.Status != "from-transition" {
		t.Fatalf("expected the transition's result, got %q", got.Status)
	}
}

// TestControlStartUnregistered verifies an unknown (type, action) is a CodeNotFound client error,
// not a persisted run.
func TestControlStartUnregistered(t *testing.T) { runBackends(t, testControlStartUnregistered) }

func testControlStartUnregistered(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	admin := &adminServer{m: m}

	_, err := admin.Start(context.Background(), startReq(t, "control-missing", "missing-1", "x"))
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeNotFound {
		t.Fatalf("expected CodeNotFound for an unregistered action, got %v", err)
	}
}

// TestControlStartInvalidPayload verifies a resource that does not decode against the FSM's
// request codec is rejected at ingress as a client error and persists nothing — the object
// backend validates before persisting, the single-process backend before running, so neither
// leaves a poison run for the claim loop.
func TestControlStartInvalidPayload(t *testing.T) { runBackends(t, testControlStartInvalidPayload) }

func testControlStartInvalidPayload(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	echoFSM(t, m, "control-bad")
	admin := &adminServer{m: m}

	_, err := admin.Start(ctx, connect.NewRequest(&fsmv1.StartRequest{
		TypeName: "orderReq",
		Action:   "control-bad",
		Id:       "bad-1",
		Resource: []byte("}{ not valid json"),
	}))
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument for a malformed payload, got %v", err)
	}

	runs, err := admin.Runs(ctx, connect.NewRequest(&fsmv1.RunsRequest{Id: "bad-1"}))
	if err != nil {
		t.Fatalf("Runs failed: %v", err)
	}
	if len(runs.Msg.GetVersions()) != 0 {
		t.Fatalf("a rejected Start must persist nothing, got %v", runs.Msg.GetVersions())
	}
}

// TestControlStartActionOnly covers action-only routing: a unique action resolves without a type,
// but an action shared by more than one registered FSM is ambiguous and rejected as a client
// error.
func TestControlStartActionOnly(t *testing.T) { runBackends(t, testControlStartActionOnly) }

func testControlStartActionOnly(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	echoFSM(t, m, "solo")
	echoFSM(t, m, "ambig") // orderReq/ambig
	_, _, err := m.Register[altReq, orderResp]("ambig").
		Start("created", func(ctx context.Context, req *Request[altReq, orderResp]) (*Response[orderResp], error) {
			return NewResponse(&orderResp{Status: "ok"}), nil
		}).
		End("done").
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build altReq/ambig FSM: %v", err)
	}
	admin := &adminServer{m: m}

	resource, err := json.Marshal(orderReq{Name: "x"})
	if err != nil {
		t.Fatalf("failed to marshal request: %v", err)
	}

	resp, err := admin.Start(ctx, connect.NewRequest(&fsmv1.StartRequest{
		Action:   "solo",
		Id:       "solo-1",
		Resource: resource,
	}))
	if err != nil {
		t.Fatalf("action-only Start of a unique action failed: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: resp.Msg.GetVersion()})); err != nil {
		t.Fatalf("Wait failed: %v", err)
	}

	_, err = admin.Start(ctx, connect.NewRequest(&fsmv1.StartRequest{
		Action:   "ambig",
		Id:       "ambig-1",
		Resource: resource,
	}))
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument for an ambiguous action, got %v", err)
	}
}

// TestControlStartOptions covers start-option translation: a parent version is threaded into the
// persisted run's parent-child link, and a malformed option version is a client error.
func TestControlStartOptions(t *testing.T) { runBackends(t, testControlStartOptions) }

func testControlStartOptions(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	echoFSM(t, m, "control-opt")
	admin := &adminServer{m: m}

	resource, err := json.Marshal(orderReq{Name: "x"})
	if err != nil {
		t.Fatalf("failed to marshal request: %v", err)
	}

	_, err = admin.Start(ctx, connect.NewRequest(&fsmv1.StartRequest{
		TypeName: "orderReq",
		Action:   "control-opt",
		Id:       "opt-bad",
		Resource: resource,
		Options:  &fsmv1.StartOptions{RunAfter: "not-a-ulid"},
	}))
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument for a malformed option, got %v", err)
	}

	parent, err := admin.Start(ctx, startReq(t, "control-opt", "parent-1", "p"))
	if err != nil {
		t.Fatalf("parent Start failed: %v", err)
	}
	child, err := admin.Start(ctx, connect.NewRequest(&fsmv1.StartRequest{
		TypeName: "orderReq",
		Action:   "control-opt",
		Id:       "child-1",
		Resource: resource,
		Options:  &fsmv1.StartOptions{Parent: parent.Msg.GetVersion()},
	}))
	if err != nil {
		t.Fatalf("child Start failed: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, v := range []string{parent.Msg.GetVersion(), child.Msg.GetVersion()} {
		if _, err := admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: v})); err != nil {
			t.Fatalf("Wait failed: %v", err)
		}
	}

	parentVersion, err := ulid.Parse(parent.Msg.GetVersion())
	if err != nil {
		t.Fatalf("invalid parent version: %v", err)
	}
	childVersion, err := ulid.Parse(child.Msg.GetVersion())
	if err != nil {
		t.Fatalf("invalid child version: %v", err)
	}
	children, err := m.Children(ctx, parentVersion)
	if err != nil {
		t.Fatalf("Children failed: %v", err)
	}
	if !slices.Contains(children, childVersion) {
		t.Fatalf("expected child %s linked to parent %s, got %v", childVersion, parentVersion, children)
	}
}

// TestControlWaitDeadline covers Wait's transport-error mapping: a client deadline that elapses
// while the run is still in flight surfaces as CodeDeadlineExceeded, not a run outcome.
func TestControlWaitDeadline(t *testing.T) { runBackends(t, testControlWaitDeadline) }

func testControlWaitDeadline(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	var (
		entered = make(chan struct{}, 1)
		block   = make(chan struct{})
	)
	blockingFSM(t, m, "control-deadline", entered, block)
	defer close(block)
	admin := &adminServer{m: m}

	startResp, err := admin.Start(ctx, startReq(t, "control-deadline", "deadline-1", "x"))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	_, err = admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: startResp.Msg.GetVersion()}))
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeDeadlineExceeded {
		t.Fatalf("expected CodeDeadlineExceeded for an in-flight run, got %v", err)
	}
}

// TestControlWaitUnknownNotFound verifies Wait on a version the backend does not know is
// CodeNotFound — not a success, and not the retryable CodeUnavailable the outcome filter would
// give an unmapped error.
func TestControlWaitUnknownNotFound(t *testing.T) { runBackends(t, testControlWaitUnknownNotFound) }

func testControlWaitUnknownNotFound(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	echoFSM(t, m, "control-unknown")
	admin := &adminServer{m: m}

	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := admin.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: ulid.Make().String()}))
	connErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connErr.Code() != connect.CodeNotFound {
		t.Fatalf("expected CodeNotFound for an unknown run, got %v", err)
	}
}

// TestIsRunOutcome covers the classifier Wait uses to keep a transient poll failure out of the
// run-outcome slot: only nil or a *haltError (including wrapped) is a recorded outcome.
func TestIsRunOutcome(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil is success", nil, true},
		{"halt is an outcome", halt(errors.New("boom")), true},
		{"wrapped halt is an outcome", fmt.Errorf("append: %w", halt(errors.New("boom"))), true},
		{"plain storage error is a poll failure", errors.New("get object runs/x: 503"), false},
		{"ctx error is not an outcome", context.Canceled, false},
	}
	for _, tc := range cases {
		if got := isRunOutcome(tc.err); got != tc.want {
			t.Errorf("%s: isRunOutcome(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

func contains(vs []string, want string) bool {
	for _, v := range vs {
		if v == want {
			return true
		}
	}
	return false
}

// startDetailVersion extracts the existing run version an AlreadyExists Start error carries as a
// StartResponse detail.
func startDetailVersion(connErr *connect.Error) (string, bool) {
	for _, d := range connErr.Details() {
		msg, err := d.Value()
		if err != nil {
			continue
		}
		if sr, ok := msg.(*fsmv1.StartResponse); ok {
			return sr.GetVersion(), true
		}
	}
	return "", false
}

// TestServiceHandlerOverHTTP verifies the service a caller mounts from ServiceHandler on its own
// listener serves the control API end to end, through the generated client, against the object
// backend: a run started over it executes on the worker, takes a signal and finishes; Wait and
// History report it; a second run is canceled over it.
func TestServiceHandlerOverHTTP(t *testing.T) {
	b := newObjectBackendWith(t, func(cfg *ObjectStorageConfig) {
		cfg.ClaimInterval = 50 * time.Millisecond
		cfg.HeartbeatPeriod = 50 * time.Millisecond
	})
	m, _ := b.newManager(nil)
	ctx := context.Background()
	_, _, err := m.Register[orderReq, orderResp]("service").
		Start("wait", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			select {
			case adv := <-testAdvance.Receive(req):
				return NewResponse(&orderResp{Status: adv.Msg.Note}), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}).
		End("done", WithSignals[orderReq, orderResp](testAdvance)).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	// A caller's handler options reach the service: this interceptor counts every call it serves.
	var calls atomic.Int32
	count := connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			calls.Add(1)
			return next(ctx, req)
		}
	})
	path, handler := m.ServiceHandler(connect.WithInterceptors(count))
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := fsmv1connect.NewFSMServiceClient(server.Client(), server.URL)

	start := func(id string) string {
		t.Helper()
		resp, err := client.Start(ctx, connect.NewRequest(&fsmv1.StartRequest{
			TypeName: "orderReq", Action: "service", Id: id, Resource: []byte(`{"Name":"x"}`),
		}))
		if err != nil {
			t.Fatalf("start %s: %v", id, err)
		}
		return resp.Msg.GetVersion()
	}
	wait := func(version string) *fsmv1.WaitResponse {
		t.Helper()
		waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		resp, err := client.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: version}))
		if err != nil {
			t.Fatalf("wait %s: %v", version, err)
		}
		return resp.Msg
	}

	finished := start("svc-1")
	if _, err := client.Signal(ctx, connect.NewRequest(&fsmv1.SignalRequest{
		Version: finished, Name: "advance", Payload: []byte(`{"Note":"go"}`),
	})); err != nil {
		t.Fatalf("signal: %v", err)
	}
	if w := wait(finished); w.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_UNSPECIFIED || w.GetError() != "" {
		t.Fatalf("expected the signaled run to succeed, got %+v", w)
	}
	history, err := client.History(ctx, connect.NewRequest(&fsmv1.HistoryRequest{RunVersion: finished}))
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if history.Msg.GetLastEvent().GetType() != fsmv1.EventType_EVENT_TYPE_FINISH {
		t.Fatalf("expected the history to end in FINISH, got %v", history.Msg.GetLastEvent().GetType())
	}

	canceled := start("svc-2")
	if _, err := client.Cancel(ctx, connect.NewRequest(&fsmv1.CancelRequest{Version: canceled, Cause: "stop"})); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if w := wait(canceled); w.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_CANCELED {
		t.Fatalf("expected the second run canceled, got %+v", w)
	}
	// Two Starts, a Signal, two Waits, a History and a Cancel.
	if n := calls.Load(); n != 7 {
		t.Fatalf("expected the caller's interceptor on all 7 calls, saw %d", n)
	}
}

// TestControlHaltMessageNotUTF8 verifies the control API can answer for a run halted by an error
// whose message is not valid UTF-8, on the node that ran it: that node's waiter and its active
// listing hold the original error, and a response string that is not valid UTF-8 does not
// marshal.
func TestControlHaltMessageNotUTF8(t *testing.T) { runBackends(t, testControlHaltMessageNotUTF8) }

func testControlHaltMessageNotUTF8(t *testing.T, b *backend) {
	m, _ := b.newManager(nil)
	ctx := context.Background()

	entered, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	start, _, err := m.Register[orderReq, orderResp]("garbled-rpc").
		Start("created", func(ctx context.Context, req *Request[orderReq, orderResp]) (*Response[orderResp], error) {
			return nil, Abort(errors.New("bad \xff bytes"))
		}).
		End("done", WithFinalizers(func(ctx context.Context, req *Request[orderReq, orderResp], _ RunErr) {
			close(entered)
			<-held
		})).
		Build(ctx)
	if err != nil {
		t.Fatalf("failed to build FSM: %v", err)
	}

	path, handler := m.ServiceHandler()
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := fsmv1connect.NewFSMServiceClient(server.Client(), server.URL)

	version, err := start(ctx, "garbled-rpc-1", NewRequest(&orderReq{}, &orderResp{}))
	if err != nil {
		t.Fatalf("failed to start FSM: %v", err)
	}
	within(t, entered, 10*time.Second, "the halted run to reach its finalizer")

	const want = "bad \uFFFD bytes"
	// The run is halted and still active while its finalizer runs.
	listed, err := client.ListActive(ctx, connect.NewRequest(&fsmv1.ListActiveRequest{}))
	if err != nil {
		t.Fatalf("ListActive: %v", err)
	}
	var found bool
	for _, af := range listed.Msg.GetActive() {
		if af.GetVersion() != version.String() {
			continue
		}
		found = true
		// The object backend's listing rebuilds the error from the recorded halt; BoltDB's
		// carries none for a run that has not finished.
		if got := af.GetError(); got != want && got != "" {
			t.Errorf("ListActive reports the error as %q, want %q", got, want)
		}
	}
	if !found {
		t.Errorf("ListActive did not list the halted run: %v", listed.Msg.GetActive())
	}

	release()
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	waited, err := client.Wait(waitCtx, connect.NewRequest(&fsmv1.WaitRequest{Version: version.String()}))
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got := waited.Msg.GetError(); got != want || waited.Msg.GetHaltKind() != fsmv1.HaltKind_HALT_KIND_ABORT {
		t.Errorf("Wait reports %v %q, want an abort carrying %q", waited.Msg.GetHaltKind(), got, want)
	}
}
