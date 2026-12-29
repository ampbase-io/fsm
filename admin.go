package fsm

import (
	"context"
	"errors"
	"fmt"
	"time"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
	"github.com/ampbase-io/fsm/gen/fsm/v1/fsmv1connect"

	"connectrpc.com/connect"
	"github.com/oklog/ulid/v2"
	"google.golang.org/protobuf/proto"
)

var (
	_ fsmv1connect.FSMServiceHandler         = (*adminServer)(nil)
	_ fsmv1connect.FSMOperatorServiceHandler = (*adminServer)(nil)
)

type adminServer struct {
	m *Manager
}

func (s *adminServer) ListRegistered(context.Context, *connect.Request[fsmv1.ListRegisteredRequest]) (*connect.Response[fsmv1.ListRegisteredResponse], error) {
	registered := s.m.registeredFSMs()
	fsms := make([]*fsmv1.FSM, 0, len(registered))
	for _, fsm := range registered {
		f := &fsmv1.FSM{
			Action:      fsm.action,
			TypeName:    fsm.typeName,
			Alias:       fsm.alias,
			StartState:  fsm.startState,
			EndState:    fsm.endState,
			Transitions: fsm.transitionSlice(),
		}
		fsms = append(fsms, f)
	}

	return connect.NewResponse(&fsmv1.ListRegisteredResponse{
		Fsms: fsms,
	}), nil
}

func (s *adminServer) ListActive(ctx context.Context, _ *connect.Request[fsmv1.ListActiveRequest]) (*connect.Response[fsmv1.ListActiveResponse], error) {
	states, err := s.m.store.ListActive(ctx)
	if err != nil {
		return nil, s.internalError(ctx, "list the active runs", err)
	}

	active := make([]*fsmv1.ActiveFSM, 0, len(states))
	for _, rs := range states {
		af := &fsmv1.ActiveFSM{
			Id:           rs.ID,
			Action:       rs.Action,
			Version:      rs.StartVersion.String(),
			RunState:     rs.State,
			CurrentState: rs.CurrentState,
			Queue:        rs.Queue,
		}
		// TODO - What should we do about Error.State here?
		if rs.Error.Err != nil {
			af.Error = outcomeText(outcomeKind(rs.Error.Err), errorText(rs.Error.Err))
		}
		active = append(active, af)
	}
	return connect.NewResponse(&fsmv1.ListActiveResponse{
		Active: active,
	}), nil
}

// Start durably submits a run from an opaque request payload and returns its version once
// persisted (persist-then-ack). A second Start for an already-active id returns CodeAlreadyExists
// carrying the existing version as a StartResponse error detail.
func (s *adminServer) Start(ctx context.Context, req *connect.Request[fsmv1.StartRequest]) (*connect.Response[fsmv1.StartResponse], error) {
	msg := req.Msg
	opts, err := startOptionsFromProto(msg.GetOptions())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	version, err := s.m.startOpaque(ctx, msg.GetTypeName(), msg.GetAction(), msg.GetId(), msg.GetResource(), opts...)
	if err != nil {
		answer := startError(err)
		switch connect.CodeOf(answer) {
		case connect.CodeUnknown, connect.CodeAborted, connect.CodeInternal:
			s.m.logger.ErrorContext(ctx, "failed to start a run over the RPC", "error", err, "type", msg.GetTypeName(), "action", msg.GetAction(), "id", msg.GetId())
		}
		return nil, answer
	}
	return connect.NewResponse(&fsmv1.StartResponse{Version: version.String()}), nil
}

// Wait blocks until the run reaches a terminal state and returns its outcome and W result. A
// client disconnect or deadline surfaces as the transport error, not a run outcome.
func (s *adminServer) Wait(ctx context.Context, req *connect.Request[fsmv1.WaitRequest]) (*connect.Response[fsmv1.WaitResponse], error) {
	version, err := ulid.Parse(req.Msg.GetVersion())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	waitErr := s.m.Wait(ctx, version)
	if ctxErr := ctx.Err(); ctxErr != nil {
		code := connect.CodeCanceled
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			code = connect.CodeDeadlineExceeded
		}
		return nil, connect.NewError(code, ctxErr)
	}
	// A recorded run outcome is nil or a *haltError, whatever it wraps: a run may have halted on what
	// it was told of another. Any other error is not the run's result.
	if !isRunOutcome(waitErr) {
		return nil, s.waitError(ctx, version, waitErr)
	}

	// TODO(follow-up): RunResult re-reads the terminal manifest WaitRun's last poll already
	// fetched; have WaitRun return the response bytes to drop this second GET.
	result, err := s.m.RunResult(ctx, version)
	// A run can outlive its history, and its outcome is still the answer, without the result.
	if err != nil && !errors.Is(err, ErrFsmNotFound) {
		return nil, s.recordError(ctx, version, err)
	}

	resp := &fsmv1.WaitResponse{Result: result, HaltKind: outcomeKind(waitErr)}
	if waitErr == nil {
		return connect.NewResponse(resp), nil
	}
	// The halting state is on the record, not the error; only a halted run pays the read.
	// Not-found is then a run forgotten since the wait ended, whose outcome is still the answer.
	outcome, err := s.m.store.recordedOutcome(ctx, version)
	if err != nil && !errors.Is(err, ErrFsmNotFound) {
		return nil, s.waitError(ctx, version, err)
	}
	resp.Error = outcomeText(resp.HaltKind, errorText(waitErr))
	resp.ErrorState = outcome.State
	return connect.NewResponse(resp), nil
}

// isRunOutcome reports whether a WaitRun error is the run's recorded outcome (nil or a halt)
// rather than a transient poll failure. Recorded outcomes are always nil or *haltError; a storage
// read that aborted the wait is neither.
func isRunOutcome(err error) bool {
	return err == nil || isHalt(err)
}

// waitError answers for a wait that ended with no outcome. Only a storage failure the wait's poll
// surfaced is transient: it is reported retryable and sanitized, so a caller neither records the run
// as failed nor receives internal storage detail. The others a client would retry forever.
func (s *adminServer) waitError(ctx context.Context, version ulid.ULID, err error) error {
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return connect.NewError(connect.CodeNotFound, ErrFsmNotFound)
	case errors.Is(err, ErrStartAborted):
		// The record's reason may be what storage said, which is not for the caller.
		s.m.logger.InfoContext(ctx, "waited on an aborted start", "error", err, versionAttr(version))
		return connect.NewError(connect.CodeAborted, fmt.Errorf("run %s: %w", version, ErrStartAborted))
	case errors.Is(err, errRecordMismatch):
		return s.recordError(ctx, version, err)
	}
	s.m.logger.WarnContext(ctx, "wait poll failed", "error", err, versionAttr(version))
	return connect.NewError(connect.CodeUnavailable, errors.New("run status temporarily unavailable"))
}

// recordError answers for a finished run whose record could not be read. One that is not the run's
// own stays so: its code tells a client not to ask again, and a Wait fails with it rather than
// leave out the result, which would say that the run recorded none.
func (s *adminServer) recordError(ctx context.Context, version ulid.ULID, err error) error {
	if !errors.Is(err, errRecordMismatch) {
		return s.internalError(ctx, "read the run's record", err)
	}
	s.m.logger.ErrorContext(ctx, "the run's stored record is not its own", "error", err, versionAttr(version))
	return connect.NewError(connect.CodeDataLoss, errors.New("the run's stored record is not its own"))
}

// Cancel records a durable cancel for the run; the owning worker reacts. Canceling a terminal or
// unknown run reports CodeNotFound.
func (s *adminServer) Cancel(ctx context.Context, req *connect.Request[fsmv1.CancelRequest]) (*connect.Response[fsmv1.CancelResponse], error) {
	version, err := ulid.Parse(req.Msg.GetVersion())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	switch err := s.m.Cancel(ctx, version, req.Msg.GetCause()); {
	case errors.Is(err, ErrFsmNotFound):
		return nil, connect.NewError(connect.CodeNotFound, ErrFsmNotFound)
	case refusedByNode(err) != nil:
		// Nothing was written: another worker can take the same request.
		return nil, connect.NewError(connect.CodeUnavailable, refusedByNode(err))
	case errors.Is(err, errCanceledBefore):
		s.m.logger.WarnContext(ctx, "canceled a run again, whose first cancel could not be read", "error", err, versionAttr(version))
		return nil, connect.NewError(connect.CodeUnavailable, errCanceledBefore)
	case err != nil:
		return nil, s.internalError(ctx, "cancel the run", err)
	}
	return connect.NewResponse(&fsmv1.CancelResponse{}), nil
}

// Settle ends a run that a cancel does not reach. A finished or unknown run reports CodeNotFound, and one that
// is not to be settled CodeFailedPrecondition, with the reason.
func (s *adminServer) Settle(ctx context.Context, req *connect.Request[fsmv1.SettleRequest]) (*connect.Response[fsmv1.SettleResponse], error) {
	msg := req.Msg
	version, err := ulid.Parse(msg.GetVersion())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	state, err := s.m.Settle(ctx, SettleRequest{
		Version:      version,
		TypeName:     msg.GetTypeName(),
		ID:           msg.GetId(),
		Action:       msg.GetAction(),
		Reason:       msg.GetReason(),
		Confirmation: msg.GetConfirmation(),
	})
	refused, isRefusal := errors.AsType[*settleRefusal](err)
	switch {
	case errors.Is(err, errInvalidSettle):
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, errors.ErrUnsupported):
		return nil, connect.NewError(connect.CodeUnimplemented, err)
	case errors.Is(err, ErrFsmNotFound):
		return nil, connect.NewError(connect.CodeNotFound, ErrFsmNotFound)
	case isRefusal:
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("%w: %s", ErrSettleRefused, refused.reason))
	case refusedByNode(err) != nil:
		return nil, connect.NewError(connect.CodeUnavailable, refusedByNode(err))
	case err != nil:
		return nil, s.internalError(ctx, "settle the run", err)
	}
	return connect.NewResponse(&fsmv1.SettleResponse{State: state}), nil
}

// Signal records a signal for the run once its name and payload match the run's FSM, and returns
// its ID. A finished or unknown run reports CodeNotFound; an undeclared name or a payload that does
// not decode as its declared type, CodeInvalidArgument.
func (s *adminServer) Signal(ctx context.Context, req *connect.Request[fsmv1.SignalRequest]) (*connect.Response[fsmv1.SignalResponse], error) {
	version, err := ulid.Parse(req.Msg.GetVersion())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	id, err := s.m.SendSignal(ctx, version, req.Msg.GetName(), req.Msg.GetPayload())
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil, connect.NewError(connect.CodeNotFound, ErrFsmNotFound)
	case errors.Is(err, errFSMNotRegistered):
		return nil, connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, errSignalNotDeclared), errors.Is(err, errInvalidSignal):
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	case refusedByNode(err) != nil:
		// Nothing was written: another worker can take the same request.
		return nil, connect.NewError(connect.CodeUnavailable, refusedByNode(err))
	case err != nil:
		return nil, s.internalError(ctx, "signal the run", err)
	}
	return connect.NewResponse(&fsmv1.SignalResponse{Id: id.String()}), nil
}

// Runs lists the versions of the runs recorded for a resource id, oldest first: every one, or the
// newest when the request says how many.
func (s *adminServer) Runs(ctx context.Context, req *connect.Request[fsmv1.RunsRequest]) (*connect.Response[fsmv1.RunsResponse], error) {
	var opts []RunsOptionsFn
	if newest := req.Msg.GetNewest(); newest > 0 {
		opts = append(opts, WithNewest(int(newest)))
	}
	runs, err := s.m.Runs(ctx, req.Msg.GetId(), opts...)
	if err != nil {
		return nil, s.internalError(ctx, "list the runs", err)
	}

	versions := make([]string, len(runs))
	for i, v := range runs {
		versions[i] = v.String()
	}
	return connect.NewResponse(&fsmv1.RunsResponse{Versions: versions}), nil
}

// History returns the archived terminal record for a completed run.
func (s *adminServer) History(ctx context.Context, req *connect.Request[fsmv1.HistoryRequest]) (*connect.Response[fsmv1.HistoryEvent], error) {
	version, err := ulid.Parse(req.Msg.GetRunVersion())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	he, err := s.m.History(ctx, version)
	switch {
	case errors.Is(err, ErrFsmNotFound):
		return nil, connect.NewError(connect.CodeNotFound, ErrFsmNotFound)
	case errors.Is(err, ErrHistoryUnavailable):
		// Not CodeUnavailable, which clients retry at once: it can be days before the record is there.
		return nil, connect.NewError(connect.CodeFailedPrecondition, ErrHistoryUnavailable)
	case err != nil:
		return nil, s.recordError(ctx, version, err)
	}
	last := he.GetLastEvent()
	if text := outcomeText(last.GetHaltKind(), last.GetError()); text != last.GetError() {
		he = proto.Clone(he).(*fsmv1.HistoryEvent)
		he.LastEvent.Error = text
	}
	return connect.NewResponse(he), nil
}

// What a handler answers a client is the library's own words, or is about what the client sent. The
// text of any other error may be storage's, which names buckets, keys and requests: it is logged here
// and not sent. An embedding caller, who has the store's credentials, gets it from the Manager. An error a
// handler halted its run with is the run's outcome and is sent as it is: what it says is the handler's.

// internalError answers for a failure of storage's or the library's own.
func (s *adminServer) internalError(ctx context.Context, doing string, err error) error {
	s.m.logger.ErrorContext(ctx, "failed to "+doing+" over the RPC", "error", err)
	return connect.NewError(connect.CodeInternal, errors.New("failed to "+doing))
}

// outcomeText is a run's recorded error as a client is told it. That of a transition that storage would
// not record has storage's answer in it.
func outcomeText(kind fsmv1.HaltKind, text string) string {
	if kind == fsmv1.HaltKind_HALT_KIND_UNRECORDABLE {
		return "how a transition ended cannot be recorded"
	}
	return text
}

// refusedByNode is the reason this node takes no request, or nil if err is not that.
func refusedByNode(err error) error {
	for _, refusal := range []error{ErrNodeUnregistered, ErrNodeSuperseded, ErrShutdown} {
		if errors.Is(err, refusal) {
			return refusal
		}
	}
	return nil
}

// startError maps an opaque Start failure to a Connect code. An already-running id is not a
// failure the client must fix — it carries the existing version so the caller can wait on it.
func startError(err error) error {
	if are, ok := errors.AsType[*AlreadyRunningError](err); ok {
		return withVersion(connect.NewError(connect.CodeAlreadyExists, are), are.Version)
	}
	// Both of these wrap the storage error behind them, so they are asked first.
	if unknown, ok := errors.AsType[*StartUnknownError](err); ok {
		msg := fmt.Errorf("run %s may have started: wait on it before starting again", unknown.Version)
		return withVersion(connect.NewError(connect.CodeUnknown, msg), unknown.Version)
	}
	if aborted, ok := errors.AsType[*startAborted](err); ok {
		return connect.NewError(connect.CodeAborted, fmt.Errorf("run %s: %w", aborted.record.GetRunVersion(), ErrStartAborted))
	}
	switch {
	case errors.Is(err, errFSMNotRegistered):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, errAmbiguousAction), errors.Is(err, errInvalidResource), errors.Is(err, errQueueConflict), errors.Is(err, ErrIDTooLong):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case refusedByNode(err) != nil:
		// Refused before anything was written, so the client can send it again, to any worker.
		return connect.NewError(connect.CodeUnavailable, refusedByNode(err))
	case errors.Is(err, errResourceHeld):
		return connect.NewError(connect.CodeInternal, errResourceHeld)
	case eventRefused(err):
		return connect.NewError(connect.CodeInvalidArgument, errors.New("the run cannot be recorded: its id or request is too large, or its text is not UTF-8"))
	default:
		return connect.NewError(connect.CodeInternal, errors.New("start failed"))
	}
}

// withVersion puts the run a failed Start is about on its error.
func withVersion(err *connect.Error, version ulid.ULID) error {
	if detail, derr := connect.NewErrorDetail(&fsmv1.StartResponse{Version: version.String()}); derr == nil {
		err.AddDetail(detail)
	}
	return err
}

// startOptionsFromProto translates the wire start options into StartOptionsFn. An unset field is
// omitted; a malformed run_after or parent version is a client error.
func startOptionsFromProto(o *fsmv1.StartOptions) ([]StartOptionsFn, error) {
	if o == nil {
		return nil, nil
	}

	var opts []StartOptionsFn
	if o.GetDelayUntil() > 0 {
		opts = append(opts, WithDelayedStart(time.UnixMilli(o.GetDelayUntil())))
	}
	if v := o.GetRunAfter(); v != "" {
		version, err := ulid.Parse(v)
		if err != nil {
			return nil, errors.New("invalid run_after version")
		}
		opts = append(opts, WithRunAfter(version))
	}
	if q := o.GetQueue(); q != "" {
		queue := WithQueue
		if o.GetExclusive() {
			queue = WithExclusiveQueue
		}
		opts = append(opts, queue(q))
	}
	if p := o.GetParent(); p != "" {
		version, err := ulid.Parse(p)
		if err != nil {
			return nil, errors.New("invalid parent version")
		}
		opts = append(opts, WithParent(version))
	}
	return opts, nil
}
