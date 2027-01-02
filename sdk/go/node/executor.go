// Package node is the device-side SDK embedded in a HostApp to expose local capabilities as a yanshi Node.
//
// A HostApp declares Capabilities with handler functions; the SDK manages connections, reconnection,
// and call_id-deduplicated execution so duplicate deliveries do not execute twice.
package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ErrFailedConfirmed is reserved for business failures confirmed to have failed.
// Ordinary errors cannot prove whether a side effect already took place.
var ErrFailedConfirmed = errors.New("capability failed")

// ErrCallConflict means a stored call cannot be bound to the supplied command.
var ErrCallConflict = errors.New("node: call identity conflict")

// Handler may return business error content alongside ErrFailedConfirmed. Other errors leave the outcome unknown.
type Handler func(ctx context.Context, argumentsJSON string) ([]*v1.ContentBlock, error)

type Capability struct {
	Spec    *v1.CapabilitySpec
	Handler Handler
}

type invocationKey struct{}

// Invocation returns the active v1.DispatchInvoke (session, exec, call_id, etc.) for the running capability handler,
// allowing handlers to associate uploaded artifacts with the right session.
func Invocation(ctx context.Context) *v1.DispatchInvoke {
	inv, _ := ctx.Value(invocationKey{}).(*v1.DispatchInvoke)
	return inv
}

type State int

const (
	StateNew State = iota
	// StateStarted indicates execution has started with no result yet. Seeing it after a crash means side effects may already have occurred.
	StateStarted
	StateDone
)

type Record struct {
	State  State
	Result *v1.InvokeResult
	// SessionID and UpdatedAt are used for per-session deletion and retention pruning.
	SessionID                 string
	UpdatedAt                 time.Time
	EffectID                  string
	DispatchEpoch, DeliveryNo uint64
	ExecutionJTI, ApprovalJTI string
	CommandBindingSHA256      string
	FirstStartedAt            time.Time
}

// Ledger durably records execution state per call_id. Implementations must persist before Put returns
// so side-effecting calls are not re-executed after an app restart.
//
// Invocation results may contain personal data: Forget removes records for deleted sessions, and Prune removes expired records.
type Ledger interface {
	// Get returns the record for callID, or a Record with StateNew if not found.
	Get(callID string) (*Record, error)
	Put(callID string, r *Record) error
	// Forget deletes all records belonging to sessionID.
	Forget(sessionID string) error
	// Prune deletes records last updated before before.
	Prune(before time.Time) error
}

// DefaultLedgerRetention is the default retention period for device-side ledger records.
const DefaultLedgerRetention = 7 * 24 * time.Hour

// Executor executes invocations deduplicated by call_id. Safe for concurrent use.
type Executor struct {
	// Now overrides the clock used by Executor; set before first use. Defaults to time.Now.
	Now        func() time.Time
	caps       map[string]Capability
	ledger     Ledger
	controlled ControlledConfig

	mu       sync.Mutex
	inflight map[string]running
	// forgotten tracks sessions cleared in this process and the clear timestamp. An invocation still running
	// when a session is cleared may finish writing its record afterward; rechecking here after writing
	// ("write then check") ensures personal data is deleted rather than left on the device.
	// Process-local memory suffices because in-flight invocations exit when the process terminates.
	forgotten map[string]time.Time
}

type running struct {
	cancel    context.CancelFunc
	sessionID string
}

func NewExecutor(ledger Ledger, caps ...Capability) *Executor {
	e := &Executor{caps: map[string]Capability{}, ledger: ledger, inflight: map[string]running{}, forgotten: map[string]time.Time{}}
	for _, c := range caps {
		e.caps[c.Spec.GetName()] = c
	}
	return e
}

func (e *Executor) Specs() []*v1.CapabilitySpec {
	out := make([]*v1.CapabilitySpec, 0, len(e.caps))
	for _, c := range e.caps {
		out = append(out, c.Spec)
	}
	return out
}

func errorResult(callID, msg string) *v1.InvokeResult {
	return &v1.InvokeResult{CallId: callID, OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED.Enum(), IsError: true,
		Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: msg}}}}}
}

func expiredResult(callID string, initial State) *v1.InvokeResult {
	if initial == StateNew {
		return errorResult(callID, "deadline exceeded before execution; the call was not executed")
	}
	res := errorResult(callID, "outcome unknown: deadline exceeded after execution started; it was not retried")
	res.OutcomeKnowledge = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
	return res
}

// Execute runs an invocation or replays its stored result. Returns nil if the same call_id is already in flight.
func (e *Executor) Execute(ctx context.Context, inv *v1.DispatchInvoke) (*v1.InvokeResult, error) {
	id := inv.GetCallId()
	ctx, finish, gone, err := e.begin(ctx, id, inv.GetSessionId())
	if err != nil {
		return nil, err
	}
	if gone {
		return errorResult(id, "the session has been deleted; the call was not executed"), nil
	}
	if finish == nil {
		return nil, nil
	}
	defer finish()

	rec, err := e.ledger.Get(id)
	if err != nil {
		return nil, err
	}
	if rec == nil || (rec.State != StateNew && rec.State != StateStarted && rec.State != StateDone) {
		return nil, ErrCallConflict
	}
	if rec.EffectID != "" {
		return nil, ErrControlledRejected
	}
	sid := inv.GetSessionId()
	binding, err := invocationBinding(inv)
	if err != nil {
		return nil, err
	}
	if rec.State != StateNew && (rec.SessionID != sid || rec.CommandBindingSHA256 != binding) {
		return nil, ErrCallConflict
	}
	// Recheck after persisting the record: delete it immediately if the session was cleared while executing (regardless of outcome).
	defer func() {
		if e.wasForgotten(sid) {
			_ = e.ledger.Forget(sid)
		}
	}()
	initial := rec.State
	if initial == StateDone {
		if rec.Result == nil || rec.Result.CallId != id {
			return nil, ErrCallConflict
		}
		return proto.CloneOf(rec.Result), nil
	}
	expired := func() bool {
		return inv.GetDeadline() != nil && !e.now().Before(inv.GetDeadline().AsTime())
	}
	c, ok := e.caps[inv.GetCapability()]
	saved := Record{SessionID: sid, CommandBindingSHA256: binding, FirstStartedAt: rec.FirstStartedAt}
	save := e.ledger.Put
	var res *v1.InvokeResult
	switch {
	case expired():
		res = expiredResult(id, initial)
	case initial == StateStarted && (!ok || !c.Spec.GetIdempotent()):
		res = errorResult(id, "outcome unknown: the app stopped while executing this call; it was not retried")
		res.OutcomeKnowledge = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
	case !ok:
		res = errorResult(id, fmt.Sprintf("capability %q is not provided by this node", inv.GetCapability()))
	default:
		saved.State, saved.UpdatedAt = StateStarted, e.now()
		if saved.FirstStartedAt.IsZero() {
			saved.FirstStartedAt = saved.UpdatedAt
		}
		if al, ok := e.ledger.(AtomicLedger); ok {
			save = al.CompleteStarted
		}
		if err := e.ledger.Put(id, &saved); err != nil {
			return nil, err
		}
		// The record may expire while being persisted; only StateNew on entry guarantees it never ran.
		if expired() {
			res = expiredResult(id, initial)
			break
		}
		res, err = runHandler(ctx, c.Handler, inv)
		if err != nil {
			return nil, err
		}
	}
	saved.State, saved.Result, saved.UpdatedAt = StateDone, proto.CloneOf(res), e.now()
	if err := save(id, &saved); err != nil {
		return nil, err
	}
	return res, nil
}

// Bind an ordinary invocation to its raw parameter bytes. Redeliveries may extend the deadline but cannot alter the command.
func invocationBinding(inv *v1.DispatchInvoke) (string, error) {
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&v1.DispatchInvoke{
		SessionId: inv.GetSessionId(), ExecId: inv.GetExecId(), CallId: inv.GetCallId(),
		Capability: inv.GetCapability(), ParamsJson: inv.GetParamsJson(),
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// Built-in ledgers additionally hold a local execution lock; distributed receivers determine ownership via delivery_no and conditional commits.
type callLocker interface {
	tryBeginCall(string) (release func(), err error)
}

// begin shares deduplication and erasure barriers across both protocols; never wait on file I/O while holding the executor mutex.
func (e *Executor) begin(ctx context.Context, id, sid string) (context.Context, func(), bool, error) {
	if id == "" {
		return ctx, nil, false, ErrCallConflict
	}
	e.mu.Lock()
	if _, busy := e.inflight[id]; busy {
		e.mu.Unlock()
		return ctx, nil, false, nil
	}
	if _, gone := e.forgotten[sid]; gone && sid != "" {
		e.mu.Unlock()
		return ctx, nil, true, nil
	}
	run, cancel := context.WithCancel(ctx)
	e.inflight[id] = running{cancel: cancel, sessionID: sid}
	e.mu.Unlock()
	var release func()
	finish := func() {
		if release != nil {
			release()
		}
		e.mu.Lock()
		delete(e.inflight, id)
		e.mu.Unlock()
		cancel()
	}
	if l, ok := e.ledger.(callLocker); ok {
		var err error
		release, err = l.tryBeginCall(id)
		if err != nil || release == nil {
			finish()
			return ctx, nil, false, err
		}
	}
	return run, finish, false, nil
}

func runHandler(ctx context.Context, h Handler, inv *v1.DispatchInvoke) (*v1.InvokeResult, error) {
	id := inv.CallId
	content, err := invokeHandler(context.WithValue(ctx, invocationKey{}, inv), h, string(inv.GetParamsJson()))
	if err == nil {
		return &v1.InvokeResult{CallId: id, OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum(), Content: validUTF8(content)}, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	res := errorResult(id, err.Error())
	if !errors.Is(err, ErrFailedConfirmed) {
		res.OutcomeKnowledge = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
	}
	if len(content) > 0 {
		res.Content = content
	}
	res.Content = validUTF8(res.Content)
	return res, nil
}

// A host handler may panic after its action takes effect; persist the failure and prevent duplicate execution.
func invokeHandler(ctx context.Context, h Handler, args string) (content []*v1.ContentBlock, err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("capability handler panicked")
		}
	}()
	return h(ctx, args)
}

// Status returns a copy of the latest persisted record. In-flight calls are recorded as StateStarted before invoking the handler.
func (e *Executor) Status(callID string) (*Record, error) {
	rec, err := e.ledger.Get(callID)
	if err != nil {
		return nil, err
	}
	snapshot := *rec
	snapshot.Result = proto.CloneOf(rec.Result)
	return &snapshot, nil
}

func (e *Executor) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

func (e *Executor) wasForgotten(sessionID string) bool {
	if sessionID == "" {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.forgotten[sessionID]
	return ok
}

// Cancel cancels an in-flight invocation on a best-effort basis.
func (e *Executor) Cancel(callID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if r, ok := e.inflight[callID]; ok {
		r.cancel()
	}
}

// Forget marks sessionID as deleted, cancels in-flight invocations for it, and removes its ledger records.
func (e *Executor) Forget(sessionID string) error {
	if sessionID == "" {
		return errors.New("forget: session_id is required")
	}
	// Record first, then purge: invocations finishing afterward see the marker and delete their own records; running ones are cancelled.
	e.mu.Lock()
	e.forgotten[sessionID] = e.now()
	for _, r := range e.inflight {
		if r.sessionID == sessionID {
			r.cancel()
		}
	}
	e.mu.Unlock()
	return e.ledger.Forget(sessionID)
}

// Prune removes ledger records older than before and drops equally old forgotten-session markers.
func (e *Executor) Prune(before time.Time) error {
	e.mu.Lock()
	for sid, at := range e.forgotten {
		if at.Before(before) {
			delete(e.forgotten, sid)
		}
	}
	e.mu.Unlock()
	return e.ledger.Prune(before)
}

// validUTF8 replaces invalid UTF-8 bytes in text: handlers may return byte-truncated file contents,
// whereas protobuf rejects invalid UTF-8 during marshaling, preventing the result from being sent back.
func validUTF8(blocks []*v1.ContentBlock) []*v1.ContentBlock {
	for _, b := range blocks {
		if t := b.GetText(); t != nil && !utf8.ValidString(t.GetText()) {
			t.Text = strings.ToValidUTF8(t.GetText(), "\uFFFD")
		}
	}
	return blocks
}
