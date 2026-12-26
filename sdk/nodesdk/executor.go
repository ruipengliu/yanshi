// Package nodesdk is the device-side SDK embedded in a HostApp to expose local capabilities as a yanshi Node.
//
// A HostApp declares Capabilities with handler functions; the SDK manages connections, reconnection,
// and call_id-deduplicated execution so duplicate deliveries do not execute twice.
package nodesdk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// ErrFailedConfirmed is reserved for business failures confirmed to have failed.
// Ordinary errors cannot prove whether a side effect already took place.
var ErrFailedConfirmed = errors.New("capability failed")

// ErrCallConflict means that a call ID already belongs to a different command.
var ErrCallConflict = errors.New("nodesdk: call identity conflict")

// Handler may return business error content alongside ErrFailedConfirmed. Other errors leave the outcome unknown.
type Handler func(ctx context.Context, argumentsJSON string) ([]*v2.ContentBlock, error)

type Capability struct {
	Spec    *v2.CapabilitySpec
	Handler Handler
}

type invocationKey struct{}

// Invocation returns the active v2.Invoke (session, exec, call_id, etc.) for the running capability handler,
// allowing handlers to associate uploaded artifacts with the right session.
func Invocation(ctx context.Context) *v2.Invoke {
	inv, _ := ctx.Value(invocationKey{}).(*v2.Invoke)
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
	Result *v2.InvokeResult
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

// ForgetCapability is the reserved capability name used by the platform to deliver per-session local record deletion
// over offline inbox delivery and retries.
const ForgetCapability = "__forget_session"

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
	// forgotten 是本进程中已清除记录的 Session 及清除时间。清除时仍在执行的调用之后才写下结果，
	// 写下后复查这里并删除（"先写、后查"），否则个人数据会在清除之后留在设备上。
	// 只需在进程内记住：进程退出时正在执行的调用随之结束，不会再写入。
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

func (e *Executor) Specs() []*v2.CapabilitySpec {
	out := make([]*v2.CapabilitySpec, 0, len(e.caps))
	for _, c := range e.caps {
		out = append(out, c.Spec)
	}
	return out
}

func errorResult(callID, msg string) *v2.InvokeResult {
	return &v2.InvokeResult{CallId: callID, OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED.Enum(), IsError: true,
		Content: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: msg}}}}}
}

func expiredResult(callID string, initial State) *v2.InvokeResult {
	if initial == StateNew {
		return errorResult(callID, "deadline exceeded before execution; the call was not executed")
	}
	res := errorResult(callID, "outcome unknown: deadline exceeded after execution started; it was not retried")
	res.OutcomeKnowledge = v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
	return res
}

// Execute runs an invocation or replays its stored result. Returns nil if the same call_id is already in flight.
func (e *Executor) Execute(ctx context.Context, inv *v2.Invoke) (*v2.InvokeResult, error) {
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

	if inv.GetCapability() == ForgetCapability {
		// 目标 Session 在参数中：该调用本身不属于任何 Session，不会随 Session 的清理被撤回。
		var args struct {
			SessionID string `json:"session_id"`
		}
		if err := json.Unmarshal([]byte(inv.GetArgumentsJson()), &args); err != nil || args.SessionID == "" {
			return errorResult(id, "forget: session_id is required"), nil
		}
		// 先记、后清：此后完成的调用会发现标记并删除自己写下的记录；正在执行的随之取消。
		e.mu.Lock()
		e.forgotten[args.SessionID] = e.now()
		for _, r := range e.inflight {
			if r.sessionID == args.SessionID {
				r.cancel()
			}
		}
		e.mu.Unlock()
		if err := e.ledger.Forget(args.SessionID); err != nil {
			return nil, err
		}
		return &v2.InvokeResult{CallId: id, OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum(), Content: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "forgotten"}}}}}, nil
	}
	rec, err := e.ledger.Get(id)
	if err != nil {
		return nil, err
	}
	if rec.EffectID != "" {
		return nil, ErrControlledRejected
	}
	sid := inv.GetSessionId()
	binding, err := invocationBinding(inv)
	if err != nil {
		return nil, err
	}
	if rec.State != StateNew && (rec.SessionID != sid || (rec.CommandBindingSHA256 != "" && rec.CommandBindingSHA256 != binding)) {
		return nil, ErrCallConflict
	}
	// 写下记录之后复查：执行期间 Session 被清除时删除刚写下的记录（无论成功、出错还是被取消）。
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
	var res *v2.InvokeResult
	switch {
	case expired():
		res = expiredResult(id, initial)
	case initial == StateStarted && (!ok || !c.Spec.GetIdempotent()):
		res = errorResult(id, "outcome unknown: the app stopped while executing this call; it was not retried")
		res.OutcomeKnowledge = v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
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
		// 落盘期间可能过期。只有本次进入时为 StateNew，才能确认从未执行。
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

// 将普通调用绑定到原始参数字节。下次送达可以更新截止时间，不能更改业务命令。
func invocationBinding(inv *v2.Invoke) (string, error) {
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&v2.Invoke{
		SessionId: inv.GetSessionId(), ExecId: inv.GetExecId(), CallId: inv.GetCallId(),
		Capability: inv.GetCapability(), ArgumentsJson: inv.GetArgumentsJson(),
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// 内置账本额外持有本地执行锁。分布式接收方通过投递号和条件提交判断所有权。
type callLocker interface {
	tryBeginCall(string) (release func(), err error)
}

// begin 让两种协议共享同一去重与删除屏障。不得在执行器互斥锁内等待文件操作。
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

func runHandler(ctx context.Context, h Handler, inv *v2.Invoke) (*v2.InvokeResult, error) {
	id := inv.CallId
	content, err := invokeHandler(h, context.WithValue(ctx, invocationKey{}, inv), inv.ArgumentsJson)
	if err == nil {
		return &v2.InvokeResult{CallId: id, OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum(), Content: validUTF8(content)}, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	res := errorResult(id, err.Error())
	if !errors.Is(err, ErrFailedConfirmed) {
		res.OutcomeKnowledge = v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN.Enum()
	}
	if len(content) > 0 {
		res.Content = content
	}
	res.Content = validUTF8(res.Content)
	return res, nil
}

// 宿主处理函数可能在动作生效后异常退出，仍须落盘并阻止重复执行。
func invokeHandler(h Handler, ctx context.Context, args string) (content []*v2.ContentBlock, err error) {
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

// validUTF8 替换文本中的非法 UTF-8 字节：处理函数可能返回按字节截断的文件内容，
// 而 protobuf 拒绝序列化非法 UTF-8，结果将无法回传，调用只能等到超时。
func validUTF8(blocks []*v2.ContentBlock) []*v2.ContentBlock {
	for _, b := range blocks {
		if t := b.GetText(); t != nil && !utf8.ValidString(t.GetText()) {
			t.Text = strings.ToValidUTF8(t.GetText(), "\uFFFD")
		}
	}
	return blocks
}
