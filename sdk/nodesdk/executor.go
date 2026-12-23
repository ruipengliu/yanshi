// Package nodesdk 是嵌入 HostApp 的设备端 SDK：把本地能力作为 Node 接入 yanshi。
//
// HostApp 只需声明 Capability 并提供处理函数；SDK 负责连接、断线重连，
// 以及以 call_id 为键的去重执行，保证重复投递不会重复执行（ADR-0002）。
package nodesdk

import (
	"context"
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

// ErrFailedConfirmed 仅供有确证的业务失败使用。普通错误无法证明动作是否已经生效。
var ErrFailedConfirmed = errors.New("capability failed")

// Handler 可随 ErrFailedConfirmed 返回业务错误正文。其余错误保留为结果未知。
type Handler func(ctx context.Context, argumentsJSON string) ([]*v2.ContentBlock, error)

type Capability struct {
	Spec    *v2.CapabilitySpec
	Handler Handler
}

type invocationKey struct{}

// Invocation 返回当前正在执行的调用（Session、Run、call_id 等），供能力处理函数使用，
// 例如把上传的工件归属到正确的 Session。
func Invocation(ctx context.Context) *v2.Invoke {
	inv, _ := ctx.Value(invocationKey{}).(*v2.Invoke)
	return inv
}

type State int

const (
	StateNew State = iota
	// StateStarted 已开始执行、尚无结果。崩溃后重启看到此状态，说明执行可能已产生副作用。
	StateStarted
	StateDone
)

type Record struct {
	State  State
	Result *v2.InvokeResult
	// SessionID 与 UpdatedAt 用于按 Session 清除与按保留期清理（ADR-0015）。
	SessionID                 string
	UpdatedAt                 time.Time
	EffectID                  string
	DispatchEpoch, DeliveryNo uint64
	ExecutionJTI, ApprovalJTI string
	CommandBindingSHA256      string
	FirstStartedAt            time.Time
}

// Ledger 持久记录每个 call_id 的执行状态。实现必须在 Put 返回前落盘，
// 否则 App 被杀后可能重复执行有副作用的调用。
//
// 调用结果可能含有个人数据：Session 删除时由 Forget 清除，其余记录由 Prune 按保留期清理。
type Ledger interface {
	// Get 返回记录；不存在时返回 State 为 StateNew 的记录。
	Get(callID string) (*Record, error)
	Put(callID string, r *Record) error
	// Forget 删除属于该 Session 的全部记录。
	Forget(sessionID string) error
	// Prune 删除最后更新早于 before 的记录。
	Prune(before time.Time) error
}

// ForgetCapability 是保留的能力名：平台以它投递"清除某 Session 的本地记录"，
// 复用 Inbox 的离线投递与重试（ADR-0015）。
const ForgetCapability = "__forget_session"

// DefaultLedgerRetention 是设备端账本记录的默认保留期。
const DefaultLedgerRetention = 7 * 24 * time.Hour

// Executor 以 call_id 去重地执行调用。并发安全。
type Executor struct {
	// Now 在开始使用 Executor 前设置，缺省使用本机时钟。
	Now        func() time.Time
	caps       map[string]Capability
	ledger     Ledger
	controlled ControlledConfig

	mu       sync.Mutex
	inflight map[string]running
	// forgotten 是本进程中已清除记录的 Session 及清除时间。清除时仍在执行的调用之后才写下结果，
	// 写下后复查这里并删除（"先写、后查"，ADR-0015），否则个人数据会在清除之后留在设备上。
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

// Execute 执行或复用一次调用的结果。同一 call_id 正在执行时返回 nil（结果会由正在执行的那次返回）。
func (e *Executor) Execute(ctx context.Context, inv *v2.Invoke) (*v2.InvokeResult, error) {
	id := inv.GetCallId()
	ctx, finish, gone := e.begin(ctx, id, inv.GetSessionId())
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
	if rec.EffectID != "" || rec.CommandBindingSHA256 != "" {
		return nil, ErrControlledRejected
	}
	sid := inv.GetSessionId()
	// 写下记录之后复查：执行期间 Session 被清除时删除刚写下的记录（无论成功、出错还是被取消）。
	defer func() {
		if e.wasForgotten(sid) {
			_ = e.ledger.Forget(sid)
		}
	}()
	initial := rec.State
	if initial == StateDone {
		return proto.CloneOf(rec.Result), nil
	}
	expired := func() bool {
		return inv.GetDeadline() != nil && !e.now().Before(inv.GetDeadline().AsTime())
	}
	c, ok := e.caps[inv.GetCapability()]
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
		if err := e.ledger.Put(id, &Record{State: StateStarted, SessionID: sid, UpdatedAt: e.now()}); err != nil {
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
	if err := e.ledger.Put(id, &Record{State: StateDone, Result: proto.CloneOf(res), SessionID: sid, UpdatedAt: e.now()}); err != nil {
		return nil, err
	}
	return res, nil
}

// begin 让两种协议共享同一去重与删除屏障。
func (e *Executor) begin(ctx context.Context, id, sid string) (context.Context, func(), bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, busy := e.inflight[id]; busy {
		return ctx, nil, false
	}
	if _, gone := e.forgotten[sid]; gone && sid != "" {
		return ctx, nil, true
	}
	ctx, cancel := context.WithCancel(ctx)
	e.inflight[id] = running{cancel: cancel, sessionID: sid}
	return ctx, func() {
		e.mu.Lock()
		delete(e.inflight, id)
		e.mu.Unlock()
		cancel()
	}, false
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

// Status 返回最近一次落盘状态的副本。执行中的调用在处理函数开始前已记录为 StateStarted。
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

// Cancel 取消正在执行的调用（尽力而为）。
func (e *Executor) Cancel(callID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if r, ok := e.inflight[callID]; ok {
		r.cancel()
	}
}

// Prune 按保留期清理账本，并忘掉同样久远的清除标记（那时正在执行的调用早已结束）。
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
