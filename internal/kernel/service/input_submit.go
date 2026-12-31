package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type SubmitResult struct {
	// Duplicate 为 true 表示同一 InputID 的输入此前已生效：本次没有写入，其余字段是首次的结果。
	Duplicate bool
	ExecID    string
	// Steered 为 true 表示输入并入了进行中的执行，而非开启新执行。
	Steered bool
}

// MaxInputIDLen 是客户端输入 ID 的长度上限。
const MaxInputIDLen = 128

// Submit 提交用户输入：有活跃 Run 时作为 Steer，否则开启新 Run。
func (s *Service) Submit(ctx context.Context, sessionID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return s.SubmitWithID(ctx, sessionID, "", input)
}

// SubmitWithID 与 Submit 相同，但带客户端生成的输入 ID：结果未知（连接断开）时以同一 ID 重新提交是安全的，
// 已生效的输入返回首次的结果（Duplicate），不会重复写入。
func (s *Service) SubmitWithID(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input})
}

// SubmitDelegated 提交委托给子 Session 的任务：语义同 SubmitWithID，但不经 Submit
// 准入——子 Run 是进行中的父 Run 的一部分，不是新的交互请求。copies 是派发时复制进子 Session 的
// 工件，与输入同批写入；输入中引用它们的媒体块照常按本 Session 的工件校验。
func (s *Service) SubmitDelegated(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock, copies []*v1.ArtifactCopied) (*SubmitResult, error) {
	return s.submitInput(ctx, sessionID, submittedInput{inputID: inputID, blocks: input, delegated: true, copies: copies})
}

type submittedInput struct {
	inputID   string
	blocks    []*v1.ContentBlock
	delegated bool
	copies    []*v1.ArtifactCopied
}

// preparedInput 固定本次策略检查的输入。冲突只重算决策，不把审核结果移给其他输入。
type preparedInput struct {
	submittedInput
	checkedThrough uint64
}

func (s *Service) submitInput(ctx context.Context, sessionID string, in submittedInput) (*SubmitResult, error) {
	span := s.Tracer.Start(tracing.ExecSubmit, tracing.Session(sessionID))
	if len(in.blocks) == 0 {
		return nil, fmt.Errorf("%w: empty input", ErrInvalid)
	}
	if err := checkInputID(in.inputID); err != nil {
		return nil, err
	}
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if span != nil && in.delegated {
		span.Set(tracing.LinkRun(st.Created.GetParent().GetExecId()))
	}
	p := preparedInput{submittedInput: in}
	if prior, err := s.prepareInput(ctx, st, &p); prior != nil || err != nil {
		return prior, err
	}
	var result *SubmitResult
	var prev time.Time
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		decision, res, err := s.decideInput(ctx, st, &p)
		result, prev = res, st.Executions.LastRequestedAt()
		return decision, err
	})
	return s.finishSubmit(ctx, st, prev, result, err, span)
}

func (s *Service) prepareInput(ctx context.Context, st *session.State, p *preparedInput) (*SubmitResult, error) {
	// 在策略检查和准入前取回首次回执，重试沿用已经确定的结果。
	prior, err := s.submitReceipt(ctx, st, p)
	if prior != nil || err != nil {
		return prior, gone(st.SessionID, err)
	}
	p.checkedThrough = st.Seq
	if err := checkStructuredContext(p.blocks); err != nil {
		return nil, err
	}
	if p.blocks, err = s.normalizeMedia(ctx, st.SessionID, p.blocks); err != nil {
		return nil, err
	}
	return nil, s.moderateInput(ctx, st, p.blocks)
}

func (s *Service) decideInput(ctx context.Context, st *session.State, p *preparedInput) (session.Decision, *SubmitResult, error) {
	prior, err := s.submitReceipt(ctx, st, p)
	if prior != nil || err != nil {
		return session.Decision{}, prior, err
	}
	if st.Closed != nil {
		return session.Decision{}, nil, fmt.Errorf("%w: session %s is closed", ErrConflict, st.SessionID)
	}
	decision := session.Decision{Wake: true}
	res := &SubmitResult{}
	if active := st.Active(); active != nil {
		in := &v1.InputAccepted{ExecId: active.ExecID, InputId: p.inputID, Input: p.blocks, Steered: true}
		decision.Events = []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: in}}}
		res.ExecID, res.Steered = active.ExecID, true
	} else {
		req := &v1.InputAccepted{Input: p.blocks, InputId: p.inputID}
		decision, err = s.newExecutionInput(ctx, st, req, !p.delegated)
		if err != nil {
			return session.Decision{}, nil, err
		}
		res.ExecID = req.GetExecId()
	}
	if len(p.copies) > 0 {
		events := make([]*v1.Event, 0, len(p.copies)+len(decision.Events))
		for _, c := range p.copies {
			events = append(events, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: c}})
		}
		decision.Events = append(events, decision.Events...)
	}
	// 仅新接受的输入与唤醒同批提交，重放返回零事件。
	return decision, res, nil
}

// finishSubmit 共用写入后的 touch；丢响应重试只返回首次结果，不重复更新索引。
func (s *Service) finishSubmit(ctx context.Context, st *session.State, prev time.Time, res *SubmitResult, err error, span *tracing.Span) (*SubmitResult, error) {
	sessionID, endUser := st.SessionID, st.Created.GetEndUser()
	if errors.Is(err, workqueue.ErrFull) && !errors.Is(err, session.ErrGone) {
		return nil, overloaded(st.Created.GetBusinessLine(), s.Store.Clock.Now(), time.Second)
	}
	if err != nil {
		return nil, gone(sessionID, err)
	}
	if res.Duplicate {
		return res, nil
	}
	// 此时提交及唤醒已生效，索引更新有独立的失败路径。
	span.Set(tracing.Exec(res.ExecID))
	span.End(tracing.OK)
	// 按 TouchEvery 分段：输入与上一个执行落在不同段时更新。
	if err := s.touch(ctx, endUser, sessionID, prev); err != nil {
		return res, err
	}
	return res, nil
}

// submitReceipt 按接受输入的独立键返回首次回执。
func (s *Service) submitReceipt(ctx context.Context, st *session.State, p *preparedInput) (*SubmitResult, error) {
	// 普通输入的接受索引是固定前缀的投影。第一次决策沿用检查前的未命中；
	// 并发追加会使提交冲突，SyncAfterConflict 推进水位后必须重查。
	if p.checkedThrough != 0 && p.checkedThrough == st.Seq {
		return nil, nil
	}
	return s.duplicateInput(ctx, st, p.inputID)
}

func (s *Service) duplicateInput(ctx context.Context, st *session.State, inputID string) (*SubmitResult, error) {
	if inputID == "" {
		return nil, nil
	}
	hits, err := s.inputAcceptances(ctx, st, inputID)
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}
	if err := s.checkSessionAccess(ctx, st); err != nil {
		return nil, err
	}
	switch len(hits) {
	case 1:
		hit := hits[0]
		return &SubmitResult{Duplicate: true, ExecID: hit.ExecID, Steered: hit.Kind != "requested"}, nil
	default:
		return nil, inputAcceptedMoreThanOnce()
	}
}
