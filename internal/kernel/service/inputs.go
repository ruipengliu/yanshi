package service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

// ErrOverloaded 与 OverloadedError 统一定义于 workqueue，此处保留别名兼容上层错误分类与调用方。
var ErrOverloaded = workqueue.ErrOverloaded

type (
	OverloadedError = workqueue.OverloadedError
	QueueAdmission  = workqueue.QueueAdmission
)

func overloaded(businessLine string, now time.Time, retry time.Duration) error {
	return workqueue.Overloaded(businessLine, now, retry)
}

// queueAdmission 仅使用会话里已经确认的归属。各网关沿用同一会话密钥，
// 通过独立用途前缀隔离幂等会话 ID。队列不保存用户原文，也不按路由槽位猜测用户身份。
func (s *Service) queueAdmission(line, user string) (workqueue.Admission, error) {
	a := workqueue.Admission{MaxReady: s.MaxReadyPerClass, MaxActivePerUser: s.MaxActivePerUser}
	if a.MaxActivePerUser > 0 {
		if len(s.SessionKeySecret) < 32 || line == "" || user == "" || strings.ContainsRune(line, 0) || strings.ContainsRune(user, 0) {
			return workqueue.Admission{}, errors.New("service: user admission requires a session key and valid session ownership")
		}
		mac := hmac.New(sha256.New, s.SessionKeySecret)
		_, _ = mac.Write([]byte("yanshi.queue-user.v1\x00" + line + "\x00" + user))
		a.UserTag = workqueue.UserTag(mac.Sum(nil))
	}
	return a, nil
}

// checkInputPolicy 在写日志之前调用统一的外部策略 SPI（未配置时放行）。
// CheckInputPolicy 在输入或交互响应落盘前调用统一外部策略评估器。
func (s *Service) CheckInputPolicy(ctx context.Context, st *session.State) error {
	if st == nil || st.Created == nil {
		return nil
	}
	return s.checkInputPolicy(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser(), st.SessionID)
}

func (s *Service) checkInputPolicy(ctx context.Context, businessLine, endUser, sessionID string) error {
	if s.Policy == nil {
		return nil
	}
	return s.Policy.CheckInput(ctx, businessLine, endUser, sessionID)
}

// admitRun 是开启新执行之前的准入检查（admission 为 false 时跳过，如委托子执行）。
func (s *Service) admitRun(ctx context.Context, st *session.State, admission bool) error {
	if admission && s.Admission != nil {
		req := spipolicy.AdmissionRequest{
			Tenant: spi.TenantContext{
				BusinessLine: st.Created.GetBusinessLine(),
				EndUser:      st.Created.GetEndUser(),
			},
			SessionID: st.SessionID,
		}
		if err := s.Admission.Admit(ctx, req); err != nil {
			var ov *OverloadedError
			if errors.As(err, &ov) {
				return err
			}
			return ErrOverloaded
		}
	}
	return nil
}

// CheckClientInput 在传输层解码事件级字段后拒绝定时与重答标记；普通 Submit API 不接收这些字段。
func CheckClientInput(input []*v1.ContentBlock, mark *v1.ScheduleMark, redoOf ...string) error {
	return core.CheckClientInput(input, mark, redoOf...)
}

// newExecutionInput 只在决定开启新执行的那次重算中检查准入。插话在冲突后可能变成新执行。
func (s *Service) newExecutionInput(ctx context.Context, st *session.State, req *v1.InputAccepted, admission bool) (session.Decision, error) {
	if err := s.admitRun(ctx, st, admission); err != nil {
		return session.Decision{}, err
	}
	if req.GetRedoOf() != "" {
		// 补齐所读前缀，旧执行的交互必须与本次重答一起失效。
		if _, err := s.lookupInteraction(ctx, st, ""); err != nil {
			return session.Decision{}, err
		}
	}
	req.ExecId = "exec_" + s.Store.IDs()
	d := session.Decision{Events: []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: req}}}, Wake: true}
	if admission {
		var err error
		d.Admission, err = s.queueAdmission(st.Created.GetBusinessLine(), st.Created.GetEndUser())
		if err != nil {
			return session.Decision{}, err
		}
	}
	return d, nil
}

// WithDevice 返回注明了用户所在设备的输入（返回新切片，不修改调用方的输入）。
func WithDevice(input []*v1.ContentBlock, device string, override bool) []*v1.ContentBlock {
	return core.WithDevice(input, device, override)
}

// 结构化上下文各字段上限：它随每条输入进入日志与上下文窗口，过长会挤占窗口。
const (
	MaxStructuredContextSchemaURI = core.MaxStructuredContextSchemaURI
	MaxStructuredContextMediaType = core.MaxStructuredContextMediaType
	MaxStructuredContextBytes     = core.MaxStructuredContextBytes
)

// normalizeMedia 把输入中的 Media 规范为本 Session 工件的引用：
//   - 不接受内联的字节：Event 中只放引用，文件内容不进日志；内容安全检查的也是工件，与模型看到的一致；
//   - 不接受其他地址（http 链接等）：模型适配器会把它直接交给模型，绕过内容安全检查；
//   - 类型、大小、名称取自工件的元数据，而不是客户端自报的值。
//
// 返回新的切片，不修改调用方的输入。
func (s *Service) normalizeMedia(ctx context.Context, sessionID string, input []*v1.ContentBlock) ([]*v1.ContentBlock, error) {
	out, cloned := input, false
	for i, b := range input {
		m := b.GetMedia()
		if m == nil {
			continue
		}
		if len(m.GetData()) > 0 {
			return nil, fmt.Errorf("%w: media must reference an uploaded artifact, not carry inline data", ErrInvalid)
		}
		id, ok := artifact.ParseURI(m.GetUri())
		if !ok {
			return nil, fmt.Errorf("%w: media uri must be an artifact:// reference", ErrInvalid)
		}
		if s.Artifacts == nil {
			continue
		}
		meta, err := s.Artifacts.Stat(ctx, sessionID, id)
		if errors.Is(err, artifact.ErrNotFound) || (err == nil && meta.SessionID != sessionID) {
			// 别的 Session 的工件与不存在的同样回答，不透露它是否存在。
			return nil, fmt.Errorf("%w: artifact %s not found in this session", ErrInvalid, id)
		}
		if err != nil {
			return nil, err
		}
		if !cloned {
			out, cloned = slices.Clone(input), true
		}
		out[i] = meta.Block()
	}
	return out, nil
}

// moderateInput 调用统一输入策略 SPI 校验写前输入准入，拒绝或不可用时均不写日志。
func (s *Service) moderateInput(ctx context.Context, st *session.State, _ []*v1.ContentBlock) error {
	return s.checkInputPolicy(ctx, st.Created.GetBusinessLine(), st.Created.GetEndUser(), st.SessionID)
}

type SubmitResult struct {
	// Duplicate 为 true 表示同一 InputID 的输入此前已生效：本次没有写入，其余字段是首次的结果。
	Duplicate bool
	ExecID    string
	// Steered 为 true 表示输入并入了进行中的执行，而非开启新执行。
	Steered bool
}

// MaxInputIDLen 是客户端输入 ID 的长度上限。
const MaxInputIDLen = core.MaxInputIDLen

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
	if err := core.ValidateInputID(in.inputID); err != nil {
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
	if err := core.ValidateStructuredContext(p.blocks); err != nil {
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
	res := &SubmitResult{}
	var decision session.Decision
	if active := st.Active(); active != nil {
		decision = session.DecisionFromCore(core.PlanSteerInput(active, p.inputID, p.blocks, p.copies))
		res.ExecID, res.Steered = active.ExecID, true
	} else {
		req := &v1.InputAccepted{Input: p.blocks, InputId: p.inputID}
		decision, err = s.newExecutionInput(ctx, st, req, !p.delegated)
		if err != nil {
			return session.Decision{}, nil, err
		}
		coreDec := core.PrependArtifactCopies(core.Decision{Events: decision.Events, Wake: decision.Wake, PreserveEventID: decision.PreserveEventID}, p.copies)
		decision.Events, decision.Wake, decision.PreserveEventID = coreDec.Events, coreDec.Wake, coreDec.PreserveEventID
		res.ExecID = req.GetExecId()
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

// Redo 以最后一个已完成执行的原输入开启新执行，接受即替代；绝不转成插话。
func (s *Service) Redo(ctx context.Context, sessionID, inputID, expectedExecID string) (*SubmitResult, error) {
	span := s.Tracer.Start(tracing.ExecSubmit, tracing.Session(sessionID))
	if expectedExecID == "" {
		return nil, fmt.Errorf("%w: expected_exec_id is required", ErrInvalid)
	}
	if err := core.ValidateInputID(inputID); err != nil {
		return nil, err
	}
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	var res *SubmitResult
	var prev time.Time
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		var err error
		if res, err = s.duplicateInput(ctx, st, inputID); res != nil || err != nil {
			return session.Decision{}, err
		}
		input, reason := core.ExtractRedoInput(st, expectedExecID)
		if reason != "" {
			return session.Decision{}, &ReasonError{Err: fmt.Errorf("%w: redo: %s", ErrConflict, reason), Reason: reason}
		}
		if err := s.moderateInput(ctx, st, input); err != nil {
			return session.Decision{}, err
		}
		req := &v1.InputAccepted{InputId: inputID, Input: input, RedoOf: expectedExecID}
		decision, err := s.newExecutionInput(ctx, st, req, true)
		if err != nil {
			return session.Decision{}, err
		}
		res = &SubmitResult{ExecID: req.GetExecId()}
		prev = st.Executions.LastRequestedAt()
		return decision, nil
	})
	return s.finishSubmit(ctx, st, prev, res, err, span)
}
