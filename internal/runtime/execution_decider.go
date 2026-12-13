package runtime

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/capability"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/policy"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/session"
)

const (
	EntryAUnifiedRead = "entry-a/read-v2"
	EntryAUnifiedText = "entry-a/text-v2"
	EntryALegacy      = "entry-a/legacy-v1"
	EntryAStandard    = "entry-a/standard-v1"
)

type ExecutionPreparer interface {
	PrepareExecution(context.Context, decisionstep.Step) (decisionstep.Plan, error)
}

// ExecutionDecider 以固定的事实视图运行 L1。准备阶段沿用模型调用前的受管媒体读取。
type ExecutionDecider interface {
	ExecutionPreparer
	DecideExecution(context.Context, decisionstep.Step, decisionstep.Plan, func(model.Delta)) (*decisionstep.Result, error)
}

type modelPath uint8

const (
	unknownModelPath modelPath = iota
	legacyModelPath
	standardModelPath
	externalModelPath
)

// advanceModel 只按创建时的绑定分流。外部 v2 已在 advance 入口接管，
// 外部 v1 不受入口 A 灰度影响。旧会话的空版本沿用当前装配。
func (w *Worker) advanceModel(ctx context.Context, r *session.Run, def *agentview.Definition) error {
	if def.Loop != nil {
		return w.callModel(ctx, r, def, externalModelPath, nil)
	}
	switch version := w.st.CreatedEnvelope.GetBizVersion(); version {
	case EntryALegacy:
		return w.callModel(ctx, r, def, legacyModelPath, nil)
	case EntryAUnifiedText, EntryAUnifiedRead:
		// 已经启动的统一执行必须按原契约恢复。只有首轮可以按目录选择只读路径。
		if w.st.Executions[r.ID] != nil || len(def.Capabilities) == 0 {
			return w.advanceExecutionV2(ctx, r, def, nil)
		}
		if version == EntryAUnifiedRead && r.Turns == 0 {
			tools, err := w.tools(ctx, def)
			if err != nil {
				return err
			}
			if eligibleReads(def, tools) {
				return w.advanceExecutionV2(ctx, r, def, nil)
			}
		}
	case "", EntryAStandard:
	default:
		// 沿用配额、披露和目录检查的失败优先级。
		return w.callModel(ctx, r, def, unknownModelPath, nil)
	}
	return w.callModel(ctx, r, def, standardModelPath, nil)
}

func (w *Worker) executionStep(view *session.State, r *session.Run, def *agentview.Definition, specs []model.ToolSpec) decisionstep.Step {
	return buildExecutionStep(w.st, view, r, def, specs, w.attempt, w.forceCompact, w.mediaReader())
}

// PrepareEntryA 从固定投影和已录目录构造入口 A 的下一次模型请求。
func PrepareEntryA(ctx context.Context, st *session.State, def *agentview.Definition, tools []model.ToolSpec,
	render HistoryRendering, read decisionstep.MediaReader, forceCompact bool, decider ExecutionPreparer, provider model.Provider) (decisionstep.Plan, error) {
	view := contextView(st, def)
	r := view.Active()
	if r == nil {
		return decisionstep.Plan{}, errors.New("entry A requires an active run")
	}
	if decider == nil {
		return prepareLegacyRequest(ctx, st, view, def, tools, forceCompact, 0, render, read)
	}
	step := buildExecutionStep(st, view, r, def, tools, r.Attempt, forceCompact, read)
	step.Model = provider
	return decider.PrepareExecution(ctx, step)
}

func buildExecutionStep(st, view *session.State, r *session.Run, def *agentview.Definition, specs []model.ToolSpec,
	attempt uint32, forceCompact bool, read decisionstep.MediaReader) decisionstep.Step {
	req := &v1.DecideRequest{
		SessionId: view.SessionID, ExecId: r.ID, BizVersion: def.Version, ExecEpoch: uint64(attempt),
		StateRev: uint64(r.Turns), FactsThrough: view.Seq, NewFacts: view.History, AllowedModels: []string{def.Model},
	}
	if len(specs) == 0 {
		specs = nil
	}
	step := decisionstep.Step{
		Request: req, Tools: specs, RunID: r.ID, Instructions: def.Instructions, Context: def.Context,
		ForceCompact: forceCompact, CanCut: st.CanCut,
		Compaction: view.Compaction, CompactedAt: view.CompactedAt, SourceRunID: r.ID,
		Recall: r.Recall, BusinessLine: view.Created.GetBusinessLine(),
	}
	if r.RequestedSeq > 0 && r.RequestedSeq <= view.Compaction.GetThroughSeq() {
		step.CompactedRequest = r.Request
	}
	if parent := view.Created.GetParent(); parent != nil {
		step.DelegatedInputID = session.DelegatedInputID(parent.GetCallId())
	}
	for _, e := range view.History {
		if mark := e.GetRunRequested().GetSchedule(); mark != nil {
			if item := view.Schedules[mark.GetScheduleId()]; item != nil {
				if step.ScheduleZones == nil {
					step.ScheduleZones = make(map[string]string)
				}
				step.ScheduleZones[mark.GetScheduleId()] = item.Created.GetTimeZone()
			}
		}
	}
	step.ReadMedia = read
	return step
}

func (w *Worker) mediaReader() decisionstep.MediaReader {
	if w.cfg.Artifacts == nil {
		return nil
	}
	return func(ctx context.Context, id string) ([]byte, error) {
		data, err := w.readArtifact(ctx, id)
		if err != nil {
			w.cfg.Logger.Warn("inline image failed", "artifact", id, "err", err)
		}
		return data, err
	}
}

// bindRunModel 从 Worker 的投影和租约签发一次步骤内的调用能力。
func (w *Worker) bindRunModel(ctx context.Context, r *session.Run, ref string, generation uint64) (*modelgw.LocalRun, model.Provider, error) {
	valid, ok := ctx.Value(attemptLeaseKey{}).(func() bool)
	if !ok || !w.owns(r) || w.st.Closed != nil || w.lease.SessionID != w.st.SessionID || !valid() {
		return nil, nil, errSuperseded
	}
	a := modelgw.Admission{
		Scope: w.usageScope(), Agent: agentview.Label(w.st.Agent), AllowedModels: []string{ref},
		Background: model.IsBackground(ctx),
		Stream:     modelgw.Stream{Key: r.ID, SessionID: w.st.SessionID, Epoch: uint64(w.attempt), Generation: generation},
	}
	run, provider := w.cfg.ModelGateway.BindRun(ctx, a, valid, w.cfg.Store.IDs)
	return run, provider, nil
}

func standardLoopReply(req *v1.DecideRequest, result *decisionstep.Result) (*LoopReply, error) {
	if result == nil || result.Response == nil {
		return nil, errors.New("empty standard loop decision")
	}
	p := result.Proposal
	if p.GetProposalId() == "" || p.GetExecId() != req.GetExecId() || p.GetExecEpoch() != req.GetExecEpoch() ||
		p.GetExpectedStateRev() != req.GetStateRev() || p.GetConsumedSeq() != req.GetFactsThrough() {
		return nil, errors.New("standard loop decision does not match the input revision")
	}
	want := v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE
	if len(result.Response.ToolCalls) > 0 {
		want = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS
	}
	if p.GetControl().GetKind() != want {
		return nil, errors.New("standard loop decision does not match the model reply")
	}
	// 调用 ID、送审和提交都使用 L0 持有的调用快照。
	response := *result.Response
	response.ToolCalls = slices.Clone(response.ToolCalls)
	for i, tc := range response.ToolCalls {
		response.ToolCalls[i] = proto.CloneOf(tc)
	}
	return &LoopReply{Response: &response}, nil
}

// ToolVersion 返回目录能力在 v2 执行契约中对应的权威版本描述。
func ToolVersion(tool capability.Tool) *v1.CapabilityVersion {
	return toolVersion(tool)
}

// DispatchableExecutionTools 返回 v2 执行契约可公开、可派发的能力清单：
// 严格执行权威目录、祖先交集、实时能力范围收窄，并 fail-closed 过滤掉沙箱工具（v2 暂不支持）。
func DispatchableExecutionTools(ctx context.Context, catalog *capability.Catalog, agents agentview.Directory, st *session.State, def *agentview.Definition,
	current func(context.Context, *session.State) ([]*v1.CapabilityVersion, error)) ([]capability.Tool, error) {
	worker := Worker{st: st, cfg: Config{Agents: agents, Catalog: catalog, CurrentCapabilityScope: current}}
	tools, err := worker.tools(ctx, def)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(tools, func(t capability.Tool) bool {
		return capname.IsSandboxNode(t.NodeID)
	}), nil
}

// ExecutionCapabilities 只公开仍满足祖先交集、实时能力范围与 v2 可派发规则的描述。
func ExecutionCapabilities(ctx context.Context, catalog *capability.Catalog, agents agentview.Directory, st *session.State, def *agentview.Definition,
	current func(context.Context, *session.State) ([]*v1.CapabilityVersion, error)) ([]*v1.CapabilitySummary, error) {
	tools, err := DispatchableExecutionTools(ctx, catalog, agents, st, def, current)
	if err != nil {
		return nil, err
	}
	var summaries []*v1.CapabilitySummary
	for _, tool := range tools {
		summaries = append(summaries, &v1.CapabilitySummary{
			CapabilityId: tool.Spec.Name, CapabilityVersion: ToolVersion(tool).GetCapabilityVersion(),
			Description: tool.Spec.Description, ParamsSchemaJson: tool.Spec.InputSchema,
		})
	}
	return summaries, nil
}

// 第一批只迁移显式列出的本地低风险读取。目录缺项、动态通配和混合写入仍走原路径。
func eligibleReads(def *agentview.Definition, tools []capability.Tool) bool {
	if def.Context.Scope != agentview.ScopeRun || len(tools) == 0 || len(def.Capabilities) != len(tools) {
		return false
	}
	for _, t := range tools {
		if t.Local == nil || t.NodeID != "" || t.Agent != "" || capname.IsMCP(t.Spec.Name) || !t.Spec.ReadOnly || t.Spec.Risk != v1.Risk_RISK_LOW || !slices.Contains(def.Capabilities, t.Spec.Name) {
			return false
		}
	}
	return true
}

// 对外只呈现拒绝，保留内部原因供对账器区分暂时故障和明确撤权。
type localReadCheckError struct{ cause error }

func (e localReadCheckError) Error() string   { return policy.ErrDenied.Error() }
func (e localReadCheckError) Unwrap() []error { return []error{policy.ErrDenied, e.cause} }

// CheckLocalRead 在受信目录解析之后复用标准调用的参数、目的端和工件披露检查。
// 提案和派发各自读取当前授权，任一阶段的许可都不能替代下一次复查。
func CheckLocalRead(ctx context.Context, st *session.State, def *agentview.Definition, tool capability.Tool, id, args string, evaluator *policy.Evaluator) error {
	r := st.Active()
	if r == nil || !tool.Spec.ReadOnly || tool.Spec.Risk != v1.Risk_RISK_LOW || tool.Local == nil || tool.RequiresApproval() || checkArguments(args) != nil {
		return policy.ErrDenied
	}
	w := Worker{st: st, cfg: Config{Policy: evaluator}}
	call := &session.Call{Call: &v1.ToolCall{CallId: id, Capability: tool.Spec.Name, ArgumentsJson: args}}
	if req, guarded := w.callDisclosure(call, &tool); guarded {
		if evaluator == nil {
			return policy.ErrDenied
		}
		d, err := evaluator.AuthorizeDisclosure(ctx, req)
		if err != nil {
			return localReadCheckError{err}
		}
		if d.Decision != policy.Allow {
			return policy.ErrDenied
		}
	}
	if ch, ok := tool.Local.(capability.Checker); ok {
		if err := ch.Check(ctx, w.invocation(r, def, id, call)); err != nil {
			return localReadCheckError{err}
		}
	}
	return nil
}
