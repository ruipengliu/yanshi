package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/capability"
	"yanshi/internal/capability/capname"
	"yanshi/internal/delegation"
	"yanshi/internal/memory"
	"yanshi/internal/model"
	"yanshi/internal/node"
	"yanshi/internal/policy"
	"yanshi/internal/session"
	"yanshi/internal/tracing"
	"yanshi/internal/workqueue"
)

func (w *Worker) toolResult(r *session.Run, callID string, content []*v1.ContentBlock, isErr bool) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{
		RunId: r.ID, Attempt: w.attempt, CallId: callID, Content: content, IsError: isErr,
	}}}
}

func (w *Worker) target() capability.Target {
	return capability.Target{
		Scope:     node.Scope{BusinessLine: w.st.Created.GetBusinessLine(), EndUser: w.st.Created.GetEndUser()},
		SessionID: w.st.SessionID,
	}
}

const readOnlyChanged = "能力的声明在调用开始后发生了变化，没有执行；请重新发起调用"

// advanceCall 推进一次 Capability 调用的一个阶段：
// 审批（m1 设计 §4）→ 进程内执行（m0 设计 §4）或路由派发（m1 设计 §3）。
func (w *Worker) advanceCall(ctx context.Context, r *session.Run, def *agentview.Definition, c *session.Call) error {
	id, name := c.Call.GetCallId(), c.Call.GetCapability()
	if c.Dispatched() {
		return w.awaitDispatched(ctx, r, c)
	}
	// 已执行但尚未提交的结果优先重试落盘；声明变化不能把实际执行过的调用报告成未执行。
	if res := w.executed[id]; res != nil {
		return w.commitExecuted(ctx, id, res)
	}
	tool, err := w.resolve(ctx, def, name)
	if err != nil {
		return err
	}
	if tool == nil {
		if c.ReadOnlyInAttempt(w.attempt) && w.st.SessionTaintContext().RestrictCapabilities {
			declared, err := permittedTools(ctx, authoritativeCatalog(w.cfg.Catalog), w.cfg.Agents, w.st, def)
			if err != nil {
				return err
			}
			if slices.ContainsFunc(declared, func(t capability.Tool) bool { return t.Spec.Name == name && !t.Spec.ReadOnly }) {
				return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(readOnlyChanged), true))
			}
		}
		return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(fmt.Sprintf("capability %q is not available", name)), true))
	}
	startedByMe := c.Started() && c.StartedAttempts[len(c.StartedAttempts)-1] == w.attempt
	// 必须在审批与重新写 Started 之前检查：声明降级也可能提高风险，但已开始的调用不能再请求审批。
	if startedByMe && c.ReadOnlyInAttempt(w.attempt) && !tool.Spec.ReadOnly {
		return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(readOnlyChanged), true))
	}
	// 参数不合法的调用不去打扰用户，也不派发、不执行：错误作为结果交还模型，由它改正。
	if err := checkArguments(c.Call.GetArgumentsJson()); err != nil {
		return w.commit(ctx, w.callFailure(ctx, r, id, name, err.Error()))
	}
	req, guarded := w.callDisclosure(c, tool)
	var boundDigest string
	inv := w.invocation(r, def, id, c)
	if name == capname.ShowCardCapability {
		// 卡片只需要调用标识和参数，实际内核投影及配置无需跨边界。
		inv.State, inv.Agent = nil, nil
	}
	isMemorySave := name == capname.MemorySaveCapability
	isMemoryMutation := isMemorySave || name == capname.MemoryForgetCapability
	if isMemorySave && w.cfg.Policy != nil && w.cfg.Policy.Revocations != nil &&
		tool.Local != nil && c.Approval == nil && !tool.RequiresApproval() &&
		(c.SourceBindingSHA256 != "" || (!c.Started() && c.Call.GetSourceBinding() != nil && tainted(w.st))) {
		boundReq, digest, err := w.sourceWriteDisclosure(ctx, r, c, tool, []byte(c.Call.GetSourceBoundArgumentsJson()))
		if err == nil {
			req, guarded, boundDigest = boundReq, true, digest
			inv.Arguments = c.Call.GetSourceBoundArgumentsJson()
		}
	}
	if c.SourceBindingSHA256 != "" && boundDigest == "" {
		return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(policy.ErrDenied.Error()), true))
	}
	// 注定被能力拒绝的调用同样不审批、不执行（capability.Checker，如 Memory 的健康许可）。只在第一次处理时检查：
	// 已请求过审批或已开始的调用照常走完。
	if ch, ok := tool.Local.(capability.Checker); ok && c.Approval == nil && !c.Started() {
		checkCtx := ctx
		if boundDigest != "" {
			checkCtx = memory.WithSourceWritePrecheck(ctx)
		}
		if err := ch.Check(checkCtx, inv); err != nil {
			return w.commit(ctx, w.callFailure(ctx, r, id, name, err.Error()))
		}
	}

	// 需要审批：高风险能力；或 Memory 写入闸门判定（ADR-0023）；已经请求过审批的调用一律走完审批，
	// 即使之后的上下文变化使闸门不再触发。闸门只在调用开始前判定：开始之后到达的插话（例如附带界面上下文）
	// 可能使上下文变为含外部内容，此时已开始的调用不能再回头请求审批（模拟测试发现）。
	gateSummary, gated := "", false
	if isMemorySave && !c.Started() {
		gated = memoryGate(w.st, c.Call, boundDigest != "")
	}
	if !c.Started() {
		// schedule 与 taint_gated 的 MCP 写工具经 ApprovalSummarizer 复用 memory_save 的来源判断（ADR-0061）：
		// 上下文含非用户原话且摘要非空时，写入须用户批准；空摘要不审批。先取摘要，未受约束的工具（多数 MCP 工具）
		// 不必遍历历史判断来源。
		if summarizer, ok := tool.Local.(capability.ApprovalSummarizer); ok && !isMemorySave {
			if s := summarizer.ApprovalSummary(inv); s != "" && tainted(w.st) {
				gateSummary, gated = s, true
			}
		}
	}
	if guarded {
		result, err := w.disclosureEvaluator().AuthorizeDisclosure(ctx, req)
		if err != nil || (c.Started() && result.Decision != policy.Allow) {
			return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(policy.ErrDenied.Error()), true))
		}
		req.Labels, req.Destinations, req.RestrictDestinations = result.Labels, result.Destinations, result.RestrictDestinations
		req.ConsentOrigins = result.ConsentOrigins
		if result.Decision == policy.RequireApproval {
			gated = true
		}
	}
	if tool.RequiresApproval() || gated || c.Approval != nil {
		switch {
		case c.Approval == nil:
			summary := gateSummary
			if isMemorySave {
				summary = memoryApprovalSummary(w.st, c.Call)
			}
			if summary == "" {
				summary = approvalSummary(tool, c.Call)
			}
			deadline := w.now().Add(w.cfg.ApprovalTimeout)
			approval := &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
				RunId: r.ID, Attempt: w.attempt, CallId: id, Summary: summary, Deadline: timestamppb.New(deadline),
			}}}
			if isMemoryMutation && tool.Local != nil {
				approval.Envelope = session.TaintEnvelope(w.st, policy.TaintContext{})
				approval.Envelope.Mandatory = []*v1.MandatoryConstraint{memoryApproval(name, inv.Arguments)}
			}
			return w.suspend(ctx, r, deadline, approval)
		case c.AwaitingApproval() && !w.now().Before(c.Approval.Deadline):
			return w.commit(ctx, w.toolResult(r, id, model.TextBlocks("approval timed out: the user did not respond; the call was not executed"), true))
		case c.AwaitingApproval():
			return w.suspend(ctx, r, c.Approval.Deadline)
		case !c.Approval.Approved:
			return w.commit(ctx, w.toolResult(r, id, model.TextBlocks("denied: the user rejected this call; it was not executed"), true))
		}
	}

	if isMemoryMutation && tool.Local != nil && c.Approval != nil {
		matches, err := w.memoryApprovalMatches(ctx, inv, name)
		if err != nil {
			return err
		}
		if !matches {
			return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(policy.ErrDenied.Error()), true))
		}
	}

	if tool.Local == nil {
		nodeID := tool.NodeID
		if tool.ValidateUserArguments != nil {
			// 不合法的提问不去打扰用户：错误作为结果交还模型，由它改正。
			if err := tool.ValidateUserArguments(c.Call.GetArgumentsJson()); err != nil {
				return w.commit(ctx, w.callFailure(ctx, r, id, name, err.Error()))
			}
		}
		if tool.NodeID == capname.UserNodeID && name == capname.AskUserCapability {
			if err := w.checkQuestionOutput(ctx, req, inv.Arguments); err != nil {
				return w.commit(ctx, w.callFailure(ctx, r, id, name, err.Error()))
			}
		}
		if tool.Agent != "" {
			if reason := w.delegationRefused(r, def, c); reason != "" {
				return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(reason), true))
			}
			child, err := delegation.ChildSessionID(w.st.SessionID, id, w.st.Created.GetEndUser())
			if err != nil {
				return err
			}
			nodeID = delegation.NodeID(child)
		}
		deadline := w.now().Add(tool.Timeout)
		started := &v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{
			RunId: r.ID, Attempt: w.attempt, CallId: id, NodeId: nodeID, Deadline: timestamppb.New(deadline), ReadOnly: tool.Spec.ReadOnly,
		}}}
		if nodeID != capname.UserNodeID {
			return w.commit(ctx, started)
		}
		// 提问随 Started 提交生效，之后由另一步等待用户。
		span := w.attemptSpan.Child(tracing.ToolCall)
		span.Set(tracing.Call(id), tracing.Kind(tracing.AskUser))
		written, err := w.tryCommit(ctx, started)
		switch {
		case written:
			span.End(tracing.Dispatched)
		case err != nil:
			span.End(model.TraceOutcome(err))
		default:
			span.End(tracing.Lost)
		}
		return err
	}

	cp := tool.Local
	if !startedByMe {
		if c.Started() && !tool.Spec.Idempotent {
			return w.commit(ctx, w.toolResult(r, id, model.TextBlocks(
				"outcome unknown: the call was interrupted by a failure and may or may not have taken effect; it was not retried"), true))
		}
		return w.commit(ctx, &v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{
			RunId: r.ID, Attempt: w.attempt, CallId: id, ReadOnly: tool.Spec.ReadOnly, SourceBindingSha256: boundDigest,
		}}})
	}

	span := w.attemptSpan.Child(tracing.ToolCall)
	if span != nil {
		kind := tracing.Local
		if capname.IsMCP(name) {
			kind = tracing.MCP
		}
		span.Set(tracing.Call(id), tracing.Kind(kind))
	}
	var out capability.Result
	var res *v1.Event
	var readTaint policy.TaintContext
	var readMu sync.Mutex
	err = w.during(ctx, r, func(ctx context.Context) error {
		if isMemoryMutation {
			ctx = memory.WithToolCommand(ctx, memory.Subject{BusinessLine: inv.BusinessLine, EndUser: inv.EndUser,
				SessionID: inv.SessionID, RunID: inv.RunID, CallID: inv.CallID}, name, inv.Arguments)
		}
		if req.Exit == policy.ExitMemoryScheduleWrite {
			ctx = policy.WithWriteContext(ctx, w.st.SessionID, id, req.TaintContext)
		}
		if boundDigest != "" {
			ctx = memory.WithSourceWriteCheck(ctx, w.startedSourceWrite(r.ID, id, boundDigest))
		}
		ctx = policy.WithDisclosureSink(ctx, func(t policy.TaintContext) {
			readMu.Lock()
			defer readMu.Unlock()
			readTaint = policy.Merge(readTaint, t)
		})
		var err error
		if ri, ok := cp.(capability.ResultInvoker); ok {
			out, err = ri.InvokeResult(ctx, inv)
		} else {
			out.Content, err = cp.Invoke(ctx, inv)
		}
		if err == nil && out.Page != nil {
			if capname.IsMCP(name) {
				out.Content, err = w.attestedPage(ctx, inv, out.Page)
			} else {
				err = errors.New("只有登记的 MCP 工具可返回可信片段")
			}
		}
		if name == capname.ShowCardCapability {
			if err == nil {
				res, err = w.prepareCardResult(ctx, r, id, req, out.Content)
			}
			if err != nil && ctx.Err() == nil && !errors.Is(err, errSuperseded) {
				res = w.callFailure(ctx, r, id, name, err.Error())
			}
		}
		return err
	})
	if span != nil {
		outcome := model.TraceOutcome(err)
		if errors.Is(err, errSuperseded) {
			outcome = tracing.Lost
		}
		span.End(outcome)
	}
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, errSuperseded) {
		return nil
	}
	if res == nil {
		if err == nil {
			res = w.toolResult(r, id, out.Content, false)
			res.GetToolResult().Attested = out.Page != nil
		} else {
			res = w.callFailure(ctx, r, id, name, err.Error())
		}
	}
	readMu.Lock()
	taint := readTaint
	readMu.Unlock()
	if taint.Restricted() || slices.Contains(taint.Labels, policy.NoThirdPartyA2A) {
		res.Envelope = session.TaintEnvelope(w.st, taint)
	}
	if w.executed == nil {
		w.executed = map[string]*v1.Event{}
	}
	w.executed[id] = res
	return w.commitExecuted(ctx, id, res)
}

// invocation 是进程内调用的输入。
func (w *Worker) invocation(r *session.Run, def *agentview.Definition, id string, c *session.Call) capability.Invocation {
	return capability.Invocation{
		SessionID: w.st.SessionID, RunID: r.ID, CallID: id, Arguments: c.Call.GetArgumentsJson(),
		BusinessLine: w.st.Created.GetBusinessLine(), EndUser: w.st.Created.GetEndUser(), State: w.st, Agent: def,
	}
}

// commitExecuted 写入已执行调用的结果；写入成功（或 Attempt 已失效、结果作废）后不再保留。
func (w *Worker) commitExecuted(ctx context.Context, id string, res *v1.Event) error {
	if err := w.commit(ctx, res); err != nil {
		return err
	}
	delete(w.executed, id)
	return nil
}

// tools 返回本 Run 可用的工具。委托派生的子 Session 只能用自身白名单与每个祖先白名单都允许的工具
// （ADR-0031）：委托不能借子 Agent 扩大权限。每个祖先的工具都按当前目录重新解析再按名取交
// （设备与 MCP 的目录有缓存），之后才接入、祖先白名单也允许的设备照常可用。
func (w *Worker) tools(ctx context.Context, def *agentview.Definition) ([]capability.Tool, error) {
	scope := w.st.SessionTaintContext()
	catalog := w.cfg.Catalog
	if scope.RestrictCapabilities {
		catalog = authoritativeCatalog(catalog)
	}
	tools, err := permittedTools(ctx, catalog, w.cfg.Agents, w.st, def)
	if err != nil {
		return nil, err
	}
	if scope.RestrictCapabilities {
		if w.cfg.CurrentCapabilityScope != nil {
			current, err := w.cfg.CurrentCapabilityScope(ctx, w.st)
			if err != nil {
				return nil, err
			}
			scope.CapabilityScope = policy.IntersectCapabilityScope(scope.CapabilityScope, current)
		}
		tools = slices.DeleteFunc(tools, func(t capability.Tool) bool {
			return len(policy.IntersectCapabilityScope(scope.CapabilityScope, []*v1.CapabilityVersion{toolVersion(t)})) == 0
		})
	}
	return tools, nil
}

func permittedTools(ctx context.Context, catalog *capability.Catalog, agents agentview.Pinned, st *session.State, def *agentview.Definition) ([]capability.Tool, error) {
	target := capability.Target{Scope: node.Scope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()}, SessionID: st.SessionID}
	tools, err := catalog.Tools(ctx, target, def.Capabilities)
	if err != nil {
		return nil, err
	}
	for _, ref := range st.Created.GetParent().GetAncestors() {
		a, err := agents.Pinned(ref)
		if err != nil {
			return nil, fmt.Errorf("%w: ancestor agent %s@%s: %v", capability.ErrConfig, ref.GetName(), ref.GetVersion(), err)
		}
		theirs, err := catalog.Tools(ctx, target, a.Capabilities)
		if err != nil {
			return nil, err
		}
		names := map[string]bool{}
		for _, t := range theirs {
			names[t.Spec.Name] = true
		}
		tools = slices.DeleteFunc(tools, func(t capability.Tool) bool { return !names[t.Spec.Name] })
	}
	return tools, nil
}

func authoritativeCatalog(c *capability.Catalog) *capability.Catalog {
	if c.NodeCacheTTL <= 0 {
		return c
	}
	return &capability.Catalog{Local: c.Local, Nodes: c.Nodes, Sandbox: c.Sandbox, MCP: c.MCP, Agents: c.Agents,
		DefaultTimeout: c.DefaultTimeout, UserTools: c.UserTools, UserTimeout: c.UserTimeout, Clock: c.Clock}
}

func toolVersion(tool capability.Tool) *v1.CapabilityVersion {
	// 旧目录没有独立版本字段，采用声明和目标的指纹。沙箱路由 ID 随会话变化。
	target := tool.NodeID
	if capname.IsSandboxNode(target) {
		target = capname.SandboxLabel
	}
	spec := tool.Spec
	fields := []any{spec.Name, spec.Description, string(spec.InputSchema), spec.Idempotent, spec.ReadOnly,
		spec.Risk, target, tool.Agent, tool.Capability, tool.Timeout}
	if len(spec.ApprovalParams) != 0 || spec.ApprovalRecipient != "" {
		fields = append(fields, spec.ApprovalParams, spec.ApprovalRecipient)
	}
	if len(spec.OptionalApprovalParams) != 0 {
		fields = append(fields, "optional_approval_params", spec.OptionalApprovalParams)
	}
	data, _ := json.Marshal(fields)
	return &v1.CapabilityVersion{CapabilityId: spec.Name, CapabilityVersion: fmt.Sprintf("legacy:%x", sha256.Sum256(data))}
}

func AvailableCapabilityScope(ctx context.Context, catalog *capability.Catalog, agents agentview.Directory, st *session.State) ([]*v1.CapabilityVersion, error) {
	ref := st.Agent
	if to, ok := agents.Replacement(ref); ok {
		ref = to
	}
	def, err := agents.Pinned(ref)
	if err != nil {
		return nil, err
	}
	catalog = authoritativeCatalog(catalog)
	tools, err := permittedTools(ctx, catalog, agents, st, def)
	if err != nil && !errors.Is(err, capability.ErrConfig) {
		// 远端目录故障时只固化能当场确认的本地能力。恢复的目录不能扩大该上界。
		local := &capability.Catalog{Local: catalog.Local, Sandbox: catalog.Sandbox, Agents: catalog.Agents,
			DefaultTimeout: catalog.DefaultTimeout, UserTools: catalog.UserTools, UserTimeout: catalog.UserTimeout, Clock: catalog.Clock}
		tools, err = permittedTools(ctx, local, agents, st, def)
	}
	if err != nil {
		return nil, err
	}
	out := make([]*v1.CapabilityVersion, 0, len(tools))
	for _, tool := range tools {
		out = append(out, toolVersion(tool))
	}
	return out, nil
}

// resolve 按名称解析本 Run 可用的工具；不存在时返回 nil。
func (w *Worker) resolve(ctx context.Context, def *agentview.Definition, name string) (*capability.Tool, error) {
	tools, err := w.tools(ctx, def)
	if err != nil {
		return nil, err
	}
	for i := range tools {
		if tools[i].Spec.Name == name {
			return &tools[i], nil
		}
	}
	return nil, nil
}

// checkArguments 检查模型给出的调用参数：去掉首尾空白后为空时按 {} 处理（与 openaicompat、mcpcap 一致），其余必须是
// JSON 对象。不合法时的错误信息会作为调用结果交还模型，使其改正，而不是让 Go 的序列化报错从下游冒出来。
func checkArguments(args string) error {
	s := strings.TrimSpace(args)
	if s == "" {
		return nil
	}
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return fmt.Errorf("arguments are not a valid JSON object: %v; call the tool again with arguments that follow its parameter schema", err)
	}
	if _, ok := v.(map[string]any); !ok {
		return errors.New("arguments are not a valid JSON object: the arguments must be an object; call the tool again with arguments that follow its parameter schema")
	}
	return nil
}

func approvalSummary(t *capability.Tool, c *v1.ToolCall) string {
	where := "云端"
	if t.NodeID != "" && !capname.IsSandboxTool(t.Spec.Name) {
		label, _, _ := capname.CutRouted(t.Spec.Name)
		where = "设备 " + label
	}
	args, cut := model.Truncate(c.GetArgumentsJson(), 200)
	if cut {
		args += "…"
	}
	return fmt.Sprintf("在%s上执行 %s，参数 %s", where, t.Spec.Name, args)
}

func (w *Worker) callDisclosure(c *session.Call, tool *capability.Tool) (policy.DisclosureRequest, bool) {
	name := tool.Spec.Name
	exit, local := policy.ExitCapabilityAdapter, tool.Local != nil && !capname.IsMCP(name)
	allowUntrusted := tool.Spec.ReadOnly || (!capname.IsMCP(name) && !tool.RequiresApproval())
	switch {
	case tool.NodeID == capname.UserNodeID || name == capname.ShowCardCapability:
		exit, local, allowUntrusted = policy.ExitInteractionCard, true, true
	case name == capname.MemorySaveCapability || name == capname.MemoryForgetCapability || name == "schedule":
		exit, allowUntrusted = policy.ExitMemoryScheduleWrite, false
		if name == "schedule" {
			var args struct{ Action string }
			_ = json.Unmarshal([]byte(c.Call.GetArgumentsJson()), &args)
			allowUntrusted = args.Action == "list"
		}
	}
	if tool.Agent != "" {
		// 子任务留在同一安全域，派发会固化并重新核对污点和来源。
		local, allowUntrusted = true, true
	}
	destination := name
	switch {
	case exit == policy.ExitInteractionCard:
		destination = w.st.Created.GetEndUser()
	case exit == policy.ExitMemoryScheduleWrite && name != "schedule":
		destination = "memory"
	case tool.Agent != "":
		destination = tool.Agent
	case tool.NodeID != "":
		destination = tool.NodeID
	}
	req := w.st.DisclosureRequest(exit, destination)
	req.Local, req.AllowUntrusted = local, allowUntrusted
	req.Capability = toolVersion(*tool)
	if !local {
		req.AllowedLabels = []string{policy.UntrustedExternal}
	}
	if c.Approval != nil && c.Approval.Decided && c.Approval.Approved &&
		(req.Untrusted() || req.Provenance == v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE ||
			slices.ContainsFunc(req.Labels, func(label string) bool { return label != policy.NoThirdPartyA2A }) ||
			(w.cfg.Policy != nil && len(w.cfg.Policy.Hooks) != 0)) {
		req.ExplicitApproved, req.ApprovalExpiresAt = true, c.Approval.Deadline
	}
	if name == capname.AskUserCapability {
		q, _ := questionView(c.Call.GetArgumentsJson())
		for _, uri := range q.images {
			if strings.HasPrefix(uri, "artifact://") {
				req.ArtifactRefs = append(req.ArtifactRefs, uri)
			}
		}
	} else {
		req.ArtifactRefs = rawArgumentArtifactRefs([]byte(c.Call.GetArgumentsJson()))
	}
	return req, w.cfg.Policy != nil || w.st.HasDisclosureConstraints()
}

func argumentArtifactRefs(value any) []string {
	var refs []string
	switch x := value.(type) {
	case string:
		if strings.HasPrefix(x, "artifact://") {
			refs = append(refs, x)
		}
	case []any:
		for _, v := range x {
			refs = append(refs, argumentArtifactRefs(v)...)
		}
	case map[string]any:
		for _, v := range x {
			refs = append(refs, argumentArtifactRefs(v)...)
		}
	}
	slices.Sort(refs)
	return slices.Compact(refs)
}

// disclosureDispatcher 在每次真正投递前重查权威，包括从持久 Started 恢复后的重投。
type disclosureDispatcher struct {
	Dispatcher
	worker *Worker
}

func (d disclosureDispatcher) Dispatch(ctx context.Context, endUser, nodeID string, inv *v1.Invoke, class workqueue.Class) error {
	w := d.worker
	if w.cfg.Policy == nil && !w.st.HasDisclosureConstraints() {
		return d.Dispatcher.Dispatch(ctx, endUser, nodeID, inv, class)
	}
	st, err := w.cfg.Store.Load(ctx, inv.GetSessionId())
	if err != nil {
		return err
	}
	if st.Created == nil || st.Closed != nil || st.Created.GetEndUser() != endUser {
		return dispatchDisclosureDenied{inv.GetCallId(), nodeID}
	}
	def, err := w.cfg.Agents.Pinned(st.Agent)
	if err != nil {
		return err
	}
	view := &Worker{cfg: w.cfg, st: st}
	r := st.Run(inv.GetRunId())
	if r != nil {
		for _, c := range r.Calls {
			if c.Call.GetCallId() != inv.GetCallId() || c.NodeID != nodeID {
				continue
			}
			tool, err := view.resolve(ctx, def, c.Call.GetCapability())
			if err != nil {
				return err
			}
			if tool == nil || (!delegation.IsNode(nodeID) && tool.NodeID != nodeID) {
				return dispatchDisclosureDenied{inv.GetCallId(), nodeID}
			}
			req, guarded := view.callDisclosure(c, tool)
			if guarded {
				result, err := w.disclosureEvaluator().AuthorizeDisclosure(ctx, req)
				if err != nil || result.Decision != policy.Allow {
					return dispatchDisclosureDenied{inv.GetCallId(), nodeID}
				}
			}
			return d.Dispatcher.Dispatch(ctx, endUser, nodeID, inv, class)
		}
	}
	// 旧后台条目缺少完整调用声明时，只有无额外约束的会话可以恢复投递。
	if st.Background[inv.GetCallId()] == nil || st.SessionTaintContext().Restricted() {
		return dispatchDisclosureDenied{inv.GetCallId(), nodeID}
	}
	return d.Dispatcher.Dispatch(ctx, endUser, nodeID, inv, class)
}

type dispatchDisclosureDenied struct{ callID, nodeID string }

func (d dispatchDisclosureDenied) Error() string { return policy.ErrDenied.Error() }
func (d dispatchDisclosureDenied) Unwrap() error { return policy.ErrDenied }

func (w *Worker) finishDeniedDispatch(ctx context.Context, r *session.Run, denied dispatchDisclosureDenied) error {
	if err := w.cfg.Dispatch.Cancel(ctx, w.st.Created.GetEndUser(), denied.nodeID, denied.callID); err != nil {
		return err
	}
	return w.commit(ctx, w.toolResult(r, denied.callID, model.TextBlocks(policy.ErrDenied.Error()), true))
}

func (w *Worker) disclosureEvaluator() *policy.Evaluator {
	if w.cfg.Policy != nil {
		return w.cfg.Policy
	}
	evaluator := &policy.Evaluator{Clock: w.cfg.Store.Clock}
	if w.cfg.Artifacts != nil && w.cfg.Artifacts.Meta != nil {
		evaluator.ArtifactBlocked = w.cfg.Artifacts.Stat
	}
	return evaluator
}
