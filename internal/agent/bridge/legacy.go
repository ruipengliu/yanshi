package bridge

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/model"
	"yanshi/internal/runtime/decisionstep"
)

const legacySnapshotVersion = "bridge.v1"

func (c Client) translateV1(ctx context.Context, req *v1.DecideRequest, onDelta func(model.Delta)) (*v1.Proposal, error) {
	if req.GetExecEpoch() > math.MaxUint32 || req.GetStateRev() >= math.MaxUint32 || req.GetExactSnapshotArtifactRef() != "" {
		return nil, errors.New("execution state cannot be represented by the v1 protocol")
	}
	view := proto.CloneOf(req)
	var checkpoint v1.LoopStepRequest
	if len(req.GetExactSnapshot()) != 0 || req.GetBizStateVersion() != "" {
		if req.GetBizStateVersion() != legacySnapshotVersion || proto.Unmarshal(req.GetExactSnapshot(), &checkpoint) != nil {
			return nil, errors.New("invalid v1 bridge checkpoint")
		}
		facts, err := stdloop.RestoreFacts(checkpoint.GetMessages(), checkpoint.GetRunId(), req)
		if err != nil {
			return nil, err
		}
		view.NewFacts = facts
	}
	if len(req.GetAllowedModels()) == 0 {
		view.AllowedModels = []string{"legacy"}
	}
	meta := req.GetOptionalMeta()
	endUser := meta["end_user"]
	if endUser == "" {
		for _, fact := range req.GetNewFacts() {
			if created := fact.GetSessionCreated(); created != nil {
				endUser = created.GetEndUser()
				break
			}
		}
	}
	input := decisionstep.Step{Request: view, RunID: req.GetExecId(), Instructions: meta["system"]}
	plan, err := (stdloop.Loop{}).PrepareExecution(ctx, input)
	if err != nil {
		return nil, err
	}
	step := &v1.LoopStepRequest{
		SessionId: req.GetSessionId(), RunId: req.GetExecId(), Attempt: uint32(req.GetExecEpoch()), Turn: uint32(req.GetStateRev()) + 1,
		StepToken: req.GetStepToken(), Models: req.GetAllowedModels(), State: checkpoint.GetState(), StateVersion: checkpoint.GetStateVersion(),
		System: plan.Request.System, EndUser: endUser, Agent: &v1.AgentRef{Name: meta["agent_name"], Version: meta["agent_version"]},
	}
	for _, m := range plan.Request.Messages {
		step.Messages = append(step.Messages, &v1.LoopMessage{Role: string(m.Role), Content: m.Content, ToolCalls: m.ToolCalls, ToolCallId: m.ToolCallID})
	}
	if messages := checkpoint.GetMessages(); len(messages) > 0 {
		lastCalls := messages[len(messages)-1].GetToolCalls()
		results := make(map[string]*v1.ToolResult, len(lastCalls))
		for _, fact := range view.GetNewFacts() {
			if result := fact.GetToolResult(); result != nil {
				results[result.GetCallId()] = result
			}
		}
		step.Previous = &v1.LoopPreviousStep{}
		for i, call := range lastCalls {
			result := results[call.GetCallId()]
			step.Previous.Results = append(step.Previous.Results, &v1.LoopCallResult{
				Index: uint32(i), CallId: call.GetCallId(), Capability: call.GetCapability(),
				Content: result.GetContent(), IsError: result.GetIsError(),
			})
		}
	}
	allowed := make(map[string]string, len(req.GetCapabilities()))
	for _, cap := range req.GetCapabilities() {
		allowed[cap.GetCapabilityId()] = cap.GetCapabilityVersion()
	}
	for _, tool := range plan.Request.Tools {
		step.Tools = append(step.Tools, &v1.LoopTool{Name: tool.Name, Description: tool.Description, InputSchemaJson: string(tool.InputSchema)})
	}
	reply, err := c.Legacy(ctx, step, onDelta)
	if err != nil {
		return nil, err
	}
	if reply == nil || len(reply.GetState()) > orchestrator.MaxExactSnapshotBytes {
		return nil, errors.New("invalid v1 reply")
	}
	id := fmt.Sprintf("legacy_%x", sha256.Sum256(fmt.Appendf(nil, "%q:%d", req.GetExecId(), req.GetStateRev())))
	p := &v1.Proposal{
		ProposalId: id, ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(), ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq: req.GetFactsThrough(), Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		BizStateVersion: legacySnapshotVersion,
		Control:         &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
	}
	for _, block := range reply.GetContent() {
		if block.GetText() == nil {
			return nil, errors.New("v1 loop returned a non-text block")
		}
	}
	if text := model.Text(reply.GetContent()); text != "" {
		params, err := json.Marshal(struct {
			Text string `json:"text"`
		}{text})
		if err != nil {
			return nil, err
		}
		intent := &v1.EffectIntent{IntentId: id + "_output", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ParamsJson: params}
		if err := orchestrator.BindIntent(intent, orchestrator.EffectTarget{
			Recipient: endUser, Resource: req.GetSessionId(), Texts: []string{text},
		}); err != nil {
			return nil, err
		}
		p.Intents = append(p.Intents, intent)
	}
	assistant := &v1.LoopMessage{Role: string(model.RoleAssistant), Content: reply.GetContent()}
	for i, call := range reply.GetToolCalls() {
		capability, args := call.GetCapability(), call.GetArgumentsJson()
		version := allowed[capability]
		if version == "" || !json.Valid([]byte(args)) {
			return nil, errors.New("v1 loop returned an invalid capability call")
		}
		intentID := fmt.Sprintf("%s_call_%d", id, i)
		intent := &v1.EffectIntent{IntentId: intentID, Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId: capability, CapabilityVersion: version, ParamsJson: []byte(args)}
		if err := orchestrator.BindIntent(intent, orchestrator.EffectTarget{
			Recipient: meta["recipient."+capability], Resource: meta["resource."+capability], Texts: []string{args},
		}); err != nil {
			return nil, err
		}
		p.Intents = append(p.Intents, intent)
		assistant.ToolCalls = append(assistant.ToolCalls, &v1.ToolCall{
			CallId: intentID, Capability: capability, ArgumentsJson: args,
		})
		p.Control.Kind = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS
		p.Control.EffectIds = append(p.Control.EffectIds, intentID)
	}
	if len(assistant.GetToolCalls()) != 0 {
		state := &v1.LoopStepRequest{RunId: p.GetProposalId(), State: reply.GetState(), StateVersion: reply.GetStateVersion(),
			Messages: append(step.GetMessages(), assistant)}
		body, err := (proto.MarshalOptions{Deterministic: true}).Marshal(state)
		if err != nil || len(body) > orchestrator.MaxExactSnapshotBytes {
			return nil, errors.New("v1 bridge checkpoint exceeds inline limit")
		}
		p.NewExactSnapshot = body
	}
	raw, err := protojson.Marshal(p)
	if err != nil {
		return nil, err
	}
	return v1.DecodeProposalJSON(raw, nil)
}
