package looptest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
)

func (r *runner) contractRequest(ctx context.Context, path string, msg proto.Message) (int, []byte, error) {
	raw, err := protojson.Marshal(msg)
	if err != nil {
		return 0, nil, err
	}
	return r.contractJSON(ctx, path, raw)
}

func (r *runner) contractJSON(ctx context.Context, path string, raw []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(r.cfg.URL, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	for k, v := range r.cfg.Headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := r.hc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, (4<<20)+1))
	if err != nil || len(b) > 4<<20 {
		return res.StatusCode, nil, fmt.Errorf("invalid contract response size")
	}
	return res.StatusCode, b, nil
}

func checkNegotiated(ctx context.Context, r *runner) (Status, string) {
	req := &v1.NegotiateRequest{ProtocolMajor: 2, RequiredSemantics: []string{"strict_proposal_json", "effect_intents", "durable_control"}}
	code, data, err := r.contractRequest(ctx, "/negotiate", req)
	if err != nil {
		return StatusFail, err.Error()
	}
	if code == http.StatusNotFound || code == http.StatusMethodNotAllowed {
		return StatusSkip, "the endpoint only serves the v1 step protocol"
	}
	out := &v1.NegotiateResponse{}
	if code != http.StatusOK || protojson.Unmarshal(data, out) != nil || out.GetProtocolMajor() != 2 || out.GetProtocolMinor() != 0 ||
		(out.GetGuaranteeTier() != "TIER_L0_MEDIATED" && out.GetGuaranteeTier() != "TIER_STEP_CHECKPOINT") ||
		out.GetRejectionCode() != "" || len(out.GetRequiredSemantics()) != len(req.GetRequiredSemantics()) {
		return StatusFail, "invalid v2 negotiation response"
	}
	for i, semantic := range req.GetRequiredSemantics() {
		if out.GetRequiredSemantics()[i] != semantic {
			return StatusFail, "negotiation changed required semantics"
		}
	}
	return StatusPass, ""
}

func runUnknownRequiredSemantics(ctx context.Context, r *runner) (Status, string) {
	if status, why := checkNegotiated(ctx, r); status != StatusPass {
		return status, why
	}
	req := &v1.NegotiateRequest{ProtocolMajor: 2, RequiredSemantics: []string{"looptest_unrecognized_semantics"}}
	code, raw, err := r.contractRequest(ctx, "/negotiate", req)
	out := &v1.NegotiateResponse{}
	if err != nil || code != http.StatusUnprocessableEntity || protojson.Unmarshal(raw, out) != nil ||
		out.GetRejectionCode() != "unsupported_required_semantics" {
		return StatusFail, "peer accepted an unknown required semantic"
	}
	req.RequiredSemantics, req.SupportedMandatoryKinds = nil, []string{"looptest_unrecognized_kind"}
	code, raw, err = r.contractRequest(ctx, "/negotiate", req)
	out.Reset()
	if err != nil || code != http.StatusUnprocessableEntity || protojson.Unmarshal(raw, out) != nil ||
		out.GetRejectionCode() != "unsupported_mandatory_kinds" {
		return StatusFail, "peer accepted an unknown mandatory kind"
	}
	return StatusPass, ""
}

func runV2Decide(ctx context.Context, r *runner) (Status, string) {
	if status, why := checkNegotiated(ctx, r); status != StatusPass {
		return status, why
	}
	if r.cfg.TokenKey == nil {
		return StatusSkip, "managed v2 model call requires -step-token"
	}
	const name = "v2-decide"
	const answer = "LOOPTEST_V2_OK"
	r.cfg.Model.beginScenario(name, func(ModelCall) ModelReply { return ModelReply{Text: answer} })
	defer r.cfg.Model.endScenario(name)
	legacy := baseRequest(r.nextID("s", name), r.nextID("e", name), name, 1, 1, nil)
	if err := r.sign(legacy); err != nil {
		return StatusFail, err.Error()
	}
	req := &v1.DecideRequest{
		SessionId: legacy.GetSessionId(), ExecId: legacy.GetRunId(), BizVersion: "looptest", ExecEpoch: 1, FactsThrough: 5,
		SupersededFacts: []*v1.SupersededFactRange{{FromSeq: 1, ThroughSeq: 3}},
		StepToken:       legacy.GetStepToken(), AllowedModels: legacy.GetModels(),
		OptionalMeta: map[string]string{"system": legacy.GetSystem(), "unknown_optional_field": "accepted", "end_user": "looptest-user"},
		NewFacts: []*v1.Event{{
			SessionId: legacy.GetSessionId(), Seq: 4, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
				RunId: legacy.GetRunId(), Input: model.TextBlocks("请回答。"),
			}},
		}, {
			SessionId: legacy.GetSessionId(), Seq: 5, Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
				ExecId: legacy.GetRunId(), ExecEpoch: 1, BizVersion: "looptest", StartSeq: 4,
				CallBudget: &v1.ExecutionCallBudget{Version: 1, Limit: proto.Int64(0)},
			}},
		}},
	}
	for _, tool := range standardTools() {
		req.Capabilities = append(req.Capabilities, &v1.CapabilitySummary{CapabilityId: tool.GetName(),
			CapabilityVersion: "v1", Description: tool.GetDescription(), ParamsSchemaJson: []byte(tool.GetInputSchemaJson())})
	}
	code, raw, err := r.contractRequest(ctx, "/decide", req)
	if err != nil || code != http.StatusOK {
		return StatusFail, fmt.Sprintf("v2 decide HTTP %d: %v", code, err)
	}
	p, err := v1.DecodeProposalJSON(raw, nil)
	if err != nil || p.GetExecId() != req.GetExecId() || p.GetExecEpoch() != req.GetExecEpoch() ||
		p.GetExpectedStateRev() != req.GetStateRev() || p.GetConsumedSeq() != req.GetFactsThrough() ||
		p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE ||
		len(p.GetIntents()) != 1 || p.GetIntents()[0].GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT {
		return StatusFail, "invalid v2 decision binding or output intent"
	}
	var output struct{ Text string }
	if json.Unmarshal(p.GetIntents()[0].GetParamsJson(), &output) != nil || output.Text != answer {
		return StatusFail, "v2 output intent does not contain the model result"
	}
	body, err := protojson.Marshal(req)
	if err != nil {
		return StatusFail, err.Error()
	}
	body = append(bytes.TrimSuffix(body, []byte("}")), []byte(`,"unknown_required_field":true}`)...)
	code, _, err = r.contractJSON(ctx, "/decide", body)
	if err != nil || code != http.StatusBadRequest {
		return StatusFail, "peer accepted an unknown v2 request field"
	}
	req.NewFacts[0].Envelope = &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{{Kind: "unknown", Version: 1}}}
	code, _, err = r.contractRequest(ctx, "/decide", req)
	if err != nil || code != http.StatusBadRequest {
		return StatusFail, "peer accepted an unknown mandatory fact constraint"
	}
	req.NewFacts[0].Envelope = nil
	for _, end := range []uint64{2, 4} {
		req.SupersededFacts[0].ThroughSeq = end
		code, _, err = r.contractRequest(ctx, "/decide", req)
		if err != nil || code != http.StatusBadRequest {
			return StatusFail, "peer accepted overlapping or incomplete redo facts"
		}
	}
	if err := r.checkViolations(name); err != nil {
		return StatusFail, err.Error()
	}
	return StatusPass, ""
}
