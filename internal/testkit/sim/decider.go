package sim

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

// simDecider 通过同步 http.RoundTripper 提供确定性 /negotiate 与 /decide，
// 不启动后台 goroutine 或监听端口，保证同一种子执行轨迹逐字节可复现。
type simDecider struct {
	w       *World
	handler http.Handler
}

func newSimDecider(w *World) *simDecider {
	d := &simDecider{w: w}
	d.handler = orchestrator.NewServerMux(orchestrator.DecideFunc(d.decide), "", nil)
	return d
}

func (d *simDecider) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := &responseCapture{header: make(http.Header), code: http.StatusOK}
	d.handler.ServeHTTP(rec, req)
	return &http.Response{
		StatusCode: rec.code,
		Status:     fmt.Sprintf("%d %s", rec.code, http.StatusText(rec.code)),
		Header:     rec.header,
		Body:       io.NopCloser(bytes.NewReader(rec.body.Bytes())),
		Request:    req,
	}, nil
}

type responseCapture struct {
	header http.Header
	body   bytes.Buffer
	code   int
}

func (r *responseCapture) Header() http.Header         { return r.header }
func (r *responseCapture) WriteHeader(code int)        { r.code = code }
func (r *responseCapture) Write(b []byte) (int, error) { return r.body.Write(b) }

func (d *simDecider) decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	w := d.w
	if w.faults && w.chance(0.05) {
		w.Stats.DeciderFaults++
		return nil, fmt.Errorf("sim: transient decider fault")
	}
	if w.faults && w.chance(0.04) && w.crash != nil {
		w.crash()
		return nil, context.Canceled
	}
	var endUser string
	var lastText string
	var hasEvidence, hasInteraction, hasResponse bool
	var pendingInteractionID string
	for _, ev := range req.GetNewFacts() {
		if sc := ev.GetSessionCreated(); sc != nil && sc.GetEndUser() != "" {
			endUser = sc.GetEndUser()
		}
		if in := ev.GetInputAccepted(); in != nil {
			for _, b := range in.GetInput() {
				if t := b.GetText().GetText(); t != "" {
					lastText = t
				}
			}
		}
		if rec := ev.GetEffectEvidenceRecorded(); rec != nil {
			hasEvidence = true
			if rec.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION {
				hasResponse = true
			}
		}
		if d := ev.GetEffectDispatched(); d != nil && d.GetInteraction() != nil {
			hasInteraction = true
			pendingInteractionID = d.GetEffectId()
		}
	}
	if endUser == "" && req.GetSessionId() != "" && w.log != nil {
		if evs, err := w.log.Read(ctx, req.GetSessionId(), 0, 1); err == nil && len(evs) > 0 {
			endUser = evs[0].GetSessionCreated().GetEndUser()
		}
	}
	if endUser == "" {
		endUser = "user"
	}
	prop := &v1.Proposal{
		ProposalId:       fmt.Sprintf("p-%s-%d-%d", req.GetExecId(), req.GetExecEpoch(), req.GetStateRev()),
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}

	if req.GetTarget().GetTargetId() == simChildTargetID {
		return d.outputProposal(prop, endUser, req.GetSessionId(), "child-ok")
	}

	var simEchoVer string
	for _, c := range req.GetCapabilities() {
		if c.GetCapabilityId() == "sim_echo" {
			simEchoVer = c.GetCapabilityVersion()
			break
		}
	}

	switch {
	case strings.Contains(lastText, "[delegate]") && !hasEvidence && req.GetStateRev() == 0:
		args, _ := json.Marshal(map[string]string{"target": simChildTargetID, "task": "subtask"})
		digest, _ := jcs.ParamsSHA256(args)
		prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
		prop.Intents = []*v1.EffectIntent{{
			IntentId:          "child-1",
			Kind:              v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
			CapabilityId:      "child_execution",
			CapabilityVersion: "v1",
			Recipient:         simChildTargetID,
			Resource:          "subtask",
			ParamsJson:        args,
			SafetyProjection:  &v1.SafetyProjection{Recipient: simChildTargetID, PayloadSha256: digest},
		}}
		return prop, nil
	case strings.Contains(lastText, "[cap]") && !hasEvidence && simEchoVer != "":
		args := json.RawMessage(`{}`)
		digest, _ := jcs.ParamsSHA256(args)
		prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
		prop.Intents = []*v1.EffectIntent{{
			IntentId:          "cap-1",
			Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId:      "sim_echo",
			CapabilityVersion: simEchoVer,
			Recipient:         "local",
			Resource:          "cap://sim_echo",
			ParamsJson:        args,
			SafetyProjection:  &v1.SafetyProjection{Recipient: "local", PayloadSha256: digest},
		}}
		return prop, nil
	case strings.Contains(lastText, "[timer]") && req.GetStateRev() == 0:
		resume := timestamppb.New(w.clock.Now().Add(2 * time.Second))
		prop.Control = &v1.WaitOrDone{
			Kind:     v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER,
			ResumeAt: resume,
		}
		return prop, nil
	case strings.Contains(lastText, "[interact]") && !hasInteraction && !hasResponse:
		payload, _ := json.Marshal(map[string]string{"question": "proceed?"})
		digest, _ := jcs.ParamsSHA256(payload)
		prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
		prop.Intents = []*v1.EffectIntent{{
			IntentId:          "int-1",
			Kind:              v1.EffectKind_EFFECT_KIND_INTERACTION,
			CapabilityId:      "interaction",
			CapabilityVersion: "v1",
			Recipient:         endUser,
			Resource:          "interaction://user",
			ParamsJson:        payload,
			SafetyProjection:  &v1.SafetyProjection{Recipient: endUser, PayloadSha256: digest, Texts: []string{"proceed?"}},
		}}
		return prop, nil
	case strings.Contains(lastText, "[interact]") && hasInteraction && !hasResponse && pendingInteractionID != "":
		prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
		return prop, nil
	default:
		if w.opts.Redo && strings.Contains(lastText, "hello") {
			return prop, nil
		}
		text := "ok"
		if lastText != "" {
			text = "ack:" + lastText
		}
		return d.outputProposal(prop, endUser, req.GetSessionId(), text)
	}
}

func (d *simDecider) outputProposal(prop *v1.Proposal, endUser, sessionID, text string) (*v1.Proposal, error) {
	params, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return nil, err
	}
	digest, err := jcs.ParamsSHA256(params)
	if err != nil {
		return nil, err
	}
	prop.Intents = []*v1.EffectIntent{{
		IntentId:          "out-1",
		Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		Recipient:         endUser,
		Resource:          sessionID,
		ParamsJson:        params,
		SafetyProjection:  &v1.SafetyProjection{Recipient: endUser, PayloadSha256: digest, Texts: []string{text}},
	}}
	return prop, nil
}

// Keep protojson imported cleanly when validating wire fixtures elsewhere.
var _ = protojson.MarshalOptions{}
