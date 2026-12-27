package conformance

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
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func (h *harness) testNegotiate(ctx context.Context) error {
	raw, err := protojson.Marshal(&v2.NegotiateRequest{
		ProtocolMajor: 2,
		ProtocolMinor: 0,
		GuaranteeTier: orchestrator.TierL0Mediated,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.deciderURL+"/negotiate", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST /negotiate returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var neg v2.NegotiateResponse
	if err := protojson.Unmarshal(body, &neg); err != nil {
		return fmt.Errorf("decode NegotiateResponse: %w", err)
	}
	if neg.GetRejectionCode() != "" {
		return fmt.Errorf("negotiation rejected: %s", neg.GetRejectionCode())
	}
	if neg.GetProtocolMajor() != 2 || neg.GetGuaranteeTier() == "" {
		return fmt.Errorf("invalid NegotiateResponse: major=%d tier=%q", neg.GetProtocolMajor(), neg.GetGuaranteeTier())
	}
	return nil
}

func (h *harness) createAndRun(ctx context.Context, sid, inputID, text string) (*session.State, string, error) {
	if sid == "" {
		var err error
		sid, err = h.svc.Create(ctx, service.CreateRequest{
			BusinessLine: conformanceBusinessLine,
			EndUser:      conformanceEndUser,
			TargetID:     conformanceTargetID,
		})
		if err != nil {
			return nil, "", err
		}
	}
	sub, err := h.svc.SubmitWithID(ctx, sid, inputID, model.TextBlocks(text))
	if err != nil {
		return nil, sid, err
	}
	for range 24 {
		did, err := h.worker.Step(ctx)
		if err != nil {
			return nil, sid, fmt.Errorf("worker step: %w", err)
		}
		st, err := h.svc.Load(ctx, sid)
		if err != nil {
			return nil, sid, err
		}
		if ex := st.Executions.Get(sub.ExecID); ex != nil && ex.Status == session.ExecutionDone {
			return st, sid, nil
		}
		if ex := st.Executions.Get(sub.ExecID); ex != nil && (ex.Status == session.ExecutionFailed || ex.Status == session.ExecutionInterrupted) {
			return st, sid, fmt.Errorf("execution %s ended with status %s (%s)", sub.ExecID, ex.Status, ex.FailureCode)
		}
		if !did {
			break
		}
	}
	return nil, sid, fmt.Errorf("execution %s did not reach completed status", sub.ExecID)
}

func (h *harness) testSingleTurnExecution(ctx context.Context) error {
	st, _, err := h.createAndRun(ctx, "", "conf-in-1", "hello conformance")
	if err != nil {
		return err
	}
	if st.Executions.Len() != 1 {
		return fmt.Errorf("expected 1 execution, got %d", st.Executions.Len())
	}
	return nil
}

func (h *harness) testIdempotentDecideReplay(ctx context.Context) error {
	sid, err := h.svc.Create(ctx, service.CreateRequest{
		BusinessLine: conformanceBusinessLine,
		EndUser:      conformanceEndUser,
		TargetID:     conformanceTargetID,
	})
	if err != nil {
		return err
	}
	sub, err := h.svc.SubmitWithID(ctx, sid, "conf-replay-1", model.TextBlocks("replay check"))
	if err != nil {
		return err
	}
	st, err := h.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	execEpoch := uint64(1)
	if err := h.svc.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: execEpoch},
	}}); err != nil {
		return err
	}
	reqMsg, err := h.svc.BuildDecideRequest(ctx, st, sub.ExecID)
	if err != nil {
		return err
	}
	return h.checkDecideReplay(ctx, reqMsg)
}

func (h *harness) checkDecideReplay(ctx context.Context, req *v2.DecideRequest) error {
	client := decider.Client{
		URL: h.deciderURL, HTTP: h.httpClient,
		Profile: decider.StandardProfile(decider.TierL0Mediated),
	}
	var first *v2.Proposal
	for i := range 2 {
		// 与 Worker 一样接受 NDJSON 和 JSON，草稿增量不参与提案比较。
		prop, err := client.HandleDecideStream(ctx, req, func(decider.DraftDelta) {})
		if err != nil {
			return fmt.Errorf("decide attempt %d: %w", i+1, err)
		}
		// 与提交时的提案摘要一致：只规范化非空参数，保留意图及等待列表的顺序。
		for j, intent := range prop.GetIntents() {
			if len(intent.GetParamsJson()) == 0 {
				continue
			}
			canonical, err := jcs.Canonicalize(intent.GetParamsJson())
			if err != nil {
				return fmt.Errorf("decide attempt %d: invalid intents[%d].params_json", i+1, j)
			}
			intent.ParamsJson = canonical
		}
		if i == 0 {
			first = prop
			continue
		}
		if first.GetProposalId() != prop.GetProposalId() {
			return fmt.Errorf("replay changed proposal_id")
		}
		if !proto.Equal(first, prop) {
			return fmt.Errorf("replay changed proposal content")
		}
	}
	return nil
}

func (h *harness) testMultiTurnFollowup(ctx context.Context) error {
	_, sid, err := h.createAndRun(ctx, "", "conf-mt-1", "first turn")
	if err != nil {
		return fmt.Errorf("turn 1: %w", err)
	}
	st, _, err := h.createAndRun(ctx, sid, "conf-mt-2", "second turn")
	if err != nil {
		return fmt.Errorf("turn 2: %w", err)
	}
	if st.Executions.Len() != 2 {
		return fmt.Errorf("expected 2 executions after follow-up, got %d", st.Executions.Len())
	}
	return nil
}

func (h *harness) testMandatoryConstraintReject(ctx context.Context) error {
	raw, err := protojson.Marshal(&v2.NegotiateRequest{
		ProtocolMajor:           2,
		ProtocolMinor:           0,
		GuaranteeTier:           orchestrator.TierL0Mediated,
		SupportedMandatoryKinds: []string{"unknown_mandatory_kind"},
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.deciderURL+"/negotiate", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusUnprocessableEntity {
		return fmt.Errorf("POST /negotiate with unknown mandatory kind returned HTTP %d, want 422: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var neg v2.NegotiateResponse
	if err := protojson.Unmarshal(body, &neg); err != nil {
		return fmt.Errorf("decode rejection NegotiateResponse: %w", err)
	}
	if neg.GetRejectionCode() == "" {
		return fmt.Errorf("expected non-empty rejection_code for unknown mandatory kind")
	}
	return nil
}

func (h *harness) testExactSnapshotContinuity(ctx context.Context) error {
	sid, err := h.svc.Create(ctx, service.CreateRequest{
		BusinessLine: conformanceBusinessLine,
		EndUser:      conformanceEndUser,
		TargetID:     conformanceTargetID,
	})
	if err != nil {
		return err
	}
	sub, err := h.svc.SubmitWithID(ctx, sid, "conf-snap-1", model.TextBlocks("snapshot check"))
	if err != nil {
		return err
	}
	st, err := h.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	if err := h.svc.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1},
	}}); err != nil {
		return err
	}
	seedSnap := []byte(`{"step":1,"cursor":"alpha"}`)
	seedVer := "conf-snap-v1"
	if _, err := h.svc.SubmitProposal(ctx, sid, &v2.Proposal{
		ProposalId:       "prop-snap-seed",
		ExecId:           sub.ExecID,
		ExecEpoch:        1,
		ExpectedStateRev: 0,
		ConsumedSeq:      st.Seq,
		Barrier:          v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		NewExactSnapshot: seedSnap,
		BizStateVersion:  seedVer,
	}, nil); err != nil {
		return fmt.Errorf("seed exact_snapshot: %w", err)
	}
	st, err = h.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	req, err := h.svc.BuildDecideRequest(ctx, st, sub.ExecID)
	if err != nil {
		return fmt.Errorf("build decide request with exact_snapshot: %w", err)
	}
	if !bytes.Equal(req.GetExactSnapshot(), seedSnap) || req.GetBizStateVersion() != seedVer {
		return fmt.Errorf("exact_snapshot not forwarded: got (%q, %q), want (%q, %q)", req.GetExactSnapshot(), req.GetBizStateVersion(), seedSnap, seedVer)
	}
	client := decider.Client{
		URL:     h.deciderURL,
		HTTP:    h.httpClient,
		Profile: decider.StandardProfile(decider.TierL0Mediated),
	}
	// 无状态 echo Decider 可直接返回 DONE；有状态 Decider 若返回 CONTINUE 并更新 exact_snapshot，继续校验下一轮透传。
	for step := range 4 {
		prop, err := client.HandleDecideStream(ctx, req, func(decider.DraftDelta) {})
		if err != nil {
			return fmt.Errorf("decide step %d with exact_snapshot: %w", step+1, err)
		}
		wantNextSnap := append([]byte(nil), prop.GetNewExactSnapshot()...)
		wantNextVer := prop.GetBizStateVersion()
		if _, err := h.svc.SubmitProposal(ctx, sid, prop, nil); err != nil {
			return fmt.Errorf("commit step %d proposal: %w", step+1, err)
		}
		st, err = h.svc.Load(ctx, sid)
		if err != nil {
			return err
		}
		if prop.GetControl().GetKind() == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
			return nil
		}
		if prop.GetControl().GetKind() != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE {
			return nil
		}
		req, err = h.svc.BuildDecideRequest(ctx, st, sub.ExecID)
		if err != nil {
			return fmt.Errorf("build follow-up decide request step %d: %w", step+2, err)
		}
		if !bytes.Equal(req.GetExactSnapshot(), wantNextSnap) || req.GetBizStateVersion() != wantNextVer {
			return fmt.Errorf("step %d exact_snapshot continuity mismatch: got (%q, %q), want (%q, %q)", step+2, req.GetExactSnapshot(), req.GetBizStateVersion(), wantNextSnap, wantNextVer)
		}
	}
	return fmt.Errorf("stateful exact_snapshot continuation did not terminate within 4 steps")
}

func (h *harness) testStepTokenModelGate(ctx context.Context) error {
	sid, err := h.svc.Create(ctx, service.CreateRequest{
		BusinessLine: conformanceBusinessLine,
		EndUser:      conformanceEndUser,
		TargetID:     conformanceTargetID,
	})
	if err != nil {
		return err
	}
	sub, err := h.svc.SubmitWithID(ctx, sid, "conf-tok-1", model.TextBlocks("token probe"))
	if err != nil {
		return err
	}
	st, err := h.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	if err := h.svc.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1},
	}}); err != nil {
		return err
	}
	now := h.clk.Now()
	tok, err := h.keys.SignStepToken(conformanceBusinessLine, auth.StepTokenBinding{
		Audience:     service.ExecutionModelAudience,
		BusinessLine: conformanceBusinessLine,
		EndUser:      conformanceEndUser,
		SessionID:    sid,
		ExecID:       sub.ExecID,
		ExecEpoch:    1,
	}, auth.KernelTokenLifetime{JTI: "conf-jti-1", IssuedAt: now, ExpiresAt: now.Add(time.Minute)})
	if err != nil {
		return err
	}
	endpoint := h.srv.URL + modelapi.ModelBasePath + "/chat/completions"
	payload, _ := json.Marshal(map[string]any{
		"model":    "echo/any",
		"messages": []map[string]string{{"role": "user", "content": "gate-check"}},
	})
	call := func(bearer string) (int, string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return 0, "", err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+bearer)
		resp, err := h.httpClient.Do(req)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return resp.StatusCode, string(b), nil
	}
	code, body, err := call(tok)
	if err != nil {
		return err
	}
	if code != http.StatusOK || !strings.Contains(body, "echo: gate-check") {
		return fmt.Errorf("valid step_token rejected: HTTP %d %s", code, strings.TrimSpace(body))
	}
	badCode, _, err := call(tok + "tampered")
	if err != nil {
		return err
	}
	if badCode != http.StatusUnauthorized {
		return fmt.Errorf("tampered step_token returned HTTP %d, want 401", badCode)
	}
	return nil
}
