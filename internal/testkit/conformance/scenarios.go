package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func textBlocks(text string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: text}}}}
}

func (h *harness) testNegotiate(ctx context.Context) error {
	neg, err := h.negotiate(ctx, nil, http.StatusOK)
	if err != nil {
		return err
	}
	if neg.GetRejectionCode() != "" {
		return mismatch("negotiation rejected")
	}
	if neg.GetProtocolMajor() != decider.ProtocolMajor || neg.GetGuaranteeTier() != decider.TierL0Mediated {
		return mismatch("invalid protocol major or guarantee tier")
	}
	return nil
}

func (h *harness) testMandatoryConstraintReject(ctx context.Context) error {
	neg, err := h.negotiate(ctx, []string{"unknown_mandatory_kind"}, http.StatusUnprocessableEntity)
	if err != nil {
		return err
	}
	if neg.GetRejectionCode() == "" {
		return mismatch("expected non-empty rejection_code for unknown mandatory kind")
	}
	return nil
}

func (h *harness) negotiate(ctx context.Context, mandatory []string, want int) (*v1.NegotiateResponse, error) {
	raw, err := protojson.Marshal(&v1.NegotiateRequest{
		ProtocolMajor:           decider.ProtocolMajor,
		GuaranteeTier:           decider.TierL0Mediated,
		SupportedMandatoryKinds: mandatory,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.deciderURL+"/negotiate", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		return nil, mismatch(fmt.Sprintf("POST /negotiate returned HTTP %d, want %d", resp.StatusCode, want))
	}
	const maxResponse = 1 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, err
	}
	var neg v1.NegotiateResponse
	if len(body) > maxResponse || protojson.Unmarshal(body, &neg) != nil {
		return nil, mismatch("invalid or oversized NegotiateResponse")
	}
	return &neg, nil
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
	sub, err := h.svc.SubmitWithID(ctx, sid, inputID, textBlocks(text))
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
			return st, sid, mismatch(fmt.Sprintf("execution ended with status %s", ex.Status))
		}
		if !did {
			break
		}
	}
	return nil, sid, mismatch("execution did not reach completed status")
}

func (h *harness) testSingleTurnExecution(ctx context.Context) error {
	st, _, err := h.createAndRun(ctx, "", "conf-in-1", "hello conformance")
	if err != nil {
		return err
	}
	if st.Executions.Len() != 1 {
		return mismatch(fmt.Sprintf("expected 1 execution, got %d", st.Executions.Len()))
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
	sub, err := h.svc.SubmitWithID(ctx, sid, "conf-replay-1", textBlocks("replay check"))
	if err != nil {
		return err
	}
	st, err := h.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	execEpoch := uint64(1)
	if err := h.svc.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: execEpoch},
	}}); err != nil {
		return err
	}
	reqMsg, err := h.svc.BuildDecideRequest(ctx, st, sub.ExecID)
	if err != nil {
		return err
	}
	return h.checkDecideReplay(ctx, reqMsg)
}

func (h *harness) checkDecideReplay(ctx context.Context, req *v1.DecideRequest) error {
	client := decider.Client{
		URL: h.deciderURL, HTTP: h.httpClient,
		Profile: decider.StandardProfile(decider.TierL0Mediated),
	}
	var first *v1.Proposal
	for i := range 2 {
		prop, err := client.HandleDecideStream(ctx, req, func(decider.DraftDelta) {})
		if err != nil {
			return fmt.Errorf("decide attempt %d: %w", i+1, err)
		}
		for j, intent := range prop.GetIntents() {
			if len(intent.GetParamsJson()) == 0 {
				continue
			}
			canonical, err := jcs.Canonicalize(intent.GetParamsJson())
			if err != nil {
				return mismatch(fmt.Sprintf("decide attempt %d: invalid intents[%d].params_json", i+1, j))
			}
			intent.ParamsJson = canonical
		}
		if i == 0 {
			first = prop
			continue
		}
		if first.GetProposalId() != prop.GetProposalId() {
			return mismatch("replay changed proposal_id")
		}
		if !proto.Equal(first, prop) {
			return mismatch("replay changed proposal content")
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
		return mismatch(fmt.Sprintf("expected 2 executions after follow-up, got %d", st.Executions.Len()))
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
	sub, err := h.svc.SubmitWithID(ctx, sid, "conf-snap-1", textBlocks("snapshot check"))
	if err != nil {
		return err
	}
	st, err := h.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	if err := h.svc.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1},
	}}); err != nil {
		return err
	}
	seedSnap := []byte(`{"step":1,"cursor":"alpha"}`)
	seedVer := "conf-snap-v1"
	if _, err := h.svc.SubmitProposal(ctx, sid, &v1.Proposal{
		ProposalId:       "prop-snap-seed",
		ExecId:           sub.ExecID,
		ExecEpoch:        1,
		ExpectedStateRev: 0,
		ConsumedSeq:      st.Seq,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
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
		return mismatch("exact_snapshot or biz_state_version not forwarded")
	}
	client := decider.Client{
		URL:     h.deciderURL,
		HTTP:    h.httpClient,
		Profile: decider.StandardProfile(decider.TierL0Mediated),
	}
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
		if prop.GetControl().GetKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
			return nil
		}
		if prop.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE {
			return nil
		}
		req, err = h.svc.BuildDecideRequest(ctx, st, sub.ExecID)
		if err != nil {
			return fmt.Errorf("build follow-up decide request step %d: %w", step+2, err)
		}
		if !bytes.Equal(req.GetExactSnapshot(), wantNextSnap) || req.GetBizStateVersion() != wantNextVer {
			return mismatch(fmt.Sprintf("step %d exact_snapshot or biz_state_version mismatch", step+2))
		}
	}
	return mismatch("stateful exact_snapshot continuation did not terminate within 4 steps")
}

func (h *harness) testStepTokenSnapshotGate(ctx context.Context) error {
	sid, err := h.svc.Create(ctx, service.CreateRequest{
		BusinessLine: conformanceBusinessLine,
		EndUser:      conformanceEndUser,
		TargetID:     conformanceTargetID,
	})
	if err != nil {
		return err
	}
	sub, err := h.svc.SubmitWithID(ctx, sid, "conf-tok-1", textBlocks("token probe"))
	if err != nil {
		return err
	}
	st, err := h.svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	if err := h.svc.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1},
	}}); err != nil {
		return err
	}
	now := h.clk.Now()
	tok, err := h.keys.SignStepToken(conformanceBusinessLine, auth.StepTokenBinding{
		Audience:     service.ExecutionStepAudience,
		BusinessLine: conformanceBusinessLine,
		EndUser:      conformanceEndUser,
		SessionID:    sid,
		ExecID:       sub.ExecID,
		ExecEpoch:    1,
	}, auth.KernelTokenLifetime{JTI: "conf-jti-1", IssuedAt: now, ExpiresAt: now.Add(time.Minute)})
	if err != nil {
		return err
	}
	endpoint := h.srv.URL + "/v1/snapshots"
	payload := []byte(`{"state":"gate-check"}`)
	post := func(bearer string) (int, []byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return 0, nil, err
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Authorization", "Bearer "+bearer)
		resp, err := h.httpClient.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return resp.StatusCode, b, nil
	}
	code, body, err := post(tok)
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return mismatch(fmt.Sprintf("valid step_token failed snapshot gate: HTTP %d", code))
	}
	var uploaded struct {
		URI string `json:"uri"`
	}
	if err := json.Unmarshal(body, &uploaded); err != nil || uploaded.URI == "" {
		return mismatch("snapshot gate response missing uri")
	}
	badCode, _, err := post(tok + "tampered")
	if err != nil {
		return err
	}
	if badCode != http.StatusUnauthorized {
		return mismatch(fmt.Sprintf("tampered step_token returned HTTP %d, want 401", badCode))
	}
	return nil
}
