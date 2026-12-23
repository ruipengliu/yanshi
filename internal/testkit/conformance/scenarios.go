package conformance

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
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
		if ex, ok := st.Executions[sub.ExecID]; ok && ex.Status == session.ExecutionDone {
			return st, sid, nil
		}
		if ex, ok := st.Executions[sub.ExecID]; ok && (ex.Status == session.ExecutionFailed || ex.Status == session.ExecutionInterrupted) {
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
	if len(st.Executions) != 1 {
		return fmt.Errorf("expected 1 execution, got %d", len(st.Executions))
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
	raw, err := protojson.Marshal(reqMsg)
	if err != nil {
		return err
	}
	var first, second *v2.Proposal
	for i := range 2 {
		prop, err := h.postDecide(ctx, raw)
		if err != nil {
			return fmt.Errorf("decide attempt %d: %w", i+1, err)
		}
		if prop.GetExecId() != reqMsg.GetExecId() || prop.GetExecEpoch() != reqMsg.GetExecEpoch() {
			return fmt.Errorf("attempt %d mismatched binding: got (%s,%d) want (%s,%d)",
				i+1, prop.GetExecId(), prop.GetExecEpoch(), reqMsg.GetExecId(), reqMsg.GetExecEpoch())
		}
		if prop.GetProposalId() == "" || prop.GetControl().GetKind() == v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_UNSPECIFIED {
			return fmt.Errorf("attempt %d returned empty proposal_id or unspecified control kind", i+1)
		}
		if i == 0 {
			first = prop
		} else {
			second = prop
		}
	}
	if first.GetControl().GetKind() != second.GetControl().GetKind() {
		return fmt.Errorf("replay changed control kind: %s vs %s", first.GetControl().GetKind(), second.GetControl().GetKind())
	}
	return nil
}

func (h *harness) postDecide(ctx context.Context, raw []byte) (*v2.Proposal, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.deciderURL+"/decide", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if strings.Contains(resp.Header.Get("Content-Type"), "ndjson") {
		sc := bufio.NewScanner(bytes.NewReader(body))
		var last *v2.Proposal
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			ev, err := v2.DecodeDecideStreamLineJSON(line, nil)
			if err != nil {
				return nil, fmt.Errorf("decode stream line: %w", err)
			}
			if p := ev.GetProposal(); p != nil {
				last = p
			}
		}
		if last == nil {
			return nil, fmt.Errorf("ndjson decide response contained no proposal")
		}
		return last, nil
	}
	return v2.DecodeProposalJSON(body, nil)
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
	if len(st.Executions) != 2 {
		return fmt.Errorf("expected 2 executions after follow-up, got %d", len(st.Executions))
	}
	return nil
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
