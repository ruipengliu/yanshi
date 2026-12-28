package httpapi_test

import (
	"bufio"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func TestModelSnapshotSpilloverAndStreamingDrafts(t *testing.T) {
	e := newAuthzFixture(t)
	otherSID, err := e.api.Service.Create(t.Context(), service.CreateRequest{
		BusinessLine: "demo", EndUser: "u1", TargetID: "echo",
	})
	if err != nil {
		t.Fatal(err)
	}
	e.api.ModelEndpoint = &modelapi.Endpoint{
		Gateway: &modelgw.Gateway{},
		AuthorizeExecution: func(_ context.Context, token string) (modelapi.ExecutionModelGrant, error) {
			switch token {
			case "tok-s1":
				return modelapi.ExecutionModelGrant{
					SessionID: e.sid, ExecID: "exec-1", ExecEpoch: 1,
					BusinessLine: "demo", EndUser: "u1",
					ExpiresAt: time.Now().Add(time.Minute),
				}, nil
			case "tok-s2":
				return modelapi.ExecutionModelGrant{
					SessionID: otherSID, ExecID: "exec-2", ExecEpoch: 1,
					BusinessLine: "demo", EndUser: "u1",
					ExpiresAt: time.Now().Add(time.Minute),
				}, nil
			default:
				return modelapi.ExecutionModelGrant{}, modelapi.ErrStepToken
			}
		},
	}

	gwSrv := httptest.NewServer(e.api.Handler())
	defer gwSrv.Close()
	mgw := orchestrator.ModelGatewayClient{GatewayURL: gwSrv.URL, HTTP: gwSrv.Client()}

	largeVal := strings.Repeat("S", 96<<10)
	wf := &orchestrator.Workflow{BizVersion: "v1", BizStateVersion: "s1"}
	wf.Step("save", func(ctx *orchestrator.StepContext) error {
		if err := ctx.SendDraft("saving...", "preparing"); err != nil {
			return err
		}
		return ctx.Set("blob", largeVal)
	})
	wf.Step("restore", func(ctx *orchestrator.StepContext) error {
		var got string
		ok, err := ctx.Get("blob", &got)
		if err != nil || !ok || got != largeVal {
			t.Errorf("restored blob ok=%v len=%d err=%v", ok, len(got), err)
		}
		return ctx.SendDraft("done", "")
	})
	runner := orchestrator.Runner{Workflow: wf, ModelGateway: &mgw}
	deciderSrv := httptest.NewServer(orchestrator.HTTPHandler(runner, nil))
	defer deciderSrv.Close()

	// 第一步经由流式 NDJSON 返回草稿增量与溢出快照引用。
	req1 := &v2.DecideRequest{
		SessionId: e.sid, ExecId: "exec-1", BizVersion: "v1", ExecEpoch: 1,
		StateRev: 0, ConsumedSeq: 0, FactsThrough: 0, StepToken: "tok-s1",
	}
	prop1, deltas1 := postStreamDecide(t, deciderSrv.Client(), deciderSrv.URL+"/decide", req1)
	if len(deltas1) != 1 || deltas1[0].GetText() != "saving..." || deltas1[0].GetReasoning() != "preparing" {
		t.Fatalf("unexpected step 1 deltas: %+v", deltas1)
	}
	ref := prop1.GetNewExactSnapshotArtifactRef()
	if !strings.HasPrefix(ref, "artifact://") || len(prop1.GetNewExactSnapshot()) != 0 {
		t.Fatalf("expected spilled snapshot ref, got ref=%q inlineLen=%d", ref, len(prop1.GetNewExactSnapshot()))
	}

	// 1. 伪造令牌返回 401。
	artID, _ := artifact.ParseURI(ref)
	for _, tc := range []struct {
		name   string
		method string
		path   string
		token  string
		want   int
	}{
		{"invalid_token_get", http.MethodGet, "/v2/model/snapshots/" + artID, "bad", http.StatusUnauthorized},
		{"wrong_session_get", http.MethodGet, "/v2/model/snapshots/" + artID, "tok-s2", http.StatusNotFound},
		{"end_user_artifact_blocked", http.MethodGet, "/v2/artifacts/" + artID, e.token(t, "demo/u1", time.Hour), http.StatusNotFound},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, gwSrv.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tc.token)
		resp, err := gwSrv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: status=%d want=%d", tc.name, resp.StatusCode, tc.want)
		}
	}

	// 第二步从 /v2/model/snapshots 恢复 96 KiB 快照并验证草稿增量。
	req2 := &v2.DecideRequest{
		SessionId: e.sid, ExecId: "exec-1", BizVersion: "v1", ExecEpoch: 1,
		StateRev: 1, ConsumedSeq: 0, FactsThrough: 1,
		BizStateVersion:          "s1",
		ExactSnapshotArtifactRef: ref,
		StepToken:                "tok-s1",
		NewFacts: []*v2.Event{{
			SessionId: e.sid, Seq: 1,
			Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: "exec-1", StateRev: 1, ProposalId: prop1.GetProposalId(),
			}},
		}},
	}
	prop2, deltas2 := postStreamDecide(t, deciderSrv.Client(), deciderSrv.URL+"/decide", req2)
	if prop2.GetControl().GetKind() != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
		t.Fatalf("expected DONE control, got %v", prop2.GetControl().GetKind())
	}
	if len(deltas2) != 1 || deltas2[0].GetText() != "done" {
		t.Fatalf("unexpected step 2 deltas: %+v", deltas2)
	}
}

func postStreamDecide(t *testing.T, client *http.Client, url string, req *v2.DecideRequest) (*v2.Proposal, []*v2.DraftDelta) {
	t.Helper()
	raw, err := protojson.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/x-ndjson")
	resp, err := client.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("decide status = %d", resp.StatusCode)
	}
	var deltas []*v2.DraftDelta
	var prop *v2.Proposal
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for sc.Scan() {
		line, err := v2.DecodeDecideStreamLineJSON(sc.Bytes(), nil)
		if err != nil {
			t.Fatalf("decode stream line: %v", err)
		}
		switch x := line.Line.(type) {
		case *v2.DecideStreamLine_Delta:
			deltas = append(deltas, x.Delta)
		case *v2.DecideStreamLine_Proposal:
			prop = x.Proposal
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if prop == nil {
		t.Fatal("stream ended without final proposal")
	}
	return prop, deltas
}
