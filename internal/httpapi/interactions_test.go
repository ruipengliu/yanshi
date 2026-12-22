package httpapi_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
	"yanshi/internal/moderation"
	"yanshi/internal/policy"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

func TestInteractionResponseEndpointAndVisibleStableSessions(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	k, err := auth.GenerateDevKey("demo", "k1")
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := k.Public()
	jwtVerifier, err := auth.NewJWT("yanshi", clk, pub)
	if err != nil {
		t.Fatal(err)
	}
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "echo", Version: "1", Model: "echo/any"})
	if err != nil {
		t.Fatal(err)
	}
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
		Moderator: moderation.Mock{},
		ResolveEffect: func(_ context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
			return service.EffectPolicy{
				ExitKind:                policy.ExitInteractionCard,
				LocalDestination:        true,
				DestinationBusinessLine: st.Created.GetBusinessLine(),
				AdapterID:               effect.InteractionAdapterID,
				AllowWithoutApproval:    true,
				AllowUntrusted:          true,
				ReconcileUntil:          clk.Now().Add(time.Hour),
				Capability: &v1.AdapterCapabilitySpec{
					CapabilityId: "interaction", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
				},
			}, nil
		},
	})

	api := &httpapi.Server{
		Auth:      jwtVerifier,
		Service:   core.Service,
		Artifacts: core.Artifacts,
	}
	srv := httptest.NewServer(api.Handler())
	defer srv.Close()

	signTok := func(endUser string) string {
		tok, err := k.Sign("yanshi", endUser, time.Hour, clk.Now())
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	userTok := signTok("u1")
	svcTok := signTok("")

	postJSON := func(path, tok string, payload any) (int, string) {
		raw, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var buf strings.Builder
		var dec any
		b := make([]byte, 4096)
		n, _ := resp.Body.Read(b)
		_ = dec
		buf.Write(b[:n])
		return resp.StatusCode, buf.String()
	}

	// 创建一个公开交互 Session（含 u1 的 2 条可见会话和 1 条隐藏会话）。
	sidHidden, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "demo", EndUser: "u1", Agent: "echo", HiddenFromList: true})
	if err != nil {
		t.Fatal(err)
	}
	sid1, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "demo", EndUser: "u1", Agent: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	sid2, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "demo", EndUser: "u1", Agent: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.Service.Submit(t.Context(), sid1, []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}}); err != nil {
		t.Fatal(err)
	}
	st1, err := core.Service.Load(t.Context(), sid1)
	if err != nil {
		t.Fatal(err)
	}
	executionRunID := st1.Runs[0].ID
	if err := core.Store.Commit(t.Context(), st1, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: executionRunID, BizVersion: "1", ExecEpoch: 1, RunId: executionRunID, StartSeq: st1.Seq},
	}}); err != nil {
		t.Fatal(err)
	}
	interParams, _ := json.Marshal(map[string]any{"kind": "confirm", "version": 1, "responder_scope": []string{"u1"}})
	interHashSum := sha256.Sum256(interParams)
	interHash := hex.EncodeToString(interHashSum[:])
	_ = interHash
	// 用标准 SubmitProposal + DispatchInteractionEffect 开启交互。
	st1b, _ := core.Service.Load(t.Context(), sid1)
	prop, err := core.Service.SubmitProposal(t.Context(), sid1, &v1.Proposal{
		ProposalId: "p-int-http", ExecId: executionRunID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st1b.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
		Intents: []*v1.EffectIntent{{
			IntentId: "int-1", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			Recipient: "u1", Resource: "interaction://u1/1", ParamsJson: interParams,
			SafetyProjection: &v1.SafetyProjection{Recipient: "u1", PayloadSha256: mustJCSHash(t, interParams)},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	intID := prop.GetEffectIdsByIntent()["int-1"]
	if err := core.Service.DispatchInteractionEffect(t.Context(), sid1, intID); err != nil {
		t.Fatal(err)
	}

	respPath := "/v1/sessions/" + sid1 + "/interactions/" + intID + "/responses"

	// 1. 违禁输入必须在写入任何工件或日志之前返回 422。
	code, _ := postJSON(respPath, userTok, map[string]any{
		"version": 1, "response_id": "resp-mod", "response": map[string]any{"text": "[moderation-test]"},
	})
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on moderated inline interaction response, got %d", code)
	}
	artsAfterMod, err := core.Artifacts.List(t.Context(), sid1)
	if err != nil {
		t.Fatal(err)
	}
	if len(artsAfterMod) != 0 {
		t.Fatalf("moderated response leaked artifact: %+v", artsAfterMod)
	}

	// 2. 端侧用户合法内联响应 -> 200 OK 并写出工件、记录 PROVENANCE_USER_DIRECT。
	code, body := postJSON(respPath, userTok, map[string]any{
		"version": 1, "response_id": "resp-1", "response": map[string]any{"approved": true, "note": "confirm"},
	})
	if code != http.StatusOK {
		t.Fatalf("expected 200 on inline interaction response, got %d (%s)", code, body)
	}
	var okBody struct {
		ResponseRef    string `json:"response_ref"`
		ResponseSHA256 string `json:"response_sha256"`
	}
	if err := json.Unmarshal([]byte(body), &okBody); err != nil || okBody.ResponseRef == "" || okBody.ResponseSHA256 == "" {
		t.Fatalf("unexpected response body: %s (%v)", body, err)
	}

	// 3. 幂等重试 -> 200 OK 且不重复写新工件。
	code, body2 := postJSON(respPath, userTok, map[string]any{
		"version": 1, "response_id": "resp-1", "response": map[string]any{"approved": true, "note": "confirm"},
	})
	if code != http.StatusOK || body2 != body {
		t.Fatalf("expected idempotent replay 200 matching first response, got %d (%s)", code, body2)
	}
	artsAfterOK, err := core.Artifacts.List(t.Context(), sid1)
	if err != nil {
		t.Fatal(err)
	}
	if len(artsAfterOK) != 1 {
		t.Fatalf("expected 1 artifact after replay, got %d", len(artsAfterOK))
	}

	// 4. 同 ID 篡改载荷或错版本号 -> 409 Conflict。
	code, _ = postJSON(respPath, userTok, map[string]any{
		"version": 1, "response_id": "resp-1", "response": map[string]any{"approved": false},
	})
	if code != http.StatusConflict {
		t.Fatalf("expected 409 on conflicting payload, got %d", code)
	}

	// 5. 非服务令牌按 order=session_id&limit=1 分页必须在分页游标之前过滤 hidden_from_list，不返回空页。
	reqUser, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/sessions?order=session_id&limit=1", nil)
	reqUser.Header.Set("Authorization", "Bearer "+userTok)
	resUser, err := srv.Client().Do(reqUser)
	if err != nil {
		t.Fatal(err)
	}
	defer resUser.Body.Close()
	var listUser struct {
		Sessions []struct {
			SessionID string `json:"session_id"`
		} `json:"sessions"`
		NextCursor string `json:"next_cursor"`
	}
	if err := json.NewDecoder(resUser.Body).Decode(&listUser); err != nil {
		t.Fatal(err)
	}
	if len(listUser.Sessions) != 1 || listUser.Sessions[0].SessionID == sidHidden {
		t.Fatalf("expected 1 visible session in first page (not %s), got %+v", sidHidden, listUser.Sessions)
	}
	if listUser.NextCursor == "" || (listUser.Sessions[0].SessionID != sid1 && listUser.Sessions[0].SessionID != sid2) {
		t.Fatalf("unexpected visible stable list page: %+v", listUser)
	}

	// 服务令牌可见 hidden_from_list 会话。
	reqSvc, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/sessions?end_user=u1&order=session_id&limit=10", nil)
	reqSvc.Header.Set("Authorization", "Bearer "+svcTok)
	resSvc, err := srv.Client().Do(reqSvc)
	if err != nil {
		t.Fatal(err)
	}
	defer resSvc.Body.Close()
	var listSvc struct {
		Sessions []struct {
			SessionID string `json:"session_id"`
		} `json:"sessions"`
	}
	if err := json.NewDecoder(resSvc.Body).Decode(&listSvc); err != nil {
		t.Fatal(err)
	}
	if len(listSvc.Sessions) != 3 {
		t.Fatalf("expected service token to see all 3 sessions including hidden, got %d", len(listSvc.Sessions))
	}
}

func mustJCSHash(t *testing.T, raw []byte) string {
	t.Helper()
	h, err := jcs.ParamsSHA256(raw)
	if err != nil {
		t.Fatal(err)
	}
	return h
}
