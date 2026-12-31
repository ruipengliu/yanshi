package httpapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type toggleInputPolicy struct{ allow bool }

func (p *toggleInputPolicy) Evaluate(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	if req.Stage == spipolicy.StageInput && !p.allow {
		return spipolicy.Decision{Allow: false, Reason: "blocked"}, nil
	}
	return base, nil
}

func TestInteractionResponseEndpointAndVisibleStableSessions(t *testing.T) {
	for _, first := range []string{"HTTP", "WS"} {
		t.Run(first, func(t *testing.T) { checkInteractionResponse(t, first) })
	}
}

func checkInteractionResponse(t *testing.T, first string) {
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
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "demo", ID: "echo", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://decider.test"}})
	if err != nil {
		t.Fatal(err)
	}
	pol := &toggleInputPolicy{allow: true}
	krn := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:   clk,
		IDs:     ids.Sequential,
		Targets: targets,
		Blobs:   artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{
			ExternalPolicy: pol,
		},
		ResolveEffect: func(_ context.Context, st *session.State, _ *v1.EffectIntent) (service.EffectPolicy, error) {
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
	api := &httpapi.Server{Auth: jwtVerifier, Service: krn.Service, Artifacts: krn.Artifacts}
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
		b := make([]byte, 4096)
		n, _ := resp.Body.Read(b)
		buf.Write(b[:n])
		return resp.StatusCode, buf.String()
	}

	sidHidden, err := krn.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "demo", EndUser: "u1", TargetID: "echo", HiddenFromList: true})
	if err != nil {
		t.Fatal(err)
	}
	sid1, err := krn.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "demo", EndUser: "u1", TargetID: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	sid2, err := krn.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "demo", EndUser: "u1", TargetID: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := krn.Service.Submit(t.Context(), sid1, []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}})
	if err != nil {
		t.Fatal(err)
	}
	st1, err := krn.Service.Load(t.Context(), sid1)
	if err != nil {
		t.Fatal(err)
	}
	if err := krn.Store.Commit(t.Context(), st1, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: res.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st1.Seq},
	}}); err != nil {
		t.Fatal(err)
	}
	interParams, _ := json.Marshal(map[string]any{"kind": "confirm", "version": 7, "responder_scope": []string{"u1"}})
	st1b, _ := krn.Service.Load(t.Context(), sid1)
	prop, err := krn.Service.SubmitProposal(t.Context(), sid1, &v1.Proposal{
		ProposalId: "p-int-http", ExecId: res.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st1b.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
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
	if err := krn.Service.DispatchInteractionEffect(t.Context(), sid1, intID); err != nil {
		t.Fatal(err)
	}

	respPath := "/v1/sessions/" + sid1 + "/interactions/" + intID + "/responses"
	ws := &channel.Handler{Service: krn.Service}
	const payload = `{"approved":true,"note":"confirm"}`
	answer := func(version uint64, body string) string {
		resp := ws.Request(t.Context(), channel.Identity{BusinessLine: "demo", EndUser: "u1"}, &v1.ClientRequest{Op: &v1.ClientRequest_RespondInteraction{RespondInteraction: &v1.RespondInteraction{
			SessionId: sid1, InteractionId: intID, ResponseId: "resp-1", Version: version, PayloadJson: []byte(body),
		}}})
		return resp.GetError().GetCode()
	}
	pol.allow = false
	if got := answer(7, payload); got != "forbidden" {
		t.Fatalf("WS denied: %q", got)
	}
	code, _ := postJSON(respPath, userTok, map[string]any{
		"version": 7, "response_id": "resp-denied", "response": map[string]any{"text": "denied"},
	})
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 on policy-denied inline interaction response, got %d", code)
	}
	artsAfterDenied, err := krn.Artifacts.List(t.Context(), sid1)
	if err != nil {
		t.Fatal(err)
	}
	if len(artsAfterDenied) != 0 {
		t.Fatalf("policy-denied response leaked artifact: %+v", artsAfterDenied)
	}
	pol.allow = true
	code, _ = postJSON(respPath, userTok, map[string]any{"version": 1, "response_id": "resp-1", "response": json.RawMessage(payload)})
	if code != http.StatusConflict || answer(1, payload) != "conflict" || answer(0, payload) != "conflict" {
		t.Fatal("stale interaction version accepted")
	}
	if all, err := krn.Artifacts.List(t.Context(), sid1); err != nil || len(all) != 0 {
		t.Fatal("stale response wrote an artifact")
	}
	if first == "HTTP" {
		if status, _ := postJSON(respPath, userTok, map[string]any{"version": 7, "response_id": "resp-1", "response": json.RawMessage(payload)}); status != 200 {
			t.Fatalf("HTTP acceptance: %d", status)
		}
	}
	if got := answer(7, payload); got != "" {
		t.Fatalf("WS acceptance: %s", got)
	}
	if got := answer(7, `{"approved":false}`); got != "conflict" {
		t.Fatal("WS replay mismatch")
	}
	loaded, err := krn.Service.Load(t.Context(), sid1)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := krn.Store.ArchiveSession(t.Context(), sid1, loaded.Seq); err != nil || !ok {
		t.Fatalf("archive: %v", err)
	}
	code, body := postJSON(respPath, userTok, map[string]any{
		"version": 7, "response_id": "resp-1", "response": map[string]any{"approved": true, "note": "confirm"},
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
	artID, valid := artifact.ParseURI(okBody.ResponseRef)
	if !valid {
		t.Fatal("missing response reference")
	}
	meta, rc, err := krn.Artifacts.Open(t.Context(), sid1, artID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(raw) != payload || meta.SHA256 != okBody.ResponseSHA256 {
		t.Fatal("response artifact binding")
	}
	code, body2 := postJSON(respPath, userTok, map[string]any{
		"version": 7, "response_id": "resp-1", "response": map[string]any{"approved": true, "note": "confirm"},
	})
	if code != http.StatusOK || body2 != body {
		t.Fatalf("expected idempotent replay 200 matching first response, got %d (%s)", code, body2)
	}
	artsAfterOK, err := krn.Artifacts.List(t.Context(), sid1)
	if err != nil {
		t.Fatal(err)
	}
	if len(artsAfterOK) != 1 {
		t.Fatalf("expected 1 artifact after replay, got %d", len(artsAfterOK))
	}
	code, _ = postJSON(respPath, userTok, map[string]any{
		"version": 7, "response_id": "resp-1", "response": map[string]any{"approved": false},
	})
	if code != http.StatusConflict {
		t.Fatalf("expected 409 on conflicting payload, got %d", code)
	}
	if err := krn.Service.Close(t.Context(), sid1, "user", "private-close-text"); err != nil {
		t.Fatal(err)
	}
	get := func(tok, query string) (int, string) {
		r, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/sessions/"+sid1+"/events"+query, nil)
		r.Header.Set("Authorization", "Bearer "+tok)
		res, err := srv.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(raw)
	}
	if status, _ := get(userTok, "?event_view=audit.v1"); status != 403 {
		t.Fatal("user accessed audit")
	}
	status, audit := get(svcTok, "?event_view=audit.v1")
	if status != 200 || !strings.Contains(audit, "effectDispatched") || !strings.Contains(audit, "effectEvidenceRecorded") || !strings.Contains(audit, "audit_through") {
		t.Fatal("missing audit facts")
	}
	for _, secret := range []string{"private-close-text", "p-int-http", "resp-1", okBody.ResponseRef, "responderScope", "recipient"} {
		if strings.Contains(audit, secret) {
			t.Fatal("audit leaked private fields")
		}
	}
	if status, public := get(userTok, ""); status != 200 || strings.Contains(public, "effectDispatched") || strings.Contains(public, "effectEvidenceRecorded") {
		t.Fatal("public projection changed")
	}
	// 用小页跨越冷段与关闭事件，分页拼接必须逐条等同完整视图。
	type auditPage struct {
		Events  []map[string]any `json:"events"`
		Through uint64           `json:"audit_through"`
		Next    uint64           `json:"next_after"`
	}
	var whole auditPage
	if err := json.Unmarshal([]byte(audit), &whole); err != nil || whole.Through <= loaded.Seq || whole.Next != 0 {
		t.Fatal("invalid audit watermark")
	}
	var joined []map[string]any
	for after := uint64(0); after < whole.Through; {
		status, raw := get(svcTok, fmt.Sprintf("?event_view=audit.v1&limit=2&after=%d&audit_through=%d", after, whole.Through))
		var page auditPage
		if status != 200 || json.Unmarshal([]byte(raw), &page) != nil || page.Through != whole.Through || len(page.Events) == 0 || len(page.Events) > 2 {
			t.Fatal("invalid audit page")
		}
		joined = append(joined, page.Events...)
		after += uint64(len(page.Events))
		if (after < whole.Through && page.Next != after) || (after == whole.Through && page.Next != 0) {
			t.Fatal("invalid audit cursor")
		}
	}
	if uint64(len(joined)) != whole.Through || !reflect.DeepEqual(joined, whole.Events) {
		t.Fatal("audit pagination changed facts")
	}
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
