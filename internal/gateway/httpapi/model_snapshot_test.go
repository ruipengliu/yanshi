package httpapi_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func TestStepSnapshotEndpoints(t *testing.T) {
	e := newAuthzFixture(t)
	clk := e.api.Service.Store.Clock
	keyring, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := keyring.GenerateKey(auth.PurposeStepToken, "demo", "k1"); err != nil {
		t.Fatal(err)
	}
	e.api.Service.KernelKeys = keyring

	otherSID, err := e.api.Service.Create(t.Context(), service.CreateRequest{
		BusinessLine: "demo", EndUser: "u1", TargetID: "echo",
	})
	if err != nil {
		t.Fatal(err)
	}
	otherSub, err := e.api.Service.Submit(t.Context(), otherSID, testTextBlocks("other"))
	if err != nil {
		t.Fatal(err)
	}
	otherSt, err := e.api.Service.Load(t.Context(), otherSID)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.api.Service.Store.Commit(t.Context(), otherSt, &v1.Event{
		Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: otherSub.ExecID, BizVersion: "1", ExecEpoch: 1}},
	}); err != nil {
		t.Fatal(err)
	}

	signStep := func(sid, execID, jti string) string {
		t.Helper()
		tok, err := keyring.SignStepToken("demo", auth.StepTokenBinding{
			Audience: service.ExecutionStepAudience, SessionID: sid, BusinessLine: "demo", EndUser: "u1",
			ExecID: execID, ExecEpoch: 1,
		}, auth.KernelTokenLifetime{JTI: jti, IssuedAt: clk.Now(), ExpiresAt: clk.Now().Add(time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	tok1 := signStep(e.sid, e.execID, "jti-1")
	tok2 := signStep(otherSID, otherSub.ExecID, "jti-2")

	gwSrv := httptest.NewServer(e.api.Handler())
	defer gwSrv.Close()

	largeVal := strings.Repeat("S", 96<<10)
	putReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gwSrv.URL+"/v1/snapshots", strings.NewReader(largeVal))
	if err != nil {
		t.Fatal(err)
	}
	putReq.Header.Set("Authorization", "Bearer "+tok1)
	putResp, err := gwSrv.Client().Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	defer putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/snapshots status = %d", putResp.StatusCode)
	}
	var out struct {
		URI string `json:"uri"`
	}
	if err := json.NewDecoder(putResp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	artID, ok := artifact.ParseURI(out.URI)
	if !ok {
		t.Fatalf("unexpected URI: %q", out.URI)
	}

	for _, tc := range []struct {
		name  string
		path  string
		token string
		want  int
	}{
		{"invalid_token_get", "/v1/snapshots/" + artID, "bad", http.StatusUnauthorized},
		{"wrong_session_get", "/v1/snapshots/" + artID, tok2, http.StatusNotFound},
		{"end_user_artifact_blocked", "/v1/artifacts/" + artID, e.token(t, "demo/u1", time.Hour), http.StatusNotFound},
		{"valid_step_token_get", "/v1/snapshots/" + artID, tok1, http.StatusOK},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, gwSrv.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tc.token)
		resp, err := gwSrv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		gotBytes, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: status=%d want=%d", tc.name, resp.StatusCode, tc.want)
		}
		if tc.want == http.StatusOK && !bytes.Equal(gotBytes, []byte(largeVal)) {
			t.Errorf("%s: round-trip body mismatch (len=%d)", tc.name, len(gotBytes))
		}
	}
}
