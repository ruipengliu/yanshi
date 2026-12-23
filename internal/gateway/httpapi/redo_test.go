package httpapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func httpRedoFixture(t *testing.T) (*authzEnv, string, string) {
	t.Helper()
	e := newAuthzFixture(t)
	s := e.api.Service
	s.Quotas = nil
	sid, err := s.Create(t.Context(), service.CreateRequest{BusinessLine: "demo", EndUser: "u1", TargetID: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := s.Submit(t.Context(), sid, model.TextBlocks("问题"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(t.Context(), sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Store.Commit(t.Context(), st,
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: res.ExecID, BizVersion: "1", ExecEpoch: 1, WorkerId: "w"}}},
		&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{ExecId: res.ExecID, ExecEpoch: 1, ProposalId: "p-done", StateRev: 1, ConsumedSeq: st.Seq, ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}},
	); err != nil {
		t.Fatal(err)
	}
	return e, sid, res.ExecID
}

func postRedo(t *testing.T, handler http.Handler, path, token, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w.Code, w.Body.String()
}

func TestHTTPRedoValidationAndConflict(t *testing.T) {
	e, sid, execID := httpRedoFixture(t)
	handler := e.api.Handler()
	token := e.token(t, "demo/u1", time.Hour)
	path := "/v2/sessions/" + sid + "/inputs"
	for _, body := range []string{
		`{"redo":true}`,
		`{"redo":true,"expected_exec_id":""}`,
		`{"redo":true,"expected_exec_id":"r","text":""}`,
		`{"redo":true,"expected_exec_id":"r","content":[]}`,
		`{"redo":true,"expected_exec_id":"r","content":null}`,
		`{"redo":true,"expected_exec_id":"r","input":"hi"}`,
		`{"redo":true,"expected_exec_id":"r","schedule":null}`,
		`{"text":"hi","redo_of":"r"}`,
		`{"text":"hi","redo_of":null}`,
		`{"redo":true,"expected_exec_id":"r","redo_of":"r"}`,
		`{"redo":true,"expected_exec_id":"r","input_id":"schedule_forged"}`,
		`{"text":"hi","expected_exec_id":"r"}`,
		fmt.Sprintf(`{"redo":true,"expected_exec_id":%q,"input_id":%q}`, execID, strings.Repeat("x", service.MaxInputIDLen+1)),
	} {
		if code, reply := postRedo(t, handler, path, token, body); code != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", body, code, reply)
		}
	}
	body := fmt.Sprintf(`{"redo":true,"input_id":"redo","expected_exec_id":%q}`, execID)
	code, reply := postRedo(t, handler, path, token, body)
	if code != http.StatusAccepted {
		t.Fatalf("redo: %d %s", code, reply)
	}
	var first map[string]any
	if err := json.Unmarshal([]byte(reply), &first); err != nil {
		t.Fatal(err)
	}
	code, reply = postRedo(t, handler, path, token, body)
	var again map[string]any
	if err := json.Unmarshal([]byte(reply), &again); err != nil {
		t.Fatal(err)
	}
	if code != http.StatusAccepted || again["duplicate"] != true || again["exec_id"] != first["exec_id"] || again["steered"] != false {
		t.Fatalf("duplicate: %d %s", code, reply)
	}
	code, reply = postRedo(t, handler, path, token, fmt.Sprintf(`{"redo":true,"input_id":"other-device","expected_exec_id":%q}`, execID))
	var failure map[string]string
	if code != http.StatusConflict || json.Unmarshal([]byte(reply), &failure) != nil || failure["code"] != "conflict" {
		t.Fatalf("stale expected exec: %d %s", code, reply)
	}
}

func TestHTTPRedoAuthorization(t *testing.T) {
	for principal, want := range map[string]int{
		"demo/u1":  http.StatusAccepted,
		"demo/":    http.StatusAccepted,
		"demo/u2":  http.StatusNotFound,
		"other/u1": http.StatusNotFound,
		"other/":   http.StatusNotFound,
		"":         http.StatusUnauthorized,
	} {
		t.Run(principal, func(t *testing.T) {
			e, sid, execID := httpRedoFixture(t)
			code, body := postRedo(t, e.api.Handler(), "/v2/sessions/"+sid+"/inputs", e.token(t, principal, time.Hour),
				fmt.Sprintf(`{"redo":true,"input_id":"redo","expected_exec_id":%q}`, execID))
			if code != want {
				t.Fatalf("got %d %s, want %d", code, body, want)
			}
		})
	}
}
