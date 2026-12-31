package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	sdkkernel "github.com/ruipengliu/yanshi/sdk/go/kernel"
	nodesdk "github.com/ruipengliu/yanshi/sdk/go/node"
)

// doAs 以指定令牌发请求（serviceToken 为业务线服务令牌）。
func (e *env) doAs(token, method, path string, body any, out any) int {
	e.t.Helper()
	var b []byte
	if body != nil {
		b, _ = json.Marshal(body)
	}
	req, _ := http.NewRequest(method, e.srv.URL+path, bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		_ = json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode
}

func serviceToken(t *testing.T) string {
	tok, err := blKey.Sign("yanshi", "", time.Hour, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func eventually(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func lifecycleEnv(t *testing.T) (*env, stores, *nodesdk.MemLedger) {
	st := memStores()
	e := &env{t: t, srv: instance(t, st, 2, true)}
	ledger := nodesdk.NewMemLedger()
	t.Cleanup(e.startNode(ledger))
	return e, st, ledger
}

func (e *env) run(sid, input string) {
	e.t.Helper()
	var before sessionView
	e.do(http.MethodGet, "/v1/sessions/"+sid, nil, &before)
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": input}, nil)
	e.until(sid, func(v sessionView) bool {
		return len(v.Executions) == len(before.Executions)+1 &&
			v.Executions[len(v.Executions)-1].Status == "done" &&
			e.hasOutputForExec(sid, v.Executions[len(v.Executions)-1].ExecID)
	})
}

// TestDeleteSessionRemovesEverything：Session 用过设备与工件；删除后立即不可见，
// 后台清理完成后日志、索引、工件、设备端账本中都不再有它的数据。
func TestDeleteSessionRemovesEverything(t *testing.T) {
	t.Parallel()
	e, st, deviceLedger := lifecycleEnv(t)
	ctx := context.Background()
	sid := e.newSession()

	e.run(sid, "call macbook__read_file")
	if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/artifacts?name=a.txt", "personal data", nil); code != http.StatusCreated {
		t.Fatalf("upload: %d", code)
	}
	if !deviceLedger.HasSession(sid) {
		t.Fatalf("setup: device ledger missing session %s", sid)
	}

	if code := e.do(http.MethodDelete, "/v1/sessions/"+sid, nil, nil); code != http.StatusAccepted {
		t.Fatalf("delete: %d", code)
	}
	if code := e.do(http.MethodGet, "/v1/sessions/"+sid, nil, nil); code != http.StatusNotFound {
		t.Fatalf("deleted session still visible: %d", code)
	}
	eventually(t, "deletion to complete and the device to forget", 30*time.Second, func() bool {
		tb, err := st.Deletions.Get(ctx, sid)
		return err == nil && !tb.CompletedAt.IsZero() && !deviceLedger.HasSession(sid)
	})
	if events, _ := eventlog.ReadAll(ctx, st.Log, sid, 0); len(events) != 0 {
		t.Errorf("log still has %d events", len(events))
	}
	if _, err := st.Index.Get(ctx, "u", sid); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Errorf("session still indexed: %v", err)
	}
	if list, _ := st.artifacts.List(ctx, sid); len(list) != 0 {
		t.Errorf("%d artifacts remain", len(list))
	}
}

// TestCloseKeepsHistory：关闭后不再接受输入，对话历史仍可查看。
func TestCloseKeepsHistory(t *testing.T) {
	t.Parallel()
	e, _, _ := lifecycleEnv(t)
	sid := e.newSession()
	e.run(sid, "call macbook__read_file")

	if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/close", nil, nil); code != http.StatusNoContent {
		t.Fatalf("close: %d", code)
	}
	if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": "more"}, nil); code != http.StatusConflict {
		t.Fatalf("input after close: %d, want 409", code)
	}
	if got := e.lastAssistantText(sid); !strings.HasPrefix(got, "done:") {
		t.Fatalf("history not readable after close: %q", got)
	}

	var list struct {
		Sessions []struct {
			SessionID string     `json:"session_id"`
			ClosedAt  *time.Time `json:"closed_at"`
		} `json:"sessions"`
	}
	e.do(http.MethodGet, "/v1/sessions", nil, &list)
	if len(list.Sessions) != 1 || list.Sessions[0].SessionID != sid || list.Sessions[0].ClosedAt == nil {
		t.Fatalf("list = %+v", list)
	}
}

// TestDeleteEndUser：注销账号删除该 EndUser 的全部 Session 与 Node 登记，进度可查询。
func TestDeleteEndUser(t *testing.T) {
	t.Parallel()
	e, st, _ := lifecycleEnv(t)
	a, b := e.newSession(), e.newSession()
	e.run(a, "call macbook__read_file")
	e.run(b, "call macbook__read_file")
	svcTok := serviceToken(t)

	var del struct {
		RequestID string `json:"request_id"`
	}
	if code := e.doAs(svcTok, http.MethodDelete, "/v1/end_users/u", nil, &del); code != http.StatusAccepted || del.RequestID == "" {
		t.Fatalf("delete end user: %d %+v", code, del)
	}
	if code := e.doAs(svcTok, http.MethodPost, "/v1/sessions", map[string]string{"end_user": "u", "target_id": "dev"}, nil); code != http.StatusNotFound {
		t.Fatalf("create for deleted end user with service token: %d, want 404", code)
	}
	if code := e.do(http.MethodDelete, "/v1/end_users/u", nil, nil); code != http.StatusForbidden {
		t.Fatalf("user token deleting an end user: %d, want 403", code)
	}
	var nodes struct {
		Nodes []any `json:"nodes"`
	}
	e.doAs(svcTok, http.MethodGet, "/v1/nodes?end_user=u", nil, &nodes)
	if len(nodes.Nodes) != 0 {
		t.Fatalf("nodes still registered: %v", nodes.Nodes)
	}
	var progress struct {
		Sessions, Completed int
		Done                bool
	}
	eventually(t, "account deletion to complete", 30*time.Second, func() bool {
		e.doAs(svcTok, http.MethodGet, "/v1/deletions/"+del.RequestID, nil, &progress)
		return progress.Done
	})
	if progress.Sessions != 3 || progress.Completed != 3 {
		t.Fatalf("progress = %+v", progress)
	}
	for _, sid := range []string{a, b} {
		if events, _ := eventlog.ReadAll(context.Background(), st.Log, sid, 0); len(events) != 0 {
			t.Errorf("session %s still has events", sid)
		}
	}
}

func TestSDKTracksAccountDeletion(t *testing.T) {
	t.Parallel()
	server := instance(t, memStores(), 2, true)
	client := sdkkernel.Client{BaseURL: server.URL, HTTP: server.Client(), Token: serviceToken(t)}
	ctx := t.Context()
	for range 2 {
		if _, err := client.CreateSession(ctx, sdkkernel.CreateSessionRequest{EndUser: "u", TargetID: "dev"}); err != nil {
			t.Fatal(err)
		}
	}
	id, err := client.DeleteEndUser(ctx, "", "u")
	if err != nil || id == "" {
		t.Fatalf("missing deletion ID, err=%v", err)
	}
	eventually(t, "gateway confirms account cleanup", 15*time.Second, func() bool {
		progress, err := client.GetDeletion(ctx, "", id)
		if err != nil {
			t.Fatal(err)
		}
		if progress.RequestID != id || progress.Sessions != 2 {
			t.Fatalf("wrong receipt, sessions=%d", progress.Sessions)
		}
		return progress.Done && progress.Completed == 2
	})
}
