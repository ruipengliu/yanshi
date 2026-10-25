package e2e

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"yanshi/internal/app"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/mcpcap"
	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/xinli"
)

type switchedMCP struct {
	current atomic.Pointer[mcpcap.Connector]
}

func (s *switchedMCP) Tools(ctx context.Context, bl string, patterns []string) ([]capability.Tool, error) {
	return s.current.Load().Tools(ctx, bl, patterns)
}

// 两跳都走 HTTP：HostApp → yanshi → 真实 xinli。MCP 停止后换一组连接与对象，验证数据库而非进程缓存保存了结果。
func TestXinliPersistentMCPOverHTTP(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	st := pgStores(pool, n)
	core := app.NewCore(st.Stores, app.Options{Clock: clock.Real{}, Blobs: st.blobs})
	ctx, cancel := context.WithCancel(t.Context())
	if err := core.Xinli.Start(ctx, "bl"); err != nil {
		t.Fatal(err)
	}
	source := &switchedMCP{}
	conn := &mcpcap.Connector{Servers: core.Xinli.Servers, Log: st.Log}
	source.current.Store(conn)
	st.mcp = source
	e := &env{t: t, srv: instance(t, st, 2, true)}
	var created struct {
		SessionID string `json:"session_id"`
	}
	e.do(http.MethodPost, "/v1/sessions", map[string]string{"agent": "xinli-test"}, &created)
	sid := created.SessionID
	if err := core.Xinli.RegisterDay(t.Context(), "bl", "u", sid, "2026-10-22"); err != nil {
		t.Fatal(err)
	}
	if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/captures", map[string]any{"capture_id": "batch1", "stream": "transcript", "segments": []any{map[string]string{"speaker": "SPEAKER_WEARER", "text": "明天我把报价发给王经理"}}}, nil); code != http.StatusAccepted {
		t.Fatalf("capture status %d", code)
	}
	command := func(text string) {
		t.Helper()
		if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": text}, nil); code != http.StatusAccepted {
			t.Fatalf("input status %d", code)
		}
		e.until(sid, func(v sessionView) bool { status, _ := lastRun(v); return status == "completed" })
	}
	command(`call mcp_xinli__file_exchange {"exchange":"x2.0","title":"办公室装修","summary":"答应提交报价","project":{"match":"new","name":"办公室装修"},"commitments":[{"kind":"mine","content":"发报价给王经理","refs":["#2.0"]}]}`)
	first, err := core.Xinli.State(t.Context(), "bl", "u")
	if err != nil || len(first.Commitments) != 1 || first.Commitments[0].Unverified != "" || first.Commitments[0].ID != "C-0001" {
		t.Fatalf("first MCP write: %+v, %v", first, err)
	}
	cancel()
	conn.Close()
	// 重新打开连接池：新业务对象不复用原来的连接或内存。
	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]
	schema = strings.Split(schema, ",")[0]
	pool2, err := pg.Open(t.Context(), pgtest.DSN(t), schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool2.Close)
	core2 := app.NewCore(app.Postgres(pool2, nil, clock.Real{}), app.Options{Clock: clock.Real{}, Blobs: st.blobs})
	if err := core2.Xinli.Start(t.Context(), "bl"); err != nil {
		t.Fatal(err)
	}
	conn2 := &mcpcap.Connector{Servers: core2.Xinli.Servers, Log: st.Log}
	t.Cleanup(conn2.Close)
	source.current.Store(conn2)
	command(`call mcp_xinli__project_digest {"project":"P-0101"}`)
	if text := e.lastAssistantText(sid); !strings.Contains(text, "答应提交报价") || !strings.Contains(text, "发报价给王经理") {
		t.Fatal(text)
	}
	command(`call mcp_xinli__file_day {"day":{"headline":"装修定稿"}}`)
	state, err := core2.Xinli.State(t.Context(), "bl", "u")
	if err != nil || len(state.Days) != 1 || state.Days[0].Date != "2026-10-22" || len(state.Projects) != 1 || len(state.Exchanges) != 1 {
		t.Fatalf("restart lost business data: %+v, %v", state, err)
	}
	if other, err := core2.Xinli.State(t.Context(), "bl", "other"); err != nil || len(other.Projects) != 0 {
		t.Fatalf("cross-user leak: %+v, %v", other, err)
	}
	if _, err := core.Service.DeleteEndUser(t.Context(), "bl", "u"); err != nil {
		t.Fatal(err)
	}
	if _, err := core2.Xinli.State(t.Context(), "bl", "u"); !errors.Is(err, xinli.ErrDeleted) {
		t.Fatalf("account deletion retained business data: %v", err)
	}
}
