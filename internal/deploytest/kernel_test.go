// Package deploytest 用真实 PostgreSQL 验证内核的故障切换、整片搬迁和分片容量。
package deploytest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/model/script"
	"yanshi/internal/node"
	"yanshi/internal/outbox"
	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/runtime"
	"yanshi/internal/shard"
	"yanshi/internal/workqueue"
)

const businessLine = "deploytest"

type environment struct {
	t                     *testing.T
	ctx                   context.Context
	root                  string
	core                  *app.Core
	kernel                *httptest.Server
	kernelPool            *pgxpool.Pool
	serviceToken, endUser string
	locator               shard.Locator
	shardProxies          map[int]*tcpProxy
	shardPools            map[int]*pgxpool.Pool
	shardNotifiers        map[int]*pg.Notifier
	effects               *effectProbe
}

func newKernel(t *testing.T, dsns []string) *environment {
	t.Helper()
	root, err := filepath.Abs("../..")
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	e := &environment{
		t: t, ctx: ctx, root: root, endUser: "drill-user", effects: newEffectProbe(t),
		shardProxies: map[int]*tcpProxy{}, shardPools: map[int]*pgxpool.Pool{}, shardNotifiers: map[int]*pg.Notifier{},
	}
	clk := clock.Real{}
	key, err := auth.GenerateDevKey(businessLine, "drill")
	must(t, err)
	public, err := key.Public()
	must(t, err)
	verifier, err := auth.NewJWT("yanshi", clk, public)
	must(t, err)
	e.serviceToken, err = key.Sign("yanshi", "", time.Hour, time.Now())
	must(t, err)

	for id, dsn := range dsns {
		proxy, endpoint := newTCPProxy(t, dsn)
		pool, notifier := pgtest.FreshAt(t, endpoint)
		e.shardPools[id], e.shardNotifiers[id], e.shardProxies[id] = pool, notifier, proxy
	}
	e.kernelPool = e.shardPools[0]
	var stores app.Stores
	if len(dsns) == 1 {
		stores = app.Postgres(e.kernelPool, e.shardNotifiers[0], clk)
	} else {
		if len(dsns) == 8 {
			// 只取示例单元的槽位表。连接仍来自隔离演练为每片创建的临时库。
			raw, readErr := os.ReadFile("../../deploy/k8s/overlays/example/shards.json")
			must(t, readErr)
			_, e.locator, err = app.ParseShardConfig(raw)
		} else {
			e.locator, err = shard.ParseDeployment([]byte(`{"version":"drill-dual","table":{"shards":[0,1],"ranges":[{"first":0,"last":511,"shard":0},{"first":512,"last":1023,"shard":1}]}}`))
		}
		must(t, err)
		byID := map[int]app.Stores{}
		for id, pool := range e.shardPools {
			must(t, pg.InitShardIdentity(ctx, pool, id))
			byID[id] = app.PostgresShard(pool, e.shardNotifiers[id], clk, e.locator, id)
		}
		stores, err = app.Sharded(ctx, e.locator, byID, app.ShardOptions{Now: clk.Now})
		must(t, err)
	}

	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "drill-agent", Version: "1", Model: "script/any", Capabilities: []string{"clock_now", "failover_probe"},
	})
	must(t, err)
	gateway := model.NewGateway()
	gateway.Register("script", script.Provider{})
	e.core = app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Model: gateway, Blobs: artifact.NewMemBlobs(),
		NodeAuth: node.TokenAuth{Verifier: verifier}, Local: []capability.Capability{e.effects.capability(), capability.ClockNow(clk)},
		LeaseTTL: 5 * time.Second, DefaultTimeout: time.Minute, SessionKeySecret: []byte("yanshi-drill-session-key-secret-v1"),
	})
	e.kernel = httptest.NewServer((&httpapi.Server{
		Auth: verifier, Service: e.core.Service, Outbox: stores.Outbox, OutboxWait: 100 * time.Millisecond,
		OutboxRecheck: 10 * time.Millisecond, Artifacts: e.core.Artifacts, Memory: e.core.Memory,
	}).Handler())

	var workers sync.WaitGroup
	for i := range 2 {
		cfg := e.core.WorkerConfig(fmt.Sprintf("drill-%d", i), workqueue.Pool{}, nil)
		cfg.IdleWait = 10 * time.Millisecond
		workers.Go(func() { runtime.New(cfg).Run(ctx) })
	}
	// 只处理删除队列，避免周期扫描干扰演练的观测点。
	cleanup := e.core.Janitor("drill-cleanup", nil, nil, 0)
	cleanup.IdleWait = 10 * time.Millisecond
	workers.Go(func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for ctx.Err() == nil {
			_, _ = cleanup.Step(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	t.Cleanup(func() { cancel(); workers.Wait(); e.kernel.Close() })
	return e
}

func (e *environment) run(sid, id, status string) {
	e.t.Helper()
	eventually(e.t, "Run "+id+" "+status, func() bool {
		code, raw := e.kernelRequest("GET", "/v1/sessions/"+sid, nil, nil)
		if code != http.StatusOK {
			e.t.Fatalf("kernel Session unavailable: %d", code)
		}
		var view struct {
			Runs []struct {
				ID     string `json:"run_id"`
				Status string `json:"status"`
			} `json:"runs"`
		}
		must(e.t, json.Unmarshal(raw, &view))
		for _, r := range view.Runs {
			if r.ID == id {
				return r.Status == status
			}
		}
		return false
	})
}

func (e *environment) waitCompletion(sid, run, after string) {
	e.t.Helper()
	id, err := e.locator.Locate(shard.Target{Kind: shard.SessionData, Key: sid})
	must(e.t, err)
	eventually(e.t, "Outbox completion for Run "+run, func() bool {
		page, err := e.core.Stores.Outbox.Read(e.ctx, outbox.Request{BusinessLine: businessLine, Shard: id, After: after, Limit: 1000})
		must(e.t, err)
		after = page.Next
		matches := 0
		for _, row := range page.Events {
			if row.RunID == run && row.Kind == outbox.RunCompleted {
				matches++
			}
		}
		if matches > 1 {
			e.t.Fatal("duplicate RunCompleted envelope")
		}
		return matches == 1
	})
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func randomID(t *testing.T) string {
	var data [24]byte
	_, err := rand.Read(data[:])
	must(t, err)
	return hex.EncodeToString(data[:])
}

func request(ctx context.Context, address, method, token string, in any) (int, json.RawMessage) {
	var body io.Reader
	if in != nil {
		raw, _ := json.Marshal(in)
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, address, body)
	if err != nil {
		return 0, nil
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 35 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	return resp.StatusCode, raw
}
