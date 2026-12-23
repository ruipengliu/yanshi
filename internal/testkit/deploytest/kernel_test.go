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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/echo"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

const businessLine = "deploytest"

type environment struct {
	t                     *testing.T
	ctx                   context.Context
	root                  string
	core                  *wiring.Kernel
	kernel                *httptest.Server
	decider               *httptest.Server
	kernelPool            *pgxpool.Pool
	serviceToken, endUser string
	locator               shard.Locator
	shardProxies          map[int]*tcpProxy
	shardPools            map[int]*pgxpool.Pool
	shardNotifiers        map[int]*pg.Notifier
	effects               *effectProbe
}

func newDrillDecider(t *testing.T) *httptest.Server {
	t.Helper()
	mux := orchestrator.NewServerMux(orchestrator.DecideFunc(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
		var lastInput string
		hasEvidence := false
		for _, ev := range req.GetNewFacts() {
			if in := ev.GetInputAccepted(); in != nil {
				var sb strings.Builder
				for _, b := range in.GetInput() {
					sb.WriteString(b.GetText().GetText())
				}
				lastInput = sb.String()
			}
			if ev.GetEffectEvidenceRecorded() != nil {
				hasEvidence = true
			}
		}
		if strings.HasPrefix(lastInput, "call ") && !hasEvidence {
			fields := strings.Fields(strings.TrimPrefix(lastInput, "call "))
			capID := fields[0]
			args := json.RawMessage(`{}`)
			if len(fields) > 1 {
				args = json.RawMessage(fields[1])
			}
			digest, err := jcs.ParamsSHA256(args)
			if err != nil {
				return nil, err
			}
			return &v2.Proposal{
				ProposalId:       "call-" + req.GetExecId(),
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
				Control:          &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
				Intents: []*v2.EffectIntent{{
					IntentId:          "inv-1",
					Kind:              v2.EffectKind_EFFECT_KIND_CAPABILITY,
					CapabilityId:      capID,
					CapabilityVersion: "v1",
					Recipient:         "local",
					Resource:          "cap://" + capID,
					ParamsJson:        args,
					SafetyProjection:  &v2.SafetyProjection{Recipient: "local", PayloadSha256: digest},
				}},
			}, nil
		}
		outParams, _ := json.Marshal(map[string]string{"text": "done"})
		digest, err := jcs.ParamsSHA256(outParams)
		if err != nil {
			return nil, err
		}
		return &v2.Proposal{
			ProposalId:       "done-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
			Control:          &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents: []*v2.EffectIntent{{
				IntentId:          "out-1",
				Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
				CapabilityId:      "output",
				CapabilityVersion: "v1",
				Recipient:         "drill-user",
				Resource:          "output://drill-user",
				ParamsJson:        outParams,
				SafetyProjection:  &v2.SafetyProjection{Recipient: "drill-user", PayloadSha256: digest, Texts: []string{"done"}},
			}},
		}, nil
	}), "", nil)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func newKernel(t *testing.T, dsns []string) *environment {
	t.Helper()
	root, err := filepath.Abs("../../..")
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	e := &environment{
		t: t, ctx: ctx, root: root, endUser: "drill-user", effects: newEffectProbe(t),
		shardProxies: map[int]*tcpProxy{}, shardPools: map[int]*pgxpool.Pool{}, shardNotifiers: map[int]*pg.Notifier{},
	}
	e.decider = newDrillDecider(t)
	clk := clock.Real{}
	key, err := auth.GenerateDevKey(businessLine, "drill")
	must(t, err)
	public, err := key.Public()
	must(t, err)
	verifier, err := auth.NewJWT("yanshi", clk, public)
	must(t, err)
	e.serviceToken, err = key.Sign("yanshi", "", time.Hour, time.Now())
	must(t, err)

	keys, err := auth.NewKernelKeyring(clk, 0)
	must(t, err)
	must(t, keys.GenerateKey(auth.PurposeStepToken, businessLine, "step-drill"))
	must(t, keys.GenerateKey(auth.PurposeApprovalProof, businessLine, "proof-drill"))

	for id, dsn := range dsns {
		proxy, endpoint := newTCPProxy(t, dsn)
		pool, notifier := pgtest.FreshAt(t, endpoint)
		e.shardPools[id], e.shardNotifiers[id], e.shardProxies[id] = pool, notifier, proxy
	}
	e.kernelPool = e.shardPools[0]
	var stores wiring.Stores
	if len(dsns) == 1 {
		stores = wiring.Postgres(e.kernelPool, e.shardNotifiers[0], clk)
	} else {
		if len(dsns) == 8 {
			// 只取示例单元的槽位表。连接仍来自隔离演练为每片创建的临时库。
			raw, readErr := os.ReadFile("../../../deploy/k8s/overlays/example/shards.json")
			must(t, readErr)
			_, e.locator, err = wiring.ParseShardConfig(raw)
		} else {
			e.locator, err = shard.ParseDeployment([]byte(`{"version":"drill-dual","table":{"shards":[0,1],"ranges":[{"first":0,"last":511,"shard":0},{"first":512,"last":1023,"shard":1}]}}`))
		}
		must(t, err)
		byID := map[int]wiring.Stores{}
		for id, pool := range e.shardPools {
			must(t, pg.InitShardIdentity(ctx, pool, id))
			byID[id] = wiring.PostgresShard(pool, e.shardNotifiers[id], clk, e.locator, id)
		}
		stores, err = wiring.Sharded(ctx, e.locator, byID, wiring.ShardOptions{Now: clk.Now})
		must(t, err)
	}

	targets, err := target.NewRegistry(&target.Target{
		BusinessLine: businessLine,
		ID:           "drill-agent",
		Version:      "1",
		Default:      true,
		Decider:      target.DeciderEndpoint{URL: e.decider.URL, GuaranteeTier: orchestrator.TierL0Mediated},
		Capabilities: []string{"clock_now", "failover_probe"},
	})
	must(t, err)
	gw := model.NewGateway()
	gw.Register("echo", echo.Provider{})
	e.core = wiring.New(stores, wiring.Options{
		Clock:   clk,
		IDs:     ids.Sequential,
		Targets: targets,
		Blobs:   artifact.NewMemBlobs(),
		Local:   []capability.Capability{e.effects.capability(), capability.ClockNow(clk)},
		Security: wiring.SecurityOptions{
			Auth:             verifier,
			NodeAuth:         node.TokenAuth{Verifier: verifier},
			KernelKeys:       keys,
			SessionKeySecret: []byte("yanshi-drill-session-key-secret-v1"),
		},
		Models: wiring.ModelOptions{Model: gw},
		Limits: wiring.LimitOptions{LeaseTTL: 5 * time.Second, DefaultTimeout: time.Minute},
	})
	e.kernel = httptest.NewServer((&httpapi.Server{
		Auth: verifier, Service: e.core.Service, Outbox: stores.Outbox, OutboxWait: 100 * time.Millisecond,
		OutboxRecheck: 10 * time.Millisecond, Artifacts: e.core.Artifacts,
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
	eventually(e.t, "Execution "+id+" "+status, func() bool {
		code, raw := e.kernelRequest("GET", "/v2/sessions/"+sid, nil, nil)
		if code != http.StatusOK {
			e.t.Fatalf("kernel Session unavailable: %d", code)
		}
		var view struct {
			Executions []struct {
				ID     string `json:"exec_id"`
				Status string `json:"status"`
			} `json:"executions"`
		}
		must(e.t, json.Unmarshal(raw, &view))
		for _, r := range view.Executions {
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
	eventually(e.t, "Outbox completion for Execution "+run, func() bool {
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
			e.t.Fatal("duplicate completion envelope")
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
