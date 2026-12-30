// Package deploytest 用真实 PostgreSQL 验证内核的故障切换、整片搬迁和分片容量。
package deploytest

import (
	"bytes"
	"context"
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

	"github.com/jackc/pgx/v5"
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
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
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
	move                  *moveReport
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
	srv := httptest.NewServer(orchestrator.NewServerMux(orchestrator.DecideFunc(drillProposal), "", nil))
	t.Cleanup(srv.Close)
	return srv
}

// 演练只使用该次请求声明的工具版本和执行所属用户，不预设工具版本或固定收件人。
func drillProposal(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	var lastInput, owner string
	hasEvidence := false
	for _, ev := range req.GetNewFacts() {
		// 输入在负载中标明执行号。回执看事件信封，避免上一轮输出阻止本轮工具调用。
		if in := ev.GetInputAccepted(); in != nil && in.GetExecId() == req.GetExecId() {
			var sb strings.Builder
			for _, b := range in.GetInput() {
				sb.WriteString(b.GetText().GetText())
			}
			lastInput = sb.String()
		}
		envelope := ev.GetEnvelope()
		if envelope.GetExecId() != req.GetExecId() {
			continue
		}
		if envelope.GetEndUser() != "" {
			if owner != "" && owner != envelope.GetEndUser() {
				return nil, fmt.Errorf("conflicting execution owners")
			}
			owner = envelope.GetEndUser()
		}
		if ev.GetEffectEvidenceRecorded() != nil {
			hasEvidence = true
		}
	}
	if strings.HasPrefix(lastInput, "call ") && !hasEvidence {
		fields := strings.Fields(strings.TrimPrefix(lastInput, "call "))
		if len(fields) == 0 {
			return nil, fmt.Errorf("missing drill capability")
		}
		capID := fields[0]
		var version string
		for _, spec := range req.GetCapabilities() {
			if spec.GetCapabilityId() == capID {
				if version != "" || spec.GetCapabilityVersion() == "" {
					return nil, fmt.Errorf("invalid drill capability binding")
				}
				version = spec.GetCapabilityVersion()
			}
		}
		if version == "" {
			return nil, fmt.Errorf("drill capability not offered")
		}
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
			Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
			Intents: []*v2.EffectIntent{{
				IntentId:          "inv-1",
				Kind:              v2.EffectKind_EFFECT_KIND_CAPABILITY,
				CapabilityId:      capID,
				CapabilityVersion: version,
				Recipient:         "local",
				Resource:          "cap://" + capID,
				ParamsJson:        args,
				SafetyProjection:  &v2.SafetyProjection{Recipient: "local", PayloadSha256: digest},
			}},
		}, nil
	}
	if owner == "" {
		return nil, fmt.Errorf("missing execution owner")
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
		Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		Intents: []*v2.EffectIntent{{
			IntentId:          "out-1",
			Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
			CapabilityId:      "output",
			CapabilityVersion: "v1",
			Recipient:         owner,
			Resource:          "output://" + owner,
			ParamsJson:        outParams,
			SafetyProjection:  &v2.SafetyProjection{Recipient: owner, PayloadSha256: digest, Texts: []string{"done"}},
		}},
	}, nil
}

func newKernel(t *testing.T, dsns []string, move *moveReport) *environment {
	t.Helper()
	root, err := filepath.Abs("../../..")
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	e := &environment{
		t: t, ctx: ctx, root: root, move: move, endUser: "drill-user", effects: newEffectProbe(t),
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
		var tracer pgx.QueryTracer
		if move != nil && id == move.Shard {
			tracer = &move.timings
		}
		pool, notifier := pgtest.FreshAtTraced(t, endpoint, tracer)
		e.shardPools[id], e.shardNotifiers[id], e.shardProxies[id] = pool, notifier, proxy
	}
	e.kernelPool = e.shardPools[0]
	var stores wiring.Stores
	if len(dsns) == 1 {
		stores = pgwiring.Postgres(e.kernelPool, e.shardNotifiers[0], clk)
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
			byID[id] = pgwiring.PostgresShard(pool, e.shardNotifiers[id], clk, e.locator, id)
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

func (e *environment) waitExecutionDone(sid, id string) {
	e.t.Helper()
	must(e.t, e.awaitExecution(sid, id))
}

func (e *environment) awaitExecution(sid, id string) error {
	ctx, cancel := context.WithTimeout(e.ctx, 45*time.Second)
	defer cancel()
	for {
		code, raw := e.kernelRequest(http.MethodGet, "/v2/sessions/"+sid, nil, nil)
		if code != http.StatusOK {
			return fmt.Errorf("kernel session unavailable: %d", code)
		}
		var view struct {
			Executions []struct {
				ID     string                  `json:"exec_id"`
				Status session.ExecutionStatus `json:"status"`
			} `json:"executions"`
		}
		if err := json.Unmarshal(raw, &view); err != nil {
			return err
		}
		for _, r := range view.Executions {
			if r.ID == id && r.Status.Terminal() {
				if r.Status != session.ExecutionDone {
					return fmt.Errorf("execution reached unexpected terminal status %q", r.Status)
				}
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for execution completion: %w", ctx.Err())
		case <-time.After(30 * time.Millisecond):
		}
	}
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
			if row.ExecID == run && row.Kind == outbox.ExecutionCompleted {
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

func TestDrillProposalBindsCurrentExecution(t *testing.T) {
	ctx := t.Context()
	current := &v2.EventEnvelope{ExecId: "now", EndUser: "healthy-1"}
	prior := &v2.EventEnvelope{ExecId: "previous", EndUser: "prior-user"}
	evidence := func(owner *v2.EventEnvelope) *v2.Event {
		return &v2.Event{Envelope: owner, Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{}}}
	}
	req := &v2.DecideRequest{
		ExecId: current.ExecId,
		Capabilities: []*v2.CapabilitySummary{
			{CapabilityId: "clock_now", CapabilityVersion: "cap:other"},
			{CapabilityId: "failover_probe", CapabilityVersion: "cap:active"},
		},
		NewFacts: []*v2.Event{
			{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: current.ExecId, Input: model.TextBlocks("call failover_probe {}")}}},
			evidence(prior),
			{Envelope: current, Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{}}},
		},
	}
	proposal, err := drillProposal(ctx, req)
	must(t, err)
	if len(proposal.Intents) != 1 || proposal.Intents[0].CapabilityId != "failover_probe" || proposal.Intents[0].CapabilityVersion != "cap:active" {
		t.Fatal("previous receipt suppressed the call or the wrong capability was chosen")
	}
	req.Capabilities = nil
	if _, err = drillProposal(ctx, req); err == nil {
		t.Fatal("accepted unadvertised capability")
	}
	req.NewFacts = append(req.NewFacts, evidence(current))
	proposal, err = drillProposal(ctx, req)
	must(t, err)
	if len(proposal.Intents) != 1 || proposal.Intents[0].Kind != v2.EffectKind_EFFECT_KIND_OUTPUT ||
		proposal.Intents[0].Recipient != current.EndUser || proposal.Intents[0].SafetyProjection.GetRecipient() != current.EndUser {
		t.Fatal("expected a single output for the current owner")
	}
}
