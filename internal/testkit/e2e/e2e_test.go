// Package e2e 在真实 HTTP/WebSocket 传输上验证纯 L0 yanshi.v1 端到端流程。
// 设备离线时执行挂起、设备上线后恢复，以及高风险调用的审批。
package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	nodesdk "github.com/ruipengliu/yanshi/sdk/go/node"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func blocksText(blocks []*v1.ContentBlock) string {
	var b strings.Builder
	for _, blk := range blocks {
		if t := blk.GetText().GetText(); t != "" {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(t)
		}
	}
	return b.String()
}

type allowRelayPolicy string

func (bl allowRelayPolicy) Evaluate(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	if req.Stage == spipolicy.StageRelay {
		return spipolicy.Decision{Allow: req.Tenant.BusinessLine == string(bl)}, nil
	}
	return base, nil
}

type env struct {
	t         *testing.T
	srv       *httptest.Server
	log       eventlog.Log
	artifacts artifact.MetaStore
	writes    atomic.Int32
	diskMu    sync.Mutex
	disk      map[string][]byte
}

// e2e 全程开启鉴权：业务线 "bl" 的开发密钥扮演业务线服务端，为 EndUser "u" 签发令牌。
var (
	blKey     = mustKey()
	verifier  = mustVerifier(blKey)
	userToken = func(context.Context) (string, error) { return blKey.Sign("yanshi", "u", time.Hour, time.Now()) }
)

func mustKey() *auth.SigningKey {
	k, err := auth.GenerateDevKey("bl", "bl-1")
	if err != nil {
		panic(err)
	}
	return k
}

func mustVerifier(k *auth.SigningKey) *auth.JWT {
	pub, err := k.Public()
	if err != nil {
		panic(err)
	}
	v, err := auth.NewJWT("yanshi", clock.Real{}, pub)
	if err != nil {
		panic(err)
	}
	return v
}

func bearer(req *http.Request) {
	t, _ := userToken(req.Context())
	req.Header.Set("Authorization", "Bearer "+t)
}

// stores 是一个实例使用的纯 L0 存储（storage.CoreStores）与测试替身；多个实例共享 PostgreSQL 即构成分布式部署。
type stores struct {
	storage.CoreStores
	keys           *auth.KernelKeyring
	blobs          artifact.BlobStore
	artifacts      *artifact.Service
	externalPolicy spipolicy.Evaluator
	live           live.Bus
	onHistoryText  func(string)
	onLiveBus      func(live.Bus)
	clock          clock.Clock
}

func deploymentKeys(clk clock.Clock) *auth.KernelKeyring {
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		panic(err)
	}
	for purpose, kid := range map[auth.Purpose]string{auth.PurposeStepToken: "bl-step", auth.PurposeApprovalProof: "bl-proof", auth.PurposeExecutionProof: "bl-exec"} {
		if err := keys.GenerateKey(purpose, "bl", kid); err != nil {
			panic(err)
		}
	}
	return keys
}

func memStores() stores {
	clk := clock.Real{}
	s := stores{keys: deploymentKeys(clk), CoreStores: wiring.Memory(clk), blobs: artifact.NewMemBlobs()}
	s.artifacts = &artifact.Service{Meta: s.ArtifactMeta, Blobs: s.blobs, IDs: ids.Random(), Clock: clk, Deletions: s.Deletions}
	return s
}

func pgStores(pool *pgxpool.Pool, n *pg.Notifier) stores {
	return sharedStores(pool, n)()
}

// 多实例共享部署密钥和工件内容，每个实例独立构造存储客户端。
func sharedStores(pool *pgxpool.Pool, n *pg.Notifier) func() stores {
	clk := clock.Real{}
	keys, blobs := deploymentKeys(clk), artifact.NewMemBlobs()
	sharedLive := live.NewMemBus()
	return func() stores {
		s := stores{keys: keys, CoreStores: pgwiring.Postgres(pool, n, clk), blobs: blobs, live: sharedLive}
		s.artifacts = &artifact.Service{Meta: s.ArtifactMeta, Blobs: s.blobs, IDs: ids.Random(), Clock: clk, Deletions: s.Deletions}
		return s
	}
}

func e2eTargets(t *testing.T) target.Registry {
	t.Helper()
	reg, err := target.NewRegistry(
		&target.Target{
			BusinessLine: "bl",
			ID:           "dev",
			Version:      "1",
			Default:      true,
			Decider:      target.DeciderEndpoint{URL: "http://e2e.decider.local", GuaranteeTier: decider.TierL0Mediated, Timeout: 20 * time.Second, Streaming: true},
			Capabilities: []string{"clock_now", "device:*", "agent:helper", "agent:slowhelper"},
			Delegation:   target.DelegationBounds{MaxDepth: 2, MaxFanout: 4},
		},
		&target.Target{
			BusinessLine: "bl",
			ID:           "helper",
			Version:      "1",
			Decider:      target.DeciderEndpoint{URL: "http://e2e.decider.local", GuaranteeTier: decider.TierL0Mediated, Timeout: 20 * time.Second, Streaming: true},
			Capabilities: []string{"clock_now", "device:*"},
		},
		&target.Target{
			BusinessLine: "bl",
			ID:           "slowhelper",
			Version:      "1",
			Decider:      target.DeciderEndpoint{URL: "http://e2e.decider.local", GuaranteeTier: decider.TierL0Mediated, Timeout: 20 * time.Second, Streaming: true},
			Capabilities: []string{"clock_now"},
			Delegation:   target.DelegationBounds{BackgroundAfter: 300 * time.Millisecond},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

// instance 启动一个纯 L0 yanshi 实例：workers 个 Worker，serve 为 true 时装配 gateway 提供 HTTP/SSE/WS。
func instance(t *testing.T, st stores, workers int, serve bool) *httptest.Server {
	clk := st.clock
	if clk == nil {
		clk = clock.Real{}
	}
	targets := e2eTargets(t)
	bus := st.live
	if bus == nil {
		bus = live.NewMemBusWithDeletions(t.Context(), st.Deletions)
	}
	if st.onLiveBus != nil {
		st.onLiveBus(bus)
	}
	keys := st.keys
	if keys == nil || st.clock != nil {
		keys = deploymentKeys(clk)
	}
	dec := newScriptedV2Decider(st.Log, st.onHistoryText)
	extPol := st.externalPolicy
	if extPol == nil {
		extPol = allowRelayPolicy("bl")
	}
	core := wiring.New(st.CoreStores, wiring.Options{
		Clock:      clk,
		Targets:    targets,
		HTTPClient: &http.Client{Transport: dec},
		Blobs:      st.blobs,
		Security: wiring.SecurityOptions{
			Auth:             verifier,
			NodeAuth:         node.TokenAuth{Verifier: verifier},
			KernelKeys:       keys,
			OutboxTokens:     testOutboxCodec(t),
			SessionKeySecret: []byte("yanshi-e2e-session-key-secret-v1"),
			ExternalPolicy:   extPol,
		},
		Limits: wiring.LimitOptions{
			DefaultTimeout: time.Minute,
			LeaseTTL:       5 * time.Second,
		},
		Observability: wiring.ObservabilityOptions{
			Live: bus,
		},
	})
	dec.kernel = core

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for i := range workers {
		cfg := core.WorkerConfig(fmt.Sprintf("w%d", i), workqueue.Pool{}, nil)
		cfg.IdleWait = 5 * time.Millisecond
		go runtime.New(cfg).Run(ctx)
	}
	if workers > 0 {
		j := core.Janitor("j1", nil)
		j.IdleWait = 10 * time.Millisecond
		go j.Run(ctx)
	}
	if !serve {
		return nil
	}
	rt := gateway.New(core, gateway.Options{})
	srv := httptest.NewServer(rt.Handler())
	t.Cleanup(srv.Close)
	return srv
}

func setup(t *testing.T) *env {
	st := memStores()
	return &env{t: t, srv: instance(t, st, 2, true), log: st.Log, artifacts: st.ArtifactMeta}
}

func (e *env) readInternalEvents(sid string) []*v1.Event {
	e.t.Helper()
	if e.log == nil {
		e.t.Fatal("env.log is nil; cannot read internal events")
	}
	evs, err := eventlog.ReadAll(context.Background(), e.log, sid, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	return evs
}

func (e *env) controlledNode(id string) *nodesdk.ControlledConfig {
	return &nodesdk.ControlledConfig{Domain: "bl", Audience: effect.NodeAdapterID, NodeID: id,
		JWKS: adapter.NewJWKSVerifier(e.srv.URL+"/.well-known/yanshi-jwks.json", e.srv.Client(), nil, 0)}
}

func (e *env) startNode(ledger nodesdk.Ledger) func() {
	e.t.Helper()
	text := func(s string) []*v1.ContentBlock {
		return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
	}
	arts := &kernel.Client{BaseURL: e.srv.URL, TokenSource: userToken}
	exec := nodesdk.NewExecutor(ledger,
		nodesdk.Capability{
			Spec: &v1.CapabilitySpec{Name: "upload_file", Idempotent: true, Risk: v1.Risk_RISK_LOW},
			Handler: func(ctx context.Context, args string) ([]*v1.ContentBlock, error) {
				var in struct{ Path string }
				_ = json.Unmarshal([]byte(args), &in)
				e.diskMu.Lock()
				data, ok := e.disk[in.Path]
				e.diskMu.Unlock()
				if !ok {
					return nil, fmt.Errorf("no such file %s", in.Path)
				}
				b, err := arts.UploadArtifact(ctx, nodesdk.Invocation(ctx).GetSessionId(), in.Path, "", bytes.NewReader(data))
				if err != nil {
					return nil, err
				}
				return []*v1.ContentBlock{b}, nil
			},
		},
		nodesdk.Capability{
			Spec: &v1.CapabilitySpec{Name: "save_artifact", Risk: v1.Risk_RISK_HIGH},
			Handler: func(ctx context.Context, args string) ([]*v1.ContentBlock, error) {
				var in struct{ Artifact, Path string }
				_ = json.Unmarshal([]byte(args), &in)
				body, _, err := arts.DownloadArtifact(ctx, nodesdk.Invocation(ctx).GetSessionId(), in.Artifact)
				if err != nil {
					return nil, err
				}
				defer body.Close()
				data, err := io.ReadAll(body)
				if err != nil {
					return nil, err
				}
				e.diskMu.Lock()
				e.disk[in.Path] = data
				e.diskMu.Unlock()
				return text("saved"), nil
			},
		},
		nodesdk.Capability{
			Spec:    &v1.CapabilitySpec{Name: "read_file", Idempotent: true, Risk: v1.Risk_RISK_LOW},
			Handler: func(context.Context, string) ([]*v1.ContentBlock, error) { return text("meeting notes"), nil },
		},
		nodesdk.Capability{
			Spec: &v1.CapabilitySpec{Name: "write_file", Risk: v1.Risk_RISK_HIGH},
			Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
				e.writes.Add(1)
				return text("written"), nil
			},
		},
	)
	ctx, cancel := context.WithCancel(context.Background())
	connected := make(chan struct{}, 1)
	c := nodesdk.NewClient(nodesdk.Config{
		URL: "ws" + strings.TrimPrefix(e.srv.URL, "http") + "/v1/nodes/connect", NodeID: "node-1",
		TokenSource: userToken, Label: "MacBook", Kind: "desktop", Executor: exec, Controlled: e.controlledNode("node-1"),
		OnConnected: func(string) { connected <- struct{}{} },
	})
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		e.t.Fatal("node did not connect")
	}
	return func() { cancel(); <-done }
}

func (e *env) do(method, path string, body any, out any) int {
	e.t.Helper()
	var b []byte
	if body != nil {
		b, _ = json.Marshal(body)
	}
	req, _ := http.NewRequest(method, e.srv.URL+path, bytes.NewReader(b))
	bearer(req)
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

type e2eExecutionView struct {
	ExecID     string `json:"execId"`
	Status     string `json:"status"`
	Active     bool   `json:"active"`
	WaitingAll []struct {
		Kind     string `json:"kind"`
		EffectID string `json:"effectId"`
		Summary  string `json:"summary"`
	} `json:"waitingAll"`
}

type sessionView struct {
	EndUser    string             `json:"endUser"`
	Executions []e2eExecutionView `json:"executions"`
}

func (e *env) until(sid string, cond func(sessionView) bool) sessionView {
	e.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var v sessionView
		e.do(http.MethodGet, "/v1/sessions/"+sid, nil, &v)
		if cond(v) {
			return v
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("condition not met; last view %+v", v)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func lastExec(v sessionView) (status string, ok bool) {
	if len(v.Executions) == 0 {
		return "", false
	}
	return v.Executions[len(v.Executions)-1].Status, true
}

func isExecutionDone(ev *v1.Event) bool {
	pa := ev.GetProposalAccepted()
	return pa != nil && pa.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
}

func (e *env) newSession() string {
	var res struct {
		SessionID string `json:"sessionId"`
	}
	e.do(http.MethodPost, "/v1/sessions", map[string]string{"targetId": "dev"}, &res)
	return res.SessionID
}

func (e *env) lastAssistantText(sid string) string {
	var res struct {
		Events []json.RawMessage `json:"events"`
	}
	e.do(http.MethodGet, "/v1/sessions/"+sid+"/events", nil, &res)
	text := ""
	for _, raw := range res.Events {
		ev := &v1.Event{}
		if err := protojson.Unmarshal(raw, ev); err == nil {
			if out := ev.GetEffectDispatched().GetOutput(); out != nil {
				if t := outputDeliveredText(out); t != "" {
					text = t
				}
			}
		}
	}
	return text
}

func TestOfflineDeviceSuspendsAndResumes(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ledger := nodesdk.NewMemLedger()
	stop := e.startNode(ledger)
	stop()

	sid := e.newSession()
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": "call macbook__read_file"}, nil)
	v := e.until(sid, func(v sessionView) bool {
		st, ok := lastExec(v)
		return ok && st == "waiting"
	})
	if len(v.Executions) == 0 {
		t.Fatal("missing waiting execution")
	}

	defer e.startNode(ledger)()
	e.until(sid, func(v sessionView) bool { return e.lastExecDoneWithOutput(sid, v) })
	if got := e.lastAssistantText(sid); !strings.Contains(got, "meeting notes") {
		t.Fatalf("assistant = %q", got)
	}
}

func TestHighRiskCallRequiresApproval(t *testing.T) {
	t.Parallel()
	e := setup(t)
	defer e.startNode(nodesdk.NewMemLedger())()

	for _, approve := range []bool{false, true} {
		sid := e.newSession()
		e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": "call macbook__write_file"}, nil)
		v := e.until(sid, func(v sessionView) bool {
			return len(v.Executions) > 0 && len(v.Executions[0].WaitingAll) > 0 && v.Executions[0].WaitingAll[0].Kind == "approval"
		})
		if e.writes.Load() != 0 && !approve {
			t.Fatal("write executed before approval")
		}
		effID := v.Executions[0].WaitingAll[0].EffectID
		if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/approvals/"+effID, map[string]bool{"approve": approve}, nil); code != http.StatusNoContent {
			t.Fatalf("decide: %d", code)
		}
		e.until(sid, func(v sessionView) bool { return e.lastExecDoneWithOutput(sid, v) })
		text := e.lastAssistantText(sid)
		if approve && (!strings.Contains(text, "written") || e.writes.Load() != 1) {
			t.Fatalf("approved: text %q writes %d", text, e.writes.Load())
		}
		if !approve && (!strings.Contains(text, "denied") || e.writes.Load() != 0) {
			t.Fatalf("denied: text %q writes %d", text, e.writes.Load())
		}
		if code := e.do(http.MethodPost, "/v1/sessions/"+sid+"/approvals/"+effID, map[string]bool{"approve": true}, nil); code != http.StatusNotFound && code != http.StatusConflict {
			t.Fatalf("second decision: %d", code)
		}
	}
}

func (e *env) hasOutputForExec(sid, execID string) bool {
	var res struct {
		Events []json.RawMessage `json:"events"`
	}
	e.do(http.MethodGet, "/v1/sessions/"+sid+"/events", nil, &res)
	for _, raw := range res.Events {
		ev := &v1.Event{}
		if err := protojson.Unmarshal(raw, ev); err == nil {
			if out := ev.GetEffectDispatched().GetOutput(); out != nil && out.GetExecId() == execID {
				return true
			}
		}
	}
	return false
}

func (e *env) lastExecDoneWithOutput(sid string, v sessionView) bool {
	st, ok := lastExec(v)
	return ok && st == "done" && e.hasOutputForExec(sid, v.Executions[len(v.Executions)-1].ExecID)
}

func TestCrossInstanceOnPostgres(t *testing.T) {
	t.Parallel()
	pool, notifier := pgtest.Fresh(t)
	shared := sharedStores(pool, notifier)
	e := &env{t: t, srv: instance(t, shared(), 0, true)}
	instance(t, shared(), 2, false)
	defer e.startNode(nodesdk.NewMemLedger())()

	sid := e.newSession()
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": "call macbook__read_file"}, nil)
	e.until(sid, func(v sessionView) bool {
		st, ok := lastExec(v)
		return ok && st == "done" && e.hasOutputForExec(sid, v.Executions[len(v.Executions)-1].ExecID)
	})
	if got := e.lastAssistantText(sid); !strings.Contains(got, "meeting notes") {
		t.Fatalf("assistant = %q", got)
	}

	deltas, events := e.subscribe(sid)
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": "stream 50"}, nil)
	select {
	case d := <-deltas:
		if !strings.HasPrefix(d.GetText(), "chunk") {
			t.Fatalf("delta = %+v", d)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no live delta crossed instances")
	}
	e.until(sid, func(v sessionView) bool {
		st, _ := lastExec(v)
		return st == "done" && e.lastAssistantText(sid) == "streamed"
	})
	for len(events) > 0 {
		if raw := <-events; strings.Contains(raw, "live_endpoint") {
			t.Fatalf("event leaks internal endpoint: %s", raw)
		}
	}
}

func (e *env) subscribe(sid string) (<-chan *v1.LiveDelta, chan string) {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	e.t.Cleanup(cancel)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, e.srv.URL+"/v1/sessions/"+sid+"/stream", nil)
	bearer(req)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	deltas, events := make(chan *v1.LiveDelta, 1024), make(chan string, 1024)
	go func() {
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
		kind := ""
		for sc.Scan() {
			line := sc.Text()
			if k, ok := strings.CutPrefix(line, "event: "); ok {
				kind = k
			}
			data, ok := strings.CutPrefix(line, "data: ")
			if !ok {
				continue
			}
			if kind == "delta" {
				d := &v1.LiveDelta{}
				if protojson.Unmarshal([]byte(data), d) == nil {
					select {
					case deltas <- d:
					default:
					}
				}
			} else {
				select {
				case events <- data:
				default:
				}
			}
		}
	}()
	return deltas, events
}

func (e *env) lastToolMedia(sid string) string {
	var res struct {
		Events []json.RawMessage `json:"events"`
	}
	e.do(http.MethodGet, "/v1/sessions/"+sid+"/events", nil, &res)
	id := ""
	for _, raw := range res.Events {
		ev := &v1.Event{}
		if err := protojson.Unmarshal(raw, ev); err != nil {
			e.t.Fatal(err)
		}
		for _, ref := range ev.GetEffectDispatched().GetOutput().GetSafetyProjection().GetArtifactRefs() {
			if a, ok := artifact.ParseURI(ref); ok {
				id = a
			}
		}
		if raw := ev.GetEffectDispatched().GetOutput().GetParamsJson(); len(raw) > 0 {
			var body struct {
				Artifacts []string `json:"artifacts"`
			}
			if json.Unmarshal(raw, &body) == nil {
				for _, ref := range body.Artifacts {
					if a, ok := artifact.ParseURI(ref); ok {
						id = a
					}
				}
			}
		}
		if a, ok := artifact.ParseURI(ev.GetEffectEvidenceRecorded().GetEvidenceRef()); ok {
			id = a
		}
	}
	return id
}

func TestNodeReconnectsWhenTokenExpires(t *testing.T) {
	t.Parallel()
	e := setup(t)
	var issued atomic.Int32
	short := func(context.Context) (string, error) {
		issued.Add(1)
		return blKey.Sign("yanshi", "u", 2*time.Second, time.Now())
	}
	connected := make(chan struct{}, 4)
	exec := nodesdk.NewExecutor(nodesdk.NewMemLedger())
	c := nodesdk.NewClient(nodesdk.Config{
		URL: "ws" + strings.TrimPrefix(e.srv.URL, "http") + "/v1/nodes/connect", NodeID: "node-exp",
		TokenSource: short, Label: "phone", Kind: "mobile", Executor: exec,
		OnConnected: func(string) { connected <- struct{}{} },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()
	for i := range 2 {
		select {
		case <-connected:
		case <-time.After(8 * time.Second):
			t.Fatalf("connection %d never happened", i+1)
		}
	}
	if issued.Load() < 2 {
		t.Fatalf("reconnected without a fresh token (issued %d)", issued.Load())
	}

	other, _ := blKey.Sign("yanshi", "someone-else", time.Hour, time.Now())
	bad := nodesdk.NewClient(nodesdk.Config{
		URL: "ws" + strings.TrimPrefix(e.srv.URL, "http") + "/v1/nodes/connect", NodeID: "node-bad",
		Token: other, EndUser: "u", Label: "x", Executor: exec,
		OnConnected: func(string) { t.Error("node with mismatched identity was accepted") },
	})
	bctx, bcancel := context.WithTimeout(context.Background(), time.Second)
	defer bcancel()
	_ = bad.Run(bctx)
}
