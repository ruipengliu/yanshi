package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/examples/l2/claims20step"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	adaptercore "yanshi/internal/adapter/core"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/bridge"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/artifact/s3blob"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/delegation"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/extloop"
	"yanshi/internal/ids"
	"yanshi/internal/inputindex"
	"yanshi/internal/jcs"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/modelgw"
	"yanshi/internal/outbox"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/shard"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

var plugpullSeed = flag.Int64("plugpull.seed", 207306, "20 步拔线矩阵的故障交错种子")

const (
	plugpullExec     = "claim-root"
	plugpullInput    = "claim-input"
	plugpullSchedule = "claim-deadline"
	plugpullModel    = "echo/any"
)

var plugpullCuts = []string{
	"l1_kill_before_commit", "l1_kill_post_commit_pre_reply", "l1_kill_pre_claim_takeover",
	"worker_gateway_adapter_kill", "out_of_order_receipts_and_cancel",
	"shard_unavailable", "legacy_client_coexistence", "concurrent_revoke_and_delete",
}

type plugpullL1Config struct {
	SourceRef, SummaryRef string
	ResumeAt              time.Time
	Pipe                  bool
}

// TestPlugPull20StepL1Process 只给子进程传公开工作流配置。管道后备路径承载相同的 HTTP 字节。
func TestPlugPull20StepL1Process(t *testing.T) {
	raw := os.Getenv("YANSHI_PLUGPULL_L1")
	if raw == "" {
		return
	}
	var config plugpullL1Config
	goldenMust(t, json.Unmarshal([]byte(raw), &config))
	// L1 只有只读 HTTP 通道和每步收到的令牌。工件字节由 L0 按请求返回。
	replies := os.NewFile(3, "artifact-replies")
	requests := os.NewFile(4, "artifact-requests")
	defer replies.Close()
	defer requests.Close()
	reads := &http.Client{Transport: plugpullPipeHTTP{in: requests, out: bufio.NewReader(replies)}, Timeout: 5 * time.Second}
	flow := claims20step.New(claims20step.Config{
		Recipient: goldenUser, ScheduleID: plugpullSchedule, SourceRef: config.SourceRef,
		SummaryRef: config.SummaryRef, ResumeAt: config.ResumeAt,
		ReadArtifact: func(ctx context.Context, req *v1.DecideRequest, ref string) ([]byte, error) {
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, plugpullArtifactURL(ref), nil)
			if err != nil {
				return nil, err
			}
			request.Header.Set("Authorization", "Bearer "+req.GetStepToken())
			reply, err := reads.Do(request)
			if err != nil {
				return nil, err
			}
			defer reply.Body.Close()
			if reply.StatusCode != http.StatusOK {
				return nil, fmt.Errorf("受管读取被拒绝 (HTTP %d)", reply.StatusCode)
			}
			return io.ReadAll(reply.Body)
		},
	})
	handler := orchestrator.NewServerMux(flow, "", claims20step.ValidateMandatory)
	if !config.Pipe {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		goldenMust(t, err)
		fmt.Fprintln(os.Stdout, "http://"+ln.Addr().String())
		goldenMust(t, http.Serve(ln, handler))
		return
	}
	goldenMust(t, servePlugpullHTTP(t.Context(), os.Stdin, os.Stdout, handler))
	os.Exit(0)
}

func plugpullArtifactURL(ref string) string {
	return "http://l0.invalid/artifact?ref=" + url.QueryEscape(ref)
}

func servePlugpullHTTP(ctx context.Context, input io.Reader, output io.Writer, handler http.Handler) error {
	reader := bufio.NewReader(input)
	for {
		req, err := http.ReadRequest(reader)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req.WithContext(ctx))
		if err := req.Body.Close(); err != nil {
			return err
		}
		reply := w.Result()
		reply.ContentLength = int64(w.Body.Len())
		writeErr := reply.Write(output)
		if err := errors.Join(writeErr, reply.Body.Close()); err != nil {
			return err
		}
	}
}

type plugpullPipeHTTP struct {
	in  io.Writer
	out *bufio.Reader
}

func (p plugpullPipeHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	if err := req.Write(p.in); err != nil {
		return nil, err
	}
	return http.ReadResponse(p.out, req)
}

type plugpullL1 struct {
	cmd      *exec.Cmd
	client   bridge.Client
	readDone <-chan error
}

func (p *plugpullL1) stop() error {
	if p.cmd == nil {
		return nil
	}
	cmd := p.cmd
	p.cmd = nil
	err := cmd.Process.Kill()
	waitErr := cmd.Wait()
	readErr := <-p.readDone
	var exited *exec.ExitError
	if err != nil || !errors.As(waitErr, &exited) || exited.ExitCode() != -1 {
		return fmt.Errorf("强杀 L1: %v / %v", err, waitErr)
	}
	return readErr
}

func (run *plugpullRun) startL1() *plugpullL1 {
	t, ctx, config := run.t, run.ctx, run.l1Config
	t.Helper()
	raw, err := json.Marshal(config)
	goldenMust(t, err)
	var cmd *exec.Cmd
	if run.l1Bin != "" {
		cmd = exec.CommandContext(ctx, run.l1Bin)
	} else {
		exe, err := os.Executable()
		goldenMust(t, err)
		cmd = exec.CommandContext(ctx, exe, "-test.run=^TestPlugPull20StepL1Process$")
	}
	cmd.Env = []string{"YANSHI_PLUGPULL_L1=" + string(raw)}
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	goldenMust(t, err)
	in, err := cmd.StdinPipe()
	goldenMust(t, err)
	childReplies, parentReplies, err := os.Pipe()
	goldenMust(t, err)
	defer childReplies.Close()
	t.Cleanup(func() { _ = parentReplies.Close() })
	parentRequests, childRequests, err := os.Pipe()
	goldenMust(t, err)
	defer childRequests.Close()
	t.Cleanup(func() { _ = parentRequests.Close() })
	cmd.ExtraFiles = []*os.File{childReplies, childRequests}
	goldenMust(t, cmd.Start())
	done := make(chan error, 1)
	go func() {
		defer parentRequests.Close()
		defer parentReplies.Close()
		done <- servePlugpullHTTP(ctx, parentRequests, parentReplies, http.HandlerFunc(run.serveManagedArtifact))
	}()
	p := &plugpullL1{cmd: cmd, readDone: done}
	t.Cleanup(func() {
		if p.cmd != nil {
			_ = p.stop()
		}
	})
	reader := bufio.NewReader(out)
	base := "http://l1.invalid"
	hc := &http.Client{Timeout: 5 * time.Second}
	if config.Pipe {
		hc.Transport = plugpullPipeHTTP{in, reader}
	} else {
		line, err := reader.ReadString('\n')
		goldenMust(t, err)
		base = strings.TrimSpace(line)
		hc.Transport = &http.Transport{}
		t.Cleanup(hc.CloseIdleConnections)
	}
	profile := bridge.StandardProfile(bridge.TierL0Mediated)
	profile.Mandatory = []string{claims20step.InheritedDisclosure}
	profile.Required = []string{bridge.StrictProposalJSON, bridge.EffectIntents, bridge.DurableControl}
	p.client = bridge.Client{URL: base, HTTP: hc, NegotiatePath: "/v1/l1/negotiate",
		DecidePath: "/v1/l1/decide", Profile: profile, Mandatory: claims20step.ValidateMandatory}
	neg, err := p.client.Negotiate(ctx)
	goldenMust(t, err)
	if neg.GetProtocolMajor() != 2 || neg.GetGuaranteeTier() != bridge.TierL0Mediated {
		t.Fatalf("协商降级: %v", neg)
	}
	return p
}

type plugpullBudget struct {
	usage.BudgetStore
	unavailable bool
}

func (b *plugpullBudget) ReserveBatch(ctx context.Context, req []usage.BudgetReserveRequest) ([]usage.BudgetReservation, error) {
	if b.unavailable {
		return nil, shard.Unavailable(1)
	}
	return b.BudgetStore.ReserveBatch(ctx, req)
}

type plugpullRun struct {
	*goldenPath
	random   *rand.Rand
	hits     map[string]int
	l1       *plugpullL1
	l1Bin    string
	l1Config plugpullL1Config
	// awaitHorizon 等此前提交的 Outbox 行越过集群级事务水位；内存后端为空操作。
	awaitHorizon                                         func()
	budget                                               *plugpullBudget
	budgetKey                                            usage.BudgetKey
	blobs                                                artifact.BlobStore
	receiver                                             *plugpullReceiver
	source, summary                                      *artifact.Meta
	artifactRows                                         []*artifact.Meta
	child, interaction, winner, transfer, refund, output string
	managedMu                                            sync.Mutex
	managedModelRef                                      string
	managedReads                                         int
	inputRun                                             string
	transferCommand                                      effect.ApprovalInput
	transferProof                                        effect.ApprovalProof
	dispatched                                           chan struct{}
	receive                                              chan struct{}
	received                                             chan struct{}
	stopWorker                                           context.CancelFunc
	workerResult                                         chan error
	retryRelease                                         chan struct{}
	retryResult                                          chan error
	outputs                                              int
}

func TestPlugPull20StepMatrix(t *testing.T) {
	t.Parallel()
	// 预先构建轻量无 -race 的 L1 子进程二进制，避免连续 360 次拉起巨型测试二进制承受 __tsan_init 开销。
	l1Bin := filepath.Join(t.TempDir(), "plugpull-l1")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", l1Bin, "./testdata/plugpulll1")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build plugpull-l1: %v\n%s", err, out)
	}
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			if backend == "postgres" {
				pgtest.DSN(t)
			}
			t.Parallel()
			for _, mode := range []string{"KEYED_RETRY", "POLL_BY_EFFECT_ID", "NONE"} {
				t.Run(mode, func(t *testing.T) {
					t.Parallel()
					p := newPlugpullRun(t, backend, mode)
					p.l1Bin = l1Bin
					t.Cleanup(func() { t.Logf("复现 -plugpull.seed=%d，切点命中 %v", *plugpullSeed, p.hits) })
					p.legacy()
					for step := 1; step <= claims20step.StepCount; step++ {
						p.step(step)
					}
					p.checkTruth()
					p.cleanup()
					for _, name := range plugpullCuts {
						if p.hits[name] == 0 {
							t.Errorf("切点未命中: %s", name)
						}
					}
					for _, name := range plugpullCuts[:3] {
						if p.hits[name] != claims20step.StepCount {
							t.Errorf("每步切点 %s = %d", name, p.hits[name])
						}
					}
				})
			}
		})
	}
}

func newPlugpullRun(t *testing.T, backend, mode string) *plugpullRun {
	t.Helper()
	clk := clock.NewFake(time.Date(2040, 6, 1, 0, 0, 0, 0, time.UTC))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	p := &plugpullRun{goldenPath: &goldenPath{t: t, ctx: ctx, clk: clk, deadline: clk.Now().Add(2 * time.Minute)},
		random: rand.New(rand.NewPCG(uint64(*plugpullSeed), 20)), hits: make(map[string]int), blobs: artifact.NewMemBlobs()}
	if endpoint := os.Getenv("YANSHI_TEST_S3"); backend == "postgres" && endpoint != "" {
		blobs, err := s3blob.New(ctx, s3blob.Config{Endpoint: endpoint, AccessKey: "yanshi",
			SecretKey: "yanshi-dev-secret", Bucket: "yanshi-test", Prefix: "claims20step/" + ids.Random()() + "/"})
		goldenMust(t, err)
		p.blobs = blobs
		t.Cleanup(func() {
			if !t.Failed() {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for _, m := range p.artifactRows {
				_ = blobs.Delete(ctx, m.ID)
			}
		})
	}
	// 多种接收方走同一个工作流，只有能力声明决定对账路径。
	p.spec = &v1.AdapterCapabilitySpec{CapabilityVersion: "v1", CanonicalizerVersion: "jcs", RequiresPrepare: true,
		IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE, ReconcileMode: v1.ReconcileMode_RECONCILE_MODE_NONE,
		CancelMode: v1.CancelMode_CANCEL_MODE_NONE}
	switch mode {
	case "KEYED_RETRY":
		p.spec.IdempotencyMode, p.spec.IdempotencyWindowSeconds = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, 90
	case "POLL_BY_EFFECT_ID":
		p.spec.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
		p.spec.CancelMode = v1.CancelMode_CANCEL_MODE_REQUEST
	}
	p.stores, p.awaitHorizon = plugpullStores(t, backend, clk)
	keys, err := auth.NewKernelKeyring(clk, effect.MaxApprovalTTL)
	goldenMust(t, err)
	goldenMust(t, keys.GenerateKey(auth.PurposeStepToken, goldenLine, "step"))
	goldenMust(t, keys.GenerateKey(auth.PurposeApprovalProof, goldenLine, "approval"))
	p.verifier, err = auth.NewKernelVerifierFromJWKS(clk, effect.MaxApprovalTTL, keys.JWKS())
	goldenMust(t, err)
	p.receiver = &plugpullReceiver{guard: adaptercore.ProofGuard{Approval: effect.Approval{Clock: clk},
		Verifier: p.verifier, Deduper: &adaptercore.MemDeduper{}},
		proofs: make(map[string]effect.Evidence), actions: make(map[string]int), deliveries: make(map[string]int)}
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "claim", Version: "1", Model: plugpullModel})
	goldenMust(t, err)
	models := model.NewGateway()
	models.Register("echo", echo.Provider{})
	p.core = app.NewCore(p.stores, app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: p.blobs, Model: models,
		KernelKeys: keys, ResolveEffect: p.resolve})
	p.svc = p.core.Service
	// 定时继承目录给出的受管能力版本，覆盖后续结案所需的最小权限。
	p.svc.CapabilityScope = func(context.Context, *session.State) ([]*v1.CapabilityVersion, error) {
		return []*v1.CapabilityVersion{
			{CapabilityId: "transfer", CapabilityVersion: "v1"},
			{CapabilityId: "refund", CapabilityVersion: "v1"},
			{CapabilityId: v1.EffectKind_EFFECT_KIND_OUTPUT.String(), CapabilityVersion: "v1"},
		}, nil
	}
	p.budget = &plugpullBudget{BudgetStore: p.svc.Budgets}
	p.svc.Budgets = p.budget
	p.sid, err = p.svc.Create(ctx, service.CreateRequest{BusinessLine: goldenLine, EndUser: goldenUser, Agent: "claim", TimeZone: "UTC"})
	goldenMust(t, err)
	input, err := p.svc.SubmitWithID(ctx, p.sid, plugpullInput, model.TextBlocks("提交理赔"))
	goldenMust(t, err)
	replay, err := p.svc.SubmitWithID(ctx, p.sid, plugpullInput, model.TextBlocks("提交理赔"))
	goldenMust(t, err)
	if !replay.Duplicate || replay.RunID != input.RunID {
		t.Fatal("重试创建了第二次理赔输入")
	}
	p.inputRun = input.RunID
	goldenMust(t, p.svc.Interrupt(ctx, p.sid, input.RunID))
	p.startExecution(p.sid, plugpullExec, "", claims20step.Version, 1)
	p.startExecution(p.sid, "model-gateway", plugpullExec, "1", 1)
	p.budgetKey = usage.BudgetKey{BusinessLine: goldenLine, EndUser: goldenUser, RootExecID: plugpullExec}
	goldenMust(t, p.budget.InitBudget(ctx, goldenLine, goldenUser, plugpullExec, p.sid, map[string]int64{"claims": 10}, clk.Now()))
	p.source = p.put("source.json", `{"policy_version":"2026-01"}`)
	p.summary = p.put("summary.json", `{"status":"under_review"}`)
	p.l1Config = plugpullL1Config{SourceRef: artifact.URI(p.source.ID), SummaryRef: artifact.URI(p.summary.ID), ResumeAt: clk.Now().Add(6 * time.Second)}
	if listener, err := net.Listen("tcp4", "127.0.0.1:0"); err == nil {
		goldenMust(t, listener.Close())
	} else if errors.Is(err, os.ErrPermission) {
		p.l1Config.Pipe = true
		t.Log("沙箱禁用监听端口，L1 使用子进程 HTTP 管道")
	} else {
		t.Fatal(err)
	}
	p.l1 = p.startL1()
	return p
}

func plugpullStores(t *testing.T, backend string, clk clock.Clock) (app.Stores, func()) {
	t.Helper()
	if backend == "postgres" {
		pool, notifier := pgtest.Fresh(t)
		return app.Postgres(pool, notifier, clk), func() { pgtest.AwaitXminHorizon(t, pool) }
	}
	return app.Memory(clk), func() {}
}

func (p *plugpullRun) put(name, body string) *artifact.Meta {
	p.t.Helper()
	m, err := p.core.Artifacts.Put(p.ctx, p.sid, name, "application/json", strings.NewReader(body))
	goldenMust(p.t, err)
	p.artifactRows = append(p.artifactRows, m)
	return m
}

func (p *plugpullRun) startExecution(sid, execID, root, version string, epoch uint64) {
	p.t.Helper()
	st, err := p.svc.Load(p.ctx, sid)
	goldenMust(p.t, err)
	goldenMust(p.t, p.core.Store.Commit(p.ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: execID, RootExecId: root, BizVersion: version, ExecEpoch: epoch},
	}}))
}

func (p *plugpullRun) req(execID string) *v1.DecideRequest {
	p.t.Helper()
	req, err := p.svc.BuildDecideRequest(p.ctx, p.state(), execID)
	goldenMust(p.t, err)
	return req
}

func (p *plugpullRun) serveManagedArtifact(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != "/artifact" {
		http.NotFound(w, r)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	st, binding, _, err := p.svc.AuthorizeExecutionModel(r.Context(), token)
	if err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if binding.SessionID != p.sid || binding.ExecID != plugpullExec {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	exec := st.Executions[plugpullExec]
	var grantedRef string
	// 每次只允许读该步的工件，接受提案后同一代次仍可重算丢回包的决策。
	switch exec.StateRev {
	case 1, 2:
		grantedRef = p.l1Config.SourceRef
	case 4, 5:
		p.managedMu.Lock()
		grantedRef = p.managedModelRef
		p.managedMu.Unlock()
	}
	ref := r.URL.Query().Get("ref")
	id, ok := artifact.ParseURI(ref)
	if !ok || ref != grantedRef {
		http.NotFound(w, r)
		return
	}
	_, body, err := p.core.Artifacts.Open(r.Context(), binding.SessionID, id)
	if errors.Is(err, artifact.ErrNotFound) {
		http.NotFound(w, r)
		return
	}
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	payload, readErr := io.ReadAll(body)
	if err := errors.Join(readErr, body.Close()); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	p.managedMu.Lock()
	p.managedReads++
	p.managedMu.Unlock()
	_, _ = w.Write(payload)
}

func (p *plugpullRun) checkManagedArtifactAccess(ref, token string, status int) {
	p.t.Helper()
	r := httptest.NewRequestWithContext(p.ctx, http.MethodGet, plugpullArtifactURL(ref), nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	p.serveManagedArtifact(w, r)
	if w.Code != status || w.Body.Len() != 0 && status == http.StatusUnauthorized {
		p.t.Fatalf("受管工件读取返回 HTTP %d，预期 %d", w.Code, status)
	}
}

func (p *plugpullRun) decide(req *v1.DecideRequest) *v1.Proposal {
	p.t.Helper()
	proposal, err := p.l1.client.HandleDecide(p.ctx, req)
	goldenMust(p.t, err)
	return proposal
}

func (p *plugpullRun) step(n int) {
	p.t.Helper()
	p.t.Logf("步骤 %02d", n)
	p.before(n)
	req := p.req(plugpullExec)
	if n == 2 {
		p.checkManagedArtifactAccess(p.l1Config.SourceRef, "", http.StatusUnauthorized)
		p.checkManagedArtifactAccess(p.l1Config.SummaryRef, req.GetStepToken(), http.StatusNotFound)
		p.checkManagedArtifactAccess(p.l1Config.SourceRef, p.req("model-gateway").GetStepToken(), http.StatusForbidden)
	}
	stale := p.decide(req)
	goldenMust(p.t, p.l1.stop())
	p.l1 = p.startL1()
	if retry := p.decide(req); !proto.Equal(stale, retry) {
		p.t.Fatalf("步骤 %d 重算提案不一致", n)
	}
	p.hits["l1_kill_before_commit"]++

	goldenMust(p.t, p.l1.stop())
	goldenMust(p.t, p.stores.Queue.Enqueue(p.ctx, p.sid, workqueue.Class{BusinessLine: goldenLine}))
	lease, err := p.stores.Queue.Claim(p.ctx, "replacement", time.Minute, workqueue.Pool{})
	goldenMust(p.t, err)
	if lease.SessionID != p.sid {
		p.t.Fatalf("接管了意外 Session %s", lease.SessionID)
	}
	p.startExecution(p.sid, plugpullExec, "", claims20step.Version, req.GetExecEpoch()+1)
	_, err = p.svc.SubmitProposal(p.ctx, p.sid, stale, nil)
	goldenError(p.t, err, service.ErrConflict)
	_, _, _, err = p.svc.AuthorizeExecutionModel(p.ctx, req.GetStepToken())
	goldenError(p.t, err, auth.ErrInvalidKernelToken)
	if n == 2 {
		p.checkManagedArtifactAccess(p.l1Config.SourceRef, req.GetStepToken(), http.StatusUnauthorized)
	}
	p.hits["l1_kill_pre_claim_takeover"]++

	p.l1 = p.startL1()
	commitReq := p.req(plugpullExec)
	proposal := p.decide(commitReq)
	if n == 4 {
		p.budget.unavailable = true
		_, err := p.svc.SubmitProposal(p.ctx, p.sid, proposal, nil)
		p.budget.unavailable = false
		goldenError(p.t, err, shard.ErrUnavailable)
		if got := p.state().Executions[plugpullExec].StateRev; got != 3 {
			p.t.Fatalf("分片不可用时推进到了修订 %d", got)
		}
		p.hits["shard_unavailable"]++
	}
	accepted, err := p.svc.SubmitProposal(p.ctx, p.sid, proposal, nil)
	goldenMust(p.t, err)
	goldenMust(p.t, p.l1.stop())
	p.l1 = p.startL1()
	// L1 只得到原请求，不能依赖已丢失的提交回包。
	retry := p.decide(commitReq)
	if !proto.Equal(retry, proposal) {
		p.t.Fatalf("步骤 %d 重启后改变了已接受提案", n)
	}
	replayed, err := p.svc.SubmitProposal(p.ctx, p.sid, retry, nil)
	goldenMust(p.t, err)
	if !proto.Equal(replayed, accepted) || accepted.GetStateRev() != uint64(n) {
		p.t.Fatalf("步骤 %d 丢回包后回执不一致", n)
	}
	p.hits["l1_kill_post_commit_pre_reply"]++
	goldenMust(p.t, p.stores.Queue.Release(p.ctx, lease, true))
	p.after(n, proposal, accepted)
}

func (p *plugpullRun) resolve(_ context.Context, _ *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
	id := intent.GetCapabilityId()
	if id == "" {
		id = intent.GetKind().String()
	}
	r := service.EffectPolicy{AdapterID: goldenAdapter, ReconcileUntil: p.deadline, LocalDestination: true,
		AllowWithoutApproval: true, Capability: &v1.AdapterCapabilitySpec{CapabilityId: id, CapabilityVersion: "v1",
			CanonicalizerVersion: "jcs"}}
	var charge int64
	switch id {
	case "model", v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION.String(), v1.EffectKind_EFFECT_KIND_INTERACTION.String():
		charge = 1
	case "child-review", "refund":
		charge = 2
	case "transfer":
		charge = 3
	}
	if charge != 0 {
		r.BudgetCharges = map[string]int64{"claims": charge}
	}
	if id == "model" {
		r.Capability.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		r.Capability.IdempotencyWindowSeconds = 90
	}
	if id == "child-review" {
		// 本地只读复核明确接收委托来源的污点。
		r.AllowUntrusted = true
		r.Capability.AllowedDataLabels = []string{policy.UntrustedExternal}
	}
	if id == "transfer" || id == "refund" {
		r.Capability, r.AllowWithoutApproval = p.specFor(id), false
		if len(intent.GetParamsJson()) > 0 {
			params, err := jcs.Canonicalize(intent.GetParamsJson())
			if err != nil {
				return r, err
			}
			r.Prepared = &v1.PrepareResponse{ImmutableCommand: params, DisplayManifestJcs: params,
				SafetyProjection: proto.CloneOf(intent.GetSafetyProjection()), ResourceVersion: "claims-ledger/1"}
		}
	}
	return r, nil
}

func (p *plugpullRun) before(n int) {
	p.t.Helper()
	switch n {
	case 11:
		p.clk.Advance(time.Second)
		goldenMust(p.t, p.svc.FireSchedule(p.ctx, p.state(), plugpullSchedule))
	case 13:
		p.revokeSource()
	case 16:
		close(p.receive)
		goldenMust(p.t, goldenWait(p.ctx, p.received))
		if count := p.receiver.actions[p.transfer]; count != 1 {
			p.t.Fatalf("接收方执行计数 %d", count)
		}
	case 17:
		p.loseTransferReceipt()
	case 19:
		if p.spec.GetIdempotencyMode() == v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE &&
			p.spec.GetReconcileMode() == v1.ReconcileMode_RECONCILE_MODE_NONE {
			goldenMust(p.t, p.svc.RecordEffectEvidence(p.ctx, p.receiver.proofs[p.transfer]))
		}
		ev := p.receiver.proofs[p.transfer]
		seq := p.state().Seq
		goldenMust(p.t, p.svc.RecordEffectEvidence(p.ctx, ev))
		if p.state().Seq != seq {
			p.t.Fatal("重复回执生成了第二条事实")
		}
		old := ev
		old.ReceiverReceiptID, old.Outcome = "delayed-pending", effect.Pending
		goldenMust(p.t, p.svc.RecordEffectEvidence(p.ctx, old))
		if state := p.state().EffectStates[p.transfer]; state.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
			p.t.Fatal("晚到的待确认回执覆盖了已确认成功")
		}
		p.hits["out_of_order_receipts_and_cancel"]++
	}
}

func (p *plugpullRun) after(n int, proposal *v1.Proposal, reply *v1.SubmitProposalResponse) {
	p.t.Helper()
	id := func(i int) string { return reply.GetEffectIdsByIntent()[proposal.GetIntents()[i].GetIntentId()] }
	switch n {
	case 1:
		s, err := p.svc.InputStatus(p.ctx, p.sid, plugpullInput)
		goldenMust(p.t, err)
		if !s.Found {
			p.t.Fatal("索引未找到已接受输入")
		}
	case 3:
		req := p.req(plugpullExec)
		if len(req.GetValidSummaries()) != 1 ||
			req.GetValidSummaries()[0].GetSourceDependencies()[0].GetVersionRef() != artifact.URI(p.source.ID) {
			p.t.Fatal("摘要未保存受管来源版本")
		}
	case 4:
		p.runModel(id(0), proposal.Intents[0])
	case 6:
		for _, i := range p.random.Perm(len(proposal.GetIntents())) {
			p.dispatchPlain(p.sid, id(i), proposal.Intents[i], nil)
		}
	case 7:
		p.dispatchPlain(p.sid, id(0), proposal.Intents[0], func(context.Context) (string, error) {
			p.runChild(id(0))
			return "", nil
		})
	case 8:
		p.dispatchPlain(p.sid, id(0), proposal.Intents[0], func(ctx context.Context) (string, error) {
			_, err := p.svc.CreateSchedule(ctx, p.sid, service.CreateScheduleRequest{ScheduleID: plugpullSchedule,
				At: p.clk.Now().Add(2 * time.Second).Format("2006-01-02T15:04:05"), Input: model.TextBlocks("理赔到期"), By: "service"})
			return "", err
		})
		_, err := p.svc.BuildDecideRequest(p.ctx, p.state(), plugpullExec)
		goldenError(p.t, err, service.ErrConflict)
		p.clk.Advance(time.Second)
	case 9:
		p.interaction = id(0)
		p.answer()
	case 13:
		p.transfer = id(0)
		p.transferCommand, p.transferProof = p.approve(p.transfer, proposal.Intents[0])
	case 14:
		p.startTransfer()
	case 17:
		p.finishTransfer()
	case 19:
		p.refund, p.output = id(0), id(1)
		row, err := p.stores.Effects.Get(p.ctx, effect.Key{SessionID: p.sid, EffectID: p.refund})
		goldenMust(p.t, err)
		if row.CompensationOf != p.transfer || p.refund == p.transfer {
			p.t.Fatal("补偿未绑定至独立效果")
		}
		cmd, proof := p.approve(p.refund, proposal.Intents[0])
		goldenMust(p.t, p.svc.DispatchEffect(p.ctx, p.sid, p.refund, service.EffectDispatchAdapter{
			ID: cmd.Audience, Command: cmd,
			Dispatch: func(ctx context.Context, row effect.Effect, cmd effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
				return p.receiver.deliver(ctx, row, cmd, proof, p.specFor("refund"))
			},
		}, proof))
		p.dispatchPlain(p.sid, p.output, proposal.Intents[1], func(context.Context) (string, error) {
			p.outputs++
			if got := string(proposal.Intents[1].GetParamsJson()); got != `{"decision":"compensated"}` {
				return "", fmt.Errorf("输出与补偿不一致: %s", got)
			}
			return "", nil
		})
	}
}

func (p *plugpullRun) runModel(id string, intent *v1.EffectIntent) {
	p.t.Helper()
	p.checkBudget(1, 0)
	worker, stop := context.WithCancel(p.ctx)
	defer stop()
	err := p.svc.DispatchEffect(worker, p.sid, id, service.EffectDispatchAdapter{ID: goldenAdapter,
		Command: effect.ApprovalInput{ParamsJSON: intent.GetParamsJson(), Projection: intent.GetSafetyProjection()},
		Dispatch: func(ctx context.Context, _ effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			// 派发开始已持久化，接收方尚未收到命令。
			stop()
			return nil, ctx.Err()
		}}, effect.ApprovalProof{})
	goldenError(p.t, err, context.Canceled)
	row, err := p.stores.Effects.Get(p.ctx, effect.Key{SessionID: p.sid, EffectID: id})
	goldenMust(p.t, err)
	if row.DispatchStage != effect.DispatchStarted || row.DeliveryNo != 1 || row.OutcomeKnowledge != effect.Pending {
		p.t.Fatal("接收前的 Worker 断线丢失派发边界")
	}
	p.hits["worker_gateway_adapter_kill"]++
	p.clk.Advance(5 * time.Second)
	req := p.req("model-gateway")
	chat := func(ctx context.Context) (string, error) {
		r := httptest.NewRequestWithContext(ctx, "POST", extloop.EndpointPath, strings.NewReader(
			`{"model":"echo/any","messages":[{"role":"user","content":"理赔可受理"}]}`))
		r.Header.Set("Authorization", "Bearer "+req.GetStepToken())
		w := httptest.NewRecorder()
		// 网关的并发状态随实例重建，步令牌仍由 L0 裁决。
		endpoint := &extloop.Endpoint{AuthorizeExecution: p.core.LoopModels.AuthorizeExecution,
			Agents: p.core.LoopModels.Agents, IDs: p.core.LoopModels.IDs,
			Gateway: &modelgw.Gateway{Model: p.core.ModelGateway.Model, Clock: p.clk, Deletions: p.stores.Deletions}}
		endpoint.ServeHTTP(w, r)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "echo: 理赔可受理") {
			return "", fmt.Errorf("模型网关未返回预期推理结果 (HTTP %d)", w.Code)
		}
		return w.Body.String(), nil
	}
	reconciler := p.reconciler(nil, nil)
	reconciler.AuthorizeDispatch = nil
	reconciler.Adapter = plugpullRecovery{complete: func(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
		if row.EffectID != id || row.DeliveryNo != 2 {
			return nil, effect.ErrInvalid
		}
		if _, err := chat(ctx); err != nil {
			return nil, err
		}
		// 模型网关的第一份回包遗失，只有重建网关后的结果进入事实历史。
		body, err := chat(ctx)
		if err != nil {
			return nil, err
		}
		p.hits["worker_gateway_adapter_kill"]++
		ref := artifact.URI(p.put("model.json", body).ID)
		p.managedMu.Lock()
		p.managedModelRef = ref
		p.managedMu.Unlock()
		ev := plugpullEvidence(row, "model-result", effect.Succeeded)
		ev.EvidenceRef = ref
		return &ev, nil
	}}
	goldenMust(p.t, reconciler.Step(p.ctx, 1))
	p.checkBudget(0, 1)
}

func (p *plugpullRun) dispatchPlain(sid, id string, intent *v1.EffectIntent, perform func(context.Context) (string, error)) {
	p.t.Helper()
	err := p.svc.DispatchEffect(p.ctx, sid, id, service.EffectDispatchAdapter{ID: goldenAdapter,
		Command: effect.ApprovalInput{ParamsJSON: intent.GetParamsJson(), Projection: intent.GetSafetyProjection()},
		Dispatch: func(ctx context.Context, row effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			ref := ""
			if perform != nil {
				var err error
				ref, err = perform(ctx)
				if err != nil {
					return nil, err
				}
			}
			ev := plugpullEvidence(row, "settled", effect.Succeeded)
			ev.EvidenceRef = ref
			return &ev, nil
		}}, effect.ApprovalProof{})
	goldenMust(p.t, err)
}

func plugpullEvidence(row effect.Effect, id string, outcome effect.OutcomeKnowledge) effect.Evidence {
	return effect.Evidence{Key: row.Key, ReceiverReceiptID: id, DispatchEpoch: row.DispatchEpoch, Outcome: outcome,
		AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256}
}

func (p *plugpullRun) runChild(parentEffect string) {
	p.t.Helper()
	childID, err := delegation.ChildSessionID(p.sid, parentEffect, goldenUser)
	goldenMust(p.t, err)
	p.child, err = p.svc.Create(p.ctx, service.CreateRequest{BusinessLine: goldenLine, EndUser: goldenUser, Agent: "claim",
		SessionID: childID, Parent: &v1.ParentRef{SessionId: p.sid, RunId: p.inputRun, CallId: parentEffect,
			Ancestors: []*v1.AgentRef{p.state().Created.GetAgent()}}})
	goldenMust(p.t, err)
	p.startExecution(p.child, "child", plugpullExec, claims20step.Version, 1)
	st, err := p.svc.Load(p.ctx, p.child)
	goldenMust(p.t, err)
	req, err := p.svc.BuildDecideRequest(p.ctx, st, "child")
	goldenMust(p.t, err)
	intent := &v1.EffectIntent{IntentId: "review", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId: "child-review", CapabilityVersion: "v1", ParamsJson: []byte("{}")}
	goldenMust(p.t, orchestrator.BindIntent(intent, orchestrator.EffectTarget{Recipient: goldenUser, Resource: "claims"}))
	reply, err := p.svc.SubmitProposal(p.ctx, p.child, &v1.Proposal{ProposalId: "child-review", ExecId: "child",
		ExecEpoch: 1, ConsumedSeq: req.GetFactsThrough(), Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Intents: []*v1.EffectIntent{intent}, Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE}}, nil)
	goldenMust(p.t, err)
	p.checkBudget(3, 1)
	p.dispatchPlain(p.child, reply.GetEffectIdsByIntent()["review"], intent, nil)
	goldenMust(p.t, p.svc.Close(p.ctx, p.child, goldenUser, "completed"))
	goldenMust(p.t, p.stores.Queue.Remove(p.ctx, p.child))
}

func (p *plugpullRun) answer() {
	p.t.Helper()
	goldenMust(p.t, p.svc.OpenInteraction(p.ctx, p.sid, service.InteractionOpenRequest{
		EffectID: p.interaction, Version: 1, Kind: "claim-review", Deadline: p.clk.Now().Add(time.Minute),
		ResponderScope: []string{goldenUser}, PayloadRef: artifact.URI(p.summary.ID),
	}))
	_, err := p.svc.BuildDecideRequest(p.ctx, p.state(), plugpullExec)
	goldenError(p.t, err, service.ErrConflict)
	m := p.put("answer.json", `{"answer":"confirm"}`)
	replies := []service.InteractionResponse{
		{EffectID: p.interaction, Version: 1, Responder: goldenUser + "/mobile", ResponseID: "mobile"},
		{EffectID: p.interaction, Version: 1, Responder: goldenUser + "/desktop", ResponseID: "desktop"},
	}
	for i := range replies {
		replies[i].ResponseSHA256, replies[i].ResponseRef = m.SHA256, artifact.URI(m.ID)
	}
	type result struct {
		i   int
		err error
	}
	type deviceKey struct{}
	first := p.random.IntN(len(replies))
	txEntered, contenderAtTx := make(chan struct{}), make(chan struct{})
	var enteredOnce, contenderOnce sync.Once
	transaction := p.svc.ExecutionTransaction
	defer func() { p.svc.ExecutionTransaction = transaction }()
	p.svc.ExecutionTransaction = func(ctx context.Context, sid string, apply func(context.Context, service.ExecutionStores) error) error {
		i, competing := ctx.Value(deviceKey{}).(int)
		if !competing {
			return transaction(ctx, sid, apply)
		}
		if i == first {
			return transaction(ctx, sid, func(ctx context.Context, stores service.ExecutionStores) error {
				enteredOnce.Do(func() { close(txEntered) })
				if err := goldenWait(ctx, contenderAtTx); err != nil {
					return err
				}
				return apply(ctx, stores)
			})
		}
		if err := goldenWait(ctx, txEntered); err != nil {
			return err
		}
		contenderOnce.Do(func() { close(contenderAtTx) })
		return transaction(ctx, sid, apply)
	}
	done := make(chan result, 2)
	for i := range replies {
		go func() {
			ctx := context.WithValue(p.ctx, deviceKey{}, i)
			done <- result{i, p.svc.RespondInteraction(ctx, p.sid, replies[i])}
		}()
	}
	for range replies {
		r := <-done
		if r.err == nil {
			if p.winner != "" {
				p.t.Fatal("两台设备同时获胜")
			}
			p.winner = replies[r.i].ResponseID
			goldenMust(p.t, p.svc.RespondInteraction(p.ctx, p.sid, replies[r.i]))
		} else {
			goldenError(p.t, r.err, service.ErrConflict)
			p.hits["out_of_order_receipts_and_cancel"]++
		}
	}
	if p.winner != replies[first].ResponseID {
		p.t.Fatal("最先进入事务的设备应当胜出")
	}
}

func (p *plugpullRun) approve(id string, intent *v1.EffectIntent) (effect.ApprovalInput, effect.ApprovalProof) {
	p.t.Helper()
	rules, err := p.resolve(p.ctx, p.state(), intent)
	goldenMust(p.t, err)
	cmd := effect.ApprovalInput{ApprovalTarget: effect.ApprovalTarget{
		Key: effect.Key{SessionID: p.sid, EffectID: id}, Audience: goldenAdapter, Domain: goldenLine,
		CapabilityID: intent.GetCapabilityId(), CapabilityVersion: intent.GetCapabilityVersion(),
		Recipient: intent.GetRecipient(), Resource: intent.GetResource(), Approver: goldenApprover,
	}, RequiresPrepare: true, Prepared: rules.Prepared}
	bound, err := p.svc.EffectApproval.Bind(p.ctx, cmd)
	goldenMust(p.t, err)
	row, err := p.stores.Effects.Get(p.ctx, cmd.Key)
	goldenMust(p.t, err)
	if row.ParamsSHA256 != bound.ParamsSHA256 || row.ProjectionSHA256 != bound.ProjectionSHA256 ||
		!strings.Contains(string(cmd.Prepared.GetDisplayManifestJcs()), `"amount":"100.00"`) ||
		row.DispatchStage != effect.AwaitingApproval {
		p.t.Fatal("设备 B 展示未绑定不可变指令")
	}
	proof, err := p.svc.EffectApproval.Sign(p.ctx, p.svc.KernelKeys, cmd, time.Minute)
	goldenMust(p.t, err)
	return cmd, proof
}

type plugpullReceiver struct {
	mu                  sync.Mutex
	guard               adaptercore.ProofGuard
	proofs              map[string]effect.Evidence
	actions, deliveries map[string]int
	polls, cancels      int
}

func (r *plugpullReceiver) deliver(ctx context.Context, row effect.Effect, cmd effect.ApprovalInput, proof effect.ApprovalProof,
	spec *v1.AdapterCapabilitySpec) (*effect.Evidence, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deliveries[row.EffectID]++
	replay, err := r.guard.Authorize(ctx, &v1.DispatchRequest{EffectId: row.EffectID, CapabilityId: row.CapabilityID,
		CapabilityVersion: row.CapabilityVersion, ParamsSha256: row.ParamsSHA256, CapabilityProof: proof.Token,
		Deadline: timestamppb.New(row.ReconcileUntil)}, spec, cmd)
	if err != nil {
		return nil, err
	}
	ev, ok := r.proofs[row.EffectID]
	if replay {
		if !ok || ev.DispatchEpoch != row.DispatchEpoch {
			return nil, errors.New("重投未关联原接收方回执")
		}
		return &ev, nil
	}
	r.actions[row.EffectID]++
	ev = plugpullEvidence(row, "receiver-success", effect.Succeeded)
	r.proofs[row.EffectID] = ev
	return &ev, nil
}

func (p *plugpullRun) startTransfer() {
	p.t.Helper()
	p.dispatched, p.receive, p.received = make(chan struct{}), make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(p.ctx)
	p.stopWorker = cancel
	p.t.Cleanup(cancel)
	p.workerResult = make(chan error, 1)
	go func() {
		p.workerResult <- p.svc.DispatchEffect(ctx, p.sid, p.transfer, service.EffectDispatchAdapter{
			ID: p.transferCommand.Audience, Command: p.transferCommand,
			Dispatch: func(ctx context.Context, row effect.Effect, cmd effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
				close(p.dispatched)
				if err := goldenWait(ctx, p.receive); err != nil {
					return nil, err
				}
				_, err := p.receiver.deliver(ctx, row, cmd, proof, p.specFor("transfer"))
				if err != nil {
					return nil, err
				}
				close(p.received)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}, p.transferProof)
	}()
	goldenMust(p.t, goldenWait(p.ctx, p.dispatched))
	st := p.state()
	row, err := p.stores.Effects.Get(p.ctx, p.transferCommand.Key)
	goldenMust(p.t, err)
	if !st.DispatchedEffects[p.transfer] || row.DispatchStage != effect.DispatchStarted || row.ApprovalProofID != p.transferProof.ID ||
		p.receiver.actions[p.transfer] != 0 {
		p.t.Fatal("接收方执行前缺持久派发和批准记录")
	}
	p.hits["worker_gateway_adapter_kill"]++
}

func (p *plugpullRun) loseTransferReceipt() {
	p.t.Helper()
	early := p.receiver.proofs[p.transfer]
	early.DispatchEpoch++
	goldenError(p.t, p.svc.RecordEffectEvidence(p.ctx, early), effect.ErrInvalid)
	keyed := p.spec.GetIdempotencyMode() == v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	if !keyed {
		goldenMust(p.t, p.svc.CancelEffect(p.ctx, p.sid, p.transfer))
	}
	p.stopWorker()
	goldenError(p.t, <-p.workerResult, context.Canceled)
	p.hits["worker_gateway_adapter_kill"]++
	p.clk.Advance(5 * time.Second)
	if keyed {
		arrived := make(chan struct{})
		p.retryRelease = make(chan struct{})
		p.retryResult = make(chan error, 1)
		reconciler := p.reconciler(arrived, p.retryRelease)
		go func() { p.retryResult <- reconciler.Step(p.ctx, 1) }()
		goldenMust(p.t, goldenWait(p.ctx, arrived))
		goldenMust(p.t, p.svc.CancelEffect(p.ctx, p.sid, p.transfer))
	}
}

type plugpullRecovery struct {
	run              *plugpullRun
	arrived, release chan struct{}
	complete         func(context.Context, effect.Effect) (*effect.Evidence, error)
}

func (r plugpullRecovery) Dispatch(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if r.complete != nil {
		return r.complete(ctx, row)
	}
	close(r.arrived)
	if err := goldenWait(ctx, r.release); err != nil {
		return nil, err
	}
	p := r.run
	return p.receiver.deliver(ctx, row, p.transferCommand, p.transferProof, p.specFor("transfer"))
}

func (r plugpullRecovery) Reconcile(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	r.run.receiver.polls++
	ev := r.run.receiver.proofs[row.EffectID]
	return &ev, nil
}

func (r plugpullRecovery) Cancel(context.Context, effect.Effect) (*effect.Evidence, error) {
	r.run.receiver.cancels++
	return nil, nil
}

func (p *plugpullRun) reconciler(arrived, release chan struct{}) effect.Reconciler {
	return effect.Reconciler{Clock: p.clk, Effects: p.stores.Effects, Adapter: plugpullRecovery{run: p, arrived: arrived, release: release},
		SessionStatus: p.svc.EffectSessionStatus, Tracer: p.svc.Tracer,
		AuthorizeDispatch: func(ctx context.Context, row effect.Effect) (effect.VerifiedApproval, error) {
			if err := p.svc.AuthorizeEffectRetry(ctx, row.Key); err != nil {
				return effect.VerifiedApproval{}, err
			}
			return p.svc.EffectApproval.VerifyDispatch(ctx, p.svc.KernelKeys, p.transferProof.Token, p.transferCommand)
		}, RecordEvidence: p.svc.RecordEffectEvidence,
		OnOutcome: func(ctx context.Context, row effect.Effect, _ bool) {
			if row.OutcomeKnowledge == effect.Unknown {
				if err := p.svc.RecordEffectEvidence(ctx, plugpullEvidence(row, "unknown", effect.Unknown)); err != nil {
					p.t.Errorf("未知效果入账: %v", err)
				}
			}
		},
	}
}

func (p *plugpullRun) finishTransfer() {
	p.t.Helper()
	if p.retryRelease != nil {
		close(p.retryRelease)
		goldenMust(p.t, <-p.retryResult)
	} else {
		goldenMust(p.t, p.reconciler(nil, nil).Step(p.ctx, 1))
	}
	if p.spec.GetReconcileMode() == v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID {
		if p.receiver.polls != 1 || p.receiver.cancels != 1 {
			p.t.Fatal("查询型适配器未处理取消并独立查询回执")
		}
	}
	if p.spec.GetReconcileMode() == v1.ReconcileMode_RECONCILE_MODE_NONE &&
		p.spec.GetIdempotencyMode() == v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE {
		row, err := p.stores.Effects.Get(p.ctx, p.transferCommand.Key)
		goldenMust(p.t, err)
		if row.OutcomeKnowledge != effect.Unknown || p.receiver.deliveries[p.transfer] != 1 {
			p.t.Fatal("未知效果被重投或没有公开未知")
		}
		b, err := p.budget.GetReservation(p.ctx, usage.BudgetReservationKey{BudgetKey: p.budgetKey, EffectID: p.transfer, Dimension: "claims"})
		goldenMust(p.t, err)
		if b.State != usage.BudgetUnknownHeld {
			p.t.Fatalf("未知预算状态 %s", b.State)
		}
		p.checkBudget(3, 5)
	}
	p.hits["worker_gateway_adapter_kill"]++
}

func (p *plugpullRun) checkBudget(reserved, consumed int64) {
	p.t.Helper()
	b, err := p.budget.GetBudget(p.ctx, goldenLine, goldenUser, plugpullExec)
	goldenMust(p.t, err)
	if b.Reserved["claims"] != reserved || b.Consumed["claims"] != consumed || b.RootSessionID != p.sid {
		p.t.Fatalf("树预算: 预留 %d/%d，使用 %d/%d", b.Reserved["claims"], reserved, b.Consumed["claims"], consumed)
	}
}

type plugpullLocalHTTP struct{ handler http.Handler }

func (h plugpullLocalHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	h.handler.ServeHTTP(w, req)
	return w.Result(), nil
}

func (p *plugpullRun) legacy() {
	p.t.Helper()
	p.startExecution(p.sid, "legacy", "", "legacy/v1", 1)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /step", func(w http.ResponseWriter, r *http.Request) {
		var request map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request["run_id"] == nil && request["runId"] == nil {
			http.Error(w, "invalid v1 step", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	})
	httpClient := &http.Client{Transport: plugpullLocalHTTP{mux}}
	v1Client := &extloop.Client{Server: extloop.Server{URL: "http://legacy.invalid/step"}, HTTP: httpClient}
	var audit bridge.Audit
	legacy := bridge.Client{URL: "http://legacy.invalid", HTTP: httpClient,
		Profile: bridge.StandardProfile(bridge.TierStepCheckpoint), Legacy: v1Client.DecideWire,
		Audit: func(_ context.Context, seen bridge.Audit) { audit = seen }}
	neg, err := legacy.Negotiate(p.ctx)
	goldenMust(p.t, err)
	if neg.GetProtocolMajor() != 1 || neg.GetGuaranteeTier() != bridge.TierStepCheckpoint {
		p.t.Fatal("旧客户端未声明按步检查点保证")
	}
	req := p.req("legacy")
	proposal, err := legacy.HandleDecide(p.ctx, req)
	goldenMust(p.t, err)
	if !audit.UnmanagedSideEffectsPossible || audit.SessionID != p.sid ||
		proposal.GetOptionalMeta()[bridge.UnmanagedEffects] != "true" {
		p.t.Fatal("旧端未公开未托管副作用")
	}
	_, err = p.svc.SubmitProposal(p.ctx, p.sid, proposal, nil)
	goldenMust(p.t, err)
	p.hits["legacy_client_coexistence"]++
}

func (p *plugpullRun) revokeSource() {
	p.t.Helper()
	p.startExecution(p.sid, "source-probe", "", "probe/v1", 1)
	req := p.req("source-probe")
	_, err := p.svc.SubmitProposal(p.ctx, p.sid, &v1.Proposal{ProposalId: "probe", ExecId: req.GetExecId(),
		ExecEpoch: 1, ConsumedSeq: req.GetFactsThrough(), Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		NewExactSnapshotArtifactRef: artifact.URI(p.source.ID), BizStateVersion: "1",
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE}}, nil)
	goldenMust(p.t, err)
	_ = p.req("source-probe")
	revoked := make(chan error, 1)
	go func() {
		_, err := p.stores.Revocations.Revoke(p.ctx, p.revocation(2))
		revoked <- err
	}()
	goldenMust(p.t, <-revoked)
	_, err = p.svc.BuildDecideRequest(p.ctx, p.state(), "source-probe")
	goldenError(p.t, err, service.ErrSourceErased)
	if len(p.req(plugpullExec).GetValidSummaries()) != 0 {
		p.t.Fatal("撤回完成后仍召回过期摘要")
	}
	p.hits["concurrent_revoke_and_delete"]++
}

func (p *plugpullRun) revocation(epoch uint64) revocation.Record {
	now := p.clk.Now()
	return revocation.Record{Key: revocation.Key{BusinessLine: goldenLine, EndUser: goldenUser, Kind: "artifact", ID: p.source.ID},
		SessionID: p.sid, MinValidEpoch: epoch, RevokedAt: now, UpdatedAt: now, Reason: "source_removed"}
}

func (p *plugpullRun) checkTruth() {
	p.t.Helper()
	events, reduced := p.checkSessionTruth(p.sid)
	p.checkSessionTruth(p.child)
	if reduced.Executions[plugpullExec].Status != session.ExecutionDone {
		p.t.Fatal("根执行尚未结案")
	}
	p.managedMu.Lock()
	reads := p.managedReads
	p.managedMu.Unlock()
	if reads != 8 {
		p.t.Fatalf("受管读取次数 = %d，预期来源和模型结果各 4 次", reads)
	}
	var answers, answerReceipts, outputs int
	for _, e := range events {
		if v := e.GetInteractionResponded(); v != nil {
			answers++
			if v.GetResponseId() != p.winner || v.GetInteractionId() != p.interaction {
				p.t.Fatal("事件与独立设备获胜结果不一致")
			}
		}
		if v := e.GetEffectEvidenceRecorded(); v != nil {
			switch v.GetEffectId() {
			case p.interaction:
				answerReceipts++
				if v.GetFactId() != p.winner || v.GetReceiverReceiptId() != p.winner {
					p.t.Fatal("交互效果回执与胜出设备不一致")
				}
			case p.output:
				outputs++
			}
		}
	}
	if answers != 1 || answerReceipts != 1 || p.outputs != 1 || outputs != p.outputs {
		p.t.Fatalf("交互与输出计数: %d/%d/%d/%d", answers, answerReceipts, outputs, p.outputs)
	}
	deliveries := 1
	if p.spec.GetIdempotencyMode() == v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
		deliveries = 2
	}
	if len(p.receiver.actions) != 2 || p.receiver.actions[p.transfer] != 1 || p.receiver.actions[p.refund] != 1 ||
		p.receiver.deliveries[p.transfer] != deliveries || p.receiver.deliveries[p.refund] != 1 {
		p.t.Fatal("不可逆动作执行或重投计数不一致")
	}
	p.checkBudget(0, 10)
}

func (p *plugpullRun) checkSessionTruth(sid string) ([]*v1.Event, *session.State) {
	p.t.Helper()
	events, err := eventlog.ReadAll(p.ctx, p.stores.Log, sid, 0)
	goldenMust(p.t, err)
	reduced, err := session.Reduce(events)
	goldenMust(p.t, err)
	loaded, err := p.svc.Load(p.ctx, sid)
	goldenMust(p.t, err)
	// 两个 Session 都写入真实投影快照，清理阶段才能验证实体被移除。
	goldenMust(p.t, p.stores.Snapshots.Put(p.ctx, loaded.Snapshot()))
	snapshot, err := p.stores.Snapshots.Get(p.ctx, sid)
	goldenMust(p.t, err)
	restored, err := session.FromSnapshot(snapshot)
	goldenMust(p.t, err)
	if !proto.Equal(reduced.Snapshot(), restored.Snapshot()) {
		p.t.Fatalf("Session %s 的日志归约与持久快照终态不同", sid)
	}
	for id, track := range reduced.EffectStates {
		row, err := p.stores.Effects.Get(p.ctx, effect.Key{SessionID: sid, EffectID: id})
		goldenMust(p.t, err)
		wantOutcome := effect.OutcomeKnowledge(strings.ToLower(strings.TrimPrefix(track.OutcomeKnowledge.String(), "OUTCOME_KNOWLEDGE_")))
		wantCancel := effect.CancelDisposition(strings.ToLower(strings.TrimPrefix(track.CancelDisposition.String(), "CANCEL_DISPOSITION_")))
		if row.OutcomeKnowledge == effect.Pending || row.OutcomeKnowledge == effect.Unknown ||
			row.OutcomeKnowledge != wantOutcome || row.CancelDisposition != wantCancel ||
			(row.DispatchStage == effect.DispatchStarted) != reduced.DispatchedEffects[id] {
			p.t.Errorf("效果 %s 的终态与日志投影不一致: %s/%s/%s，预期 %s/%s，已派发=%t",
				id, row.OutcomeKnowledge, row.CancelDisposition, row.DispatchStage, wantOutcome, wantCancel, reduced.DispatchedEffects[id])
		}
	}
	return events, reduced
}

func (p *plugpullRun) cleanup() {
	p.t.Helper()
	goldenMust(p.t, p.svc.Close(p.ctx, p.sid, goldenUser, "completed"))
	goldenMust(p.t, p.svc.Delete(p.ctx, p.child, "end_user", ""))
	start, deleted, revoked := make(chan struct{}), make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		deleted <- p.svc.Delete(p.ctx, p.sid, "end_user", "")
	}()
	go func() {
		<-start
		_, err := p.stores.Revocations.Revoke(p.ctx, p.revocation(3))
		revoked <- err
	}()
	close(start)
	goldenMust(p.t, <-deleted)
	if err := <-revoked; err != nil && !errors.Is(err, revocation.ErrDeleted) {
		p.t.Fatal(err)
	}
	for _, artifactRow := range p.artifactRows {
		m, err := p.stores.ArtifactMeta.Get(p.ctx, p.sid, artifactRow.ID)
		goldenMust(p.t, err)
		if !m.Blocked() {
			p.t.Fatal("墓碑落盘后工件仍未封读")
		}
		_, err = p.core.Artifacts.Stat(p.ctx, p.sid, m.ID)
		goldenError(p.t, err, artifact.ErrNotFound)
	}
	j := p.core.Janitor("janitor", nil, nil, 0)
	for i := 0; i < 2; i++ {
		did, err := j.Step(p.ctx)
		goldenMust(p.t, err)
		if !did {
			p.t.Fatal("Janitor 未处理删除")
		}
	}
	checkAbsent := func(has bool, err error) {
		p.t.Helper()
		goldenMust(p.t, err)
		if has {
			p.t.Error("Janitor 删除后仍有持久残留")
		}
	}
	for _, sid := range []string{p.sid, p.child} {
		tomb, err := p.stores.Deletions.Get(p.ctx, sid)
		goldenMust(p.t, err)
		events, err := eventlog.ReadAll(p.ctx, p.stores.Log, sid, 0)
		goldenMust(p.t, err)
		artifacts, err := p.stores.ArtifactMeta.List(p.ctx, sid)
		goldenMust(p.t, err)
		snapshot, err := p.stores.Snapshots.Get(p.ctx, sid)
		goldenMust(p.t, err)
		if snapshot != nil {
			p.t.Errorf("Session %s 的投影快照未物理清除", sid)
		}
		if tomb.CompletedAt.IsZero() || len(events) != 0 || len(artifacts) != 0 {
			p.t.Fatalf("删除仍有日志=%d 或工件=%d", len(events), len(artifacts))
		}
		checkAbsent(p.stores.Effects.HasSession(p.ctx, sid))
		checkAbsent(p.stores.ProposalReceipts.HasSession(p.ctx, sid))
		checkAbsent(p.stores.Summaries.HasSession(p.ctx, sid))
		checkAbsent(p.stores.InputAcceptances.HasSession(p.ctx, sid))
		checkAbsent(p.stores.Revocations.HasSessionForEndUser(p.ctx, goldenUser, sid))
		checkAbsent(p.budget.HasSessionForEndUser(p.ctx, goldenUser, sid))
		checkAbsent(p.stores.Queue.(workqueue.Inspector).Contains(p.ctx, sid))
		checkAbsent(p.stores.JanitorQueue.(workqueue.Inspector).Contains(p.ctx, sid))
	}
	for _, m := range p.artifactRows {
		_, err := p.blobs.Get(p.ctx, m.ID)
		goldenError(p.t, err, artifact.ErrNotFound)
	}
	ev := p.receiver.proofs[p.transfer]
	ev.ReceiverReceiptID = "post-delete"
	goldenError(p.t, p.svc.RecordEffectEvidence(p.ctx, ev), session.ErrGone)
	checkAbsent(p.stores.Effects.HasSession(p.ctx, p.sid))
	rows, err := p.stores.Outbox.List(p.ctx, goldenLine)
	goldenMust(p.t, err)
	if len(rows) != 2 || rows[0].Kind != outbox.SessionDeleted || rows[1].Kind != outbox.SessionDeleted {
		p.t.Fatalf("Outbox 剩余 %d 条通知，期望两条删除通知", len(rows))
	}
	// 其他测试包的并发事务会压住集群级 xmin，检查点须在删除通知越过水位后再记。
	p.awaitHorizon()
	goldenMust(p.t, p.stores.Outbox.Maintain(p.ctx, p.clk, 10))
	p.clk.Advance(outbox.Retention - time.Second)
	goldenMust(p.t, p.stores.Outbox.Maintain(p.ctx, p.clk, 10))
	rows, err = p.stores.Outbox.List(p.ctx, goldenLine)
	goldenMust(p.t, err)
	if len(rows) != 2 {
		p.t.Fatal("删除通知在保留期内丢失")
	}
	p.clk.Advance(time.Second)
	goldenMust(p.t, p.stores.Outbox.Maintain(p.ctx, p.clk, 10))
	rows, err = p.stores.Outbox.List(p.ctx, goldenLine)
	goldenMust(p.t, err)
	if len(rows) != 0 {
		p.t.Fatal("删除通知超出保留期")
	}
	p.hits["concurrent_revoke_and_delete"]++
}

func TestP2RetirementGates(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			if backend == "postgres" {
				pgtest.DSN(t)
			}
			t.Parallel()
			clk := clock.NewFake(time.Date(2040, 6, 1, 0, 0, 0, 0, time.UTC))
			stores, _ := plugpullStores(t, backend, clk)
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "claim", Version: "1", Model: plugpullModel})
			goldenMust(t, err)
			models := model.NewGateway()
			models.Register("echo", echo.Provider{})
			core := app.NewCore(stores, app.Options{Clock: clk, IDs: ids.Sequential, Model: models, Agents: agents, LeaseTTL: time.Minute})
			t.Run("input_index", func(t *testing.T) { checkP2InputIndex(t, core) })
			t.Run("stdloop", func(t *testing.T) { checkP2Stdloop(t, core) })
		})
	}
}

func checkP2InputIndex(t *testing.T, core *app.Core) {
	t.Helper()
	ctx := t.Context()
	s := *core.Service
	sid, err := s.Create(ctx, service.CreateRequest{BusinessLine: goldenLine, EndUser: goldenUser, Agent: "claim"})
	goldenMust(t, err)
	first, err := s.SubmitWithID(ctx, sid, "first", model.TextBlocks("开始"))
	goldenMust(t, err)
	goldenMust(t, s.Interrupt(ctx, sid, first.RunID))
	next, err := s.SubmitWithID(ctx, sid, "second", model.TextBlocks("继续"))
	goldenMust(t, err)
	st, err := s.Load(ctx, sid)
	goldenMust(t, err)
	events := make([]*v1.Event, 4097)
	for i := range events {
		events[i] = &v1.Event{Payload: &v1.Event_Steered{Steered: &v1.Steered{RunId: next.RunID}}}
	}
	goldenMust(t, core.Store.Commit(ctx, st, events...))
	s.DisableInputBackfill = true
	status, err := s.InputStatus(ctx, sid, "first")
	goldenMust(t, err)
	if !status.Found || status.RunID != first.RunID || status.AsOfSeq != st.Seq || status.AcceptedSeq >= 4096 {
		t.Fatalf("长历史索引未返回原输入，接受序号=%d，日志头=%d", status.AcceptedSeq, status.AsOfSeq)
	}
	cold := s
	cold.InputAcceptances = inputindex.NewMem()
	_, err = cold.InputStatus(ctx, sid, "first")
	goldenError(t, err, service.ErrInputIndexNotReady)
	goldenMust(t, s.Close(ctx, sid, goldenUser, "completed"))
}

func checkP2Stdloop(t *testing.T, core *app.Core) {
	t.Helper()
	ctx := t.Context()
	for _, enabled := range []bool{true, false} {
		cfg := core.WorkerConfig("worker", workqueue.Pool{}, nil)
		if _, ok := cfg.ExecutionDecider.(stdloop.Loop); !ok || cfg.Loop != nil {
			t.Fatal("默认 Worker 装配没有使用 stdloop")
		}
		if !enabled {
			cfg.ExecutionDecider = nil
		}
		sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: goldenLine, EndUser: goldenUser, Agent: "claim"})
		goldenMust(t, err)
		_, err = core.Service.SubmitWithID(ctx, sid, "prompt", model.TextBlocks("worker"))
		goldenMust(t, err)
		worker := runtime.New(cfg)
		for range 20 {
			did, err := worker.Step(ctx)
			goldenMust(t, err)
			if !did {
				break
			}
		}
		events, err := eventlog.ReadAll(ctx, core.Stores.Log, sid, 0)
		goldenMust(t, err)
		var replied, failed bool
		for _, e := range events {
			if m := e.GetAssistantMessage(); m != nil {
				replied = model.Text(m.GetContent()) == "echo: worker"
			}
			if m := e.GetRunFailed(); m != nil {
				failed = strings.Contains(m.GetReason(), "execution decider is not configured")
			}
		}
		if replied != enabled || failed == enabled {
			t.Fatalf("stdloop enabled=%v reply=%v missing-decider=%v", enabled, replied, failed)
		}
		goldenMust(t, core.Service.Close(ctx, sid, goldenUser, "completed"))
	}
}

func TestPlugPull20StepCmdRole(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if errors.Is(err, os.ErrPermission) {
		t.Skip("沙箱禁止监听端口，宿主可覆测真实 -roles l1 启动")
	}
	t.Parallel()
	goldenMust(t, err)
	addr := ln.Addr().String()
	goldenMust(t, ln.Close())
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	dir := t.TempDir()
	binary, missing := filepath.Join(dir, "yanshi"), filepath.Join(dir, "missing")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/yanshi")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("构建 yanshi: %v\n%s", err, out)
	}
	cmd := exec.CommandContext(ctx, binary, "serve", "-roles", "l1", "-l1-addr", addr, "-agents", "",
		"-storage", "postgres", "-pg-dsn", "", "-shards", missing, "-mcp", missing,
		"-session-key-secret-file", missing, "-kernel-step-keys", missing, "-blob", "unavailable")
	cmd.Env = []string{}
	cmd.Stderr = os.Stderr
	goldenMust(t, cmd.Start())
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	base := "http://" + addr
	client := &http.Client{Transport: &http.Transport{}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, "GET", base+"/readyz", nil)
		goldenMust(t, err)
		if resp, err := client.Do(req); err == nil {
			goldenMust(t, resp.Body.Close())
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	remote := bridge.Client{URL: base, HTTP: client, Profile: bridge.StandardProfile(bridge.TierL0Mediated),
		NegotiatePath: "/v1/l1/negotiate", DecidePath: "/v1/l1/decide"}
	out, err := remote.Negotiate(ctx)
	goldenMust(t, err)
	if out.GetGuaranteeTier() != bridge.TierL0Mediated {
		t.Fatal("命令行 L1 协商降级")
	}
	req := &v1.DecideRequest{SessionId: "session", ExecId: "exec", BizVersion: "1", ExecEpoch: 1,
		OptionalMeta: map[string]string{"entry": "unknown"}}
	_, err = remote.HandleDecide(ctx, req)
	var status *orchestrator.StatusError
	if !errors.As(err, &status) || status.Status != http.StatusUnprocessableEntity {
		t.Fatalf("命令行 L1 接受未知入口: %v", err)
	}
}
