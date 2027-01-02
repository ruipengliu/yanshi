package service_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

// TestInvalidSwitchesAreRejected：TargetSwitched 必须携带目标 target_id。
func TestInvalidSwitchesAreRejected(t *testing.T) {
	created := &v1.Event{
		SessionId: "ses_v1_000_000_s", Seq: 1,
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "a", Version: "1"},
		}},
	}
	empty := &v1.Event{
		SessionId: "ses_v1_000_000_s", Seq: 2,
		Payload: &v1.Event_TargetSwitched{TargetSwitched: &v1.TargetSwitched{
			From: &v1.TargetRef{TargetId: "a", Version: "1"},
			To:   &v1.TargetRef{},
		}},
	}
	if _, err := session.Reduce([]*v1.Event{created, empty}); err == nil {
		t.Fatal("TargetSwitched with empty target_id accepted")
	}
}

type failingInputPolicy struct{}

func (failingInputPolicy) Evaluate(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error) {
	return spipolicy.Decision{}, errors.New("timeout")
}

// TestInputPolicy：被外部策略拒绝的输入（新 Execution 与插话）不写入日志；策略服务不可用时不放行。
func TestInputPolicy(t *testing.T) {
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	store := &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("id"), Clock: clock.Real{}}
	allow := false
	svc := &service.Service{
		Store:   store,
		Targets: serviceTargets(t, "a"),
		AuthorityDependencies: service.AuthorityDependencies{Policy: &policy.Evaluator{External: preparePolicy(func(spipolicy.Request) spipolicy.Decision {
			return spipolicy.Decision{Allow: allow}
		})}},
	}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	head := func() uint64 { st, _ := svc.Load(ctx, sid); return st.Seq }
	before := head()
	if _, err := svc.Submit(ctx, sid, testTextBlocks("被拒绝")); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("blocked input accepted: %v", err)
	}
	if head() != before {
		t.Fatal("blocked input was written to the log")
	}
	allow = true
	if _, err := svc.Submit(ctx, sid, testTextBlocks("你好")); err != nil {
		t.Fatal(err)
	}
	// 插话同样检查。
	allow = false
	before = head()
	if _, err := svc.Submit(ctx, sid, testTextBlocks("插话")); !errors.Is(err, policy.ErrDenied) || head() != before {
		t.Fatalf("blocked steer: %v", err)
	}
	svc.Policy.External = failingInputPolicy{}
	if _, err := svc.Submit(ctx, sid, testTextBlocks("你好")); !errors.Is(err, policy.ErrCheckUnavailable) || head() != before {
		t.Fatalf("input passed while policy was unavailable: %v", err)
	}
}

// TestDecideAfterRunEnded：重复的审批决定在 Execution 结束后同样返回 conflict；从未请求过审批的效果也返回 conflict。
func TestDecideAfterRunEnded(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.GenerateKey(auth.PurposeApprovalProof, "bl", "approval"); err != nil {
		t.Fatal(err)
	}
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "a", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	core := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:   clk,
		Targets: reg,
		Security: wiring.SecurityOptions{
			KernelKeys:     keys,
			EffectApproval: effect.Approval{Clock: clk, IDs: ids.Sequential("ap")},
		},
		ResolveEffect: func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
			return service.EffectPolicy{
				AdapterID: "adapter", RequiredParams: []string{"message"}, ReconcileUntil: clk.Now().Add(time.Hour),
				Capability: &v1.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"},
			}, nil
		},
	})
	svc := core.Service
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Submit(ctx, sid, testTextBlocks("写文件"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := svc.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
		ExecId: res.ExecID, ExecEpoch: 1, BizVersion: "v1",
	}}}); err != nil {
		t.Fatal(err)
	}
	params := []byte(`{"message":"ok"}`)
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := svc.SubmitProposal(ctx, sid, &v1.Proposal{
		ProposalId: "p1", ExecId: res.ExecID, ExecEpoch: 1, ConsumedSeq: st.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: []string{"send"}},
		Intents: []*v1.EffectIntent{{
			IntentId: "send", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "v1",
			Recipient: "recipient", Resource: "resource", ParamsJson: params,
			SafetyProjection: &v1.SafetyProjection{Recipient: "recipient", PayloadSha256: hash, Texts: []string{"ok"}},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	effID := reply.GetEffectIdsByIntent()["send"]
	if err := svc.Decide(ctx, sid, effID, false, "u"); err != nil {
		t.Fatal(err)
	}
	if err := svc.Decide(ctx, sid, effID, true, "u"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("second decision while the exec is active: %v", err)
	}
	if err := svc.Interrupt(ctx, sid, res.ExecID); err != nil {
		t.Fatal(err)
	}
	if err := svc.Decide(ctx, sid, effID, true, "u"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("second decision after the exec ended: %v", err)
	}
	if err := svc.Decide(ctx, sid, "eff_unknown", true, "u"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("decision on an unknown effect: %v", err)
	}
}

// TestStructuredContextLimits：每条输入至多一个结构化上下文，字段不超过上限，且须伴随用户的话。
func TestStructuredContextLimits(t *testing.T) {
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	store := &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a")}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	sc := func(c *v1.StructuredContext) *v1.ContentBlock {
		return &v1.ContentBlock{Kind: &v1.ContentBlock_Context{Context: c}}
	}
	text := testTextBlocks("这个是什么？")
	for name, c := range map[string]struct {
		input []*v1.ContentBlock
		want  error
	}{
		"only context": {[]*v1.ContentBlock{sc(&v1.StructuredContext{SchemaUri: "yanshi://ui/v1", Data: []byte(`{}`)})}, service.ErrInvalid},
		"two":          {append([]*v1.ContentBlock{sc(&v1.StructuredContext{}), sc(&v1.StructuredContext{})}, text...), service.ErrInvalid},
		"too large":    {append([]*v1.ContentBlock{sc(&v1.StructuredContext{Data: bytes.Repeat([]byte("a"), service.MaxStructuredContextBytes+1)})}, text...), service.ErrInvalid},
	} {
		if _, err := svc.Submit(ctx, sid, c.input); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	ok := append([]*v1.ContentBlock{sc(&v1.StructuredContext{SchemaUri: "yanshi://ui/v1", MediaType: "application/json", Data: bytes.Repeat([]byte("a"), service.MaxStructuredContextBytes)})}, text...)
	if _, err := svc.Submit(ctx, sid, ok); err != nil {
		t.Fatal(err)
	}
}

// TestSubmitWithIDIsIdempotent：同一输入 ID 的重复提交返回首次的结果，不再写入；投影移出旧输入后仍返回原回执。
func TestSubmitWithIDIsIdempotent(t *testing.T) {
	ctx := context.Background()
	cores := memstore.New(memstore.Options{}).CoreStores()
	store := &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, InputAcceptances: cores.InputIndex, Interactions: cores.Interactions, Targets: serviceTargets(t, "a")}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	head := func() uint64 { st, _ := svc.Load(ctx, sid); return st.Seq }
	submit := func(id, text string) *service.SubmitResult {
		t.Helper()
		res, err := svc.SubmitWithID(ctx, sid, id, testTextBlocks(text))
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	first := submit("in-1", "你好")
	before := head()
	again := submit("in-1", "你好")
	if !again.Duplicate || again.ExecID != first.ExecID || again.Steered || head() != before {
		t.Fatalf("retry of a new exec: %+v (first %+v), log %d→%d", again, first, before, head())
	}
	steer := submit("in-2", "补充一句")
	if !steer.Steered || steer.Duplicate {
		t.Fatalf("steer: %+v", steer)
	}
	if again := submit("in-2", "补充一句"); !again.Duplicate || !again.Steered || again.ExecID != first.ExecID {
		t.Fatalf("retry of a steer: %+v", again)
	}
	// 没有 ID 的提交不去重。
	before = head()
	submit("", "x")
	submit("", "x")
	if head() != before+2 {
		t.Fatal("inputs without an id were deduplicated")
	}
	// 用后续输入挤出投影的近期记录。
	for i := range session.MaxRecentInputs {
		submit(fmt.Sprintf("fill-%d", i), "x")
	}
	before = head()
	if res := submit("in-1", "你好"); !res.Duplicate || res.ExecID != first.ExecID || res.Steered || head() != before {
		t.Fatalf("retry outside projection window: %+v, seq %d → %d", res, before, head())
	}
	if _, err := svc.SubmitWithID(ctx, sid, strings.Repeat("x", service.MaxInputIDLen+1), text("x")); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("overlong input id: %v", err)
	}
}

func text(s string) []*v1.ContentBlock { return testTextBlocks(s) }
