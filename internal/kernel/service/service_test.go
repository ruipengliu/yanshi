package service_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// TestInvalidSwitchesAreRejected：TargetSwitched 必须携带目标 target_id。
func TestInvalidSwitchesAreRejected(t *testing.T) {
	created := &v2.Event{
		SessionId: "ses_v1_000_000_s", Seq: 1,
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
			BusinessLine: "bl", EndUser: "u", Target: &v2.TargetRef{TargetId: "a", Version: "1"},
		}},
	}
	empty := &v2.Event{
		SessionId: "ses_v1_000_000_s", Seq: 2,
		Payload: &v2.Event_TargetSwitched{TargetSwitched: &v2.TargetSwitched{
			From: &v2.TargetRef{TargetId: "a", Version: "1"},
			To:   &v2.TargetRef{},
		}},
	}
	if _, err := session.Reduce([]*v2.Event{created, empty}); err == nil {
		t.Fatal("TargetSwitched with empty target_id accepted")
	}
}

type failingModerator struct{}

func (failingModerator) Check(context.Context, moderation.Request) (moderation.Verdict, error) {
	return moderation.Verdict{}, errors.New("timeout")
}

// TestInputModeration：违规输入（新 Execution 与插话）被拒绝且不写入日志；内容安全服务不可用时不放行。
func TestInputModeration(t *testing.T) {
	ctx := context.Background()
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a"), Moderator: moderation.Mock{}}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	head := func() uint64 { st, _ := svc.Load(ctx, sid); return st.Seq }
	before := head()
	if _, err := svc.Submit(ctx, sid, model.TextBlocks("帮我写【违规测试】")); !errors.Is(err, moderation.ErrRejected) {
		t.Fatalf("blocked input accepted: %v", err)
	}
	if head() != before {
		t.Fatal("blocked input was written to the log")
	}
	if _, err := svc.Submit(ctx, sid, model.TextBlocks("你好")); err != nil {
		t.Fatal(err)
	}
	// 插话同样检查。
	before = head()
	if _, err := svc.Submit(ctx, sid, model.TextBlocks("[moderation-test]")); !errors.Is(err, moderation.ErrRejected) || head() != before {
		t.Fatalf("blocked steer: %v", err)
	}
	svc.Moderator = failingModerator{}
	if _, err := svc.Submit(ctx, sid, model.TextBlocks("你好")); !errors.Is(err, moderation.ErrUnavailable) || head() != before {
		t.Fatalf("input passed while moderation was unavailable: %v", err)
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
		ResolveEffect: func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
			return service.EffectPolicy{
				AdapterID: "adapter", RequiredParams: []string{"message"}, ReconcileUntil: clk.Now().Add(time.Hour),
				Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"},
			}, nil
		},
	})
	svc := core.Service
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Submit(ctx, sid, model.TextBlocks("写文件"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := svc.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
		ExecId: res.ExecID, ExecEpoch: 1, BizVersion: "v1",
	}}}); err != nil {
		t.Fatal(err)
	}
	params := []byte(`{"message":"ok"}`)
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := svc.SubmitProposal(ctx, sid, &v2.Proposal{
		ProposalId: "p1", ExecId: res.ExecID, ExecEpoch: 1, ConsumedSeq: st.Seq,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: []string{"send"}},
		Intents: []*v2.EffectIntent{{
			IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "v1",
			Recipient: "recipient", Resource: "resource", ParamsJson: params,
			SafetyProjection: &v2.SafetyProjection{Recipient: "recipient", PayloadSha256: hash, Texts: []string{"ok"}},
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

// TestUIContextLimits：每条输入至多一个界面上下文，字段不超过上限，且须伴随用户的话；违规的界面内容同样被拒绝。
func TestUIContextLimits(t *testing.T) {
	ctx := context.Background()
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a"), Moderator: moderation.Mock{}}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	ui := func(u *v2.UIContext) *v2.ContentBlock {
		return &v2.ContentBlock{Kind: &v2.ContentBlock_UiContext{UiContext: u}}
	}
	text := model.TextBlocks("这个是什么？")
	for name, c := range map[string]struct {
		input []*v2.ContentBlock
		want  error
	}{
		"only ui context": {[]*v2.ContentBlock{ui(&v2.UIContext{Screen: "s"})}, service.ErrInvalid},
		"two":             {append([]*v2.ContentBlock{ui(&v2.UIContext{}), ui(&v2.UIContext{})}, text...), service.ErrInvalid},
		"content too long": {append([]*v2.ContentBlock{ui(&v2.UIContext{Content: strings.Repeat("长", service.MaxUIContextContent+1)})}, text...),
			service.ErrInvalid},
		"blocked content": {append([]*v2.ContentBlock{ui(&v2.UIContext{Content: "【违规测试】"})}, text...), moderation.ErrRejected},
	} {
		if _, err := svc.Submit(ctx, sid, c.input); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	ok := append([]*v2.ContentBlock{ui(&v2.UIContext{Screen: "订单详情", Content: strings.Repeat("长", service.MaxUIContextContent)})}, text...)
	if _, err := svc.Submit(ctx, sid, ok); err != nil {
		t.Fatal(err)
	}
}

// TestSubmitWithIDIsIdempotent：同一输入 ID 的重复提交返回首次的结果，不再写入；投影移出旧输入后仍返回原回执。
func TestSubmitWithIDIsIdempotent(t *testing.T) {
	ctx := context.Background()
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a")}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	head := func() uint64 { st, _ := svc.Load(ctx, sid); return st.Seq }
	submit := func(id, text string) *service.SubmitResult {
		t.Helper()
		res, err := svc.SubmitWithID(ctx, sid, id, model.TextBlocks(text))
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

func text(s string) []*v2.ContentBlock { return model.TextBlocks(s) }
