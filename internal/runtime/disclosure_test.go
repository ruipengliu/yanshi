package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type memoryDisclosureModel struct {
	firstCalls []*v1.ToolCall
	inputs     []*model.Request
}

func (m *memoryDisclosureModel) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	m.inputs = append(m.inputs, req)
	if len(m.firstCalls) != 0 && len(m.inputs) == 1 {
		return &model.Response{ToolCalls: m.firstCalls}, nil
	}
	return &model.Response{Content: model.TextBlocks("已回复")}, nil
}

func runWithMemoryDisclosure(t *testing.T, core *app.Core, worker *runtime.Worker, sid string, input ...*v1.ContentBlock) *session.State {
	t.Helper()
	ctx := t.Context()
	if len(input) == 0 {
		input = model.TextBlocks("请根据已知信息回答")
	}
	run, err := core.Service.Submit(ctx, sid, input)
	if err != nil {
		t.Fatal(err)
	}
	for range 30 {
		if _, err := worker.Step(ctx); err != nil {
			t.Fatal(err)
		}
		st, err := core.Service.Load(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		if summary, ok := st.RunSummary(run.RunID); ok && summary.Status.Terminal() {
			if summary.Status != session.RunCompleted {
				t.Fatalf("Run %s outcome: %v", run.RunID, summary.Status)
			}
			return st
		}
	}
	t.Fatal("Run did not complete")
	return nil
}

func TestGrantedMemoryAllowsLocalRepliesAcrossRuns(t *testing.T) {
	for _, category := range []memory.Category{memory.Preference, memory.Health} {
		for _, search := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/search=%t", category, search), func(t *testing.T) {
				ctx := t.Context()
				clk := clock.NewFake(time.Unix(100, 0))
				stores := app.Memory(clk)
				def := &agentdef.Def{Name: "a", Version: "1", Model: "memorytest/any"}
				if search {
					def.Capabilities = []string{"memory_search"}
				} else {
					def.Memory.Recall = 2
				}
				agents, err := agentdef.NewRegistry(def)
				if err != nil {
					t.Fatal(err)
				}
				modeler := &memoryDisclosureModel{}
				if search {
					modeler.firstCalls = []*v1.ToolCall{{Capability: "memory_search", ArgumentsJson: `{"query":""}`}}
				}
				core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: modeler,
					HealthAllowed: func(bl string) bool { return bl == "origin" }})
				content := "用户喜欢高山茶"
				if category == memory.Health {
					content = "用户对花生过敏"
					if err := stores.Consents.Put(ctx, "origin", "u", consent.Health, clk.Now()); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := core.Memory.Save(ctx, memory.SaveRequest{BusinessLine: "origin", EndUser: "u", Category: category, Content: content}); err != nil {
					t.Fatal(err)
				}
				grant, err := core.Memory.CreateGrant(ctx, "u", "origin", "reader", []memory.Category{category}, clk.Now().Add(time.Hour))
				if err != nil {
					t.Fatal(err)
				}
				sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "reader", EndUser: "u", Agent: "a"})
				if err != nil {
					t.Fatal(err)
				}
				worker := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
				var st *session.State
				for range 3 {
					before := len(modeler.inputs)
					st = runWithMemoryDisclosure(t, core, worker, sid)
					if len(modeler.inputs) == before || !slices.ContainsFunc(modeler.inputs[len(modeler.inputs)-1].Messages, func(msg model.Message) bool {
						return strings.Contains(model.Text(msg.Content), content)
					}) {
						t.Fatal("reply model did not see the granted memory")
					}
				}
				req := st.DisclosureRequest(policy.ExitInteractionCard, "u")
				req.Local = true
				if got, err := core.Service.Policy.AuthorizeDisclosure(ctx, req); err != nil || got.Decision != policy.Allow {
					t.Fatalf("local interaction: %+v, %v", got, err)
				}
				if err := core.Memory.RevokeGrant(ctx, "u", "origin", grant.ID); err != nil {
					t.Fatal(err)
				}
				if _, err := core.Service.Policy.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
					t.Fatalf("allowed stale Grant: %v", err)
				}
			})
		}
	}
}

func TestDisclosureHealthConfigurationAndSyntheticConsent(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	stores := app.Memory(clk)
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "memorytest/any", Memory: agentdef.MemoryConfig{Recall: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.Consents.Put(ctx, "disabled", "u", consent.Health, clk.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Revocations.Revoke(ctx, revocation.Record{
		Key:           revocation.Key{BusinessLine: "dev", EndUser: "u", Kind: "consent", ID: string(consent.Health)},
		MinValidEpoch: math.MaxInt64, RevokedAt: clk.Now(), UpdatedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	modeler := &memoryDisclosureModel{}
	core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: modeler, HealthEveryone: true,
		HealthAllowed: func(bl string) bool { return bl == "dev" }})
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "disabled", EndUser: "u", Destination: "u",
		TaintContext: policy.TaintContext{Labels: []string{"consent:health"}}}
	if _, err := core.Service.Policy.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("disabled health with a stored consent: %v", err)
	}
	saved, err := core.Memory.Save(ctx, memory.SaveRequest{BusinessLine: "dev", EndUser: "u", Category: memory.Health, Content: "用户对花生过敏"})
	if err != nil {
		t.Fatal(err)
	}
	if hits, err := core.Memory.Search(ctx, "u", "dev", "", 1); err != nil || len(hits) != 1 || hits[0].ID != saved.ID {
		t.Fatalf("synthetic consent read: %v, %v", hits, err)
	}
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "dev", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	st := runWithMemoryDisclosure(t, core, runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil)), sid)
	last := st.Runs[len(st.Runs)-1]
	if len(last.Recall) != 1 || last.Recall[0].GetId() != saved.ID {
		t.Fatalf("synthetic consent recall: %v", last.Recall)
	}
}

type tightenMemoryWorkerOnly struct{}

func (tightenMemoryWorkerOnly) TightenDisclosure(_ context.Context, req policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	if req.Capability.GetCapabilityId() == "memory_save" {
		return policy.DisclosureDecision{Labels: []string{"sensitivity:private"}}, nil
	}
	return policy.DisclosureDecision{}, nil
}

func TestWorkerPassesDisclosureTighteningToMemory(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "memorytest/any", Capabilities: []string{"memory_save"}})
	if err != nil {
		t.Fatal(err)
	}
	modeler := &memoryDisclosureModel{firstCalls: []*v1.ToolCall{{Capability: "memory_save",
		ArgumentsJson: `{"category":"preference","content":"喜欢读小说"}`}}}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Agents: agents, Model: modeler,
		DisclosureHooks: []policy.RiskHook{tightenMemoryWorkerOnly{}}})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	st := runWithMemoryDisclosure(t, core, runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil)), sid)
	if !slices.ContainsFunc(st.History, func(e *v1.Event) bool { return e.GetToolResult().GetIsError() }) {
		t.Fatal("worker-only label did not reach the memory write gate")
	}
	if hits, err := core.Memory.Search(ctx, "u", "bl", "", 1); err != nil || len(hits) != 0 {
		t.Fatalf("memory write crossed a tighter decision: %v, %v", hits, err)
	}
}

type scriptedSequenceModel struct {
	steps  [][]model.Delta
	resps  []*model.Response
	called int
}

func (m *scriptedSequenceModel) Generate(_ context.Context, _ *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	i := m.called
	m.called++
	if i < len(m.steps) && onDelta != nil {
		for _, d := range m.steps[i] {
			onDelta(d)
		}
	}
	if i < len(m.resps) {
		return m.resps[i], nil
	}
	return &model.Response{Content: model.TextBlocks("done")}, nil
}

type recordedLive struct {
	deltas []live.Delta
}

func (r *recordedLive) Publish(d live.Delta) {
	r.deltas = append(r.deltas, d)
}

func (*recordedLive) Subscribe(string) (<-chan live.Delta, func()) {
	ch := make(chan live.Delta)
	close(ch)
	return ch, func() {}
}

type mcpWriteSource struct{}

func (mcpWriteSource) Tools(context.Context, string, []string) ([]capability.Tool, error) {
	read := capability.Func{
		S: capability.Spec{Name: "mcp_srv__read", ReadOnly: true, Risk: v1.Risk_RISK_LOW},
		Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
			return model.TextBlocks("ext-data"), nil
		},
	}
	write := capability.Func{
		S: capability.Spec{Name: "mcp_srv__write", Risk: v1.Risk_RISK_LOW},
		Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
			return model.TextBlocks("mcp"), nil
		},
	}
	return []capability.Tool{{Spec: read.Spec(), Local: read}, {Spec: write.Spec(), Local: write}}, nil
}

func TestUntrustedHistoryPreservesLowRiskCallsAndStreaming(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(200, 0))
	stores := app.Memory(clk)
	localCaps := []capability.Capability{
		capability.Func{S: capability.Spec{Name: "low_exec", Risk: v1.Risk_RISK_LOW},
			Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
				return model.TextBlocks("ok"), nil
			}},
	}
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "a", Version: "1", Model: "seq/any", Capabilities: []string{"low_exec", "mcp:srv/*"},
	})
	if err != nil {
		t.Fatal(err)
	}
	mdl := &scriptedSequenceModel{
		resps: []*model.Response{
			{ToolCalls: []*v1.ToolCall{{Capability: "mcp_srv__read", ArgumentsJson: "{}"}}},
			{Content: model.TextBlocks("ok-1")},
			{ToolCalls: []*v1.ToolCall{{Capability: "low_exec", ArgumentsJson: "{}"}}},
			{Content: model.TextBlocks("streamed answer")},
			{ToolCalls: []*v1.ToolCall{{Capability: "mcp_srv__write", ArgumentsJson: "{}"}}},
		},
		steps: [][]model.Delta{nil, nil, nil, {{Text: "chunk-1"}, {Text: "chunk-2"}}},
	}
	core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: mdl, Local: localCaps, MCP: mcpWriteSource{}})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recordedLive{}
	cfg := core.WorkerConfig("worker", workqueue.Pool{}, nil)
	cfg.Live = rec
	worker := runtime.New(cfg)

	// Run 1：先经过路由只读 MCP 调用 mcp_srv__read，使 History 真实带入 External 来源与 taint:untrusted_external。
	st1 := runWithMemoryDisclosure(t, core, worker, sid)
	if !st1.SessionTaintContext().Untrusted() {
		t.Fatalf("expected untrusted taint after mcp_srv__read, got %+v", st1.SessionTaintContext())
	}
	rec.deltas = nil

	// Run 2：再次调用 RISK_LOW 的非 MCP 工具不应被误判挂起审批，且最后文本流增量不应被静默吞掉。
	st := runWithMemoryDisclosure(t, core, worker, sid)
	var chunks []string
	for _, d := range rec.deltas {
		if d.Text != "" {
			chunks = append(chunks, d.Text)
		}
	}
	if !slices.Equal(chunks, []string{"chunk-1", "chunk-2"}) {
		t.Fatalf("streaming deltas after untrusted history = %v, want [chunk-1 chunk-2]", chunks)
	}

	// Run 3：同一污点历史下调用非只读 MCP 工具仍必须触发审批挂起（不放宽 ADR-0017）。
	run3, err := core.Service.Submit(ctx, sid, model.TextBlocks("call mcp"))
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, err := worker.Step(ctx); err != nil {
			t.Fatal(err)
		}
		if cur, err := core.Service.Load(ctx, sid); err == nil {
			if r := cur.Run(run3.RunID); r != nil && r.Status == session.RunSuspended && len(r.Calls) > 0 && r.Calls[0].AwaitingApproval() {
				return
			}
		}
	}
	t.Fatalf("non-readonly MCP call did not suspend for approval after untrusted history (runs=%d)", len(st.Runs))
}

func TestSensitiveLabelsStillBufferStreamingDeltas(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(300, 0))
	stores := app.Memory(clk)
	if err := stores.Consents.Put(ctx, "origin", "u", consent.Health, clk.Now()); err != nil {
		t.Fatal(err)
	}
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "a", Version: "1", Model: "seq/any", Memory: agentdef.MemoryConfig{Recall: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	mdl := &scriptedSequenceModel{
		resps: []*model.Response{{Content: model.TextBlocks("已回复")}},
		steps: [][]model.Delta{{{Text: "should-buffer"}}},
	}
	core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: mdl,
		HealthAllowed: func(bl string) bool { return bl == "origin" }})
	if _, err := core.Memory.Save(ctx, memory.SaveRequest{BusinessLine: "origin", EndUser: "u", Category: memory.Health, Content: "用户对花生过敏"}); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Memory.CreateGrant(ctx, "u", "origin", "reader", []memory.Category{memory.Health}, clk.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "reader", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recordedLive{}
	cfg := core.WorkerConfig("w", workqueue.Pool{}, nil)
	cfg.Live = rec
	runWithMemoryDisclosure(t, core, runtime.New(cfg), sid)
	for _, d := range rec.deltas {
		if d.Text != "" {
			t.Fatalf("sensitive health/cross-bl delta leaked before completion: %+v", d)
		}
	}
}

type tightenReplyHook struct {
	onlyAfterFirst bool
	calls          int
}

func (h *tightenReplyHook) TightenDisclosure(_ context.Context, req policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	if req.Exit != policy.ExitReplyArtifact {
		return policy.DisclosureDecision{}, nil
	}
	if h.onlyAfterFirst && !req.Untrusted() {
		return policy.DisclosureDecision{}, nil
	}
	h.calls++
	if h.onlyAfterFirst && h.calls == 1 {
		return policy.DisclosureDecision{}, nil
	}
	return policy.DisclosureDecision{Labels: []string{"sensitivity:private"}}, nil
}

func TestRiskHookReplyLabelsStillBufferStreaming(t *testing.T) {
	for _, midStream := range []bool{false, true} {
		name := "precheck"
		if midStream {
			name = "midstream_on_delta"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(400, 0))
			stores := app.Memory(clk)
			agents, err := agentdef.NewRegistry(&agentdef.Def{
				Name: "a", Version: "1", Model: "seq/any", Capabilities: []string{"mcp:srv/*"},
			})
			if err != nil {
				t.Fatal(err)
			}
			mdl := &scriptedSequenceModel{
				resps: []*model.Response{
					{ToolCalls: []*v1.ToolCall{{Capability: "mcp_srv__read", ArgumentsJson: "{}"}}},
					{Content: model.TextBlocks("final")},
				},
				steps: [][]model.Delta{nil, {{Text: "secret-1"}, {Text: "secret-2"}}},
			}
			if !midStream {
				mdl.resps = []*model.Response{{Content: model.TextBlocks("final")}}
				mdl.steps = [][]model.Delta{{{Text: "secret-1"}, {Text: "secret-2"}}}
			}
			hook := &tightenReplyHook{onlyAfterFirst: midStream}
			core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: mdl, MCP: mcpWriteSource{},
				DisclosureHooks: []policy.RiskHook{hook}})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
			if err != nil {
				t.Fatal(err)
			}
			rec := &recordedLive{}
			cfg := core.WorkerConfig("w", workqueue.Pool{}, nil)
			cfg.Live = rec
			runWithMemoryDisclosure(t, core, runtime.New(cfg), sid)
			if midStream && hook.calls < 3 {
				t.Fatalf("midstream hook calls = %d, want >= 3 (precheck + onDelta + commit)", hook.calls)
			}
			for _, d := range rec.deltas {
				if d.Text != "" {
					t.Fatalf("risk-hook tightened reply leaked streaming delta: %+v", d)
				}
			}
		})
	}
}

func TestMemorySaveReceiptDoesNotTaintLaterCalls(t *testing.T) {
	const health = "我母亲有高血压，长期服用降压药。"
	const plan = "我每个周末回家看望她。"
	for _, tainted := range []bool{false, true} {
		t.Run(fmt.Sprintf("external=%t", tainted), func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := app.Memory(clk)
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "memorytest/any",
				Capabilities: []string{"memory_save", "clock_now"}, Memory: agentdef.MemoryConfig{Recall: 2}})
			if err != nil {
				t.Fatal(err)
			}
			modeler := &memoryDisclosureModel{firstCalls: []*v1.ToolCall{
				{Capability: "memory_save", ArgumentsJson: fmt.Sprintf(`{"category":"health","content":%q}`, health)},
				{Capability: "memory_save", ArgumentsJson: fmt.Sprintf(`{"category":"plan","content":%q}`, plan)},
				{Capability: "clock_now", ArgumentsJson: "{}"},
			}}
			if err := stores.Consents.Put(ctx, "bl", "u", consent.Health, clk.Now()); err != nil {
				t.Fatal(err)
			}
			core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: modeler, HealthAllowed: func(bl string) bool { return bl == "bl" }})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
			if err != nil {
				t.Fatal(err)
			}
			input := append(model.TextBlocks(health), model.TextBlocks(plan)...)
			if tainted {
				input = append(input, &v1.ContentBlock{Kind: &v1.ContentBlock_UiContext{UiContext: &v1.UIContext{Content: "外部页面"}}})
			}
			worker := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
			st := runWithMemoryDisclosure(t, core, worker, sid, input...)
			calls := st.Runs[len(st.Runs)-1].Calls
			if len(calls) != 3 {
				t.Fatalf("got %d calls, want 3", len(calls))
			}
			for _, call := range calls {
				if !call.Started() || !call.Done || call.Approval != nil {
					t.Fatalf("call %s did not finish without approval", call.Call.GetCapability())
				}
			}
			hits, err := core.Memory.List(ctx, "bl", "u", "", "", false, 10)
			if err != nil || len(hits) != 2 {
				t.Fatalf("want both memories, got %d, err=%v", len(hits), err)
			}
			var healthID string
			var planSaved bool
			for _, hit := range hits {
				if hit.SourceSession != sid {
					t.Fatalf("memory lost the writing Session: %s", hit.ID)
				}
				switch {
				case hit.Category == memory.Health && hit.Content == health:
					healthID = hit.ID
				case hit.Category == memory.Plan && hit.Content == plan:
					planSaved = true
				default:
					t.Fatalf("unexpected memory: category=%s content=%q", hit.Category, hit.Content)
				}
			}
			if healthID == "" || !planSaved {
				t.Fatal("missing health or ordinary memory")
			}
			written := st.SessionTaintContext()
			if slices.Contains(written.Labels, "sensitivity:health") || slices.Contains(written.Labels, "consent:health") ||
				slices.ContainsFunc(written.Sources, func(src policy.SourceRef) bool { return src.Kind == "memory" }) {
				t.Fatalf("new save introduced a memory read: %+v", written)
			}
			st = runWithMemoryDisclosure(t, core, worker, sid)
			assertHealthMemoryRead(t, st, healthID)
		})
	}
}

func TestSaveResultStillLabelsExistingHealthMemory(t *testing.T) {
	for _, tc := range []struct{ name, content string }{
		{"deduplicated", "用户对花生过敏。"},
		{"related", "用户长期失眠。"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := app.Memory(clk)
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "memorytest/any", Capabilities: []string{"memory_save"}})
			if err != nil {
				t.Fatal(err)
			}
			if err := stores.Consents.Put(ctx, "bl", "u", consent.Health, clk.Now()); err != nil {
				t.Fatal(err)
			}
			modeler := &memoryDisclosureModel{firstCalls: []*v1.ToolCall{
				{Capability: "memory_save", ArgumentsJson: fmt.Sprintf(`{"category":"health","content":%q}`, tc.content)},
			}}
			core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: modeler, HealthAllowed: func(bl string) bool { return bl == "bl" }})
			old, err := core.Memory.Save(ctx, memory.SaveRequest{BusinessLine: "bl", EndUser: "u", Category: memory.Health, Content: "用户对花生过敏。"})
			if err != nil {
				t.Fatal(err)
			}
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
			if err != nil {
				t.Fatal(err)
			}
			st := runWithMemoryDisclosure(t, core, runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil)), sid)
			if !slices.ContainsFunc(st.History, func(e *v1.Event) bool {
				return strings.Contains(model.Text(e.GetToolResult().GetContent()), old.Content)
			}) {
				t.Fatal("save response did not return the existing record")
			}
			assertHealthMemoryRead(t, st, old.ID)
			for _, src := range st.SessionTaintContext().Sources {
				if src.Kind == "memory" && src.ID != old.ID {
					t.Fatalf("save introduced an extra memory reference: %+v", src)
				}
			}
		})
	}
}

func assertHealthMemoryRead(t *testing.T, st *session.State, id string) {
	t.Helper()
	read := st.SessionTaintContext()
	if !slices.Contains(read.Labels, "sensitivity:health") || !slices.Contains(read.Labels, "consent:health") ||
		!slices.ContainsFunc(read.Sources, func(src policy.SourceRef) bool { return src.Kind == "memory" && src.ID == id }) {
		t.Fatalf("health memory read lost its labels or source: %+v", read)
	}
}
