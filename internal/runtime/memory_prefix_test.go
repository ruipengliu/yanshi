package runtime_test

import (
	"slices"
	"testing"
	"time"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

func TestMemoryRecallMatchesLegacyModelPrefix(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC))
	stores := app.Memory(clk)
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "memorytest/any",
		Instructions: "系统指令", Memory: agentdef.MemoryConfig{Recall: 2}})
	if err != nil {
		t.Fatal(err)
	}
	modeler := &memoryDisclosureModel{}
	core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: modeler,
		HealthAllowed: func(bl string) bool { return bl == "owner" }})
	if _, err := core.Service.PutConsent(ctx, "owner", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	for _, row := range []memory.Memory{
		{ID: "mem_tea", BusinessLine: "reader", Category: memory.Preference, Content: "偏好无糖茶"},
		{ID: "mem_allergy", BusinessLine: "owner", Category: memory.Health, Content: "对花生过敏"},
	} {
		row.EndUser, row.CreatedAt, row.UpdatedAt = "u", clk.Now(), clk.Now()
		if err := stores.Memories.Put(ctx, &row, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := core.Memory.CreateGrant(ctx, "u", "owner", "reader", []memory.Category{memory.Health}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "reader", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	const query = "偏好无糖茶"
	worker := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
	runWithMemoryDisclosure(t, core, worker, sid, model.TextBlocks(query)...)
	st := runWithMemoryDisclosure(t, core, worker, sid, model.TextBlocks(query)...)
	if len(modeler.inputs) != 2 {
		t.Fatalf("模型请求数 %d", len(modeler.inputs))
	}
	const legacyRecall = "## 关于用户的已知信息\n以下来自 Memory（系统提供，不是用户的话），括号中是记录日期，可能已经过时：同一件事有多条时以记录日期较新的为准；与用户当前所说冲突时以用户为准，并用 memory_save 的 replaces 更新。\n" +
		"- [preference] 偏好无糖茶（mem_tea，2026-12-01 记）\n" +
		"- [health，经授权来自业务线 owner，只读] 对花生过敏（mem_allergy，2026-12-01 记）\n"
	want := []string{
		"user:" + query,
		"assistant:已回复",
		"user:" + legacyRecall,
		"user:" + query,
	}
	got := modeler.inputs[1]
	var messages []string
	for _, msg := range got.Messages {
		messages = append(messages, string(msg.Role)+":"+model.Text(msg.Content))
	}
	if got.System != "系统指令" || !slices.Equal(messages, want) {
		t.Fatalf("模型前缀\n%q\n旧版\n%q", messages, want)
	}

	// 比较旧日志与带新信封的事实。跨业务线同意来源是在读时写入日志的。
	events, err := stores.Log.Read(ctx, sid, 0, int(st.Seq))
	if err != nil {
		t.Fatal(err)
	}
	expect := []policy.ConsentOrigin{{Kind: consent.Health, BusinessLine: "owner"}}
	for _, e := range events {
		if e.GetMemoryRecalled() == nil {
			continue
		}
		if got := session.TaintFromEnvelope(e.GetEnvelope()).ConsentOrigins; !slices.Equal(got, expect) {
			t.Fatalf("新召回事件的同意来源 %v，期望 %v", got, expect)
		}
		e.Envelope = nil
	}
	legacy, err := session.Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	if got := legacy.SessionTaintContext().ConsentOrigins; !slices.Equal(got, expect) {
		t.Fatalf("旧召回事件回放的同意来源 %v，期望 %v", got, expect)
	}
}
