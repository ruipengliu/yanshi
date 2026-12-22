package runtime_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	l1memory "yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/lifecycle"
	"yanshi/internal/memory"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/workqueue"
)

type testRanker func(memory.Reader) ([]string, error)

func (f testRanker) Recall(_ context.Context, reader memory.Reader, _ string, _ int) ([]string, error) {
	return f(reader)
}

func TestReplacementRecallCannotBypassMemoryAuthority(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0).UTC())
	stores := app.Memory(clk)
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "test/memory", Memory: agentdef.MemoryConfig{Recall: 10}})
	if err != nil {
		t.Fatal(err)
	}
	modeler := &memoryDisclosureModel{}
	core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: modeler,
		HealthAllowed:  func(line string) bool { return line == "granted" || line == "reader" },
		IdentityDomain: func(string) (string, bool) { return "shared", true },
	})
	for _, row := range []memory.Memory{
		{ID: "public", BusinessLine: "reader", EndUser: "u", Category: l1memory.Profile, Content: "允许读取的普通记忆"},
		{ID: "health", BusinessLine: "reader", EndUser: "u", Category: l1memory.Health, Content: "未同意的健康正文"},
		{ID: "foreign", BusinessLine: "other", EndUser: "u", Category: l1memory.Profile, Content: "未授权的跨线正文"},
		{ID: "sealed", BusinessLine: "sealed", EndUser: "u", Category: l1memory.Profile, Content: "已封读的跨线正文"},
		{ID: "granted", BusinessLine: "granted", EndUser: "u", Category: l1memory.Health, Content: "已授权的跨线健康正文"},
		{ID: "other-user", BusinessLine: "reader", EndUser: "v", Category: l1memory.Profile, Content: "其他用户的正文"},
	} {
		row.CreatedAt, row.UpdatedAt = clk.Now(), clk.Now()
		if err := stores.Memories.Put(ctx, &row, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := core.Service.PutConsent(ctx, "granted", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	for _, grant := range []struct {
		line string
		cat  memory.Category
	}{{"sealed", l1memory.Profile}, {"granted", l1memory.Health}} {
		if _, err := core.Memory.CreateGrant(ctx, "u", grant.line, "reader", []memory.Category{grant.cat}, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := stores.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: "sealed", EndUser: "u", RequestID: "delete", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "reader", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := core.WorkerConfig("worker", workqueue.Pool{}, nil)
	var captured memory.Reader
	cfg.Memory = testRanker(func(reader memory.Reader) ([]string, error) {
		captured = reader
		if _, ok := reader.(memory.Editor); ok {
			t.Fatal("替换排序器取得编辑接口")
		}
		if _, ok := reader.(memory.Store); ok {
			t.Fatal("替换排序器取得原始存储")
		}
		if rows, err := reader.Read([]string{"health", "foreign", "public", "sealed", "other-user"}, true); err != nil ||
			len(rows) != 1 || rows[0].ID != "public" || cap(rows) != len(rows) {
			t.Fatalf("受管读取返回长度 %d、容量 %d、错误 %v", len(rows), cap(rows), err)
		}
		// 排序器能改动收到的副本，且可以直接给出从未读过的 ID。
		candidates, err := reader.Candidates(memory.Query{Own: true, Limit: 20, History: true})
		if err != nil {
			return nil, err
		}
		var ids []string
		for _, h := range candidates {
			ids = append(ids, h.ID)
			h.Content = "排序器伪造的正文"
		}
		slices.Sort(ids)
		if !slices.Equal(ids, []string{"public"}) {
			t.Fatalf("排序器实际读到 %v", ids)
		}
		return []string{"other-user", "sealed", "foreign", "health", "public", "granted", "unknown"}, nil
	})
	st := runWithMemoryDisclosure(t, core, runtime.New(cfg), sid)
	req := modeler.inputs[len(modeler.inputs)-1]
	var prompt strings.Builder
	for _, msg := range req.Messages {
		prompt.WriteString(model.Text(msg.Content))
	}
	for _, text := range []string{"未同意", "未授权", "已封读", "其他用户", "伪造"} {
		if strings.Contains(prompt.String(), text) {
			t.Fatalf("未核验正文进入模型 %q", text)
		}
	}
	if !strings.Contains(prompt.String(), "允许读取的普通记忆") || !strings.Contains(prompt.String(), "已授权的跨线健康正文") {
		t.Fatal("权威记录没有进入模型")
	}
	want := []policy.ConsentOrigin{{Kind: consent.Health, BusinessLine: "granted"}}
	if got := st.SessionTaintContext().ConsentOrigins; !slices.Equal(got, want) {
		t.Fatalf("缺少内核生成的来源 %v", got)
	}
	for _, tc := range []struct{ owner, id string }{
		{"reader", "public"}, {"granted", "granted"}, {"other", ""}, {"sealed", ""},
	} {
		rows, err := stores.Memories.Accesses(ctx, "u", tc.owner, time.Time{}, 10)
		if err != nil || tc.id == "" && len(rows) != 0 || tc.id != "" &&
			(len(rows) != 1 || rows[0].MemoryID != tc.id || rows[0].Reader != "reader" || rows[0].SessionID != sid || rows[0].RunID == "") {
			t.Fatalf("%s 的审计记录 %+v，错误 %v", tc.owner, rows, err)
		}
	}
	if got, err := captured.Read([]string{"public"}, false); len(got) != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("排序调用结束后读接口仍有效 %v，%v", got, err)
	}
}

func TestRankingErrorDoesNotExposeMemory(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0).UTC())
	stores := app.Memory(clk)
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "test/memory", Memory: agentdef.MemoryConfig{Recall: 1}})
	if err != nil {
		t.Fatal(err)
	}
	core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: &memoryDisclosureModel{},
		HealthAllowed: func(string) bool { return true }})
	if _, err := core.Service.PutConsent(ctx, "bl", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	const secret = "健康候选正文"
	if err := stores.Memories.Put(ctx, &memory.Memory{ID: "m", BusinessLine: "bl", EndUser: "u",
		Category: l1memory.Health, Content: secret, CreatedAt: clk.Now(), UpdatedAt: clk.Now()}, nil); err != nil {
		t.Fatal(err)
	}
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.Service.Submit(ctx, sid, model.TextBlocks("召回")); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	cfg := core.WorkerConfig("worker", workqueue.Pool{}, nil)
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	cfg.StepErrorBudget = time.Second
	cfg.Memory = testRanker(func(reader memory.Reader) ([]string, error) {
		hits, err := reader.Read([]string{"m"}, false)
		if err != nil || len(hits) != 1 || hits[0].Content != secret {
			t.Fatalf("排序器未读取候选：%d, %v", len(hits), err)
		}
		return nil, fmt.Errorf("%w: %s", model.ErrBusy, hits[0].Content)
	})
	worker := runtime.New(cfg)
	retries := 0
	for range 5 {
		if _, err := worker.Step(ctx); err != nil {
			if !errors.Is(err, model.ErrBusy) || strings.Contains(fmt.Sprintf("%+v", err), secret) {
				t.Fatalf("Step 未保留错误类别或泄漏正文：%v", err)
			}
			retries++
		}
		clk.Advance(time.Second)
	}
	events, err := core.Store.Log.Read(ctx, sid, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var failed *v1.RunFailed
	for _, event := range events {
		if event.GetRunFailed() != nil {
			failed = event.GetRunFailed()
		}
	}
	if retries == 0 || failed == nil || !strings.Contains(failed.GetReason(), "memory ranking failed") ||
		strings.Contains(failed.GetReason(), secret) || !strings.Contains(logs.String(), "run failed") || strings.Contains(logs.String(), secret) {
		t.Fatalf("重试 %d，终态 %v，日志 %s", retries, failed, logs.String())
	}
}

func TestRecallStopsWhenSessionIsDeletedDuringRanking(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reread bool
	}{{"selected-id", false}, {"ranker-read-failure", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0).UTC())
			stores := app.Memory(clk)
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "test/memory", Memory: agentdef.MemoryConfig{Recall: 1}})
			if err != nil {
				t.Fatal(err)
			}
			modeler := &memoryDisclosureModel{}
			core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: modeler})
			if err := stores.Memories.Put(ctx, &memory.Memory{ID: "m", BusinessLine: "bl", EndUser: "u",
				Category: l1memory.Profile, Content: "待召回正文", CreatedAt: clk.Now(), UpdatedAt: clk.Now()}, nil); err != nil {
				t.Fatal(err)
			}
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
			if err != nil {
				t.Fatal(err)
			}
			run, err := core.Service.Submit(ctx, sid, model.TextBlocks("开始召回"))
			if err != nil {
				t.Fatal(err)
			}
			cfg := core.WorkerConfig("worker", workqueue.Pool{}, nil)
			ranked := false
			cfg.Memory = testRanker(func(reader memory.Reader) ([]string, error) {
				ranked = true
				hits, err := reader.Read([]string{"m"}, false)
				if err != nil || len(hits) != 1 {
					t.Fatalf("删除前读取 = %v, %v", hits, err)
				}
				if err := core.Service.Delete(ctx, sid, lifecycle.ReasonErasure, ""); err != nil {
					t.Fatal(err)
				}
				if tc.reread {
					hits, err := reader.Read([]string{"m"}, false)
					if len(hits) != 0 || !errors.Is(err, memory.ErrNotFound) {
						t.Fatalf("删除后读取 = %v, %v", hits, err)
					}
					return nil, err
				}
				return []string{"m"}, nil
			})
			worker := runtime.New(cfg)
			for i := 0; i < 4 && !ranked; i++ {
				if _, err := worker.Step(ctx); err != nil {
					t.Fatal(err)
				}
			}
			st, err := core.Store.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			if r := st.Run(run.RunID); !ranked || r == nil || r.Recalled || len(modeler.inputs) != 0 {
				t.Fatal("排序期间删除的 Session 不应提交召回或调用模型")
			}
		})
	}
}
