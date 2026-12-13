package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/httpapi"
	"yanshi/internal/model"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/workqueue"
)

type memoryAccessModel struct{}

func (memoryAccessModel) Generate(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
	return &model.Response{Content: model.TextBlocks("收到")}, nil
}

func TestMemoryAccessHTTPListsOnlyFinalRecall(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1800000000, 0))
			stores := app.Memory(clk)
			var pool *pgxpool.Pool
			if backend == "postgres" {
				db, notifier := pgtest.Fresh(t)
				pool = db
				stores = app.Postgres(db, notifier, clk)
			}
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "test/a", Memory: agentdef.MemoryConfig{Recall: 1}})
			if err != nil {
				t.Fatal(err)
			}
			core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Model: memoryAccessModel{}})
			for _, row := range []memory.Memory{
				{ID: "selected", Category: memory.Preference, Content: "偏好无糖茶"},
				{ID: "candidate", Category: memory.Preference, Content: "喜欢清晨散步"},
			} {
				row.BusinessLine, row.EndUser, row.CreatedAt, row.UpdatedAt = "demo", "u", clk.Now(), clk.Now()
				if err := stores.Memories.Put(ctx, &row, nil); err != nil {
					t.Fatal(err)
				}
			}
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "demo", EndUser: "u", Agent: "a"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := core.Service.Submit(ctx, sid, model.TextBlocks("偏好无糖茶")); err != nil {
				t.Fatal(err)
			}
			worker := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
			for range 5 {
				if _, err := worker.Step(ctx); err != nil {
					t.Fatal(err)
				}
			}
			server := &httpapi.Server{Service: core.Service, Memory: core.Memory}
			w := httptest.NewRecorder()
			server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/memories/access?business_line=demo&end_user=u", nil))
			var response struct {
				Accesses []struct {
					MemoryID string `json:"memory_id"`
				} `json:"accesses"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || w.Code != http.StatusOK ||
				len(response.Accesses) != 1 || response.Accesses[0].MemoryID != "selected" {
				t.Fatalf("访问接口 %d %s，%v", w.Code, w.Body.String(), err)
			}
			if pool != nil {
				var n int
				err := pool.QueryRow(ctx, `SELECT count(*) FROM memory_internal_access WHERE end_user = 'u' AND session_id = $1`, sid).Scan(&n)
				if err != nil || n != 2 {
					t.Fatalf("候选内部审计 %d，%v", n, err)
				}
				// 基线网关查询没有内部读取过滤条件。
				err = pool.QueryRow(ctx, `SELECT count(*) FROM memory_access WHERE end_user = 'u' AND owner_line = 'demo' AND at >= $1`, clk.Now()).Scan(&n)
				if err != nil || n != 1 {
					t.Fatalf("基线网关读取了 %d 条记录，%v", n, err)
				}
			}
		})
	}
}
