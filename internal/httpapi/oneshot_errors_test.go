package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/app"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/faults"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
	"yanshi/internal/model/operation"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/shard"
	"yanshi/internal/usage"
)

type oneshotProviderFunc func() (*model.Response, error)

func (p oneshotProviderFunc) Generate(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
	return p()
}

type oneshotQuotaStore struct {
	usage.Store
	read func(context.Context) error
}

func (s oneshotQuotaStore) Spent(ctx context.Context, _ string, _ string, _, _ time.Time) (int64, error) {
	return 0, s.read(ctx)
}

type oneshotDeletionStore struct {
	lifecycle.Deletions
	read func(context.Context) error
}

func (s oneshotDeletionStore) GetEndUser(ctx context.Context, _, _ string) (*lifecycle.EndUserTombstone, error) {
	return nil, s.read(ctx)
}

func shardedOneshotErrorStores(t *testing.T, available func(context.Context, int) error) app.Stores {
	t.Helper()
	table, err := shard.NewTable(shard.Config{Shards: []int{0, 1}, Ranges: []shard.Range{
		{First: 0, Last: shard.SlotCount/2 - 1, Shard: 0}, {First: shard.SlotCount / 2, Last: shard.SlotCount - 1, Shard: 1},
	}})
	if err != nil {
		t.Fatal(err)
	}
	loc, err := shard.NewLocator(table, "1")
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.Real{}
	stores, err := app.Sharded(t.Context(), loc, map[int]app.Stores{
		0: app.MemoryShard(clk, loc), 1: app.MemoryShard(clk, loc),
	}, app.ShardOptions{Available: available})
	if err != nil {
		t.Fatal(err)
	}
	return stores
}

func oneshotErrorServer(t *testing.T, stores app.Stores, process oneshotapi.Processor) (*Server, *modelgw.OperationIssuer, *auth.SigningKey) {
	t.Helper()
	clk := clock.Real{}
	key, err := auth.GenerateDevKey("demo", "test")
	if err != nil {
		t.Fatal(err)
	}
	line, err := key.Public()
	if err != nil {
		t.Fatal(err)
	}
	line.Agents.Allow = []string{}
	line.Oneshots.Allow = []string{"brief"}
	verifier, err := auth.NewJWT("test", clk, line)
	if err != nil {
		t.Fatal(err)
	}
	access, err := auth.NewDefinitionAccess([]auth.BusinessLine{line})
	if err != nil {
		t.Fatal(err)
	}
	gateway := &modelgw.Gateway{Clock: clk, Deletions: stores.Deletions, Quotas: &usage.Quotas{
		Store: stores.Usage, Limits: map[string]usage.Limits{"demo": {EndUserDaily: 1}},
	}}
	issuer := &modelgw.OperationIssuer{Gateway: gateway, Auth: verifier, Access: access, Max: 1,
		SelectVersion: func(string, string) string { return "1" },
		Policies: map[string]map[string]modelgw.OperationPolicy{"brief": {"1": {
			AllowedModels: []string{"fake/model"}, Concurrency: 1, MaxCalls: 1, WorkClass: "interactive",
			MaxInputChars: 50, MaxOutputTokens: 20, SystemDigests: [][sha256.Size]byte{sha256.Sum256(nil)},
		}}},
	}
	if process == nil {
		process = func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
			h, err := a.Begin(a.Selection())
			if err != nil {
				return nil, err
			}
			resp, err := h.Generate(&model.Request{Model: a.Selection().Model})
			if err != nil {
				return nil, err
			}
			return &oneshotapi.Result{Output: resp.Text}, nil
		}
	}
	return &Server{Auth: verifier, Outbox: stores.Outbox, Oneshots: oneshotapi.CallerFunc(func(ctx context.Context, req oneshotapi.Request) (*oneshotapi.Result, error) {
		return issuer.Run(ctx, req, process)
	})}, issuer, key
}

func TestOneshotHTTPDistinguishesRequestAndStorageDeadlines(t *testing.T) {
	for _, source := range []string{"deletion", "quota"} {
		for _, requestDeadline := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/request_deadline=%t", source, requestDeadline), func(t *testing.T) {
				api, issuer, key := oneshotErrorServer(t, app.Memory(clock.Real{}), nil)
				g := issuer.Gateway
				entered := false
				read := func(ctx context.Context) error {
					entered = true
					if requestDeadline {
						<-ctx.Done()
						return ctx.Err()
					}
					return context.DeadlineExceeded
				}
				if source == "deletion" {
					g.Deletions = oneshotDeletionStore{Deletions: g.Deletions, read: read}
				} else {
					g.Quotas.Store = oneshotQuotaStore{Store: g.Quotas.Store, read: read}
				}
				ctx := t.Context()
				if requestDeadline {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 400*time.Millisecond)
					defer cancel()
				}
				w := httptest.NewRecorder()
				api.Handler().ServeHTTP(w, newOneshotErrorRequest(t, ctx, key, time.Minute))
				if !entered || w.Header().Get("WWW-Authenticate") != "" {
					t.Fatalf("未进入目标读库路径或误报身份过期：%v, %v", entered, w.Header())
				}
				if requestDeadline {
					assertErrorResponse(t, w, 504, errorResponse{Error: context.DeadlineExceeded.Error(), Code: codeTimeout}, "")
				} else {
					assertErrorResponse(t, w, 503, errorResponse{Error: oneshotapi.ErrInternal.Error(), Code: codeOneshotUnavailable}, "")
				}
			})
		}
	}
	t.Run("sharded_request_deadline", func(t *testing.T) {
		entered := false
		stores := shardedOneshotErrorStores(t, func(ctx context.Context, _ int) error {
			entered = true
			<-ctx.Done()
			return ctx.Err()
		})
		api, _, key := oneshotErrorServer(t, stores, nil)
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()
		w := httptest.NewRecorder()
		api.Handler().ServeHTTP(w, newOneshotErrorRequest(t, ctx, key, time.Minute))
		if !entered || ctx.Err() != context.DeadlineExceeded {
			t.Fatal("分片读库未等待到请求期限")
		}
		assertErrorResponse(t, w, 503, errorResponse{Error: codeShardUnavailable, Code: codeShardUnavailable}, "1")
	})
}

type oneshotModeratorFunc func(moderation.Request) (moderation.Verdict, error)

func (f oneshotModeratorFunc) Check(_ context.Context, req moderation.Request) (moderation.Verdict, error) {
	return f(req)
}

func TestOneshotHTTPOutputReviewIsTerminal(t *testing.T) {
	const text = "模型正文"
	for _, tc := range []struct {
		name, code string
		reviewErr  error
		status     int
	}{
		{"rejected", codeModerationRejected, moderation.ErrRejected, http.StatusUnprocessableEntity},
		{"unavailable", codeModerationUnavailable, moderation.ErrUnavailable, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			process := func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
				h, err := a.Begin(a.Selection())
				if err != nil {
					t.Fatal(err)
				}
				in := &model.Request{Model: a.Selection().Model}
				resp, firstErr := h.Generate(in)
				if !errors.Is(firstErr, tc.reviewErr) || resp == nil || resp.Text != "" || resp.Usage.GetInputTokens() != 3 {
					t.Fatalf("首次审核返回 %v，%v", resp, firstErr)
				}
				if resp, err := h.Generate(in); resp != nil || err != firstErr {
					t.Errorf("审核终态后重试返回 %v，%v", resp, err)
				}
				return &oneshotapi.Result{Output: text}, nil
			}
			stores := app.Memory(clock.Real{})
			api, issuer, key := oneshotErrorServer(t, stores, process)
			policy := issuer.Policies["brief"]["1"]
			policy.MaxCalls = 2
			issuer.Policies["brief"]["1"] = policy
			calls, reviews := 0, 0
			issuer.Gateway.Model = oneshotProviderFunc(func() (*model.Response, error) {
				calls++
				return &model.Response{Content: model.TextBlocks(text), Usage: &v1.Usage{InputTokens: 3}}, nil
			})
			issuer.Gateway.Meter = &usage.Meter{Store: stores.Usage}
			issuer.Gateway.Moderator = oneshotModeratorFunc(func(req moderation.Request) (moderation.Verdict, error) {
				if req.Stage != moderation.Output {
					return moderation.Verdict{}, nil
				}
				reviews++
				if reviews > 1 {
					return moderation.Verdict{}, nil
				}
				if tc.reviewErr == moderation.ErrUnavailable {
					return moderation.Verdict{}, errors.New("审核后端故障")
				}
				return moderation.Verdict{Block: true}, nil
			})
			w := postOneshotError(t, api, key, time.Minute)
			assertErrorResponse(t, w, tc.status, errorResponse{Error: tc.reviewErr.Error(), Code: tc.code}, "")
			now := time.Now()
			rows, err := stores.Usage.Report(t.Context(), usage.Query{BusinessLine: "demo", EndUser: "u1",
				From: now.Add(-time.Minute), To: now.Add(time.Minute), GroupBy: usage.ByOneshot})
			if err != nil || calls != 1 || reviews != 1 || len(rows) != 1 || rows[0].Calls != 1 || rows[0].InputTokens != 3 {
				t.Fatalf("模型调用 %d，输出审核 %d，计量 %v，错误 %v", calls, reviews, rows, err)
			}
		})
	}
}

func TestOneshotHTTPReviewsAllStructuredFields(t *testing.T) {
	for _, tc := range []struct {
		name, output string
		status       int
		want         errorResponse
	}{
		{"duplicate_value", `{"text":"blo\u0063ked","text":"safe"}`, 422, errorResponse{Error: moderation.ErrRejected.Error(), Code: codeModerationRejected}},
		{"decoded_key", `{"blo\u0063ked":"safe","text":"safe"}`, 422, errorResponse{Error: moderation.ErrRejected.Error(), Code: codeModerationRejected}},
		{"safe_duplicate", `{"text":"first","text":"second"}`, 200, errorResponse{}},
		{"invalid_json", `{"text":`, 503, errorResponse{Error: oneshotapi.ErrInternal.Error(), Code: codeOneshotUnavailable}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			process := func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
				h, err := a.Begin(a.Selection())
				if err != nil {
					return nil, err
				}
				resp, err := h.Generate(&model.Request{Model: a.Selection().Model})
				if err != nil {
					return nil, err
				}
				return &oneshotapi.Result{Output: json.RawMessage(resp.Text)}, nil
			}
			api, issuer, key := oneshotErrorServer(t, app.Memory(clock.Real{}), process)
			policy := issuer.Policies["brief"]["1"]
			policy.ReviewJSON = true
			issuer.Policies["brief"]["1"] = policy
			issuer.Gateway.Moderator = moderation.Mock{Terms: []string{"blocked"}}
			issuer.Gateway.Model = oneshotProviderFunc(func() (*model.Response, error) {
				return &model.Response{Content: model.TextBlocks(tc.output)}, nil
			})
			w := postOneshotError(t, api, key, time.Minute)
			if tc.status == http.StatusOK {
				want := `{"name":"brief","version":"1","model":"fake/model","output":` + tc.output + "}\n"
				if w.Code != tc.status || w.Body.String() != want {
					t.Fatalf("结构化响应改变了原字段：%d %s", w.Code, w.Body)
				}
			} else {
				assertErrorResponse(t, w, tc.status, tc.want, "")
			}
		})
	}
}

func TestOneshotHTTPModerationFaultWithoutBackend(t *testing.T) {
	injector := &faults.Injector{}
	if _, err := injector.Add(faults.Rule{Kind: faults.ModerationDown}); err != nil {
		t.Fatal(err)
	}
	shots, err := oneshot.NewRegistry(&oneshot.Def{Name: "brief", Version: "1", Model: "fake/model",
		Instructions: "概括", Input: oneshot.Input{MaxChars: 50}, Concurrency: 1, MaxOutputTokens: 20})
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.Real{}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Oneshots: shots, OperationAuth: auth.Insecure{},
		Injector: injector, Model: oneshotProviderFunc(func() (*model.Response, error) {
			t.Fatal("审核故障时派发了模型调用")
			return nil, nil
		})})
	api := &Server{Service: core.Service, Oneshots: core.Oneshots}
	r := httptest.NewRequest(http.MethodPost, "/v1/oneshots/brief", strings.NewReader(`{"business_line":"demo","end_user":"u1","input":"原文"}`))
	w := httptest.NewRecorder()
	api.Handler().ServeHTTP(w, r)
	assertErrorResponse(t, w, 503, errorResponse{Error: moderation.ErrUnavailable.Error(), Code: codeModerationUnavailable}, "")
}

func postOneshotError(t *testing.T, api *Server, key *auth.SigningKey, ttl time.Duration) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	api.Handler().ServeHTTP(w, newOneshotErrorRequest(t, t.Context(), key, ttl))
	return w
}

func newOneshotErrorRequest(t *testing.T, ctx context.Context, key *auth.SigningKey, ttl time.Duration) *http.Request {
	t.Helper()
	token, err := key.Sign("test", "", ttl, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/oneshots/brief", strings.NewReader(`{"end_user":"u1","input":"原文"}`))
	r.Header.Set("Authorization", "Bearer "+token)
	return r
}

func TestOneshotHTTPMasksProcessorErrorsAndRejectsMissingResult(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"wrapped_error", fmt.Errorf("private processor input: %w", context.DeadlineExceeded)},
		{"nil_result", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			process := func(context.Context, oneshotapi.Request, operation.Admitter) (*oneshotapi.Result, error) {
				return nil, tc.err
			}
			api, _, key := oneshotErrorServer(t, app.Memory(clock.Real{}), process)
			var logs bytes.Buffer
			api.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			w := postOneshotError(t, api, key, time.Minute)
			assertErrorResponse(t, w, 503, errorResponse{Error: oneshotapi.ErrInternal.Error(), Code: codeOneshotUnavailable}, "")
			if strings.Contains(logs.String(), "private processor input") {
				t.Fatal("处理器错误详情进入了日志")
			}
		})
	}
}

func TestOneshotHTTPShardedErrorSources(t *testing.T) {
	for _, tc := range []struct {
		name      string
		available error
		quota     error
		provider  error
		expired   bool
		status    int
		body      errorResponse
		retry     string
	}{
		{name: "identity", expired: true, status: 401, body: errorResponse{Error: "invalid token", Code: codeUnauthenticated}},
		{name: "model_timeout", provider: fmt.Errorf("private provider: %w", model.ErrTimeout), status: 504,
			body: errorResponse{Error: "context deadline exceeded", Code: codeTimeout}},
		{name: "barrier_timeout", available: context.DeadlineExceeded, status: 503,
			body: errorResponse{Error: codeShardUnavailable, Code: codeShardUnavailable}, retry: "1"},
		{name: "quota_timeout", quota: context.DeadlineExceeded, status: 503,
			body: errorResponse{Error: codeShardUnavailable, Code: codeShardUnavailable}, retry: "1"},
		{name: "shard_unavailable", available: shard.Unavailable(1), status: 503,
			body: errorResponse{Error: codeShardUnavailable, Code: codeShardUnavailable}, retry: "1"},
		{name: "quota_store_error", quota: errors.New("private quota storage"), status: 503,
			body: errorResponse{Error: oneshotapi.ErrInternal.Error(), Code: codeOneshotUnavailable}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stores := shardedOneshotErrorStores(t, func(context.Context, int) error { return tc.available })
			api, issuer, key := oneshotErrorServer(t, stores, nil)
			g := issuer.Gateway
			if tc.quota != nil {
				g.Quotas.Store = oneshotQuotaStore{Store: g.Quotas.Store, read: func(context.Context) error { return tc.quota }}
			}
			g.Model = oneshotProviderFunc(func() (*model.Response, error) { return nil, tc.provider })
			ttl := time.Minute
			if tc.expired {
				ttl = -time.Second
			}
			w := postOneshotError(t, api, key, ttl)
			assertErrorResponse(t, w, tc.status, tc.body, tc.retry)
			if tc.expired && w.Header().Get("WWW-Authenticate") != `Bearer error="invalid_token"` {
				t.Fatal("身份过期缺少 Bearer challenge")
			}
		})
	}
}
