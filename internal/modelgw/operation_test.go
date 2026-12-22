package modelgw_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
	"yanshi/internal/model/operation"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/usage"
)

type operationFixture struct {
	issuer  *modelgw.OperationIssuer
	signing *auth.SigningKey
	clock   *clock.Fake
	req     oneshotapi.Request
	calls   int
	store   usage.Store
}

func newOperationFixture(t *testing.T) *operationFixture {
	t.Helper()
	clk := clock.NewFake(time.Now().Truncate(time.Second))
	signing, err := auth.GenerateDevKey("biz", "service")
	if err != nil {
		t.Fatal(err)
	}
	line, err := signing.Public()
	if err != nil {
		t.Fatal(err)
	}
	line.Agents.Allow = []string{}
	line.Oneshots.Allow = []string{"brief", "other"}
	verifier, err := auth.NewJWT("prod", clk, line)
	if err != nil {
		t.Fatal(err)
	}
	access, err := auth.NewDefinitionAccess([]auth.BusinessLine{line})
	if err != nil {
		t.Fatal(err)
	}
	f := &operationFixture{signing: signing, clock: clk, store: usage.NewMem(),
		req: oneshotapi.Request{BusinessLine: "biz", EndUser: "u", Name: "brief", Input: "来源输入"}}
	policy := modelgw.OperationPolicy{
		AllowedModels: []string{"p/brief", "p/alternate"}, Concurrency: 1, MaxCalls: 2, WorkClass: "background",
		MaxInputChars: 100, MaxOutputTokens: 50, ReviewJSON: true, SystemDigests: [][sha256.Size]byte{sha256.Sum256(nil), sha256.Sum256([]byte("模板"))},
	}
	f.issuer = &modelgw.OperationIssuer{Auth: verifier, Access: access, Max: 1, TTL: 30 * time.Second, BusinessLineMax: map[string]int{"biz": 1},
		SelectVersion: func(string, string) string { return "1" },
		Policies: map[string]map[string]modelgw.OperationPolicy{
			"brief": {"1": policy, "2": policy},
			"other": {"1": policy},
		},
		Gateway: &modelgw.Gateway{Clock: clk, Deletions: lifecycle.NewMemDeletions(),
			Meter: &usage.Meter{Store: f.store},
			Model: generate(func(_ context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
				f.calls++
				return &model.Response{Usage: &v1.Usage{InputTokens: 1}}, nil
			})},
	}
	return f
}

func (f *operationFixture) principal(t *testing.T, user string, ttl time.Duration) auth.Principal {
	t.Helper()
	token, err := f.signing.Sign("prod", user, ttl, f.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	p, err := f.issuer.Auth.Verify(token)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (f *operationFixture) run(ctx context.Context, p auth.Principal, test func(context.Context, operation.Admitter)) error {
	_, err := f.issuer.Run(auth.WithPrincipal(ctx, p), f.req, func(ctx context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
		test(ctx, a)
		// 低层断言不构造业务结果，以固定业务错误结束该请求。
		return nil, oneshotapi.ErrSchema
	})
	if err == oneshotapi.ErrSchema {
		return nil
	}
	return err
}

type operationDeletions struct {
	lifecycle.Deletions
	get func(context.Context, string, string) (*lifecycle.EndUserTombstone, error)
}

func (d operationDeletions) GetEndUser(ctx context.Context, bl, eu string) (*lifecycle.EndUserTombstone, error) {
	return d.get(ctx, bl, eu)
}

type operationSpend struct {
	usage.Store
	scopes []string
}

func (s *operationSpend) Spent(ctx context.Context, bl, eu string, from, to time.Time) (int64, error) {
	s.scopes = append(s.scopes, bl+"/"+eu)
	return s.Store.Spent(ctx, bl, eu, from, to)
}

func TestNamedOperationPinsEntrySubjectAndAccounting(t *testing.T) {
	f := newOperationFixture(t)
	var checked []string
	deletions := f.issuer.Gateway.Deletions
	f.issuer.Gateway.Deletions = operationDeletions{deletions, func(ctx context.Context, bl, eu string) (*lifecycle.EndUserTombstone, error) {
		checked = append(checked, bl+"/"+eu)
		return deletions.GetEndUser(ctx, bl, eu)
	}}
	spend := &operationSpend{Store: f.store}
	f.issuer.Gateway.Quotas = &usage.Quotas{Store: spend, Limits: map[string]usage.Limits{"biz": {EndUserDaily: 100}}}
	p := f.principal(t, "", time.Minute)
	if err := f.run(t.Context(), p, func(_ context.Context, a operation.Admitter) {
		for _, change := range []func(*operation.Request){
			func(req *operation.Request) { req.Name = "other" },
			func(req *operation.Request) { req.EndUser = "other" },
			func(req *operation.Request) { req.BusinessLine = "other" },
			func(req *operation.Request) { req.Version = "2" },
			func(req *operation.Request) { req.Model = "p/alternate" },
		} {
			wrong := a.Selection()
			change(&wrong)
			if err := a.Preflight(wrong); !errors.Is(err, operation.ErrDenied) {
				t.Fatalf("错配预检返回 %v", err)
			}
			if h, err := a.Begin(wrong); h != nil || !errors.Is(err, operation.ErrDenied) {
				t.Fatalf("错配签发返回 %v, %v", h, err)
			}
		}
		if len(checked) != 0 || len(spend.scopes) != 0 || f.calls != 0 {
			t.Fatal("错配请求跨过身份检查")
		}
		h, err := a.Begin(a.Selection())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Generate(&model.Request{Model: "p/brief"}); err != nil {
			t.Fatal(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if len(checked) == 0 || slices.ContainsFunc(checked, func(s string) bool { return s != "biz/u" }) || !slices.Equal(spend.scopes, []string{"biz/u"}) {
		t.Fatalf("审计范围错误，墓碑 %v，配额 %v", checked, spend.scopes)
	}
	rows, err := f.store.Report(t.Context(), usage.Query{BusinessLine: "biz", From: f.clock.Now().Add(-time.Minute), To: f.clock.Now().Add(time.Minute), GroupBy: usage.ByEndUser})
	if err != nil || len(rows) != 1 || rows[0].Key != "u" || rows[0].Calls != 1 {
		t.Fatalf("用量归属错误 %v, %v", rows, err)
	}
}

func TestNamedOperationUsesOnlyEntryVerifier(t *testing.T) {
	f := newOperationFixture(t)
	token, err := f.signing.Sign("other-audience", "", time.Minute, f.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.issuer.Auth.Verify(token); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("错误 audience 验证结果 %v", err)
	}
	line, err := f.signing.Public()
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := auth.NewJWT("other-audience", f.clock, line)
	if err != nil {
		t.Fatal(err)
	}
	p, err := foreign.Verify(token)
	if err != nil {
		t.Fatal(err)
	}
	altered := f.principal(t, "someone-else", time.Minute)
	altered.EndUser = ""
	for _, p := range []auth.Principal{p, altered, {BusinessLine: "biz"}, {Unrestricted: true}, f.principal(t, "someone-else", time.Minute)} {
		if err := f.run(t.Context(), p, func(context.Context, operation.Admitter) { t.Fatal("向伪造身份交付了权限") }); !errors.Is(err, oneshotapi.ErrNotFound) {
			t.Fatalf("签发错误 %v", err)
		}
	}
}

func TestNamedOperationBindsModelAndCallCount(t *testing.T) {
	f := newOperationFixture(t)
	if err := f.run(t.Context(), f.principal(t, "", time.Minute), func(_ context.Context, a operation.Admitter) {
		h, err := a.Begin(a.Selection())
		if err != nil {
			t.Fatal(err)
		}
		if second, err := a.Begin(a.Selection()); second != nil || !errors.Is(err, operation.ErrDenied) {
			t.Fatalf("重复签发结果 %v，错误 %v", second, err)
		}
		if resp, err := h.Generate(&model.Request{Model: "p/alternate"}); resp != nil || !errors.Is(err, operation.ErrDenied) {
			t.Fatalf("切换模型返回 %v，错误 %v", resp, err)
		}
		for range 2 {
			if _, err := h.Generate(&model.Request{Model: "p/brief"}); err != nil {
				t.Fatal(err)
			}
		}
		if resp, err := h.Generate(&model.Request{Model: "p/brief"}); resp != nil || !errors.Is(err, operation.ErrDenied) || f.calls != 2 {
			t.Fatalf("超额返回 %v，错误 %v，调用 %d 次", resp, err, f.calls)
		}
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := f.store.Report(t.Context(), usage.Query{BusinessLine: "biz", EndUser: "u",
		From: f.clock.Now().Add(-time.Minute), To: f.clock.Now().Add(time.Minute), GroupBy: usage.ByOneshot})
	if err != nil || len(rows) != 1 || rows[0].Key != "brief@1" || rows[0].Calls != 2 {
		t.Fatalf("逐次用量 %v，错误 %v", rows, err)
	}
}

func TestNamedOperationOriginalCancellationAndExpiry(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"cancel", context.Canceled},
		{"identity", operation.ErrIdentityExpired},
		{"policy", context.DeadlineExceeded},
	} {
		for _, issued := range []bool{false, true} {
			t.Run(tc.name+"/"+map[bool]string{false: "before", true: "after"}[issued], func(t *testing.T) {
				f := newOperationFixture(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				ttl := time.Minute
				if tc.name == "identity" {
					ttl = 10 * time.Second
				}
				err := f.run(ctx, f.principal(t, "", ttl), func(entry context.Context, a operation.Admitter) {
					// L1 即使保留脱离取消的上下文，权限仍使用原始请求。
					detached := context.WithoutCancel(entry)
					var h operation.Handle
					if issued {
						var err error
						h, err = a.Begin(a.Selection())
						if err != nil {
							t.Fatal(err)
						}
					}
					switch tc.name {
					case "cancel":
						cancel()
					case "identity":
						f.clock.Advance(ttl)
					case "policy":
						f.clock.Advance(f.issuer.TTL)
					}
					if detached.Err() != nil {
						t.Fatal(detached.Err())
					}
					if next, err := a.Begin(a.Selection()); next != nil || !errors.Is(err, tc.want) {
						t.Fatalf("过期后签发 %v, %v", next, err)
					}
					if issued {
						if resp, err := h.Generate(&model.Request{Model: "p/brief"}); resp != nil || !errors.Is(err, tc.want) {
							t.Fatalf("过期后调用 %v, %v", resp, err)
						}
					}
				})
				if !errors.Is(err, tc.want) || f.calls != 0 {
					t.Fatalf("入口结果 %v, 调用 %d 次", err, f.calls)
				}
			})
		}
	}
}

func TestNamedOperationRechecksIdentityWithSlotsHeld(t *testing.T) {
	f := newOperationFixture(t)
	slots := &f.issuer.Gateway.Slots
	keys := []string{"total", "business_line:biz", "name:biz:brief"}
	checks := 0
	d := f.issuer.Gateway.Deletions
	f.issuer.Gateway.Deletions = operationDeletions{d, func(ctx context.Context, bl, eu string) (*lifecycle.EndUserTombstone, error) {
		checks++
		if checks == 2 {
			for _, key := range keys {
				if _, err := slots.Acquire(t.Context(), key, 1, 0); !errors.Is(err, model.ErrBusy) {
					t.Fatalf("复查前没有持有 %s：%v", key, err)
				}
			}
			f.clock.Advance(time.Second)
		}
		return d.GetEndUser(ctx, bl, eu)
	}}
	if err := f.run(t.Context(), f.principal(t, "", time.Second), func(_ context.Context, a operation.Admitter) {
		if h, err := a.Begin(a.Selection()); h != nil || !errors.Is(err, operation.ErrIdentityExpired) {
			t.Fatalf("复查期间过期后签发 %v, %v", h, err)
		}
	}); !errors.Is(err, operation.ErrIdentityExpired) || checks != 2 {
		t.Fatalf("入口返回 %v，复查 %d 次", err, checks)
	}
	for _, key := range keys {
		release, err := slots.Acquire(t.Context(), key, 1, 0)
		if err != nil {
			t.Fatalf("名额 %s 未释放：%v", key, err)
		}
		release()
	}
}

func TestNamedOperationUsesSingleRequestModelSnapshot(t *testing.T) {
	f := newOperationFixture(t)
	in := &model.Request{Model: "p/brief", System: "模板", MaxTokens: 999, TopLogprobs: 9,
		Messages: []model.Message{{Content: model.TextBlocks("替换输入")}},
		Tools:    []model.ToolSpec{{Name: "换目的端"}},
	}
	f.issuer.Gateway.Model = generate(func(_ context.Context, got *model.Request, _ func(model.Delta)) (*model.Response, error) {
		in.Model = "p/caller-changed"
		if got == in || got.Model != "p/brief" || got.MaxTokens != 50 || got.TopLogprobs != 0 || len(got.Tools) != 0 ||
			len(got.Messages) != 1 || model.Text(got.Messages[0].Content) != f.req.Input {
			t.Fatalf("派发未使用受信快照 %+v", got)
		}
		got.Model = "p/provider-changed"
		return &model.Response{Usage: &v1.Usage{InputTokens: 1}}, nil
	})
	if err := f.run(t.Context(), f.principal(t, "", time.Minute), func(_ context.Context, a operation.Admitter) {
		h, err := a.Begin(a.Selection())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Generate(in); err != nil {
			t.Fatal(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := f.store.Report(t.Context(), usage.Query{BusinessLine: "biz", EndUser: "u",
		From: f.clock.Now().Add(-time.Minute), To: f.clock.Now().Add(time.Minute), GroupBy: usage.ByModel})
	if err != nil || len(rows) != 1 || rows[0].Key != "p/brief" {
		t.Fatalf("计量未使用同一模型 %v, %v", rows, err)
	}
}

func TestNamedOperationEnforcesModerationAndErasure(t *testing.T) {
	for _, stage := range []string{"input", "system", "output", "provider_error", "response_and_error"} {
		t.Run(stage, func(t *testing.T) {
			f := newOperationFixture(t)
			g := f.issuer.Gateway
			g.Moderator = moderation.Mock{Terms: []string{"blocked"}}
			system := "模板"
			switch stage {
			case "input":
				f.req.Input = "blocked"
			case "system":
				system = "blocked"
			}
			g.Model = generate(func(ctx context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
				f.calls++
				resp := &model.Response{Content: model.TextBlocks(`{"text":"blo\u0063ked"}`), Usage: &v1.Usage{InputTokens: 1}}
				if stage == "response_and_error" {
					if _, err := g.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "delete", RequestedAt: f.clock.Now()}); err != nil {
						t.Fatal(err)
					}
				}
				if stage == "provider_error" || stage == "response_and_error" {
					return resp, errors.New("private provider error")
				}
				return resp, nil
			})
			out, err := f.issuer.Run(auth.WithPrincipal(t.Context(), f.principal(t, "", time.Minute)), f.req, func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
				h, err := a.Begin(a.Selection())
				if err != nil {
					return nil, err
				}
				resp, err := h.Generate(&model.Request{Model: "p/brief", System: system})
				if resp != nil && (resp.Text != "" || resp.Usage.GetInputTokens() != 1) {
					t.Fatalf("失败调用交付了正文或丢失用量 %+v", resp)
				}
				if stage == "provider_error" && !errors.Is(err, oneshotapi.ErrProvider) {
					t.Fatalf("提供商错误详情进入了 L1：%v", err)
				}
				if stage == "response_and_error" && !errors.Is(err, operation.ErrDeleted) {
					t.Fatalf("提供商返回响应和错误后跳过墓碑复查 %v", err)
				}
				if resp == nil {
					return nil, err
				}
				return &oneshotapi.Result{Usage: resp.Usage}, err
			})
			want, calls := error(moderation.ErrRejected), 0
			switch stage {
			case "system":
				want = oneshotapi.ErrNotFound
			case "output":
				calls = 1
			case "provider_error":
				want, calls = oneshotapi.ErrProvider, 1
			case "response_and_error":
				want, calls = oneshotapi.ErrNotFound, 1
			}
			if !errors.Is(err, want) || f.calls != calls || calls == 1 && (out == nil || out.Usage.GetInputTokens() != 1) {
				t.Fatalf("审核结果 %v %v，调用 %d 次", out, err, f.calls)
			}
		})
	}
}

func TestNamedOperationRejectsUnreviewedFinalOutput(t *testing.T) {
	f := newOperationFixture(t)
	f.issuer.Gateway.Model = generate(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
		return &model.Response{Content: model.TextBlocks(`{"safe":true}`), Usage: &v1.Usage{InputTokens: 1}}, nil
	})
	principal := auth.WithPrincipal(t.Context(), f.principal(t, "", time.Minute))
	out, err := f.issuer.Run(principal, f.req, func(_ context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
		h, err := a.Begin(a.Selection())
		if err != nil {
			t.Fatal(err)
		}
		resp, err := h.Generate(&model.Request{Model: a.Selection().Model})
		if err != nil {
			t.Fatal(err)
		}
		return &oneshotapi.Result{Model: "other", Output: json.RawMessage(`{"unreviewed":true}`), Usage: resp.Usage}, nil
	})
	if !errors.Is(err, oneshotapi.ErrProvider) || out == nil || out.Output != nil ||
		out.Model != "p/brief" || out.Usage.GetInputTokens() != 1 {
		t.Fatalf("L1 可替换已审核结果：%+v, %v", out, err)
	}
}

func TestNamedOperationDeadlineReleasesSlotsDuringDeletionRecheck(t *testing.T) {
	f := newOperationFixture(t)
	g := f.issuer.Gateway
	f.issuer.TTL = 400 * time.Millisecond
	g.Meter = nil
	modelReturned := false
	g.Model = generate(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
		modelReturned = true
		return &model.Response{Content: model.TextBlocks("private"), Usage: &v1.Usage{InputTokens: 1}}, nil
	})
	entered, unblock := make(chan time.Time, 1), make(chan struct{})
	defer close(unblock)
	d := g.Deletions
	g.Deletions = operationDeletions{d, func(ctx context.Context, bl, eu string) (*lifecycle.EndUserTombstone, error) {
		if modelReturned {
			deadline, _ := ctx.Deadline()
			entered <- deadline
			<-unblock
		}
		return d.GetEndUser(ctx, bl, eu)
	}}
	observed := make(chan time.Time, 1)
	result := make(chan error, 1)
	p := f.principal(t, "", time.Minute)
	go func() {
		_, err := f.issuer.Run(auth.WithPrincipal(t.Context(), p), f.req, func(ctx context.Context, _ oneshotapi.Request, a operation.Admitter) (*oneshotapi.Result, error) {
			deadline, _ := ctx.Deadline()
			observed <- deadline
			h, err := a.Begin(a.Selection())
			if err != nil {
				return nil, err
			}
			resp, err := h.Generate(&model.Request{Model: "p/brief"})
			if resp == nil || resp.Text != "" || resp.Usage.GetInputTokens() != 1 {
				t.Errorf("超时返回含正文或丢失用量 %+v", resp)
			}
			return nil, err
		})
		result <- err
	}()
	select {
	case got := <-entered:
		if want := <-observed; got.IsZero() || !got.Equal(want) {
			t.Fatalf("复查截止 %v，原截止 %v", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未进入复查")
	}
	for _, key := range []string{"total", "business_line:biz", "name:biz:brief"} {
		release, err := g.Slots.Acquire(t.Context(), key, 1, time.Second)
		if err != nil {
			t.Fatalf("复查卡住时名额 %s 未释放：%v", key, err)
		}
		release()
	}
	unblock <- struct{}{}
	if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("复查超时返回 %v", err)
	}
}
