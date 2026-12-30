// Package httpapi 通过 HTTP/JSON 与 SSE 提供会话及业务接口。
//
// 业务路由由 Server.routes 注册，Server.Handler 另装配模型端点、公钥和探针。
// JWT 模式下，业务接口校验业务线签发的身份令牌与资源归属，模型端点独立校验步令牌。
package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/faults"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type Server struct {
	Outbox outbox.Reader
	// OutboxTokens 是各网关共享的 v2 令牌密钥环。
	OutboxTokens *outbox.TokenCodec
	// OutboxWait 默认 25 秒；OutboxRecheck 默认 1 秒，独立于通知以保证水位推进后的活性。
	OutboxWait    time.Duration
	OutboxRecheck time.Duration
	// Auth 校验令牌；nil 时等同 auth.Insecure（信任自报身份，仅限回环地址开发）。
	Auth auth.Verifier
	// ClientAccess 限制端侧用户令牌的建会话权限与默认拒绝路由白名单；为 nil 时沿用历史默认策略。
	ClientAccess auth.ClientAccessPolicy
	Service      *service.Service
	// ModelEndpoint 非 nil 时提供纯 v2 步令牌模型网关端点。它不经身份令牌中间件，只接受步令牌。
	ModelEndpoint *modelapi.Endpoint
	// KernelJWKS 非 nil 时对外提供内核凭据的公钥集，供能力适配器拉取。
	KernelJWKS http.Handler
	// ExecutionNegotiation 启用仅业务线服务可调用的执行接口。
	ExecutionNegotiation http.Handler
	ExecutionMandatory   v2.MandatoryValidator
	DecideRequest        decideRequest
	Live                 live.Bus
	// Nodes 为 nil 时不提供 Node 相关信息。
	Nodes node.Directory
	// Artifacts 为 nil 时不提供工件接口。
	Artifacts *artifact.Service
	// Targets 非 nil 时提供纯 L0 执行目标只读发现接口（GET /v2/targets）。
	Targets target.Registry
	// Grants 非 nil 时提供领域中立跨业务线授权接口（/v2/grants）。
	Grants *grant.Authority
	// Usage 为 nil 时不提供用量接口；配额取自 Service.Quotas。
	Usage usage.Store
	// Feeds 非 nil 时，本进程同一 Session 的事件流共用一个读者（feed.Hub）。
	Feeds *feed.Hub
	// Faults 非 nil 时注册调试接口（/v2/debug/*，serve -faults）。
	Faults *faults.Injector
	// Speech 为 nil 或未配置提供商时，语音识别与播报接口返回 501。
	Speech Speech
	// DisableSchedules 为 true 时禁用内置定时调度接口，返回 501（供云定时中台外置场景使用）。
	DisableSchedules bool
	// RateLimiter 非 nil 时对已鉴权的业务请求施加每用户/每业务线令牌桶与并发流上限。
	RateLimiter Limiter
	Logger      *slog.Logger
}

// routes 是需要鉴权的业务接口；授权矩阵测试据此检查每个接口都被覆盖。
func (s *Server) routes() map[string]http.HandlerFunc {
	routes := map[string]http.HandlerFunc{
		"GET /v2/outbox/partitions":                                      s.discoverOutboxV2,
		"GET /v2/outbox/partitions/{handle}/events":                      s.readOutboxV2,
		"GET /v2/outbox/partitions/{handle}/recovery":                    s.recoverOutboxV2,
		"POST /v2/sessions":                                              s.create,
		"GET /v2/sessions":                                               s.list,
		"GET /v2/sessions/{id}":                                          s.get,
		"POST /v2/sessions/{id}/close":                                   s.close,
		"DELETE /v2/sessions/{id}":                                       s.delete,
		"DELETE /v2/end_users/{id}":                                      s.deleteEndUser,
		"PUT /v2/end_users/{id}/tier":                                    s.putTier,
		"DELETE /v2/end_users/{id}/tier":                                 s.deleteTier,
		"PUT /v2/end_users/{id}/consents/{kind}":                         s.putConsent,
		"DELETE /v2/end_users/{id}/consents/{kind}":                      s.deleteConsent,
		"POST /v2/revocations":                                           s.revokeSource,
		"GET /v2/sessions/{id}/deletion":                                 s.sessionDeletion,
		"GET /v2/deletions/{id}":                                         s.deletion,
		"POST /v2/sessions/{id}/inputs":                                  s.submit,
		"GET /v2/sessions/{id}/inputs":                                   s.inputStatus,
		"POST /v2/sessions/{id}/executions/{exec_id}/interrupt":          s.interrupt,
		"POST /v2/sessions/{id}/transcriptions":                          s.transcribe,
		"POST /v2/sessions/{id}/executions/{exec_id}/speech":             s.speak,
		"GET /v2/sessions/{id}/events":                                   s.events,
		"GET /v2/sessions/{id}/stream":                                   s.stream,
		"POST /v2/sessions/{id}/approvals/{effect_id}":                   s.decide,
		"POST /v2/sessions/{id}/effects/{effect_id}/cancel":              s.cancelEffect,
		"POST /v2/sessions/{id}/interactions/{interaction_id}/responses": s.respondInteraction,
		"POST /v2/sessions/{id}/schedules":                               s.createSchedule,
		"GET /v2/sessions/{id}/schedules":                                s.listSchedules,
		"DELETE /v2/sessions/{id}/schedules/{schedule_id}":               s.cancelSchedule,
		"GET /v2/nodes":                                                  s.listNodes,
		"GET /v2/quota":                                                  s.quota,
		"GET /v2/usage":                                                  s.usage,
		"POST /v2/sessions/{id}/artifacts":                               s.uploadArtifact,
		"GET /v2/sessions/{id}/artifacts":                                s.listArtifacts,
		"GET /v2/artifacts/{id}":                                         s.downloadArtifact,
		"GET /v2/artifacts/{id}/meta":                                    s.artifactMeta,
	}
	if s.ExecutionNegotiation != nil {
		routes["POST /v2/executions/negotiate"] = s.executionOnly(s.ExecutionNegotiation.ServeHTTP)
		const root = "/v2/sessions/{id}/executions/{exec_id}"
		routes["GET "+root] = s.executionOnly(s.executionStatus)
		routes["POST "+root+"/decide"] = s.executionOnly(s.executionDecide)
		routes["POST "+root+"/proposals"] = s.executionOnly(s.executionProposal)
	}
	if s.Targets != nil {
		routes["GET /v2/targets"] = s.listTargets
	}
	routes["GET /v2/grants"] = s.listDataGrants
	routes["POST /v2/grants"] = s.createDataGrant
	routes["DELETE /v2/grants/{id}"] = s.revokeDataGrant
	for p, h := range s.debugRoutes() {
		routes[p] = h
	}
	return routes
}

// Routes 返回需要鉴权的业务接口模式。
func (s *Server) Routes() []string {
	var out []string
	for p := range s.routes() {
		out = append(out, p)
	}
	return out
}

func (s *Server) Handler() http.Handler {
	v := s.Auth
	if v == nil {
		v = auth.Insecure{}
	}
	api := http.NewServeMux()
	// 内部复核与业务接口共用鉴权和指标，单独验证接收方授权矩阵。
	routes := s.routes()
	routes[executionCheckRoute] = s.checkExecution
	for p, h := range routes {
		api.Handle(p, instrument(p, s.enforceClientAccess(p, s.rateLimit(p, h))))
	}
	mux := http.NewServeMux()
	mux.Handle("/v2/", auth.Middleware(v, api))
	if s.ModelEndpoint != nil {
		for path, handler := range map[string]http.HandlerFunc{
			modelapi.ModelBasePath + "/chat/completions":     s.modelChat,
			modelapi.ModelBasePath + "/speech/transcribe":    s.modelTranscribe,
			modelapi.ModelBasePath + "/speech/synthesize":    s.modelSynthesize,
			modelapi.ModelBasePath + "/streams/{key}/cancel": s.cancelModelStream,
		} {
			pattern := "POST " + path
			mux.Handle(pattern, instrument(pattern, handler))
		}
		mux.Handle("POST "+modelapi.ModelBasePath+"/snapshots", instrument("POST "+modelapi.ModelBasePath+"/snapshots", s.putModelSnapshot))
		mux.Handle("GET "+modelapi.ModelBasePath+"/snapshots/{id}", instrument("GET "+modelapi.ModelBasePath+"/snapshots/{id}", s.getModelSnapshot))
	}
	if s.KernelJWKS != nil {
		mux.Handle("GET /.well-known/yanshi-jwks.json", s.KernelJWKS)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

// ClassifyClientRoute 返回路由模式对应的端侧能力组归类。
// serviceOnly 为 true 表示该路由仅面向业务线服务或运维调试；known 为 false 表示未登记的未知路由（默认拒绝）。
func ClassifyClientRoute(pattern string) (group string, serviceOnly bool, known bool) {
	switch pattern {
	case "POST /v2/sessions":
		return auth.RouteSessionsCreate, false, true
	case "GET /v2/sessions", "GET /v2/sessions/{id}", "GET /v2/sessions/{id}/events", "GET /v2/sessions/{id}/inputs":
		return auth.RouteSessionsRead, false, true
	case "POST /v2/sessions/{id}/inputs":
		return auth.RouteSessionsInput, false, true
	case "GET /v2/sessions/{id}/stream":
		return auth.RouteSessionsStream, false, true
	case "POST /v2/sessions/{id}/executions/{exec_id}/interrupt":
		return auth.RouteSessionsInterrupt, false, true
	case "POST /v2/sessions/{id}/close":
		return auth.RouteSessionsClose, false, true
	case "DELETE /v2/sessions/{id}":
		return auth.RouteSessionsDelete, false, true
	case "POST /v2/sessions/{id}/approvals/{effect_id}":
		return auth.RouteSessionsApprovals, false, true
	case "POST /v2/sessions/{id}/interactions/{interaction_id}/responses":
		return auth.RouteSessionsAnswers, false, true
	case "POST /v2/sessions/{id}/effects/{effect_id}/cancel":
		return auth.RouteSessionsBackground, false, true
	case "POST /v2/sessions/{id}/transcriptions", "POST /v2/sessions/{id}/executions/{exec_id}/speech":
		return auth.RouteSessionsSpeech, false, true
	case "POST /v2/sessions/{id}/schedules", "GET /v2/sessions/{id}/schedules", "DELETE /v2/sessions/{id}/schedules/{schedule_id}":
		return auth.RouteSchedules, false, true
	case "GET /v2/grants", "POST /v2/grants", "DELETE /v2/grants/{id}":
		return auth.RouteGrants, false, true
	case "POST /v2/sessions/{id}/artifacts", "GET /v2/sessions/{id}/artifacts", "GET /v2/artifacts/{id}", "GET /v2/artifacts/{id}/meta":
		return auth.RouteArtifacts, false, true
	case "GET /v2/nodes":
		return auth.RouteNodes, false, true
	case "GET /v2/quota":
		return auth.RouteQuota, false, true
	case "GET /v2/usage":
		return auth.RouteUsage, false, true
	case executionCheckRoute, "GET /v2/outbox/partitions", "GET /v2/outbox/partitions/{handle}/events", "GET /v2/outbox/partitions/{handle}/recovery",
		"GET /v2/targets",
		"DELETE /v2/end_users/{id}",
		"PUT /v2/end_users/{id}/tier", "DELETE /v2/end_users/{id}/tier",
		"PUT /v2/end_users/{id}/consents/{kind}", "DELETE /v2/end_users/{id}/consents/{kind}",
		"POST /v2/revocations",
		"GET /v2/sessions/{id}/deletion", "GET /v2/deletions/{id}",
		"POST /v2/executions/negotiate",
		"GET /v2/sessions/{id}/executions/{exec_id}",
		"POST /v2/sessions/{id}/executions/{exec_id}/decide",
		"POST /v2/sessions/{id}/executions/{exec_id}/proposals",
		"GET /v2/debug/faults", "POST /v2/debug/faults", "DELETE /v2/debug/faults", "GET /v2/debug/stats":
		return "", true, true
	default:
		return "", false, false
	}
}

func (s *Server) enforceClientAccess(pattern string, next http.HandlerFunc) http.HandlerFunc {
	group, serviceOnly, known := ClassifyClientRoute(pattern)
	return func(w http.ResponseWriter, r *http.Request) {
		if s.ClientAccess == nil {
			next(w, r)
			return
		}
		p := principal(r)
		if p.Unrestricted || p.Service() {
			next(w, r)
			return
		}
		if !known {
			s.fail(w, fmt.Errorf("%w: route not allowed for client token", errForbidden))
			return
		}
		if serviceOnly {
			if !s.ClientAccess.AllowsRoute(p, "") {
				s.fail(w, fmt.Errorf("%w: service route forbidden for client token", errForbidden))
				return
			}
			next(w, r)
			return
		}
		switch pattern {
		case "POST /v2/sessions":
			if !s.ClientAccess.AllowsSessionCreation(p) {
				s.fail(w, fmt.Errorf("%w: session creation forbidden for client token", errForbidden))
				return
			}
		case "POST /v2/sessions/{id}/inputs":
			if !s.ClientAccess.AllowsRoute(p, auth.RouteSessionsInput) && !s.ClientAccess.AllowsRoute(p, auth.RouteSessionsRedo) {
				s.fail(w, fmt.Errorf("%w: input/redo route forbidden for client token", errForbidden))
				return
			}
		default:
			if !s.ClientAccess.AllowsRoute(p, group) {
				s.fail(w, fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, group))
				return
			}
		}
		next(w, r)
	}
}

// statusWriter 记录响应码；保留 Flush 以支持 SSE。
type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) { w.code = code; w.ResponseWriter.WriteHeader(code) }

// Unwrap 让 http.ResponseController 找到底层连接（外部循环的模型端点据此设置读请求体的时限）。
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// instrument 按路由模式记录请求数与耗时（模式而非路径，避免标签基数随 ID 增长）。
func instrument(route string, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, _, ok := tracing.ExtractHTTP(r)
		if ok {
			r = r.WithContext(ctx)
			tracing.InjectHTTP(ctx, w.Header())
		}
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		h(sw, r)
		metrics.HTTPRequests.WithLabelValues(route, strconv.Itoa(sw.code)).Inc()
		metrics.HTTPDuration.WithLabelValues(route).Observe(metrics.Since(start))
	})
}

func principal(r *http.Request) auth.Principal {
	p, _ := auth.FromContext(r.Context())
	return p
}

// owned 返回只能作用于调用方 Session 的 ctx（service.WithAccess）：写操作由 Service 读取 Session 时一并校验归属，
// 不必先读一遍。
func owned(r *http.Request) context.Context {
	return service.WithAccess(r.Context(), principal(r).Allows)
}

// claim 返回调用方以 (businessLine, endUser) 身份行事时实际生效的值：令牌中有的以令牌为准，
// 请求中自报的值只能为空或与令牌一致。服务令牌须由请求给出 endUser。
func claim(p auth.Principal, businessLine, endUser string) (string, string, error) {
	if p.Unrestricted {
		return businessLine, endUser, nil
	}
	if businessLine != "" && businessLine != p.BusinessLine {
		return "", "", fmt.Errorf("%w: business_line does not match token", errForbidden)
	}
	if p.EndUser != "" {
		if endUser != "" && endUser != p.EndUser {
			return "", "", fmt.Errorf("%w: end_user does not match token", errForbidden)
		}
		endUser = p.EndUser
	}
	if endUser == "" {
		return "", "", fmt.Errorf("%w: end_user is required for service tokens", service.ErrInvalid)
	}
	return p.BusinessLine, endUser, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func decode(r *http.Request, v any) error {
	if err := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 8<<20)).Decode(v); err != nil {
		return fmt.Errorf("%w: %w", service.ErrInvalid, err)
	}
	return nil
}

func parseUint(s string) (uint64, error) {
	if s == "" {
		return 0, nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %q is not a non-negative integer", service.ErrInvalid, s)
	}
	return n, nil
}

// actor 描述调用方，记入关闭、审批等事件。
func actor(p auth.Principal) string {
	switch {
	case p.Unrestricted:
		return "api"
	case p.Service():
		return "service:" + p.BusinessLine
	}
	return "end_user:" + p.EndUser
}

// businessLineOf 返回只接受服务令牌的接口所作用的业务线：开发模式下取自查询参数。
func businessLineOf(w http.ResponseWriter, r *http.Request, s *Server) (string, bool) {
	p := principal(r)
	switch {
	case p.Unrestricted:
		if bl := r.URL.Query().Get("business_line"); bl != "" {
			return bl, true
		}
		s.fail(w, fmt.Errorf("%w: business_line is required", service.ErrInvalid))
		return "", false
	case p.Service():
		return p.BusinessLine, true
	}
	s.fail(w, fmt.Errorf("%w: a service token is required", errForbidden))
	return "", false
}
