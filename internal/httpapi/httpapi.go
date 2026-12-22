// Package httpapi 通过 HTTP/JSON 与 SSE 提供会话及业务接口。
//
// 业务路由由 Server.routes 注册，Server.Handler 另装配模型端点、公钥和探针。
// JWT 模式下，业务接口校验业务线签发的身份令牌与资源归属，模型端点独立校验步令牌。
// 重试、错误和恢复语义见 docs/guides/api.md。
package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/extloop"
	"yanshi/internal/faults"
	"yanshi/internal/feed"
	"yanshi/internal/grant"
	"yanshi/internal/live"
	"yanshi/internal/metrics"
	"yanshi/internal/node"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/outbox"
	"yanshi/internal/service"
	"yanshi/internal/target"
	"yanshi/internal/usage"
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
	ClientAccess *auth.ClientAccess
	Service      *service.Service
	// Oneshots 是受信的单次调用入口，由装配层绑定本次请求再调用 L1。
	Oneshots oneshotapi.Caller
	// LoopModels 非 nil 时提供外部循环的模型端点（ADR-0063）。它不经令牌中间件，只接受步令牌。
	LoopModels    http.Handler
	ModelEndpoint *extloop.Endpoint
	// KernelJWKS 非 nil 时对外提供内核凭据的公钥集，供能力适配器拉取。
	KernelJWKS http.Handler
	// ExecutionNegotiation 启用仅业务线服务可调用的执行接口。
	ExecutionNegotiation http.Handler
	ExecutionMandatory   v1.MandatoryValidator
	ExecutionOptions     executionOptions
	Live                 live.Bus
	// Nodes 为 nil 时不提供 Node 相关信息。
	Nodes node.Directory
	// Artifacts 为 nil 时不提供工件接口。
	Artifacts *artifact.Service
	// Memory 为 nil 时不提供 Memory 与旧 Grant 接口。
	Memory Memory
	// Targets 非 nil 时提供纯 L0 执行目标只读发现接口（GET /v2/targets）。
	Targets target.Registry
	// Grants 非 nil 时提供领域中立跨业务线授权接口（/v2/grants）。
	Grants *grant.Authority
	// Usage 为 nil 时不提供用量接口；配额取自 Service.Quotas（ADR-0019）。
	Usage usage.Store
	// Feeds 非 nil 时，本进程同一 Session 的事件流共用一个读者（feed.Hub）。
	Feeds *feed.Hub
	// Faults 非 nil 时注册调试接口（/v1/debug/*，serve -faults，ADR-0033）。
	Faults *faults.Injector
	// Speech 为 nil 或未配置提供商时，语音识别与播报接口返回 501。
	Speech Speech
	Logger *slog.Logger
}

// routes 是全部需要鉴权的接口；授权矩阵测试据此检查每个接口都被覆盖。
func (s *Server) routes() map[string]http.HandlerFunc {
	routes := map[string]http.HandlerFunc{
		"GET /v1/outbox":                                                 s.readOutbox,
		"GET /v1/outbox/shards":                                          s.outboxShards,
		"GET /v2/outbox/partitions":                                      s.discoverOutboxV2,
		"GET /v2/outbox/partitions/{handle}/events":                      s.readOutboxV2,
		"GET /v2/outbox/partitions/{handle}/recovery":                    s.recoverOutboxV2,
		"POST /v1/oneshots/{name}":                                       s.oneshot,
		"POST /v1/sessions":                                              s.create,
		"GET /v1/sessions":                                               s.list,
		"GET /v1/sessions/{id}":                                          s.get,
		"POST /v1/sessions/{id}/close":                                   s.close,
		"DELETE /v1/sessions/{id}":                                       s.delete,
		"DELETE /v1/end_users/{id}":                                      s.deleteEndUser,
		"PUT /v1/end_users/{id}/tier":                                    s.putTier,
		"DELETE /v1/end_users/{id}/tier":                                 s.deleteTier,
		"PUT /v1/end_users/{id}/consents/{kind}":                         s.putConsent,
		"DELETE /v1/end_users/{id}/consents/{kind}":                      s.deleteConsent,
		"POST /v1/revocations":                                           s.revokeSource,
		"GET /v1/sessions/{id}/deletion":                                 s.sessionDeletion,
		"GET /v1/deletions/{id}":                                         s.deletion,
		"GET /v1/memories":                                               s.listMemories,
		"DELETE /v1/memories/{id}":                                       s.forgetMemory,
		"DELETE /v1/sessions/{id}/memories":                              s.forgetSessionMemories,
		"GET /v1/memories/access":                                        s.memoryAccess,
		"GET /v1/grants":                                                 s.listGrants,
		"POST /v1/grants":                                                s.createGrant,
		"DELETE /v1/grants/{id}":                                         s.revokeGrant,
		"POST /v1/sessions/{id}/inputs":                                  s.submit,
		"GET /v1/sessions/{id}/inputs":                                   s.inputStatus,
		"POST /v1/sessions/{id}/runs/{run}/interrupt":                    s.interrupt,
		"POST /v1/sessions/{id}/transcriptions":                          s.transcribe,
		"POST /v1/sessions/{id}/runs/{run}/speech":                       s.speak,
		"GET /v1/sessions/{id}/events":                                   s.events,
		"GET /v1/sessions/{id}/stream":                                   s.stream,
		"POST /v1/sessions/{id}/approvals/{call}":                        s.decide,
		"POST /v1/sessions/{id}/answers/{call}":                          s.answer,
		"POST /v1/sessions/{id}/interactions/{interaction_id}/responses": s.respondInteraction,
		"POST /v1/sessions/{id}/background/{call}/cancel":                s.cancelBackground,
		"POST /v1/sessions/{id}/schedules":                               s.createSchedule,
		"GET /v1/sessions/{id}/schedules":                                s.listSchedules,
		"DELETE /v1/sessions/{id}/schedules/{schedule_id}":               s.cancelSchedule,
		"GET /v1/nodes":                                                  s.listNodes,
		"GET /v1/quota":                                                  s.quota,
		"GET /v1/usage":                                                  s.usage,
		"POST /v1/sessions/{id}/artifacts":                               s.uploadArtifact,
		"GET /v1/sessions/{id}/artifacts":                                s.listArtifacts,
		"GET /v1/artifacts/{id}":                                         s.downloadArtifact,
		"GET /v1/artifacts/{id}/meta":                                    s.artifactMeta,
	}
	if s.ExecutionNegotiation != nil {
		routes["POST /v1/executions/negotiate"] = s.executionOnly(s.ExecutionNegotiation.ServeHTTP)
		const root = "/v1/sessions/{id}/executions/{exec_id}"
		routes["GET "+root] = s.executionOnly(s.executionStatus)
		routes["POST "+root+"/decide"] = s.executionOnly(s.executionDecide)
		routes["POST "+root+"/proposals"] = s.executionOnly(s.executionProposal)
	}
	if s.Targets != nil {
		routes["GET /v2/targets"] = s.listTargets
	}
	if s.Grants != nil {
		routes["GET /v2/grants"] = s.listDataGrants
		routes["POST /v2/grants"] = s.createDataGrant
		routes["DELETE /v2/grants/{id}"] = s.revokeDataGrant
	}
	for p, h := range s.debugRoutes() {
		routes[p] = h
	}
	return routes
}

// Routes 返回全部需要鉴权的接口模式。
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
	for p, h := range s.routes() {
		api.Handle(p, instrument(p, s.enforceClientAccess(p, h)))
	}
	mux := http.NewServeMux()
	authenticated := auth.Middleware(v, api)
	mux.Handle("/v1/", authenticated)
	mux.Handle("/v2/", authenticated)
	if s.LoopModels != nil {
		p := "POST " + extloop.EndpointPath
		mux.Handle(p, instrument(p, s.LoopModels.ServeHTTP))
	}
	if s.ModelEndpoint != nil {
		for path, handler := range map[string]http.HandlerFunc{
			extloop.ModelBasePath + "/chat/completions":     s.ModelEndpoint.ServeExecutionChat,
			extloop.ModelBasePath + "/speech/transcribe":    s.modelTranscribe,
			extloop.ModelBasePath + "/speech/synthesize":    s.modelSynthesize,
			extloop.ModelBasePath + "/streams/{key}/cancel": s.cancelModelStream,
		} {
			pattern := "POST " + path
			mux.Handle(pattern, instrument(pattern, handler))
		}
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
	case "POST /v1/sessions":
		return auth.RouteSessionsCreate, false, true
	case "GET /v1/sessions", "GET /v1/sessions/{id}", "GET /v1/sessions/{id}/events", "GET /v1/sessions/{id}/inputs":
		return auth.RouteSessionsRead, false, true
	case "POST /v1/sessions/{id}/inputs":
		return auth.RouteSessionsInput, false, true
	case "GET /v1/sessions/{id}/stream":
		return auth.RouteSessionsStream, false, true
	case "POST /v1/sessions/{id}/runs/{run}/interrupt":
		return auth.RouteSessionsInterrupt, false, true
	case "POST /v1/sessions/{id}/close":
		return auth.RouteSessionsClose, false, true
	case "DELETE /v1/sessions/{id}":
		return auth.RouteSessionsDelete, false, true
	case "POST /v1/sessions/{id}/approvals/{call}":
		return auth.RouteSessionsApprovals, false, true
	case "POST /v1/sessions/{id}/answers/{call}", "POST /v1/sessions/{id}/interactions/{interaction_id}/responses":
		return auth.RouteSessionsAnswers, false, true
	case "POST /v1/sessions/{id}/background/{call}/cancel":
		return auth.RouteSessionsBackground, false, true
	case "POST /v1/sessions/{id}/transcriptions", "POST /v1/sessions/{id}/runs/{run}/speech":
		return auth.RouteSessionsSpeech, false, true
	case "POST /v1/sessions/{id}/schedules", "GET /v1/sessions/{id}/schedules", "DELETE /v1/sessions/{id}/schedules/{schedule_id}":
		return auth.RouteSchedules, false, true
	case "POST /v1/oneshots/{name}":
		return auth.RouteOneshots, false, true
	case "GET /v1/memories", "DELETE /v1/memories/{id}", "GET /v1/memories/access":
		return auth.RouteMemories, false, true
	case "GET /v1/grants", "POST /v1/grants", "DELETE /v1/grants/{id}",
		"GET /v2/grants", "POST /v2/grants", "DELETE /v2/grants/{id}":
		return auth.RouteGrants, false, true
	case "POST /v1/sessions/{id}/artifacts", "GET /v1/sessions/{id}/artifacts", "GET /v1/artifacts/{id}", "GET /v1/artifacts/{id}/meta":
		return auth.RouteArtifacts, false, true
	case "GET /v1/nodes":
		return auth.RouteNodes, false, true
	case "GET /v1/quota":
		return auth.RouteQuota, false, true
	case "GET /v1/usage":
		return auth.RouteUsage, false, true
	case "GET /v1/outbox", "GET /v1/outbox/shards",
		"GET /v2/outbox/partitions", "GET /v2/outbox/partitions/{handle}/events", "GET /v2/outbox/partitions/{handle}/recovery",
		"GET /v2/targets",
		"DELETE /v1/end_users/{id}",
		"PUT /v1/end_users/{id}/tier", "DELETE /v1/end_users/{id}/tier",
		"PUT /v1/end_users/{id}/consents/{kind}", "DELETE /v1/end_users/{id}/consents/{kind}",
		"POST /v1/revocations",
		"GET /v1/sessions/{id}/deletion", "GET /v1/deletions/{id}",
		"DELETE /v1/sessions/{id}/memories",
		"POST /v1/executions/negotiate",
		"GET /v1/sessions/{id}/executions/{exec_id}",
		"POST /v1/sessions/{id}/executions/{exec_id}/decide",
		"POST /v1/sessions/{id}/executions/{exec_id}/proposals",
		"GET /v1/debug/faults", "POST /v1/debug/faults", "DELETE /v1/debug/faults", "GET /v1/debug/stats":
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
		case "POST /v1/sessions":
			if !s.ClientAccess.AllowsSessionCreation(p) {
				s.fail(w, fmt.Errorf("%w: session creation forbidden for client token", errForbidden))
				return
			}
		case "POST /v1/sessions/{id}/inputs":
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
		return fmt.Errorf("%w: %v", service.ErrInvalid, err)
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
