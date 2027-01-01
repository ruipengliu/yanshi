// Package httpapi 通过 HTTP/JSON 与 SSE 提供会话及执行控制面接口。
//
// 业务路由由 Server.routes 注册，Server.Handler 另装配步令牌快照端点、公钥与探针。
// JWT 模式下，业务接口校验业务线签发的身份令牌与资源归属，快照端点独立校验步令牌。
package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/ruipengliu/yanshi/api/controljson"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type Server struct {
	Outbox outbox.Reader
	// OutboxTokens 是各网关共享的 Outbox 令牌密钥环。
	OutboxTokens *outbox.TokenCodec
	// OutboxWait 默认 25 秒；OutboxRecheck 默认 1 秒，独立于通知以保证水位推进后的活性。
	OutboxWait    time.Duration
	OutboxRecheck time.Duration
	// Auth 校验令牌；nil 时等同 auth.Insecure（信任自报身份，仅限回环地址开发）。
	Auth auth.Verifier
	// ClientAccess 限制端侧用户令牌的建会话权限与默认拒绝路由白名单；为 nil 时沿用默认策略。
	ClientAccess auth.ClientAccessPolicy
	Service      *service.Service
	// KernelJWKS 非 nil 时对外提供内核凭据的公钥集，供能力适配器拉取。
	KernelJWKS http.Handler
	// ExecutionNegotiation 启用仅业务线服务可调用的执行接口。
	ExecutionNegotiation http.Handler
	ExecutionMandatory   v1.MandatoryValidator
	DecideRequest        decideRequest
	Live                 live.Bus
	// Nodes 为 nil 时不提供 Node 相关信息。
	Nodes node.Directory
	// Artifacts 为 nil 时不提供工件接口。
	Artifacts *artifact.Service
	// Targets 非 nil 时提供纯 L0 执行目标只读发现接口（GET /v1/targets）。
	Targets target.Registry
	// Feeds 非 nil 时，本进程同一 Session 的事件流共用一个读者（feed.Hub）。
	Feeds *feed.Hub
	// DisableSchedules 为 true 时禁用内置定时唤醒接口，返回 501。
	DisableSchedules bool
	// RateLimiter 非 nil 时对已鉴权的业务请求施加每用户/每业务线令牌桶与并发流上限。
	RateLimiter Limiter
	// IsUnavailable 非 nil 时识别第三方存储后端的瞬时不可用错误，映射为 HTTP 503。
	IsUnavailable func(error) bool
	Logger        *slog.Logger

	streamsMu     sync.Mutex
	activeStreams map[*sseStream]struct{}
}

type sseStream struct {
	businessLine string
	cancel       context.CancelFunc
}

func (s *Server) trackStream(businessLine string, cancel context.CancelFunc) func() {
	entry := &sseStream{businessLine: businessLine, cancel: cancel}
	s.streamsMu.Lock()
	if s.activeStreams == nil {
		s.activeStreams = make(map[*sseStream]struct{})
	}
	s.activeStreams[entry] = struct{}{}
	s.streamsMu.Unlock()
	return func() {
		s.streamsMu.Lock()
		delete(s.activeStreams, entry)
		s.streamsMu.Unlock()
	}
}

// DisconnectBusinessLines 在业务线热更新变更或移除时主动断开受影响的 SSE 流，迫使客户端重连重验。
func (s *Server) DisconnectBusinessLines(changed map[string]bool) {
	if s == nil || len(changed) == 0 {
		return
	}
	s.streamsMu.Lock()
	for entry := range s.activeStreams {
		if entry.businessLine != "" && changed[entry.businessLine] {
			entry.cancel()
		}
	}
	s.streamsMu.Unlock()
}

// DisconnectAll 在网关优雅停机时主动结束所有活跃 SSE 流，避免阻塞 HTTP Server 排空。
func (s *Server) DisconnectAll() {
	if s == nil {
		return
	}
	s.streamsMu.Lock()
	for entry := range s.activeStreams {
		entry.cancel()
	}
	s.streamsMu.Unlock()
}

// routes 是需要鉴权的业务接口；授权矩阵测试据此检查每个接口都被覆盖。
func (s *Server) routes() map[string]http.HandlerFunc {
	routes := map[string]http.HandlerFunc{
		"GET /v1/outbox/partitions":                                      s.discoverOutbox,
		"GET /v1/outbox/partitions/{handle}/events":                      s.readOutbox,
		"GET /v1/outbox/partitions/{handle}/recovery":                    s.recoverOutbox,
		"POST /v1/sessions":                                              s.create,
		"GET /v1/sessions":                                               s.list,
		"GET /v1/sessions/{id}":                                          s.get,
		"POST /v1/sessions/{id}/close":                                   s.close,
		"DELETE /v1/sessions/{id}":                                       s.delete,
		"DELETE /v1/end_users/{id}":                                      s.deleteEndUser,
		"GET /v1/sessions/{id}/deletion":                                 s.sessionDeletion,
		"GET /v1/deletions/{id}":                                         s.deletion,
		"POST /v1/sessions/{id}/inputs":                                  s.submit,
		"GET /v1/sessions/{id}/inputs":                                   s.inputStatus,
		"POST /v1/sessions/{id}/executions/{exec_id}/interrupt":          s.interrupt,
		"GET /v1/sessions/{id}/events":                                   s.events,
		"GET /v1/sessions/{id}/stream":                                   s.stream,
		"POST /v1/sessions/{id}/approvals/{effect_id}":                   s.decide,
		"POST /v1/sessions/{id}/effects/{effect_id}/cancel":              s.cancelEffect,
		"POST /v1/sessions/{id}/interactions/{interaction_id}/responses": s.respondInteraction,
		"POST /v1/sessions/{id}/schedules":                               s.createSchedule,
		"GET /v1/sessions/{id}/schedules":                                s.listSchedules,
		"DELETE /v1/sessions/{id}/schedules/{schedule_id}":               s.cancelSchedule,
		"GET /v1/nodes":                                                  s.listNodes,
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
		routes["GET /v1/targets"] = s.listTargets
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
	mux.Handle("/v1/", auth.Middleware(v, api))
	// 步令牌溢出快照端点独立于业务 JWT 中间件，仅接受步令牌。
	mux.Handle("POST /v1/snapshots", instrument("POST /v1/snapshots", s.putSnapshot))
	mux.Handle("GET /v1/snapshots/{id}", instrument("GET /v1/snapshots/{id}", s.getSnapshot))
	if s.KernelJWKS != nil {
		mux.Handle("GET /.well-known/yanshi-jwks.json", s.KernelJWKS)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

// ClassifyClientRoute 返回路由模式对应的端侧能力组归类。
// serviceOnly 为 true 表示该路由仅面向业务线服务或内部协议；known 为 false 表示未登记的未知路由（默认拒绝）。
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
	case "POST /v1/sessions/{id}/executions/{exec_id}/interrupt":
		return auth.RouteSessionsInterrupt, false, true
	case "POST /v1/sessions/{id}/close":
		return auth.RouteSessionsClose, false, true
	case "DELETE /v1/sessions/{id}":
		return auth.RouteSessionsDelete, false, true
	case "POST /v1/sessions/{id}/approvals/{effect_id}":
		return auth.RouteSessionsApprovals, false, true
	case "POST /v1/sessions/{id}/interactions/{interaction_id}/responses":
		return auth.RouteSessionsAnswers, false, true
	case "POST /v1/sessions/{id}/effects/{effect_id}/cancel":
		return auth.RouteSessionsBackground, false, true
	case "POST /v1/sessions/{id}/schedules", "GET /v1/sessions/{id}/schedules", "DELETE /v1/sessions/{id}/schedules/{schedule_id}":
		return auth.RouteSchedules, false, true
	case "POST /v1/sessions/{id}/artifacts", "GET /v1/sessions/{id}/artifacts", "GET /v1/artifacts/{id}", "GET /v1/artifacts/{id}/meta":
		return auth.RouteArtifacts, false, true
	case "GET /v1/nodes":
		return auth.RouteNodes, false, true
	case executionCheckRoute, "GET /v1/outbox/partitions", "GET /v1/outbox/partitions/{handle}/events", "GET /v1/outbox/partitions/{handle}/recovery",
		"GET /v1/targets",
		"DELETE /v1/end_users/{id}",
		"GET /v1/sessions/{id}/deletion", "GET /v1/deletions/{id}",
		"POST /v1/executions/negotiate",
		"GET /v1/sessions/{id}/executions/{exec_id}",
		"POST /v1/sessions/{id}/executions/{exec_id}/decide",
		"POST /v1/sessions/{id}/executions/{exec_id}/proposals":
		return "", true, true
	default:
		return "", false, false
	}
}

func (s *Server) enforceClientAccess(pattern string, next http.HandlerFunc) http.HandlerFunc {
	group, serviceOnly, known := ClassifyClientRoute(pattern)
	return func(w http.ResponseWriter, r *http.Request) {
		p := principal(r)
		if checker, ok := s.Auth.(auth.AuthzVersionChecker); ok && !p.Unrestricted && !checker.IsAuthzCurrent(p) {
			writeJSON(w, http.StatusUnauthorized, newErrorResponse(auth.ErrUnauthenticated.Error(), codeUnauthenticated, ""))
			return
		}
		if s.ClientAccess == nil {
			next(w, r)
			return
		}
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

// Unwrap 让 http.ResponseController 找到底层连接（步令牌端点据此设置读请求体的时限）。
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
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if pm, ok := v.(proto.Message); ok {
		raw, err := marshalControlJSON(pm)
		if err != nil {
			// 在提交响应头前失败。错误可能包含用户内容，禁止记录原文或递归编码。
			slog.Error("control response encoding failed", "err_code", "control_json_encode")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":"request failed","code":"internal"}`+"\n")
			return
		}
		w.WriteHeader(code)
		_, _ = w.Write(raw) //nolint:gosec // G705: application/json serialized by marshalControlJSON
		return
	}
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func decode(r *http.Request, v any) error {
	body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, 8<<20))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return artifact.ErrTooLarge
		}
		return service.ErrInvalid
	}
	return decodeObject(body, v)
}

// 控制面请求只接受单个对象。内嵌的原始 JSON 由各字段的协议单独校验。
func decodeObject(body []byte, v any) error {
	opts := []jsonv2.Options{jsonv2.RejectUnknownMembers(true)}
	if pm, ok := v.(proto.Message); ok {
		desc := pm.ProtoReflect().Descriptor()
		// 关闭会话的旧客户端既可能不发请求体，也可能将空值编码为 null。
		if controljson.OptionalBody(desc) && (len(body) == 0 || bytes.Equal(bytes.Trim(body, " \t\n\r"), []byte("null"))) {
			return nil
		}
		opts = append(opts, jsonv2.WithUnmarshalers(controlUnmarshalers(desc)))
	}
	body = bytes.TrimLeft(body, " \t\n\r")
	// json/v2 默认拒绝重复键、大小写别名、非法 UTF-8 和第二个 JSON 值。
	if len(body) == 0 || body[0] != '{' || jsonv2.Unmarshal(body, v, opts...) != nil {
		return service.ErrInvalid
	}
	return nil
}

// 对直接解码为控制面 proto 的请求，保留内联正文的原始字节，避免改变摘要。
func controlUnmarshalers(desc protoreflect.MessageDescriptor) *jsonv2.Unmarshalers {
	return jsonv2.JoinUnmarshalers(
		jsonv2.UnmarshalFunc(func(raw []byte, n *uint64) error {
			return (*controljson.Uint64)(n).UnmarshalJSON(raw)
		}),
		jsonv2.UnmarshalFromFunc(func(dec *jsontext.Decoder, dst *[]byte) error {
			f := desc.Fields().ByName(protoreflect.Name(dec.StackPointer().LastToken()))
			if f == nil || !controljson.Field(f).RawJSON {
				return errors.ErrUnsupported
			}
			raw, err := dec.ReadValue()
			if err != nil {
				return err
			}
			*dst = bytes.Clone(raw)
			return nil
		}),
	)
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
