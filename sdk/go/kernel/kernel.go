// Package kernel 是外部业务接入独立 yanshi-kernel（纯 L0 内核）的轻量公开 Go SDK（Go 1.24+，零服务端重依赖）。
// 提供：
//   - DeciderHandler：实现 /negotiate 与 /decide（同时支持单 JSON Proposal 与 application/x-ndjson 草稿流式推流）
//   - CallPrepareHandler：实现 POST /v2/call/prepare 跨进程实时通话初始化
//   - Client：轻量 HTTP 客户端，管理 Session、输入、目标发现、声明式 Consent、跨业务线 Grant 与 EndUser 注销
package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const (
	ContentTypeJSON   = "application/json"
	ContentTypeNDJSON = "application/x-ndjson"
	MaxBodyBytes      = 8 << 20
)

// DraftWriter 允许远端 Decider 在返回最终 Proposal 前流式推送草稿增量。
// 内核 Worker 会统一分配流代次、执行披露门禁并负责 StreamCancelled。
type DraftWriter interface {
	SendDelta(text, reasoning string) error
}

// DeciderFunc 是非流式决策回调。
type DeciderFunc func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error)

// StreamingDeciderFunc 是支持流式草稿推送的决策回调。
type StreamingDeciderFunc func(ctx context.Context, req *v1.DecideRequest, draft DraftWriter) (*v1.Proposal, error)

// DeciderHandler 暴露符合 L0 v2 契约的 /negotiate 与 /decide 端点。
type DeciderHandler struct {
	GuaranteeTier           string
	RequiredSemantics       []string
	SupportedMandatoryKinds []string
	Decide                  StreamingDeciderFunc
}

// NewDeciderMux 返回挂载了 /negotiate 与 /decide 的标准 http.Handler。
func (h DeciderHandler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /negotiate", h.handleNegotiate)
	mux.HandleFunc("POST /decide", h.handleDecide)
	return mux
}

func (h DeciderHandler) handleNegotiate(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(raw) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	var req v1.NegotiateRequest
	if err := protojson.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid negotiate request", http.StatusBadRequest)
		return
	}
	tier := h.GuaranteeTier
	if tier == "" {
		tier = req.GetGuaranteeTier()
		if tier == "" {
			tier = "l0_mediated"
		}
	}
	required := h.RequiredSemantics
	if len(required) == 0 {
		required = req.GetRequiredSemantics()
	}
	mandatory := h.SupportedMandatoryKinds
	if len(mandatory) == 0 {
		mandatory = req.GetSupportedMandatoryKinds()
	}
	resp := &v1.NegotiateResponse{
		ProtocolMajor:           req.GetProtocolMajor(),
		ProtocolMinor:           req.GetProtocolMinor(),
		GuaranteeTier:           tier,
		RequiredSemantics:       required,
		SupportedMandatoryKinds: mandatory,
	}
	b, err := protojson.Marshal(resp)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", ContentTypeJSON)
	_, _ = w.Write(b)
}

func (h DeciderHandler) handleDecide(w http.ResponseWriter, r *http.Request) {
	if h.Decide == nil {
		http.Error(w, "decider not configured", http.StatusNotImplemented)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(raw) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	var req v1.DecideRequest
	if err := protojson.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid decide request", http.StatusBadRequest)
		return
	}
	wantsNDJSON := strings.Contains(r.Header.Get("Accept"), ContentTypeNDJSON)
	flusher, _ := w.(http.Flusher)
	var wroteHeader bool
	dw := &ndjsonDraftWriter{
		enabled: wantsNDJSON,
		writeLine: func(b []byte) error {
			if !wroteHeader {
				w.Header().Set("Content-Type", ContentTypeNDJSON)
				w.WriteHeader(http.StatusOK)
				wroteHeader = true
			}
			if _, err := w.Write(b); err != nil {
				return err
			}
			if flusher != nil {
				flusher.Flush()
			}
			return nil
		},
	}
	prop, err := h.Decide(r.Context(), &req, dw)
	if err != nil {
		if !wroteHeader {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	propBytes, err := protojson.Marshal(prop)
	if err != nil {
		if !wroteHeader {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	if wantsNDJSON && wroteHeader {
		var buf bytes.Buffer
		buf.WriteString(`{"proposal":`)
		buf.Write(propBytes)
		buf.WriteString("}\n")
		_, _ = w.Write(buf.Bytes())
		if flusher != nil {
			flusher.Flush()
		}
		return
	}
	w.Header().Set("Content-Type", ContentTypeJSON)
	_, _ = w.Write(propBytes)
}

type ndjsonDraftWriter struct {
	enabled   bool
	writeLine func([]byte) error
}

func (d *ndjsonDraftWriter) SendDelta(text, reasoning string) error {
	if !d.enabled || (text == "" && reasoning == "") {
		return nil
	}
	line, err := json.Marshal(struct {
		Delta struct {
			Text      string `json:"text,omitempty"`
			Reasoning string `json:"reasoning,omitempty"`
		} `json:"delta"`
	}{
		Delta: struct {
			Text      string `json:"text,omitempty"`
			Reasoning string `json:"reasoning,omitempty"`
		}{Text: text, Reasoning: reasoning},
	})
	if err != nil {
		return err
	}
	return d.writeLine(append(line, '\n'))
}

// NewOutputIntent 构造带有效 RFC 8785 JCS 摘要与安全投影的 EFFECT_KIND_OUTPUT 意图。
func NewOutputIntent(intentID, recipient, text, speechText string) (*v1.EffectIntent, error) {
	if intentID == "" || recipient == "" || text == "" {
		return nil, errors.New("sdk/go/kernel: intentID, recipient, and text are required")
	}
	payload := map[string]string{"text": text}
	texts := []string{text}
	if speechText != "" {
		payload["speech_text"] = speechText
		if speechText != text {
			texts = append(texts, speechText)
		}
	}
	params, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	sha, err := jcs.ParamsSHA256(params)
	if err != nil {
		return nil, err
	}
	return &v1.EffectIntent{
		IntentId:          intentID,
		Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		Recipient:         recipient,
		Resource:          "output://" + recipient + "/" + intentID,
		ParamsJson:        params,
		SafetyProjection: &v1.SafetyProjection{
			Recipient:     recipient,
			PayloadSha256: sha,
			Texts:         texts,
		},
	}, nil
}

// CallPrepareHandler 将业务通话准备回调包装为标准 POST /v2/call/prepare HTTP 处理器。
func CallPrepareHandler(fn func(context.Context, *v2.PrepareCallRequest) (*v2.PrepareCallResponse, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
		if err != nil || len(raw) > MaxBodyBytes {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		var req v2.PrepareCallRequest
		if err := protojson.Unmarshal(raw, &req); err != nil {
			http.Error(w, "invalid prepare call request", http.StatusBadRequest)
			return
		}
		resp, err := fn(r.Context(), &req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		b, err := protojson.Marshal(resp)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", ContentTypeJSON)
		_, _ = w.Write(b)
	})
}

// Client 是面向独立 yanshi-kernel HTTP 网关的轻量客户端。
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

type CreateSessionRequest struct {
	BusinessLine string `json:"business_line,omitempty"`
	EndUser      string `json:"end_user,omitempty"`
	Agent        string `json:"agent"`
	AgentVersion string `json:"agent_version,omitempty"`
}

type SessionResponse struct {
	SessionID string `json:"session_id"`
}

type SubmitInputResponse struct {
	RunID string `json:"run_id"`
}

type TargetSummary struct {
	BusinessLine          string   `json:"business_line"`
	ID                    string   `json:"id"`
	Version               string   `json:"version"`
	Default               bool     `json:"default,omitempty"`
	AllowedModels         []string `json:"allowed_models,omitempty"`
	AllowedRealtimeModels []string `json:"allowed_realtime_models,omitempty"`
	Capabilities          []string `json:"capabilities,omitempty"`
	CallSupported         bool     `json:"call_supported"`
}

type Grant struct {
	ID        string     `json:"id"`
	FromLine  string     `json:"from_line"`
	ToLine    string     `json:"to_line"`
	EndUser   string     `json:"end_user"`
	Scopes    []string   `json:"scopes"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
}

func (c *Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

func (c *Client) doJSON(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", ContentTypeJSON)
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("kernel http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

func (c *Client) ListTargets(ctx context.Context, businessLine string) ([]TargetSummary, error) {
	path := "/v2/targets"
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	var resp struct {
		Targets []TargetSummary `json:"targets"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Targets, nil
}

func (c *Client) CreateSession(ctx context.Context, req CreateSessionRequest) (string, error) {
	var resp SessionResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/sessions", req, &resp); err != nil {
		return "", err
	}
	return resp.SessionID, nil
}

func (c *Client) SubmitText(ctx context.Context, sessionID, text string) (string, error) {
	var resp SubmitInputResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/sessions/"+url.PathEscape(sessionID)+"/inputs", map[string]any{
		"text": text,
	}, &resp)
	return resp.RunID, err
}

func (c *Client) CreateGrant(ctx context.Context, businessLine, endUser, toLine string, scopes []string, expiresAt *time.Time) (*Grant, error) {
	var resp Grant
	err := c.doJSON(ctx, http.MethodPost, "/v2/grants", map[string]any{
		"business_line": businessLine,
		"end_user":      endUser,
		"to_line":       toLine,
		"scopes":        scopes,
		"expires_at":    expiresAt,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) ListGrants(ctx context.Context, businessLine, endUser string) ([]Grant, error) {
	q := url.Values{}
	if businessLine != "" {
		q.Set("business_line", businessLine)
	}
	if endUser != "" {
		q.Set("end_user", endUser)
	}
	path := "/v2/grants"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Grants []Grant `json:"grants"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Grants, nil
}

func (c *Client) RevokeGrant(ctx context.Context, businessLine, endUser, grantID string) error {
	q := url.Values{}
	if businessLine != "" {
		q.Set("business_line", businessLine)
	}
	if endUser != "" {
		q.Set("end_user", endUser)
	}
	path := "/v2/grants/" + url.PathEscape(grantID)
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil)
}

func (c *Client) PutConsent(ctx context.Context, businessLine, endUser, kind string) error {
	path := "/v1/end_users/" + url.PathEscape(endUser) + "/consents/" + url.PathEscape(kind)
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	return c.doJSON(ctx, http.MethodPut, path, nil, nil)
}

func (c *Client) DeleteConsent(ctx context.Context, businessLine, endUser, kind string) error {
	path := "/v1/end_users/" + url.PathEscape(endUser) + "/consents/" + url.PathEscape(kind)
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil)
}

func (c *Client) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	path := "/v1/end_users/" + url.PathEscape(endUser)
	if businessLine != "" {
		path += "?business_line=" + url.QueryEscape(businessLine)
	}
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil)
}
