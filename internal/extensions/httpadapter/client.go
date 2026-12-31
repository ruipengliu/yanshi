// Package httpadapter 实现面向外部独立 HTTP v1 效果适配器的通用受控客户端。
package httpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

const (
	// HTTPPrefix 是外部通用 HTTP v1 效果适配器的路由前缀。
	HTTPPrefix         = "/v1/adapter/"
	adapterTokenHeader = "X-Yanshi-Adapter-Token" //nolint:gosec // G101: HTTP header name, not a credential
	maxResponseBytes   = 1 << 20
	defaultTimeout     = 20 * time.Second
)

// ErrAdapterResponse 表示远端适配器返回了缺失或无法解析的响应。
var (
	ErrAdapterResponse      = errors.New("httpadapter: invalid adapter response")
	errUnsupportedMediaType = errors.New("httpadapter: unsupported media type")
)

// Descriptor 是远端适配器在 /v1/adapter/descriptors 公开的能力声明。
type Descriptor struct {
	AdapterID     string                    `json:"adapter_id"`
	ReceiverID    string                    `json:"receiver_id"`
	BusinessLines []string                  `json:"business_lines,omitempty"`
	Recipient     string                    `json:"recipient"`
	Resource      string                    `json:"resource"`
	Spec          *v1.AdapterCapabilitySpec `json:"spec"`
}

// Client 通过 HTTP v1 契约调用单个外部效果适配器，强制受控派发。
type Client struct {
	adapterID  string
	base       string
	token      string
	http       *http.Client
	preferJSON atomic.Bool
}

// SetUseJSON 显式指定请求优先使用 ProtoJSON（application/json）而非二进制 Protobuf。
func (c *Client) SetUseJSON(v bool) { c.preferJSON.Store(v) }

// UseJSON 报告当前客户端是否使用 ProtoJSON 编码发送请求。
func (c *Client) UseJSON() bool { return c.preferJSON.Load() }

var (
	_ effect.AdapterClient           = (*Client)(nil)
	_ effect.ControlledAdapterClient = (*Client)(nil)
)

// New 构造通用外部效果适配器客户端；禁用重定向并禁止传输层自动重放请求体。
func New(adapterID, baseURL, token string, client *http.Client) (*Client, error) {
	if strings.TrimSpace(adapterID) == "" {
		return nil, effect.ErrInvalid
	}
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || strings.ContainsAny(baseURL, "?#\\") {
		return nil, effect.ErrInvalid
	}
	h := http.Client{Timeout: defaultTimeout}
	if client != nil {
		h = *client
		if h.Timeout == 0 {
			h.Timeout = defaultTimeout
		}
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{
		adapterID: adapterID,
		base:      strings.TrimRight(baseURL, "/"),
		token:     token,
		http:      &h,
	}, nil
}

// AdapterID 返回本客户端绑定的适配器标识。
func (c *Client) AdapterID() string { return c.adapterID }

// Descriptors 拉取远端适配器声明的能力描述符并按 proto 规则严格解码 spec。
func (c *Client) Descriptors(ctx context.Context) ([]Descriptor, error) {
	raw, _, err := c.do(ctx, "descriptors", "application/json", []byte("{}"))
	if err != nil {
		return nil, err
	}
	var items []struct {
		AdapterID     string          `json:"adapter_id"`
		ReceiverID    string          `json:"receiver_id"`
		BusinessLines []string        `json:"business_lines"`
		Recipient     string          `json:"recipient"`
		Resource      string          `json:"resource"`
		Spec          json.RawMessage `json:"spec"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, ErrAdapterResponse
	}
	out := make([]Descriptor, 0, len(items))
	for _, it := range items {
		spec := new(v1.AdapterCapabilitySpec)
		if err := protojson.Unmarshal(it.Spec, spec); err != nil {
			return nil, ErrAdapterResponse
		}
		pb, err := proto.Marshal(spec)
		if err != nil {
			return nil, ErrAdapterResponse
		}
		strict, err := v1.DecodeAdapterCapabilitySpecProto(pb)
		if err != nil {
			return nil, ErrAdapterResponse
		}
		out = append(out, Descriptor{
			AdapterID:     it.AdapterID,
			ReceiverID:    it.ReceiverID,
			BusinessLines: it.BusinessLines,
			Recipient:     it.Recipient,
			Resource:      it.Resource,
			Spec:          strict,
		})
	}
	return out, nil
}

// VerifyCatalog 核对远端描述符与本地目录登记的绑定字段完全一致。
func VerifyCatalog(descriptors []Descriptor, regs []authority.AdapterRegistration) error {
	for _, r := range regs {
		matched := false
		for _, d := range descriptors {
			a, b := r.Spec, d.Spec
			if a == nil || b == nil || a.CapabilityId != b.CapabilityId || a.CapabilityVersion != b.CapabilityVersion {
				continue
			}
			if matched || r.AdapterID != d.AdapterID || r.ReceiverID != d.ReceiverID ||
				(r.Recipient != "" && r.Recipient != d.Recipient) || (r.Resource != "" && r.Resource != d.Resource) ||
				a.CanonicalizerVersion != b.CanonicalizerVersion || a.IdempotencyMode != b.IdempotencyMode ||
				a.IdempotencyWindowSeconds != b.IdempotencyWindowSeconds || a.ReconcileMode != b.ReconcileMode ||
				a.CancelMode != b.CancelMode || a.RequiresPrepare != b.RequiresPrepare ||
				len(d.BusinessLines) > 0 && (r.BusinessLine == "" || !slices.Contains(d.BusinessLines, r.BusinessLine)) {
				return errors.New("httpadapter: descriptor mismatch")
			}
			matched = true
		}
		if !matched {
			return errors.New("httpadapter: missing descriptor for catalog registration")
		}
	}
	return nil
}

// Prepare 在提案绑定前向远端适配器申请不可变命令与同源审批展示清单。
func (c *Client) Prepare(ctx context.Context, req *v1.PrepareRequest) (*v1.PrepareResponse, error) {
	if req == nil {
		return nil, effect.ErrInvalid
	}
	resp := new(v1.PrepareResponse)
	if err := c.callProto(ctx, "prepare", req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// Dispatch 拒绝非受控派发。
func (c *Client) Dispatch(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, adapter.ErrExecutionDenied
}

// DispatchControlled 通过 protobuf 发送受控派发信封并绑定回执证据。
func (c *Client) DispatchControlled(ctx context.Context, row effect.Effect, d *v1.ControlledDispatch) (*effect.Evidence, error) {
	if row.AdapterID != c.adapterID || row.DispatchStage != effect.DispatchStarted || d == nil {
		return nil, effect.ErrInvalid
	}
	resp := new(v1.DispatchResponse)
	if err := c.callProto(ctx, "controlled-dispatch", d, resp); err != nil {
		return nil, err
	}
	return bindEvidence(row, resp.GetEvidence())
}

// Reconcile 主动向远端适配器对账未决效果。
func (c *Client) Reconcile(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if row.AdapterID != c.adapterID || row.DispatchStage != effect.DispatchStarted || row.DispatchEpoch < 0 {
		return nil, effect.ErrInvalid
	}
	resp := new(v1.ReconcileResponse)
	err := c.callProto(ctx, "reconcile", &v1.ReconcileRequest{
		EffectId:          row.EffectID,
		CapabilityId:      row.CapabilityID,
		CapabilityVersion: row.CapabilityVersion,
		DispatchEpoch:     uint64(row.DispatchEpoch),
	}, resp)
	if err != nil {
		return nil, err
	}
	return bindEvidence(row, resp.GetEvidence())
}

// Cancel 请求远端适配器取消已派发效果。
func (c *Client) Cancel(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if row.AdapterID != c.adapterID || row.DispatchStage != effect.DispatchStarted || row.DispatchEpoch < 0 {
		return nil, effect.ErrInvalid
	}
	resp := new(v1.CancelEffectResponse)
	err := c.callProto(ctx, "cancel", &v1.CancelEffectRequest{
		EffectId:          row.EffectID,
		CapabilityId:      row.CapabilityID,
		CapabilityVersion: row.CapabilityVersion,
		DispatchEpoch:     uint64(row.DispatchEpoch),
	}, resp)
	if err != nil {
		return nil, err
	}
	return bindEvidence(row, resp.GetEvidence())
}

func (c *Client) callProto(ctx context.Context, method string, in, out proto.Message) error {
	useJSON := c.preferJSON.Load()
	raw, contentType, err := c.sendMessage(ctx, method, in, useJSON)
	if errors.Is(err, errUnsupportedMediaType) && !useJSON {
		// 415 表示远端在反序列化/执行业务前即拒绝了媒体类型，可安全切换至 ProtoJSON 重试并记住偏好。
		c.preferJSON.Store(true)
		raw, contentType, err = c.sendMessage(ctx, method, in, true)
	}
	if err != nil {
		if errors.Is(err, errUnsupportedMediaType) {
			return ErrAdapterResponse
		}
		return err
	}
	media, _, _ := mime.ParseMediaType(contentType)
	switch media {
	case "application/x-protobuf":
		if err := proto.Unmarshal(raw, out); err != nil {
			return ErrAdapterResponse
		}
	case "application/json", "":
		if err := (protojson.UnmarshalOptions{}).Unmarshal(raw, out); err != nil {
			return ErrAdapterResponse
		}
	default:
		return ErrAdapterResponse
	}
	return nil
}

func (c *Client) sendMessage(ctx context.Context, method string, in proto.Message, useJSON bool) ([]byte, string, error) {
	var (
		payload     []byte
		contentType string
		err         error
	)
	if useJSON {
		payload, err = (protojson.MarshalOptions{}).Marshal(in)
		contentType = "application/json"
	} else {
		payload, err = proto.Marshal(in)
		contentType = "application/x-protobuf"
	}
	if err != nil {
		return nil, "", effect.ErrInvalid
	}
	return c.do(ctx, method, contentType, payload)
}

func (c *Client) do(ctx context.Context, method, contentType string, body []byte) ([]byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+HTTPPrefix+method, bytes.NewReader(body))
	if err != nil {
		return nil, "", effect.ErrInvalid
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/x-protobuf, application/json")
	if c.token != "" {
		req.Header.Set(adapterTokenHeader, c.token)
	}
	tracing.InjectHTTP(ctx, req.Header)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, "", ErrAdapterResponse
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
		if err != nil || len(raw) > maxResponseBytes {
			return nil, "", ErrAdapterResponse
		}
		return raw, resp.Header.Get("Content-Type"), nil
	case http.StatusUnsupportedMediaType:
		return nil, "", errUnsupportedMediaType
	case http.StatusUnauthorized:
		return nil, "", adapter.ErrInvalidToken
	case http.StatusForbidden:
		return nil, "", adapter.ErrExecutionDenied
	case http.StatusConflict:
		return nil, "", adapter.ErrReplayConflict
	case http.StatusGone:
		return nil, "", adapter.ErrDispatchDeadline
	case http.StatusBadRequest:
		return nil, "", effect.ErrInvalid
	default:
		return nil, "", ErrAdapterResponse
	}
}

func bindEvidence(row effect.Effect, ev *v1.AdapterEvidence) (*effect.Evidence, error) {
	if ev == nil {
		return nil, nil
	}
	var outcome effect.OutcomeKnowledge
	switch ev.GetOutcomeKnowledge() {
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:
		outcome = effect.Pending
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
		outcome = effect.Succeeded
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
		outcome = effect.FailedConfirmed
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
		outcome = effect.Unknown
	default:
		return nil, effect.ErrInvalid
	}
	return &effect.Evidence{
		Key:                  row.Key,
		AdapterID:            row.AdapterID,
		Recipient:            row.Recipient,
		ParamsSHA256:         row.ParamsSHA256,
		DispatchEpoch:        row.DispatchEpoch,
		ReceiverReceiptID:    ev.GetReceiverReceiptId(),
		Outcome:              outcome,
		CancellationVerified: ev.GetCancelDisposition() == v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED,
		EvidenceRef:          ev.GetEvidenceRef(),
	}, nil
}
