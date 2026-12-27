package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

const HTTPPrefix = "/v2/adapter/a2a/"
const adapterTokenHeader = "X-Yanshi-Adapter-Token" //nolint:gosec // G101: HTTP header name, not a credential

type callbackCall struct {
	Request *v2.ReconcileRequest `json:"request"`
	Token   string               `json:"callback_token"`
	Task    json.RawMessage      `json:"task"`
}

// Handler 只服务受信 L0 调用方。对端回执使用登记中单独的回调凭据。
type Handler struct {
	*Adapter
	Token string
}

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if h.Token == "" || !sameToken(h.Token, r.Header.Get(adapterTokenHeader)) {
		http.Error(w, "invalid adapter token", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx, _, _ := tracing.ExtractHTTP(r)
	switch r.URL.Path {
	case HTTPPrefix + "specs":
		reply, err := h.Specs(ctx)
		respond(w, reply, err)
	case HTTPPrefix + "prepare":
		req := new(v2.PrepareRequest)
		if readRequest(w, r, req) {
			reply, err := h.Prepare(ctx, req)
			respond(w, reply, err)
		}
	case HTTPPrefix + "dispatch":
		metrics.RecordControlledRejection("a2a", "uncontrolled_blocked")
		http.Error(w, "A2A dispatch requires controlled-dispatch", http.StatusForbidden)
	case HTTPPrefix + "descriptors":
		reply, err := h.Descriptors(ctx)
		respond(w, reply, err)
	case HTTPPrefix + "controlled-dispatch":
		media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		decode := v2.DecodeControlledDispatchProto
		if err != nil || (media != "application/x-protobuf" && media != "application/json") {
			http.Error(w, "unsupported media type", http.StatusUnsupportedMediaType)
			return
		}
		if media == "application/json" {
			decode = v2.DecodeControlledDispatchJSON
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody*4))
		if err != nil {
			http.Error(w, "invalid adapter request", http.StatusBadRequest)
			return
		}
		d, err := decode(raw)
		if err != nil {
			metrics.RecordControlledRejection("a2a", "binding_mismatch")
			http.Error(w, "invalid controlled dispatch", http.StatusBadRequest)
			return
		}
		reply, err := h.DispatchControlledObservations(ctx, d)
		respond(w, reply, err)
	case HTTPPrefix + "reconcile":
		req := new(v2.ReconcileRequest)
		if readRequest(w, r, req) {
			reply, err := h.ReconcileObservations(ctx, req)
			respond(w, reply, err)
		}
	case HTTPPrefix + "cancel":
		req := new(v2.CancelEffectRequest)
		if readRequest(w, r, req) {
			reply, err := h.CancelObservations(ctx, req)
			respond(w, reply, err)
		}
	case HTTPPrefix + "observe":
		var call callbackCall
		if readRequest(w, r, &call) {
			reply, err := h.ObserveCallback(ctx, call.Request, call.Token, call.Task)
			respond(w, reply, err)
		}
	default:
		http.NotFound(w, r)
	}
}

func readRequest(w http.ResponseWriter, r *http.Request, target any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody*4))
	dec.DisallowUnknownFields()
	if dec.Decode(target) == nil && dec.Decode(new(any)) == io.EOF {
		return true
	}
	http.Error(w, "invalid adapter request", http.StatusBadRequest)
	return false
}

func respond(w http.ResponseWriter, reply any, err error) {
	switch {
	case errors.Is(err, auth.ErrInvalidKernelToken), errors.Is(err, adapter.ErrInvalidToken),
		errors.Is(err, adapter.ErrInvalidBinding), errors.Is(err, adapter.ErrApprovalExpired), errors.Is(err, adapter.ErrExecutionDenied):
		http.Error(w, "invalid approval or callback", http.StatusForbidden)
	case errors.Is(err, ErrClaimMissing):
		http.Error(w, "active claim required", http.StatusNotFound)
	case errors.Is(err, adapter.ErrReplayConflict):
		http.Error(w, "conflicting approval replay", http.StatusConflict)
	case errors.Is(err, adapter.ErrDispatchDeadline):
		http.Error(w, "dispatch deadline passed", http.StatusGone)
	case errors.Is(err, effect.ErrInvalid):
		http.Error(w, "invalid adapter request", http.StatusBadRequest)
	case err != nil:
		http.Error(w, "adapter result unavailable", http.StatusBadGateway)
	default:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(reply)
	}
}

// Remote 是 L0 与独立 adapter 角色之间的客户端。该连接只持有内部服务令牌。
type Remote struct {
	base, token string
	client      *http.Client
}

func NewRemote(base, token string, client *http.Client) (*Remote, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || strings.ContainsAny(base, "?#\\") || token == "" {
		return nil, effect.ErrInvalid
	}
	h := http.Client{}
	if client != nil {
		h = *client
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	h.Timeout = 20 * time.Second
	return &Remote{base: strings.TrimRight(base, "/"), token: token, client: &h}, nil
}

func (r *Remote) Specs(ctx context.Context) ([]*v2.AdapterCapabilitySpec, error) {
	var out []*v2.AdapterCapabilitySpec
	err := r.call(ctx, "specs", nil, &out)
	return out, err
}

func (r *Remote) Prepare(ctx context.Context, req *v2.PrepareRequest) (*v2.PrepareResponse, error) {
	out := new(v2.PrepareResponse)
	return out, r.call(ctx, "prepare", req, out)
}

func (r *Remote) Descriptors(ctx context.Context) ([]Descriptor, error) {
	var out []Descriptor
	err := r.call(ctx, "descriptors", nil, &out)
	return out, err
}

func (r *Remote) DispatchControlledObservations(ctx context.Context, d *v2.ControlledDispatch) ([]Observation, error) {
	raw, err := proto.Marshal(d)
	if err != nil {
		return nil, effect.ErrInvalid
	}
	var out []Observation
	err = r.post(ctx, "controlled-dispatch", "application/x-protobuf", raw, &out)
	return out, err
}

func (r *Remote) ReconcileObservations(ctx context.Context, req *v2.ReconcileRequest) ([]Observation, error) {
	return r.observations(ctx, "reconcile", req)
}

func (r *Remote) CancelObservations(ctx context.Context, req *v2.CancelEffectRequest) ([]Observation, error) {
	return r.observations(ctx, "cancel", req)
}

func (r *Remote) ObserveCallback(ctx context.Context, req *v2.ReconcileRequest, token string, raw json.RawMessage) ([]Observation, error) {
	return r.observations(ctx, "observe", callbackCall{req, token, raw})
}

func (r *Remote) observations(ctx context.Context, method string, value any) ([]Observation, error) {
	var out []Observation
	err := r.call(ctx, method, value, &out)
	return out, err
}

func (r *Remote) call(ctx context.Context, method string, value, out any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return effect.ErrInvalid
	}
	return r.post(ctx, method, "application/json", raw, out)
}

func (r *Remote) post(ctx context.Context, method, media string, raw []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.base+HTTPPrefix+method, bytes.NewReader(raw))
	if err != nil {
		return effect.ErrInvalid
	}
	req.GetBody = nil
	tracing.InjectHTTP(ctx, req.Header)
	req.Header.Set("Content-Type", media)
	req.Header.Set(adapterTokenHeader, r.token)
	resp, err := r.client.Do(req)
	if err != nil {
		return ErrPeerResponse
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
		return decodeLimited(resp.Body, out)
	case http.StatusUnauthorized:
		return adapter.ErrInvalidToken
	case http.StatusForbidden:
		return adapter.ErrExecutionDenied
	case http.StatusNotFound:
		return ErrClaimMissing
	case http.StatusConflict:
		return adapter.ErrReplayConflict
	case http.StatusGone:
		return adapter.ErrDispatchDeadline
	case http.StatusBadRequest:
		return effect.ErrInvalid
	default:
		return ErrPeerResponse
	}
}
