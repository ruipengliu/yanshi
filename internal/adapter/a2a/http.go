package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/adapter/core"
	"yanshi/internal/auth"
	"yanshi/internal/effect"
)

const HTTPPrefix = "/v1/adapter/a2a/"
const adapterTokenHeader = "X-Yanshi-Adapter-Token"

type dispatchCall struct {
	Request *v1.DispatchRequest  `json:"request"`
	Command effect.ApprovalInput `json:"command"`
}

type callbackCall struct {
	Request *v1.ReconcileRequest `json:"request"`
	Token   string               `json:"callback_token"`
	Task    json.RawMessage      `json:"task"`
}

// Handler 只服务受信 L0 调用方。对端回执使用登记中单独的回调凭据。
type Handler struct {
	*Adapter
	Token string
}

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.Token == "" || !sameToken(h.Token, r.Header.Get(adapterTokenHeader)) {
		http.Error(w, "invalid adapter token", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx := r.Context()
	switch r.URL.Path {
	case HTTPPrefix + "specs":
		reply, err := h.Specs(ctx)
		respond(w, reply, err)
	case HTTPPrefix + "prepare":
		req := new(v1.PrepareRequest)
		if readRequest(w, r, req) {
			reply, err := h.Prepare(ctx, req)
			respond(w, reply, err)
		}
	case HTTPPrefix + "dispatch":
		var call dispatchCall
		if readRequest(w, r, &call) {
			reply, err := h.DispatchObservations(WithCommand(ctx, call.Command), call.Request)
			respond(w, reply, err)
		}
	case HTTPPrefix + "reconcile":
		req := new(v1.ReconcileRequest)
		if readRequest(w, r, req) {
			reply, err := h.ReconcileObservations(ctx, req)
			respond(w, reply, err)
		}
	case HTTPPrefix + "cancel":
		req := new(v1.CancelEffectRequest)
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
	w.Header().Set("Cache-Control", "no-store")
	switch {
	case errors.Is(err, auth.ErrInvalidKernelToken):
		http.Error(w, "invalid approval or callback", http.StatusForbidden)
	case errors.Is(err, ErrClaimMissing):
		http.Error(w, "active claim required", http.StatusNotFound)
	case errors.Is(err, core.ErrReplayConflict):
		http.Error(w, "conflicting approval replay", http.StatusConflict)
	case errors.Is(err, core.ErrDispatchDeadline):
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
		u.User != nil || u.Fragment != "" || u.RawQuery != "" || token == "" {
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

func (r *Remote) Specs(ctx context.Context) ([]*v1.AdapterCapabilitySpec, error) {
	var out []*v1.AdapterCapabilitySpec
	err := r.call(ctx, "specs", nil, &out)
	return out, err
}

func (r *Remote) Prepare(ctx context.Context, req *v1.PrepareRequest) (*v1.PrepareResponse, error) {
	out := new(v1.PrepareResponse)
	return out, r.call(ctx, "prepare", req, out)
}

func (r *Remote) DispatchObservations(ctx context.Context, req *v1.DispatchRequest) ([]Observation, error) {
	command, ok := ctx.Value(commandKey{}).(effect.ApprovalInput)
	if !ok {
		return nil, auth.ErrInvalidKernelToken
	}
	return r.observations(ctx, "dispatch", dispatchCall{req, command})
}

func (r *Remote) ReconcileObservations(ctx context.Context, req *v1.ReconcileRequest) ([]Observation, error) {
	return r.observations(ctx, "reconcile", req)
}

func (r *Remote) CancelObservations(ctx context.Context, req *v1.CancelEffectRequest) ([]Observation, error) {
	return r.observations(ctx, "cancel", req)
}

func (r *Remote) ObserveCallback(ctx context.Context, req *v1.ReconcileRequest, token string, raw json.RawMessage) ([]Observation, error) {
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
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.base+HTTPPrefix+method, bytes.NewReader(raw))
	if err != nil {
		return effect.ErrInvalid
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(adapterTokenHeader, r.token)
	resp, err := r.client.Do(req)
	if err != nil {
		return ErrPeerResponse
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return decodeLimited(resp.Body, out)
	case http.StatusForbidden, http.StatusUnauthorized:
		return auth.ErrInvalidKernelToken
	case http.StatusNotFound:
		return ErrClaimMissing
	case http.StatusConflict:
		return core.ErrReplayConflict
	case http.StatusGone:
		return core.ErrDispatchDeadline
	case http.StatusBadRequest:
		return effect.ErrInvalid
	default:
		return ErrPeerResponse
	}
}
