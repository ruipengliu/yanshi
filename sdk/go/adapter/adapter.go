// Package adapter provides standalone public capability adapter interfaces, a reference HTTP handler,
// and zero-internal-dependency Ed25519 approval proof verification (ProofGuard) for Yanshi v2.
//
// Note: The L0 kernel currently invokes external capabilities via MCP/Node/Sandbox/A2A bridges and does
// not automatically call the /v2/adapter/* HTTP endpoints. NewHTTPHandler does not enforce caller
// authentication; operators exposing it must wrap it with authentication middleware (e.g. mTLS or bearer tokens).
package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const (
	// MaxBodyBytes limits JSON payloads accepted by capability adapter HTTP endpoints.
	MaxBodyBytes = 8 << 20
	// ContentTypeJSON is the canonical content type for adapter RPC exchanges.
	ContentTypeJSON = "application/json"
)

// ErrNotFound is returned when an adapter HTTP request targets an unknown capability.
var ErrNotFound = errors.New("adapter: capability not found")

// Adapter implements a capability endpoint compatible with the Yanshi v2 side-effect ledger.
type Adapter interface {
	// Spec returns the capability contract declaring idempotency, reconciliation, and cancel modes.
	Spec() *v2.AdapterCapabilitySpec
	// Prepare binds raw intent parameters into an immutable command and display manifest before approval.
	Prepare(ctx context.Context, req *v2.PrepareRequest) (*v2.PrepareResponse, error)
	// Dispatch executes an approved or low-risk capability delivery.
	Dispatch(ctx context.Context, req *v2.DispatchRequest) (*v2.DispatchResponse, error)
	// Reconcile queries the authoritative external outcome by effect_id when a receipt is lost.
	Reconcile(ctx context.Context, req *v2.ReconcileRequest) (*v2.ReconcileResponse, error)
	// Cancel attempts best-effort cancellation for an in-flight or queued effect.
	Cancel(ctx context.Context, req *v2.CancelEffectRequest) (*v2.CancelEffectResponse, error)
}

// NewHTTPHandler serves /v2/adapter/{specs,prepare,dispatch,reconcile,cancel} for the given adapters.
// Requests are decoded strictly (rejecting unknown fields) and dispatched by capability_id.
//
// Callers MUST wrap this handler with caller authentication middleware before exposing it over a network,
// and invoke ProofGuard.VerifyDispatch with full binding fields inside Dispatch implementations for
// approval-gated capabilities.
func NewHTTPHandler(adapters ...Adapter) http.Handler {
	byID := make(map[string]Adapter, len(adapters))
	specs := make([]*v2.AdapterCapabilitySpec, 0, len(adapters))
	for _, a := range adapters {
		if a == nil || a.Spec() == nil || a.Spec().GetCapabilityId() == "" {
			continue
		}
		id := a.Spec().GetCapabilityId()
		byID[id] = a
		specs = append(specs, a.Spec())
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v2/adapter/specs", func(w http.ResponseWriter, _ *http.Request) {
		out := make([]json.RawMessage, 0, len(specs))
		for _, spec := range specs {
			b, err := protojson.Marshal(spec)
			if err != nil {
				http.Error(w, "marshal specs failed", http.StatusInternalServerError)
				return
			}
			out = append(out, b)
		}
		w.Header().Set("Content-Type", ContentTypeJSON)
		_ = json.NewEncoder(w).Encode(map[string]any{"specs": out})
	})
	mux.HandleFunc("POST /v2/adapter/prepare", func(w http.ResponseWriter, r *http.Request) {
		var req v2.PrepareRequest
		if !readStrictJSON(w, r, &req) {
			return
		}
		a, ok := byID[req.GetCapabilityId()]
		if !ok {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Prepare(r.Context(), &req)
		writeProtoResponse(w, resp, err)
	})
	mux.HandleFunc("POST /v2/adapter/dispatch", func(w http.ResponseWriter, r *http.Request) {
		var req v2.DispatchRequest
		if !readStrictJSON(w, r, &req) {
			return
		}
		a, ok := byID[req.GetCapabilityId()]
		if !ok {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Dispatch(r.Context(), &req)
		writeProtoResponse(w, resp, err)
	})
	mux.HandleFunc("POST /v2/adapter/reconcile", func(w http.ResponseWriter, r *http.Request) {
		var req v2.ReconcileRequest
		if !readStrictJSON(w, r, &req) {
			return
		}
		a, ok := byID[req.GetCapabilityId()]
		if !ok {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Reconcile(r.Context(), &req)
		writeProtoResponse(w, resp, err)
	})
	mux.HandleFunc("POST /v2/adapter/cancel", func(w http.ResponseWriter, r *http.Request) {
		var req v2.CancelEffectRequest
		if !readStrictJSON(w, r, &req) {
			return
		}
		a, ok := byID[req.GetCapabilityId()]
		if !ok {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Cancel(r.Context(), &req)
		writeProtoResponse(w, resp, err)
	})
	return mux
}

func readStrictJSON(w http.ResponseWriter, r *http.Request, msg proto.Message) bool {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(raw) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return false
	}
	if err := protojson.Unmarshal(raw, msg); err != nil {
		http.Error(w, "invalid request json", http.StatusBadRequest)
		return false
	}
	return true
}

func writeProtoResponse(w http.ResponseWriter, msg proto.Message, err error) {
	if err != nil {
		status := http.StatusUnprocessableEntity
		switch {
		case errors.Is(err, ErrInvalidToken), errors.Is(err, ErrApprovalExpired):
			status = http.StatusUnauthorized
		case errors.Is(err, ErrReplayConflict):
			status = http.StatusConflict
		case errors.Is(err, ErrDispatchDeadline):
			status = http.StatusGatewayTimeout
		}
		http.Error(w, strings.TrimSpace(err.Error()), status)
		return
	}
	if msg == nil {
		http.Error(w, "empty response", http.StatusInternalServerError)
		return
	}
	b, err := protojson.Marshal(msg)
	if err != nil {
		http.Error(w, "marshal response failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", ContentTypeJSON)
	_, _ = w.Write(b)
}
