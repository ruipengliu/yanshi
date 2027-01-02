// Package adapter provides standalone public capability adapter interfaces, protected and reference
// HTTP handlers, and zero-internal-dependency Ed25519 approval/execution proof verification (ProofGuard)
// for Yanshi v1.
//
// Yanshi's L0 kernel invokes external HTTP v1 capability adapters on
// /v1/adapter/{descriptors,prepare,controlled-dispatch,reconcile,cancel}. Prefer NewProtectedHandler
// with GuardedControlledAdapter when exposing an adapter over a network so X-Yanshi-Adapter-Token
// verification, GET /readyz, Cache-Control: no-store, legacy /dispatch blocking, and ProofGuard
// enforcement are enabled by default.
package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

const (
	// MaxBodyBytes limits JSON and protobuf payloads accepted by capability adapter HTTP endpoints.
	MaxBodyBytes = 8 << 20
	// ContentTypeJSON is the JSON content type for adapter RPC exchanges.
	ContentTypeJSON = "application/json"
	// ContentTypeProto is the protobuf content type for adapter RPC exchanges.
	ContentTypeProto = "application/x-protobuf"
)

// ErrNotFound is returned when an adapter HTTP request targets an unknown capability.
var ErrNotFound = errors.New("adapter: capability not found")

// Descriptor describes a capability contract served on POST /v1/adapter/descriptors.
type Descriptor struct {
	AdapterID     string                    `json:"adapter_id"`
	ReceiverID    string                    `json:"receiver_id"`
	BusinessLines []string                  `json:"business_lines,omitempty"`
	Recipient     string                    `json:"recipient"`
	Resource      string                    `json:"resource"`
	Spec          *v1.AdapterCapabilitySpec `json:"spec"`
}

// Adapter implements a capability endpoint compatible with the Yanshi v1 side-effect ledger.
type Adapter interface {
	// Spec returns the capability contract declaring idempotency, reconciliation, and cancel modes.
	Spec() *v1.AdapterCapabilitySpec
	// Prepare binds raw intent parameters into an immutable command and display manifest before approval.
	Prepare(ctx context.Context, req *v1.PrepareRequest) (*v1.PrepareResponse, error)
	// Dispatch executes an approved or low-risk capability delivery.
	Dispatch(ctx context.Context, req *v1.DispatchRequest) (*v1.DispatchResponse, error)
	// Reconcile queries the authoritative external outcome by effect_id when a receipt is lost.
	Reconcile(ctx context.Context, req *v1.ReconcileRequest) (*v1.ReconcileResponse, error)
	// Cancel attempts best-effort cancellation for an in-flight or queued effect.
	Cancel(ctx context.Context, req *v1.CancelEffectRequest) (*v1.CancelEffectResponse, error)
}

// ControlledAdapter extends Adapter with descriptor publication and controlled dispatch execution
// compatible with internal/extensions/httpadapter.Client.
type ControlledAdapter interface {
	Adapter
	// Descriptor returns the adapter identity and capability contract exposed on /v1/adapter/descriptors.
	Descriptor() Descriptor
	// DispatchControlled verifies and executes a ControlledDispatch envelope.
	DispatchControlled(ctx context.Context, req *v1.ControlledDispatch) (*v1.DispatchResponse, error)
}

// NewHTTPHandler serves /v1/adapter/{specs,descriptors,prepare,dispatch,controlled-dispatch,reconcile,cancel}
// for the given adapters. Endpoints accept both application/json and application/x-protobuf payloads.
//
// Callers MUST wrap this handler with caller authentication middleware before exposing it over a network,
// and invoke ProofGuard.AuthorizeControlled inside DispatchControlled implementations.
func NewHTTPHandler(adapters ...Adapter) http.Handler {
	byID := make(map[string]Adapter, len(adapters))
	controlledByID := make(map[string]ControlledAdapter, len(adapters))
	specs := make([]*v1.AdapterCapabilitySpec, 0, len(adapters))
	descriptors := make([]Descriptor, 0, len(adapters))
	for _, a := range adapters {
		if a == nil || a.Spec() == nil || a.Spec().GetCapabilityId() == "" {
			continue
		}
		id := a.Spec().GetCapabilityId()
		byID[id] = a
		specs = append(specs, a.Spec())
		if ca, ok := a.(ControlledAdapter); ok {
			controlledByID[id] = ca
			desc := ca.Descriptor()
			if desc.Spec == nil {
				desc.Spec = a.Spec()
			}
			descriptors = append(descriptors, desc)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/adapter/specs", func(w http.ResponseWriter, _ *http.Request) {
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
	mux.HandleFunc("POST /v1/adapter/descriptors", func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
		if err != nil || len(raw) > MaxBodyBytes {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 {
			var empty struct{}
			if decodeStrictObject(trimmed, &empty) != nil {
				http.Error(w, "invalid request json", http.StatusBadRequest)
				return
			}
		}
		type wireDescriptor struct {
			AdapterID     string          `json:"adapter_id"`
			ReceiverID    string          `json:"receiver_id"`
			BusinessLines []string        `json:"business_lines,omitempty"`
			Recipient     string          `json:"recipient"`
			Resource      string          `json:"resource"`
			Spec          json.RawMessage `json:"spec"`
		}
		out := make([]wireDescriptor, 0, len(descriptors))
		for _, desc := range descriptors {
			specJSON, err := protojson.Marshal(desc.Spec)
			if err != nil {
				http.Error(w, "marshal descriptors failed", http.StatusInternalServerError)
				return
			}
			out = append(out, wireDescriptor{
				AdapterID:     desc.AdapterID,
				ReceiverID:    desc.ReceiverID,
				BusinessLines: desc.BusinessLines,
				Recipient:     desc.Recipient,
				Resource:      desc.Resource,
				Spec:          specJSON,
			})
		}
		w.Header().Set("Content-Type", ContentTypeJSON)
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("POST /v1/adapter/prepare", func(w http.ResponseWriter, r *http.Request) {
		var req v1.PrepareRequest
		wantProto, ok := readProtoOrJSON(w, r, &req)
		if !ok {
			return
		}
		a, found := byID[req.GetCapabilityId()]
		if !found {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Prepare(r.Context(), &req)
		writeAdapterResponse(w, resp, err, wantProto, false)
	})
	mux.HandleFunc("POST /v1/adapter/dispatch", func(w http.ResponseWriter, r *http.Request) {
		var req v1.DispatchRequest
		wantProto, ok := readProtoOrJSON(w, r, &req)
		if !ok {
			return
		}
		a, found := byID[req.GetCapabilityId()]
		if !found {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Dispatch(r.Context(), &req)
		writeAdapterResponse(w, resp, err, wantProto, false)
	})
	mux.HandleFunc("POST /v1/adapter/controlled-dispatch", func(w http.ResponseWriter, r *http.Request) {
		req, wantProto, ok := readControlledDispatch(w, r)
		if !ok {
			return
		}
		capID := req.GetRequest().GetCapabilityId()
		if _, found := byID[capID]; !found {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		ca, found := controlledByID[capID]
		if !found {
			http.Error(w, ErrExecutionDenied.Error(), http.StatusForbidden)
			return
		}
		resp, err := ca.DispatchControlled(r.Context(), req)
		writeAdapterResponse(w, resp, err, wantProto, true)
	})
	mux.HandleFunc("POST /v1/adapter/reconcile", func(w http.ResponseWriter, r *http.Request) {
		var req v1.ReconcileRequest
		wantProto, ok := readProtoOrJSON(w, r, &req)
		if !ok {
			return
		}
		a, found := byID[req.GetCapabilityId()]
		if !found {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Reconcile(r.Context(), &req)
		writeAdapterResponse(w, resp, err, wantProto, false)
	})
	mux.HandleFunc("POST /v1/adapter/cancel", func(w http.ResponseWriter, r *http.Request) {
		var req v1.CancelEffectRequest
		wantProto, ok := readProtoOrJSON(w, r, &req)
		if !ok {
			return
		}
		a, found := byID[req.GetCapabilityId()]
		if !found {
			http.Error(w, ErrNotFound.Error(), http.StatusNotFound)
			return
		}
		resp, err := a.Cancel(r.Context(), &req)
		writeAdapterResponse(w, resp, err, wantProto, false)
	})
	return mux
}

func requestMediaType(r *http.Request) string {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return strings.TrimSpace(r.Header.Get("Content-Type"))
	}
	return media
}

func prefersProto(r *http.Request, reqMedia string) bool {
	if reqMedia == ContentTypeProto {
		return true
	}
	return strings.Contains(r.Header.Get("Accept"), ContentTypeProto)
}

func readProtoOrJSON(w http.ResponseWriter, r *http.Request, msg proto.Message) (bool, bool) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(raw) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return false, false
	}
	media := requestMediaType(r)
	switch media {
	case ContentTypeProto:
		if err := proto.Unmarshal(raw, msg); err != nil {
			http.Error(w, "invalid request protobuf", http.StatusBadRequest)
			return false, false
		}
	case ContentTypeJSON, "":
		if _, err := jcs.Canonicalize(raw); err != nil {
			http.Error(w, "invalid request json", http.StatusBadRequest)
			return false, false
		}
		if err := protojson.Unmarshal(raw, msg); err != nil {
			http.Error(w, "invalid request json", http.StatusBadRequest)
			return false, false
		}
	default:
		http.Error(w, "unsupported content type", http.StatusUnsupportedMediaType)
		return false, false
	}
	return prefersProto(r, media), true
}

func readControlledDispatch(w http.ResponseWriter, r *http.Request) (*v1.ControlledDispatch, bool, bool) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(raw) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return nil, false, false
	}
	media := requestMediaType(r)
	var (
		req *v1.ControlledDispatch
	)
	switch media {
	case ContentTypeProto:
		req, err = v1.DecodeControlledDispatchProto(raw)
	case ContentTypeJSON, "":
		if _, err = jcs.Canonicalize(raw); err != nil {
			http.Error(w, "invalid controlled dispatch", http.StatusBadRequest)
			return nil, false, false
		}
		req, err = v1.DecodeControlledDispatchJSON(raw)
	default:
		http.Error(w, "unsupported content type", http.StatusUnsupportedMediaType)
		return nil, false, false
	}
	if err != nil {
		http.Error(w, "invalid controlled dispatch", http.StatusBadRequest)
		return nil, false, false
	}
	return req, prefersProto(r, media), true
}

func writeAdapterResponse(w http.ResponseWriter, msg proto.Message, err error, wantProto, controlled bool) {
	if err != nil {
		status := http.StatusUnprocessableEntity
		switch {
		case errors.Is(err, ErrInvalidToken), errors.Is(err, ErrApprovalExpired), errors.Is(err, ErrExecutionExpired):
			status = http.StatusUnauthorized
		case errors.Is(err, ErrExecutionDenied):
			status = http.StatusForbidden
		case errors.Is(err, ErrReplayConflict):
			status = http.StatusConflict
		case errors.Is(err, ErrDispatchDeadline):
			if controlled {
				status = http.StatusGone
			} else {
				status = http.StatusGatewayTimeout
			}
		case controlled && errors.Is(err, ErrInvalidBinding):
			status = http.StatusBadRequest
		}
		http.Error(w, strings.TrimSpace(err.Error()), status)
		return
	}
	if msg == nil {
		http.Error(w, "empty response", http.StatusInternalServerError)
		return
	}
	var (
		b           []byte
		contentType string
	)
	if wantProto {
		b, err = proto.Marshal(msg)
		contentType = ContentTypeProto
	} else {
		b, err = protojson.Marshal(msg)
		contentType = ContentTypeJSON
	}
	if err != nil {
		http.Error(w, "marshal response failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(b) //nolint:gosec // G705: serialized protobuf/protojson response with nosniff
}
