// Package kernel provides a lightweight public Go SDK (Go 1.24+, zero server dependencies)
// for integrating external services with a pure-L0 Yanshi kernel:
//   - DeciderHandler implements /negotiate and /decide (unary JSON Proposal and streaming application/x-ndjson drafts)
//   - Client manages sessions, inputs, events, approvals, interactions, targets, nodes, artifacts, snapshots, and erasure
package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/api/yanshi/v1/negotiation"
)

const (
	ContentTypeJSON       = "application/json"
	ContentTypeNDJSON     = "application/x-ndjson"
	MaxBodyBytes          = v1.MaxDecisionBodyBytes
	MaxExactSnapshotBytes = v1.MaxExactSnapshotBytes
	ProtocolMajor         = negotiation.ProtocolMajor
	ProtocolMinor         = negotiation.ProtocolMinor
	TierL0Mediated        = negotiation.TierL0Mediated
	TierStepCheckpoint    = negotiation.TierStepCheckpoint
)

// DraftWriter streams incremental text and reasoning deltas before a remote Decider returns its final Proposal.
// SendDelta is safe for concurrent calls during the callback. A write error aborts the response.
// Calls made after the callback returns fail without writing.
// The kernel worker assigns stream generations, enforces disclosure gates, and emits StreamCancelled signals.
type DraftWriter interface {
	SendDelta(text, reasoning string) error
}

// DeciderFunc handles a non-streaming execution decision request.
type DeciderFunc func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error)

// StreamingDeciderFunc handles an execution decision request with optional draft streaming.
type StreamingDeciderFunc func(ctx context.Context, req *v1.DecideRequest, draft DraftWriter) (*v1.Proposal, error)

// DeciderHandler exposes /negotiate and /decide endpoints conforming to the L0 v1 wire contract.
type DeciderHandler struct {
	GuaranteeTier string
	// RequiredSemantics declares supported semantics. A nil slice uses the standard profile.
	RequiredSemantics       []string
	SupportedMandatoryKinds []string
	// Mandatory validates mandatory constraints on incoming facts and outgoing proposals.
	// When nil, any mandatory constraint is rejected fail-closed.
	Mandatory v1.MandatoryValidator
	Decide    StreamingDeciderFunc
}

// Handler returns an http.Handler mounting POST /negotiate and POST /decide.
func (h DeciderHandler) Handler() http.Handler {
	negotiate, decide := h.endpoints()
	mux := http.NewServeMux()
	mux.Handle("POST /negotiate", negotiate)
	mux.Handle("POST /decide", decide)
	return mux
}

// DecideHTTPHandler serves one decision endpoint at any mounted path.
// It enforces the same declared constraint kinds as Handler.
func (h DeciderHandler) DecideHTTPHandler() http.Handler {
	_, decide := h.endpoints()
	return decide
}

func (h DeciderHandler) endpoints() (http.Handler, http.Handler) {
	tier := h.GuaranteeTier
	if tier == "" {
		tier = TierL0Mediated
	}
	profile := negotiation.StandardProfile(tier)
	if h.RequiredSemantics != nil {
		profile.Semantics = h.RequiredSemantics
	}
	profile.Mandatory = h.SupportedMandatoryKinds
	if len(profile.Mandatory) > 0 && h.Mandatory == nil {
		missing := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "mandatory validator required", http.StatusServiceUnavailable)
		})
		return missing, missing
	}
	h.Mandatory = profile.Validator(h.Mandatory)
	return profile.HTTPHandler(), http.HandlerFunc(h.handleDecide)
}

func (h DeciderHandler) handleDecide(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.Decide == nil {
		http.Error(w, "decider not configured", http.StatusNotImplemented)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if len(raw) > MaxBodyBytes {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	var req v1.DecideRequest
	if _, err := jcs.Canonicalize(raw); err != nil {
		http.Error(w, "invalid decide request", http.StatusBadRequest)
		return
	}
	if err := protojson.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid decide request", http.StatusBadRequest)
		return
	}
	if err := v1.ValidateDecide(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	binding := v1.BindingFor(&req)
	if err := v1.ValidateFactConstraints(&req, h.Mandatory); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	draft := draftWriter{out: w, ctx: r.Context(), enabled: acceptsDrafts(r.Header.Values("Accept")), remaining: MaxBodyBytes}
	prop, err := draft.invoke(h.Decide, &req)
	if err != nil || draft.err != nil || prop == nil {
		if !draft.started {
			http.Error(w, "decision failed", http.StatusInternalServerError)
		}
		return
	}
	body, err := protojson.Marshal(prop)
	if err != nil || len(body) > draft.remaining {
		if !draft.started {
			http.Error(w, "invalid proposal", http.StatusInternalServerError)
		}
		return
	}
	decoded, err := v1.DecodeProposalJSON(body, h.Mandatory)
	if err != nil || binding.Check(decoded) != nil {
		if !draft.started {
			http.Error(w, "invalid proposal", http.StatusInternalServerError)
		}
		return
	}
	if draft.started {
		// Only validated bytes may enter the final frame; end the unfinished stream immediately on overflow or write failure.
		const prefix = `{"proposal":`
		if len(prefix)+len(body)+2 > draft.remaining {
			return
		}
		line := make([]byte, 0, len(prefix)+len(body)+2)
		line = append(line, prefix...)
		line = append(line, body...)
		_, _ = w.Write(append(line, '}', '\n'))
		return
	}
	w.Header().Set("Content-Type", ContentTypeJSON)
	_, _ = w.Write(body)
}

// NewOutputIntent builds an EFFECT_KIND_OUTPUT intent with a valid RFC 8785 JCS SHA-256 digest and SafetyProjection.
func NewOutputIntent(intentID, recipient, text string) (*v1.EffectIntent, error) {
	if intentID == "" || recipient == "" || text == "" {
		return nil, errors.New("sdk/go/kernel: intentID, recipient, and text are required")
	}
	params, err := json.Marshal(map[string]string{"text": text})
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
			Texts:         []string{text},
		},
	}, nil
}
