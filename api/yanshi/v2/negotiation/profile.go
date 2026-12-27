// Package negotiation defines the v2 execution handshake shared by the kernel and Go SDKs.
package negotiation

import (
	"errors"
	"io"
	"net/http"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const (
	ProtocolMajor      = 2
	ProtocolMinor      = 0
	MaxBodyBytes       = 64 << 10
	TierL0Mediated     = "TIER_L0_MEDIATED"
	TierStepCheckpoint = "TIER_STEP_CHECKPOINT"
	StrictProposalJSON = "strict_proposal_json"
	EffectIntents      = "effect_intents"
	DurableControl     = "durable_control"
)

// Profile describes a single endpoint. Both sides must implement the same set of
// mandatory kinds. Each side can require a subset of the supported semantics.
type Profile struct {
	Tier      string
	Mandatory []string
	Semantics []string
	Required  []string
}

// StandardProfile supports the standard v2 semantics without custom constraints.
func StandardProfile(tier string) Profile {
	return Profile{Tier: tier, Semantics: []string{StrictProposalJSON, EffectIntents, DurableControl}}
}

func knownTier(tier string) bool { return tier == TierL0Mediated || tier == TierStepCheckpoint }

// 校验声明和请求两端，拒绝重复或空名称。删除已匹配项，同时检查子集与唯一性。
func supports(have, needed []string) bool {
	if len(have) < len(needed) {
		return false
	}
	available := make(map[string]bool, len(have))
	for _, name := range have {
		if name == "" || available[name] {
			return false
		}
		available[name] = true
	}
	for _, name := range needed {
		if !available[name] {
			return false
		}
		delete(available, name)
	}
	return true
}

func sameKinds(a, b []string) bool { return len(a) == len(b) && supports(a, b) }

// Negotiate returns a binding handshake or a machine-readable rejection.
func (p Profile) Negotiate(req *v2.NegotiateRequest) *v2.NegotiateResponse {
	out := &v2.NegotiateResponse{ProtocolMajor: ProtocolMajor, ProtocolMinor: ProtocolMinor, GuaranteeTier: p.Tier}
	switch {
	case req.GetProtocolMajor() != ProtocolMajor:
		out.RejectionCode = "unsupported_protocol"
	case !knownTier(p.Tier) || (req.GetGuaranteeTier() != "" && req.GetGuaranteeTier() != p.Tier):
		out.RejectionCode = "unsupported_guarantee_tier"
	case !supports(p.Semantics, req.GetRequiredSemantics()) || !supports(p.Semantics, p.Required):
		out.RejectionCode = "unsupported_required_semantics"
	case !sameKinds(p.Mandatory, req.GetSupportedMandatoryKinds()):
		out.RejectionCode = "unsupported_mandatory_kinds"
	default:
		out.ProtocolMinor = min(req.GetProtocolMinor(), ProtocolMinor)
		out.SupportedMandatoryKinds = slices.Clone(p.Mandatory)
		out.RequiredSemantics = slices.Clone(req.GetRequiredSemantics())
		if len(p.Required) > 0 {
			seen := make(map[string]bool, len(out.RequiredSemantics))
			for _, name := range out.RequiredSemantics {
				seen[name] = true
			}
			for _, name := range p.Required {
				if !seen[name] {
					out.RequiredSemantics = append(out.RequiredSemantics, name)
				}
			}
		}
	}
	return out
}

// CheckResponse verifies both the original request and the peer's result.
func (p Profile) CheckResponse(req *v2.NegotiateRequest, resp *v2.NegotiateResponse) error {
	if resp.GetRejectionCode() != "" {
		return errors.New("peer rejected execution protocol negotiation")
	}
	expected := p.Negotiate(req)
	if expected.GetRejectionCode() != "" {
		return errors.New("invalid local negotiation request")
	}
	if resp.GetProtocolMajor() != ProtocolMajor || resp.GetProtocolMinor() > expected.GetProtocolMinor() {
		return errors.New("peer returned an incompatible protocol version")
	}
	if resp.GetGuaranteeTier() != expected.GetGuaranteeTier() {
		return errors.New("peer returned an incompatible guarantee tier")
	}
	if !supports(p.Semantics, resp.GetRequiredSemantics()) || !supports(resp.GetRequiredSemantics(), expected.GetRequiredSemantics()) {
		return errors.New("peer returned unsupported required semantics")
	}
	if !sameKinds(expected.GetSupportedMandatoryKinds(), resp.GetSupportedMandatoryKinds()) {
		return errors.New("peer returned unsupported mandatory kinds")
	}
	return nil
}

// Validator restricts a validator to the kinds declared by this endpoint.
func (p Profile) Validator(validate v2.MandatoryValidator) v2.MandatoryValidator {
	if validate == nil || len(p.Mandatory) == 0 {
		return nil
	}
	kinds := slices.Clone(p.Mandatory)
	return func(rule *v2.MandatoryConstraint) bool {
		return slices.Contains(kinds, rule.GetKind()) && validate(rule)
	}
}

// HTTPHandler serves the negotiation endpoint with a fixed copy of the profile.
func (p Profile) HTTPHandler() http.Handler {
	p.Mandatory = slices.Clone(p.Mandatory)
	p.Semantics = slices.Clone(p.Semantics)
	p.Required = slices.Clone(p.Required)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			http.Error(w, "negotiation request too large", http.StatusRequestEntityTooLarge)
			return
		}
		req := &v2.NegotiateRequest{}
		if err != nil || protojson.Unmarshal(raw, req) != nil {
			http.Error(w, "invalid negotiation request", http.StatusBadRequest)
			return
		}
		out := p.Negotiate(req)
		body, err := protojson.Marshal(out)
		if err != nil {
			http.Error(w, "invalid negotiation response", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if out.GetRejectionCode() != "" {
			w.WriteHeader(http.StatusUnprocessableEntity)
		}
		_, _ = w.Write(body)
	})
}
