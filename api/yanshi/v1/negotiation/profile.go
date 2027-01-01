// Package negotiation defines the v1 execution handshake shared by the kernel and Go SDKs.
package negotiation

import (
	"errors"
	"io"
	"net/http"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

const (
	ProtocolMajor      = 1
	ProtocolMinor      = 0
	MaxBodyBytes       = 64 << 10
	TierL0Mediated     = "TIER_L0_MEDIATED"
	TierStepCheckpoint = "TIER_STEP_CHECKPOINT"
	StrictProposalJSON = "strict_proposal_json"
	EffectIntents      = "effect_intents"
	DurableControl     = "durable_control"
)

// Profile describes a single endpoint. Mandatory kinds are required on every handshake;
// OptionalMandatory lists additional mandatory kinds this endpoint can validate without
// requiring peers to declare them (enabling Expand/Contract zero-downtime rollouts).
// Each side can require a subset of the supported semantics.
type Profile struct {
	Tier              string
	Mandatory         []string
	OptionalMandatory []string
	Semantics         []string
	Required          []string
}

// StandardProfile supports the standard v1 semantics without custom constraints.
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

func (p Profile) acceptedMandatory() ([]string, bool) {
	all := make([]string, 0, len(p.Mandatory)+len(p.OptionalMandatory))
	seen := make(map[string]bool, len(p.Mandatory)+len(p.OptionalMandatory))
	for _, list := range [][]string{p.Mandatory, p.OptionalMandatory} {
		for _, name := range list {
			if name == "" || seen[name] {
				return nil, false
			}
			seen[name] = true
			all = append(all, name)
		}
	}
	return all, true
}

func (p Profile) compatibleKinds(peer []string) bool {
	all, ok := p.acceptedMandatory()
	if !ok {
		return false
	}
	// peer 必须覆盖本端全部 Mandatory，且不得包含本端（Mandatory ∪ OptionalMandatory）之外的未知或重复约束。
	return supports(peer, p.Mandatory) && supports(all, peer)
}

// Negotiate returns a binding handshake or a machine-readable rejection.
func (p Profile) Negotiate(req *v1.NegotiateRequest) *v1.NegotiateResponse {
	out := &v1.NegotiateResponse{ProtocolMajor: ProtocolMajor, ProtocolMinor: ProtocolMinor, GuaranteeTier: p.Tier}
	switch {
	case req.GetProtocolMajor() != ProtocolMajor:
		out.RejectionCode = "unsupported_protocol"
	case !knownTier(p.Tier) || (req.GetGuaranteeTier() != "" && req.GetGuaranteeTier() != p.Tier):
		out.RejectionCode = "unsupported_guarantee_tier"
	case !supports(p.Semantics, req.GetRequiredSemantics()) || !supports(p.Semantics, p.Required):
		out.RejectionCode = "unsupported_required_semantics"
	case !p.compatibleKinds(req.GetSupportedMandatoryKinds()):
		out.RejectionCode = "unsupported_mandatory_kinds"
	default:
		out.ProtocolMinor = min(req.GetProtocolMinor(), ProtocolMinor)
		peerSet := make(map[string]bool, len(req.GetSupportedMandatoryKinds()))
		for _, k := range req.GetSupportedMandatoryKinds() {
			peerSet[k] = true
		}
		if all, ok := p.acceptedMandatory(); ok {
			for _, k := range all {
				if peerSet[k] {
					out.SupportedMandatoryKinds = append(out.SupportedMandatoryKinds, k)
				}
			}
		}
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
func (p Profile) CheckResponse(req *v1.NegotiateRequest, resp *v1.NegotiateResponse) error {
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
	if !p.compatibleKinds(resp.GetSupportedMandatoryKinds()) || !supports(resp.GetSupportedMandatoryKinds(), req.GetSupportedMandatoryKinds()) {
		return errors.New("peer returned unsupported mandatory kinds")
	}
	return nil
}

// Validator restricts a validator to the kinds declared by this endpoint.
func (p Profile) Validator(validate v1.MandatoryValidator) v1.MandatoryValidator {
	all, ok := p.acceptedMandatory()
	if validate == nil || !ok || len(all) == 0 {
		return nil
	}
	return func(rule *v1.MandatoryConstraint) bool {
		return slices.Contains(all, rule.GetKind()) && validate(rule)
	}
}

// HTTPHandler serves the negotiation endpoint with a fixed copy of the profile.
func (p Profile) HTTPHandler() http.Handler {
	p.Mandatory = slices.Clone(p.Mandatory)
	p.OptionalMandatory = slices.Clone(p.OptionalMandatory)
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
		req := &v1.NegotiateRequest{}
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
