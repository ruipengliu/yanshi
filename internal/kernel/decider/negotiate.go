// Package decider 提供纯 L0 v2 外部决策端点协议协商与 HTTP 客户端。
package decider

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const (
	ProtocolMajor      = 2
	ProtocolMinor      = 0
	TierL0Mediated     = "TIER_L0_MEDIATED"
	TierStepCheckpoint = "TIER_STEP_CHECKPOINT"
	UnmanagedEffects   = "unmanaged_side_effects_possible"
)

const (
	StrictProposalJSON = "strict_proposal_json"
	EffectIntents      = "effect_intents"
	DurableControl     = "durable_control"
)

type Profile struct {
	Tier      string
	Mandatory []string
	Semantics []string
	Required  []string
}

func StandardProfile(tier string) Profile {
	return Profile{Tier: tier, Semantics: []string{StrictProposalJSON, EffectIntents, DurableControl}}
}

func KnownTier(tier string) bool { return tier == TierL0Mediated || tier == TierStepCheckpoint }

func supports(have, needed []string) bool {
	seen := make(map[string]bool, len(needed))
	for _, name := range needed {
		if name == "" || seen[name] || !slices.Contains(have, name) {
			return false
		}
		seen[name] = true
	}
	return true
}

func (p Profile) Negotiate(req *v2.NegotiateRequest) *v2.NegotiateResponse {
	out := &v2.NegotiateResponse{ProtocolMajor: ProtocolMajor, ProtocolMinor: ProtocolMinor, GuaranteeTier: p.Tier}
	switch {
	case req.GetProtocolMajor() != ProtocolMajor:
		out.RejectionCode = "unsupported_protocol"
	case !KnownTier(p.Tier) || (req.GetGuaranteeTier() != "" && req.GetGuaranteeTier() != p.Tier):
		out.RejectionCode = "unsupported_guarantee_tier"
	case !supports(p.Semantics, req.GetRequiredSemantics()):
		out.RejectionCode = "unsupported_required_semantics"
	case !supports(req.GetSupportedMandatoryKinds(), p.Mandatory) || !supports(p.Mandatory, req.GetSupportedMandatoryKinds()):
		out.RejectionCode = "unsupported_mandatory_kinds"
	default:
		out.ProtocolMinor = min(req.GetProtocolMinor(), ProtocolMinor)
		out.SupportedMandatoryKinds = slices.Clone(p.Mandatory)
		out.RequiredSemantics = slices.Clone(req.GetRequiredSemantics())
		for _, name := range p.Required {
			if !slices.Contains(out.RequiredSemantics, name) {
				out.RequiredSemantics = append(out.RequiredSemantics, name)
			}
		}
	}
	return out
}

func (p Profile) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		req := &v2.NegotiateRequest{}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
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

// CheckNegotiation 核对对端返回的协议协商结果是否满足己方 Profile 与请求要求。
func CheckNegotiation(profile Profile, req *v2.NegotiateRequest, resp *v2.NegotiateResponse) error {
	if resp.GetRejectionCode() != "" {
		return errors.New("peer rejected execution protocol negotiation")
	}
	if resp.GetProtocolMajor() != req.GetProtocolMajor() || resp.GetProtocolMinor() > req.GetProtocolMinor() {
		return errors.New("peer returned an incompatible protocol version")
	}
	tier := resp.GetGuaranteeTier()
	if !KnownTier(tier) || (req.GetGuaranteeTier() != "" && tier != req.GetGuaranteeTier()) {
		return errors.New("peer returned an incompatible guarantee tier")
	}
	if !supports(profile.Semantics, resp.GetRequiredSemantics()) || !supports(resp.GetRequiredSemantics(), req.GetRequiredSemantics()) {
		return errors.New("peer returned unsupported required semantics")
	}
	if !supports(req.GetSupportedMandatoryKinds(), resp.GetSupportedMandatoryKinds()) ||
		!supports(resp.GetSupportedMandatoryKinds(), req.GetSupportedMandatoryKinds()) {
		return fmt.Errorf("peer returned unsupported mandatory kinds")
	}
	return nil
}
