package negotiation

import (
	"slices"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestProfileOptionalMandatorySubsetNegotiation(t *testing.T) {
	// Expand 阶段：服务端同时接受旧客户端（仅 "base"）与新客户端（"base" + "tenant_acl"）。
	p := Profile{
		Tier:              TierL0Mediated,
		Mandatory:         []string{"base"},
		OptionalMandatory: []string{"tenant_acl"},
		Semantics:         []string{StrictProposalJSON, EffectIntents, DurableControl},
	}

	// 1. 旧客户端只声明 base：应通过并协商为 ["base"]。
	oldReq := &v2.NegotiateRequest{
		ProtocolMajor:           ProtocolMajor,
		GuaranteeTier:           TierL0Mediated,
		SupportedMandatoryKinds: []string{"base"},
		RequiredSemantics:       []string{DurableControl},
	}
	oldResp := p.Negotiate(oldReq)
	if oldResp.GetRejectionCode() != "" || !slices.Equal(oldResp.GetSupportedMandatoryKinds(), []string{"base"}) {
		t.Fatalf("old client negotiate = %v", oldResp)
	}
	if err := p.CheckResponse(oldReq, oldResp); err != nil {
		t.Fatalf("CheckResponse(old): %v", err)
	}

	// 2. 新客户端声明 base + tenant_acl：应通过并协商为 ["base", "tenant_acl"]。
	newReq := &v2.NegotiateRequest{
		ProtocolMajor:           ProtocolMajor,
		GuaranteeTier:           TierL0Mediated,
		SupportedMandatoryKinds: []string{"base", "tenant_acl"},
		RequiredSemantics:       []string{DurableControl},
	}
	newResp := p.Negotiate(newReq)
	if newResp.GetRejectionCode() != "" || !slices.Equal(newResp.GetSupportedMandatoryKinds(), []string{"base", "tenant_acl"}) {
		t.Fatalf("new client negotiate = %v", newResp)
	}
	if err := p.CheckResponse(newReq, newResp); err != nil {
		t.Fatalf("CheckResponse(new): %v", err)
	}

	// 3. 缺失 Mandatory ("base") 或包含未知 kind 均必须 Fail-Closed 拒绝。
	for _, kinds := range [][]string{nil, {"tenant_acl"}, {"base", "unknown"}, {"base", "base"}} {
		req := &v2.NegotiateRequest{
			ProtocolMajor:           ProtocolMajor,
			GuaranteeTier:           TierL0Mediated,
			SupportedMandatoryKinds: kinds,
		}
		if resp := p.Negotiate(req); resp.GetRejectionCode() != "unsupported_mandatory_kinds" {
			t.Fatalf("kinds %v unexpectedly accepted: %v", kinds, resp)
		}
	}

	// 4. Validator 同时放行 Mandatory 与 OptionalMandatory，拒绝未知约束。
	v := p.Validator(func(*v2.MandatoryConstraint) bool { return true })
	if !v.Accepts(&v2.MandatoryConstraint{Kind: "base", Version: 1}) ||
		!v.Accepts(&v2.MandatoryConstraint{Kind: "tenant_acl", Version: 1}) ||
		v.Accepts(&v2.MandatoryConstraint{Kind: "other", Version: 1}) {
		t.Fatal("Validator did not enforce Mandatory ∪ OptionalMandatory boundary")
	}
}
