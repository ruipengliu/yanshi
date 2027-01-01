package negotiation

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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
	oldReq := &v1.NegotiateRequest{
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
	newReq := &v1.NegotiateRequest{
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
		req := &v1.NegotiateRequest{
			ProtocolMajor:           ProtocolMajor,
			GuaranteeTier:           TierL0Mediated,
			SupportedMandatoryKinds: kinds,
		}
		if resp := p.Negotiate(req); resp.GetRejectionCode() != "unsupported_mandatory_kinds" {
			t.Fatalf("kinds %v unexpectedly accepted: %v", kinds, resp)
		}
	}

	// 4. Validator 同时放行 Mandatory 与 OptionalMandatory，拒绝未知约束。
	v := p.Validator(func(*v1.MandatoryConstraint) bool { return true })
	if !v.Accepts(&v1.MandatoryConstraint{Kind: "base", Version: 1}) ||
		!v.Accepts(&v1.MandatoryConstraint{Kind: "tenant_acl", Version: 1}) ||
		v.Accepts(&v1.MandatoryConstraint{Kind: "other", Version: 1}) {
		t.Fatal("Validator did not enforce Mandatory ∪ OptionalMandatory boundary")
	}

	// 5. HTTPHandler 必须固化 OptionalMandatory 副本，调用方后续修改原切片不得影响线上协商。
	h := p.HTTPHandler()
	p.OptionalMandatory[0] = "tampered"
	body, err := protojson.Marshal(newReq)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/negotiate", bytes.NewReader(body)))
	if w.Code != http.StatusOK {
		t.Fatalf("mutated caller OptionalMandatory broke HTTPHandler: status=%d body=%s", w.Code, w.Body.String())
	}
}
