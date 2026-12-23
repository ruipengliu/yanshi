package effect_test

import (
	"strings"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func TestApprovalBindingParity(t *testing.T) {
	a, _, in, _ := approvalFixture(t)
	artID, err := a.IDs.ForSession("art", in.SessionID)
	must(t, err)
	must(t, a.Artifacts.Create(t.Context(), &artifact.Meta{ID: artID, SessionID: in.SessionID}))
	check := func(t *testing.T, i effect.ApprovalInput, valid bool) {
		t.Helper()
		kernel, err := a.Bind(t.Context(), i)
		sdk, sdkErr := adapter.ComputeDigestBinding(adapter.CommandInput{
			SessionID: i.SessionID, EffectID: i.EffectID, CapabilityID: i.CapabilityID, Recipient: i.Recipient,
			RequiresPrepare: i.RequiresPrepare, ParamsJSON: i.ParamsJSON, Projection: i.Projection, Prepared: i.Prepared,
		})
		if (err == nil) != valid || (sdkErr == nil) != valid || (valid && adapter.DigestBinding(kernel) != sdk) {
			t.Fatalf("kernel %+v (%v), SDK %+v (%v), want valid=%v", kernel, err, sdk, sdkErr, valid)
		}
	}
	check(t, in, true)
	in.ParamsJSON = []byte(`{ "memo":"refund", "amount":"10" }`)
	in.Projection.Texts = []string{"退款 & <确认>", "second"}
	in.Projection.ArtifactRefs = []string{artifact.URI(artID)}
	in.Projection.ExternalUrls = []string{"https://Example.COM:443/ref"}
	check(t, in, true)
	for _, host := range []string{"a.local", "a.INTERNAL", "a.localhost", "a.lan", "a..com", "-a.com", "a-.com", "a_b.com", strings.Repeat("a", 64) + ".com", "a.123"} {
		t.Run(host, func(t *testing.T) {
			in.Projection.ExternalUrls = []string{"https://" + host + "/ref"}
			check(t, in, false)
		})
	}
	in.Projection.ExternalUrls = nil
	in.Projection.Recipient = "wrong"
	check(t, in, false)
	in.Projection.Recipient = in.Recipient
	in.ParamsJSON = []byte(`{"amount":1,"amount":2}`)
	check(t, in, false)
	in.Prepared = &v2.PrepareResponse{ImmutableCommand: []byte("abc"), ResourceVersion: "v1", DisplayManifestJcs: []byte(`{"amount":"10"}`), SafetyProjection: in.Projection}
	in.Prepared.SafetyProjection.PayloadSha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	in.RequiresPrepare, in.ParamsJSON, in.Projection = true, nil, nil
	check(t, in, true)
	in.Prepared.ImmutableCommand = []byte("changed")
	check(t, in, false)
	in.Prepared.ImmutableCommand = []byte("abc")
	in.Prepared.DisplayManifestJcs = []byte(`{ "amount":"10" }`)
	check(t, in, false)
}
