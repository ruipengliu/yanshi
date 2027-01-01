package adapter_test

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type adapterVectorsFile struct {
	Keysets        []keysetVector        `json:"keysets"`
	DataLabels     []dataLabelsVector    `json:"data_labels"`
	DigestBindings []digestBindingVector `json:"digest_bindings"`
}

type keysetVector struct {
	Name         string       `json:"name"`
	JWKS         adapter.JWKS `json:"jwks"`
	KeysetSHA256 string       `json:"keyset_sha256"`
	Reject       bool         `json:"reject"`
}

type dataLabelsVector struct {
	Name   string   `json:"name"`
	Labels []string `json:"labels"`
	SHA256 string   `json:"sha256"`
	Reject bool     `json:"reject"`
}

type safetyProjectionVector struct {
	Recipient     string   `json:"recipient"`
	PayloadSHA256 string   `json:"payloadSha256"`
	Texts         []string `json:"texts"`
	ArtifactRefs  []string `json:"artifactRefs"`
	ExternalURLs  []string `json:"externalUrls"`
}

type digestBindingVector struct {
	Name                  string                 `json:"name"`
	RequiresPrepare       bool                   `json:"requires_prepare"`
	SessionID             string                 `json:"session_id"`
	EffectID              string                 `json:"effect_id"`
	CapabilityID          string                 `json:"capability_id"`
	Recipient             string                 `json:"recipient"`
	ParamsJSONB64         string                 `json:"params_json_b64"`
	ResourceVersion       string                 `json:"resource_version"`
	ImmutableCommandB64   string                 `json:"immutable_command_b64"`
	DisplayManifestJCSB64 string                 `json:"display_manifest_jcs_b64"`
	SafetyProjection      safetyProjectionVector `json:"safety_projection"`
	ParamsSHA256          string                 `json:"params_sha256"`
	ProjectionSHA256      string                 `json:"projection_sha256"`
	Reject                bool                   `json:"reject"`
}

func TestAdapterGoldenVectors(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "adapter", "vectors.json"))
	if err != nil {
		t.Fatalf("read vectors: %v", err)
	}
	var doc adapterVectorsFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal vectors: %v", err)
	}

	for _, tc := range doc.Keysets {
		t.Run("keyset/"+tc.Name, func(t *testing.T) {
			got, err := adapter.KeysetFingerprint(tc.JWKS)
			if tc.Reject {
				if err == nil {
					t.Fatalf("expected error, got fingerprint %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("KeysetFingerprint error: %v", err)
			}
			if got != tc.KeysetSHA256 {
				t.Fatalf("keyset_sha256 = %q, want %q", got, tc.KeysetSHA256)
			}
		})
	}

	for _, tc := range doc.DataLabels {
		t.Run("data_labels/"+tc.Name, func(t *testing.T) {
			got, err := adapter.ComputeDataLabelsSHA256(tc.Labels)
			if tc.Reject {
				if err == nil {
					t.Fatalf("expected error, got %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ComputeDataLabelsSHA256 error: %v", err)
			}
			if got != tc.SHA256 {
				t.Fatalf("sha256 = %q, want %q", got, tc.SHA256)
			}
		})
	}

	for _, tc := range doc.DigestBindings {
		t.Run("digest_binding/"+tc.Name, func(t *testing.T) {
			proj := &v1.SafetyProjection{
				Recipient:     tc.SafetyProjection.Recipient,
				PayloadSha256: tc.SafetyProjection.PayloadSHA256,
				Texts:         tc.SafetyProjection.Texts,
				ArtifactRefs:  tc.SafetyProjection.ArtifactRefs,
				ExternalUrls:  tc.SafetyProjection.ExternalURLs,
			}
			in := adapter.CommandInput{
				SessionID:       tc.SessionID,
				EffectID:        tc.EffectID,
				CapabilityID:    tc.CapabilityID,
				Recipient:       tc.Recipient,
				RequiresPrepare: tc.RequiresPrepare,
			}
			if tc.RequiresPrepare {
				imm, err := base64.StdEncoding.DecodeString(tc.ImmutableCommandB64)
				if err != nil {
					t.Fatalf("decode immutable_command_b64: %v", err)
				}
				manifest, err := base64.StdEncoding.DecodeString(tc.DisplayManifestJCSB64)
				if err != nil {
					t.Fatalf("decode display_manifest_jcs_b64: %v", err)
				}
				in.Prepared = &v1.PrepareResponse{
					ResourceVersion:    tc.ResourceVersion,
					ImmutableCommand:   imm,
					DisplayManifestJcs: manifest,
					SafetyProjection:   proj,
				}
			} else {
				params, err := base64.StdEncoding.DecodeString(tc.ParamsJSONB64)
				if err != nil {
					t.Fatalf("decode params_json_b64: %v", err)
				}
				in.ParamsJSON = params
				in.Projection = proj
			}
			got, err := adapter.ComputeDigestBinding(in)
			if tc.Reject {
				if err == nil {
					t.Fatalf("expected error, got %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ComputeDigestBinding error: %v", err)
			}
			if got.ParamsSHA256 != tc.ParamsSHA256 || got.ProjectionSHA256 != tc.ProjectionSHA256 {
				t.Fatalf("got (%q, %q), want (%q, %q)",
					got.ParamsSHA256, got.ProjectionSHA256, tc.ParamsSHA256, tc.ProjectionSHA256)
			}
		})
	}
}
