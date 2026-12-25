package auth_test

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func FuzzKernelKeyringVerify(f *testing.F) {
	now := time.Unix(1700000000, 0)
	clk := clock.NewFake(now)
	kr, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		f.Fatal(err)
	}
	if err := kr.GenerateKey(auth.PurposeStepToken, "default", "step-k1"); err != nil {
		f.Fatal(err)
	}
	if err := kr.GenerateKey(auth.PurposeApprovalProof, "default", "appr-k1"); err != nil {
		f.Fatal(err)
	}

	stepBinding := auth.StepTokenBinding{
		Audience:     "model-gw",
		ExecID:       "exec-1",
		ExecEpoch:    1,
		SessionID:    "ses_v1_000_000_s1",
		BusinessLine: "bl",
		EndUser:      "u1",
	}
	digest := strings.Repeat("a", 64)
	apprBinding := auth.ApprovalProofBinding{
		Audience:          "adapter-1",
		EffectID:          "eff-1",
		CapabilityVersion: "cap-v1",
		Resource:          "res-1",
		ParamsSHA256:      digest,
		ProjectionSHA256:  digest,
		Approver:          "approver-1",
		RevocationEpoch:   1,
	}
	life := auth.KernelTokenLifetime{
		JTI:       "jti-1",
		IssuedAt:  now,
		ExpiresAt: now.Add(time.Minute),
	}

	validStep, err := kr.SignStepToken("default", stepBinding, life)
	if err != nil {
		f.Fatal(err)
	}
	validAppr, err := kr.SignApprovalProof("default", apprBinding, auth.KernelTokenLifetime{
		JTI:       "jti-2",
		IssuedAt:  now,
		ExpiresAt: now.Add(time.Minute),
	})
	if err != nil {
		f.Fatal(err)
	}
	verifier, err := auth.NewKernelVerifierFromJWKS(clk, 0, kr.JWKS())
	if err != nil {
		f.Fatal(err)
	}

	validStepParts := strings.Split(validStep, ".")
	validStepSegs := make([][]byte, 3)
	for i := range 3 {
		validStepSegs[i], err = base64.RawURLEncoding.Strict().DecodeString(validStepParts[i])
		if err != nil {
			f.Fatal(err)
		}
	}
	validApprParts := strings.Split(validAppr, ".")
	validApprSegs := make([][]byte, 3)
	for i := range 3 {
		validApprSegs[i], err = base64.RawURLEncoding.Strict().DecodeString(validApprParts[i])
		if err != nil {
			f.Fatal(err)
		}
	}

	seeds := []struct {
		tok    string
		domain string
	}{
		{validStep, "default"},
		{validAppr, "default"},
		{validStep, "other"},
		{validStep[:len(validStep)-2], "default"},
		{base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","kid":"step-k1"}`)) + "." + validStepParts[1] + ".", "default"},
		{validStepParts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"purpose":"step_token","domain":"default","extra":1}`)) + "." + validStepParts[2], "default"},
		{"", "default"},
		{"a.b.c", ""},
	}
	for _, s := range seeds {
		f.Add(s.tok, s.domain)
	}

	sameDecodedJWT := func(candidate string, want [][]byte) bool {
		parts := strings.Split(candidate, ".")
		if len(parts) != 3 {
			return false
		}
		for i := range 3 {
			got, decErr := base64.RawURLEncoding.Strict().DecodeString(parts[i])
			if decErr != nil || !bytes.Equal(got, want[i]) {
				return false
			}
		}
		return true
	}

	f.Fuzz(func(t *testing.T, candidate, domain string) {
		if _, err := verifier.VerifyStepToken(candidate, domain, stepBinding); err == nil {
			if domain != "default" || !sameDecodedJWT(candidate, validStepSegs) {
				t.Fatalf("VerifyStepToken unexpectedly accepted forged token for domain=%q", domain)
			}
		}
		if _, err := verifier.VerifyApprovalProof(candidate, domain, apprBinding); err == nil {
			if domain != "default" || !sameDecodedJWT(candidate, validApprSegs) {
				t.Fatalf("VerifyApprovalProof unexpectedly accepted forged token for domain=%q", domain)
			}
		}
	})
}
