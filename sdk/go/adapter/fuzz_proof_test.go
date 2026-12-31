package adapter_test

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func signFuzzJWT(priv ed25519.PrivateKey, header, claims map[string]any) string {
	hdr, _ := json.Marshal(header)
	body, _ := json.Marshal(claims)
	signing := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(body)
	sig := ed25519.Sign(priv, []byte(signing))
	return signing + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func FuzzVerifyProofsAndDigests(f *testing.F) {
	apprSeed := make([]byte, ed25519.SeedSize)
	execSeed := make([]byte, ed25519.SeedSize)
	for i := range apprSeed {
		apprSeed[i] = byte(i + 1)
		execSeed[i] = byte(i + 101)
	}
	apprPriv := ed25519.NewKeyFromSeed(apprSeed)
	apprPub := apprPriv.Public().(ed25519.PublicKey)
	execPriv := ed25519.NewKeyFromSeed(execSeed)
	execPub := execPriv.Public().(ed25519.PublicKey)
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	verifier, err := adapter.NewStaticVerifier(
		func() time.Time { return now },
		adapter.DefaultApprovalProofMaxTTL,
		adapter.PublicKey{Purpose: adapter.PurposeApprovalProof, Domain: "prod", KID: "appr-1", PublicKey: apprPub},
		adapter.PublicKey{Purpose: adapter.PurposeExecutionProof, Domain: "prod", KID: "exec-1", PublicKey: execPub},
	)
	if err != nil {
		f.Fatal(err)
	}

	paramsSHA := strings.Repeat("ab01", 16)
	projSHA := strings.Repeat("cd23", 16)
	labelsSHA, err := adapter.ComputeDataLabelsSHA256([]string{"a", "b"})
	if err != nil {
		f.Fatal(err)
	}
	deadline := now.Add(30 * time.Second)

	apprBinding := adapter.ApprovalProofBinding{
		Audience:          "payments",
		EffectID:          "eff_1",
		CapabilityVersion: "v1",
		Resource:          "acct-1",
		ParamsSHA256:      paramsSHA,
		ProjectionSHA256:  projSHA,
		Approver:          "end_user:alice",
		RevocationEpoch:   2,
	}
	execBinding := adapter.ExecutionProofBinding{
		Audience:             "payments",
		BusinessLine:         "line",
		EndUser:              "end_user:alice",
		SessionID:            "ses_1",
		ExecID:               "exec_1",
		EffectID:             "eff_1",
		AdapterID:            "http",
		ReceiverID:           "receiver",
		Recipient:            "bank:acct-1",
		Resource:             "acct-1",
		Operation:            "transfer",
		CapabilityID:         "pay.transfer",
		CapabilityVersion:    "v1",
		CanonicalizerVersion: "jcs",
		ParamsSHA256:         paramsSHA,
		ProjectionSHA256:     projSHA,
		PolicyVersion:        "v1",
		DataLabelsSHA256:     labelsSHA,
		ApprovalJTI:          "appr-jti-1",
		ProtocolVersion:      1,
		DispatchEpoch:        2,
		DeliveryNo:           1,
		SessionSeq:           10,
		RevocationEpoch:      2,
		Deadline:             deadline,
		ApprovalRequired:     true,
	}

	validAppr := signFuzzJWT(apprPriv,
		map[string]any{"alg": "EdDSA", "typ": "JWT", "kid": "appr-1"},
		map[string]any{
			"purpose":            adapter.PurposeApprovalProof,
			"domain":             "prod",
			"iat":                now.Add(-time.Second).Unix(),
			"exp":                now.Add(time.Minute).Unix(),
			"jti":                "appr-jti-1",
			"aud":                []string{apprBinding.Audience},
			"effect_id":          apprBinding.EffectID,
			"capability_version": apprBinding.CapabilityVersion,
			"resource":           apprBinding.Resource,
			"params_sha256":      apprBinding.ParamsSHA256,
			"projection_sha256":  apprBinding.ProjectionSHA256,
			"approver":           apprBinding.Approver,
			"revocation_epoch":   apprBinding.RevocationEpoch,
		},
	)
	validExec := signFuzzJWT(execPriv,
		map[string]any{"alg": "EdDSA", "typ": "JWT", "kid": "exec-1"},
		map[string]any{
			"purpose":               adapter.PurposeExecutionProof,
			"domain":                "prod",
			"iat":                   now.Add(-time.Second).Unix(),
			"exp":                   deadline.Unix(),
			"jti":                   "exec-jti-1",
			"aud":                   []string{execBinding.Audience},
			"protocol_version":      execBinding.ProtocolVersion,
			"business_line":         execBinding.BusinessLine,
			"end_user":              execBinding.EndUser,
			"session_id":            execBinding.SessionID,
			"exec_id":               execBinding.ExecID,
			"effect_id":             execBinding.EffectID,
			"adapter_id":            execBinding.AdapterID,
			"receiver_id":           execBinding.ReceiverID,
			"recipient":             execBinding.Recipient,
			"resource":              execBinding.Resource,
			"operation":             execBinding.Operation,
			"capability_id":         execBinding.CapabilityID,
			"capability_version":    execBinding.CapabilityVersion,
			"canonicalizer_version": execBinding.CanonicalizerVersion,
			"params_sha256":         execBinding.ParamsSHA256,
			"projection_sha256":     execBinding.ProjectionSHA256,
			"policy_version":        execBinding.PolicyVersion,
			"data_labels_sha256":    execBinding.DataLabelsSHA256,
			"dispatch_epoch":        execBinding.DispatchEpoch,
			"delivery_no":           execBinding.DeliveryNo,
			"session_seq":           execBinding.SessionSeq,
			"revocation_epoch":      execBinding.RevocationEpoch,
			"deadline_seconds":      deadline.Unix(),
			"deadline_nanos":        deadline.Nanosecond(),
			"approval_required":     execBinding.ApprovalRequired,
			"approval_jti":          execBinding.ApprovalJTI,
		},
	)
	expiredAppr := signFuzzJWT(apprPriv,
		map[string]any{"alg": "EdDSA", "typ": "JWT", "kid": "appr-1"},
		map[string]any{
			"purpose":            adapter.PurposeApprovalProof,
			"domain":             "prod",
			"iat":                now.Add(-2 * time.Minute).Unix(),
			"exp":                now.Add(-time.Second).Unix(),
			"jti":                "appr-expired",
			"aud":                []string{apprBinding.Audience},
			"effect_id":          apprBinding.EffectID,
			"capability_version": apprBinding.CapabilityVersion,
			"resource":           apprBinding.Resource,
			"params_sha256":      apprBinding.ParamsSHA256,
			"projection_sha256":  apprBinding.ProjectionSHA256,
			"approver":           apprBinding.Approver,
			"revocation_epoch":   apprBinding.RevocationEpoch,
		},
	)
	algNone := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT","kid":"appr-1"}`)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(`{"purpose":"approval_proof","domain":"prod"}`)) + "."
	dupKeys := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"EdDSA","alg":"EdDSA","typ":"JWT","kid":"appr-1"}`)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(`{"jti":"a","jti":"b"}`)) + "." +
		base64.RawURLEncoding.EncodeToString(make([]byte, ed25519.SignatureSize))

	f.Add(validAppr, "prod", []byte(`{"b":1,"a":2}`), "a", "b")
	f.Add(validExec, "prod", []byte(`{}`), "alpha", "beta")
	f.Add(validAppr, "staging", []byte(`{"bad":`), "b", "a")
	f.Add(expiredAppr, "prod", []byte(`[]`), "", "a")
	f.Add(algNone, "prod", []byte(`"str"`), "a", "a")
	f.Add(dupKeys, "prod", []byte{0xff, 0xfe}, "z", "a")
	f.Add("single-segment", "prod", []byte(``), "x", "y")
	f.Add("a.b", "prod", []byte(`{"n":-0.0}`), "\xff", "a")
	f.Add("a.b.c.d", "prod", []byte(`{"dup":1,"dup":2}`), "a", "\xff")

	f.Fuzz(func(t *testing.T, token, domain string, rawJSON []byte, labelA, labelB string) {
		if lt, err := verifier.VerifyApprovalProof(token, domain, apprBinding); err == nil {
			if domain != "prod" || lt.JTI == "" || lt.ExpiresAt.Before(lt.IssuedAt) {
				t.Fatalf("unexpected accepted approval proof: domain=%q lt=%+v", domain, lt)
			}
		}
		if lt, err := verifier.VerifyExecutionProof(token, domain, execBinding); err == nil {
			if domain != "prod" || lt.JTI == "" || lt.ExpiresAt.Before(lt.IssuedAt) {
				t.Fatalf("unexpected accepted execution proof: domain=%q lt=%+v", domain, lt)
			}
		}

		var payloadSHA string
		if sum, err := jcs.ParamsSHA256(rawJSON); err == nil {
			payloadSHA = sum
		}
		cmd := adapter.CommandInput{
			SessionID:         "ses_1",
			EffectID:          "eff_1",
			Audience:          "payments",
			Domain:            "prod",
			CapabilityID:      "pay.transfer",
			CapabilityVersion: "v1",
			Recipient:         "bank:acct-1",
			Resource:          "acct-1",
			Approver:          "end_user:alice",
			RevocationEpoch:   2,
			RequiresPrepare:   false,
			ParamsJSON:        rawJSON,
			Projection: &v1.SafetyProjection{
				Recipient:     "bank:acct-1",
				PayloadSha256: payloadSHA,
				Texts:         []string{"Pay"},
			},
		}
		if binding, err := adapter.ComputeDigestBinding(cmd); err == nil {
			canon, cErr := jcs.Canonicalize(rawJSON)
			if cErr != nil {
				t.Fatalf("jcs.Canonicalize failed after ComputeDigestBinding succeeded: %v", cErr)
			}
			cmd.ParamsJSON = canon
			binding2, err2 := adapter.ComputeDigestBinding(cmd)
			if err2 != nil {
				t.Fatalf("ComputeDigestBinding failed on canonical JSON: %v", err2)
			}
			if binding != binding2 {
				t.Fatalf("digest binding mismatch across canonicalization: %+v != %+v", binding, binding2)
			}
			if !isLowerHex64(binding.ParamsSHA256) || !isLowerHex64(binding.ProjectionSHA256) {
				t.Fatalf("invalid digest format: %+v", binding)
			}
		}

		if sum, err := adapter.ComputeDataLabelsSHA256([]string{labelA, labelB}); err == nil {
			if labelA == "" || labelB == "" || !utf8.ValidString(labelA) || !utf8.ValidString(labelB) || !(labelA < labelB) {
				t.Fatalf("ComputeDataLabelsSHA256 accepted invalid labels (%q, %q)", labelA, labelB)
			}
			if !isLowerHex64(sum) {
				t.Fatalf("invalid data labels digest format: %q", sum)
			}
		}
	})
}
