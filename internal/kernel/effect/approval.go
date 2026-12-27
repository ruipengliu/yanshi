package effect

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

const MaxApprovalTTL = 5 * time.Minute

// Preparer 在披露授权通过后，按稳定的效果 ID 取得不可变命令与审批展示清单。
// 实现必须只读，同一请求可能因提交中断被重试。
type Preparer func(context.Context, *v2.PrepareRequest) (*v2.PrepareResponse, error)

type ContentCheck func(context.Context, *v2.SafetyProjection) error

type ApprovalTarget struct {
	Key
	Audience, Domain, CapabilityID, CapabilityVersion string
	Recipient, Resource, Approver                     string
	RevocationEpoch                                   uint64
}

// ApprovalInput 的能力声明与 Prepare 响应须来自受信目录与只读适配器。
type ApprovalInput struct {
	ApprovalTarget
	RequiresPrepare bool
	ParamsJSON      []byte
	RequiredParams  []string
	Projection      *v2.SafetyProjection
	Prepared        *v2.PrepareResponse
}

type ApprovalBinding struct {
	ParamsSHA256, ProjectionSHA256 string
}

type ApprovalProof struct {
	Token string
	ID    string
}

type ProofVerifier interface {
	VerifyApprovalProof(string, string, auth.ApprovalProofBinding) (auth.KernelTokenLifetime, error)
}

type verificationStage uint8

const (
	approvalStage verificationStage = iota + 1
	dispatchStage
	executionStage
)

// VerifiedApproval 只由验签入口生成，交给对应的账本操作消费。
type VerifiedApproval struct {
	target  ApprovalTarget
	binding ApprovalBinding
	life    auth.KernelTokenLifetime
	stage   verificationStage
	token   string
}

func (v VerifiedApproval) matches(e Effect, stage verificationStage, now time.Time) error {
	t := v.target
	if v.stage != stage || now.Before(v.life.IssuedAt) ||
		t.Key != e.Key || t.CapabilityID != e.CapabilityID || t.CapabilityVersion != e.CapabilityVersion ||
		t.Recipient != e.Recipient || t.Resource != e.Resource ||
		v.binding.ParamsSHA256 != e.ParamsSHA256 || v.binding.ProjectionSHA256 != e.ProjectionSHA256 ||
		(e.ApprovalProofID != "" && v.life.JTI != e.ApprovalProofID) ||
		!sameSlot(e.SessionID, v.life.JTI) {
		return auth.ErrInvalidKernelToken
	}
	if !now.Before(v.life.ExpiresAt) {
		return auth.ErrApprovalExpired
	}
	return nil
}

type Approval struct {
	Clock        clock.Clock
	IDs          ids.Generator
	Artifacts    artifact.MetaStore
	CheckContent ContentCheck
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Bind 对参数或不可变命令重算摘要，并核对展示所用的目的端和受管工件。
func (a Approval) Bind(ctx context.Context, in ApprovalInput) (ApprovalBinding, error) {
	if !sameSlot(in.SessionID, in.EffectID) || in.CapabilityID == "" || in.Recipient == "" {
		return ApprovalBinding{}, ErrInvalid
	}
	var params, payload string
	var err error
	projection := in.Projection
	if in.RequiresPrepare {
		p := in.Prepared
		if p == nil || len(p.ProtoReflect().GetUnknown()) != 0 || p.RejectionCode != "" ||
			p.ResourceVersion == "" || len(p.ImmutableCommand) == 0 || in.Projection != nil || len(in.ParamsJSON) != 0 {
			return ApprovalBinding{}, ErrInvalid
		}
		canonical, err := jcs.Canonicalize(p.DisplayManifestJcs)
		if err != nil || !bytes.Equal(canonical, p.DisplayManifestJcs) {
			return ApprovalBinding{}, ErrInvalid
		}
		manifest, err := jcs.ParamsSHA256(p.DisplayManifestJcs)
		if err != nil {
			return ApprovalBinding{}, err
		}
		payload, projection = digest(p.ImmutableCommand), p.SafetyProjection
		// 单独绑定资源版本；固定长度摘要使命令与清单的边界唯一。
		params = digest([]byte("yanshi.prepare.v1\x00" + payload + manifest + p.ResourceVersion))
	} else {
		if in.Prepared != nil {
			return ApprovalBinding{}, ErrInvalid
		}
		params, err = jcs.ParamsSHA256(in.ParamsJSON)
		if err != nil {
			return ApprovalBinding{}, err
		}
		if len(in.RequiredParams) != 0 {
			var fields map[string]json.RawMessage
			if json.Unmarshal(in.ParamsJSON, &fields) != nil {
				return ApprovalBinding{}, ErrInvalid
			}
			for _, name := range in.RequiredParams {
				if value, ok := fields[name]; !ok || bytes.Equal(value, []byte("null")) {
					return ApprovalBinding{}, ErrInvalid
				}
			}
		}
		payload = params
	}
	projectionSHA, err := a.ValidateSafetyProjection(ctx, in.SessionID, in.Recipient, payload, projection)
	if err != nil {
		return ApprovalBinding{}, err
	}
	// JWT 的能力版本可能在多个能力间重用，投影绑定同时固定能力和 Session 归属。
	return ApprovalBinding{params, digest([]byte("yanshi.approval-projection.v1\x00" + projectionSHA + in.SessionID + "\x00" + in.CapabilityID))}, nil
}

func (a Approval) ValidateSafetyProjection(ctx context.Context, sessionID, recipient, payloadSHA string, p *v2.SafetyProjection) (string, error) {
	if p == nil || len(p.ProtoReflect().GetUnknown()) != 0 || recipient == "" || p.Recipient != recipient ||
		!utf8.ValidString(recipient) || !validDigest(payloadSHA) || p.PayloadSha256 != payloadSHA {
		return "", ErrInvalid
	}
	if _, err := ids.SessionSlotOf(sessionID); err != nil {
		return "", ErrInvalid
	}
	for _, text := range p.Texts {
		if !utf8.ValidString(text) {
			return "", ErrInvalid
		}
	}
	for _, ref := range p.ArtifactRefs {
		id, ok := artifact.ParseURI(ref)
		if !ok || !sameSlot(sessionID, id) || a.Artifacts == nil {
			return "", ErrInvalid
		}
		m, err := a.Artifacts.Get(ctx, sessionID, id)
		if err != nil {
			return "", err
		}
		if m.Blocked() {
			return "", artifact.ErrNotFound
		}
		if m == nil || m.ID != id || m.SessionID != sessionID {
			return "", ErrInvalid
		}
	}
	for _, raw := range p.ExternalUrls {
		if !validExternalURL(raw) {
			return "", ErrInvalid
		}
	}
	projected := struct {
		Texts        []string `json:"texts,omitempty"`
		ArtifactRefs []string `json:"artifact_refs,omitempty"`
		ExternalURLs []string `json:"external_urls,omitempty"`
		Recipient    string   `json:"recipient"`
		PayloadSHA   string   `json:"payload_sha256"`
	}{p.Texts, p.ArtifactRefs, p.ExternalUrls, p.Recipient, p.PayloadSha256}
	raw, err := json.Marshal(projected)
	if err != nil {
		return "", err
	}
	sha, err := jcs.ParamsSHA256(raw)
	if err != nil {
		return "", err
	}
	if a.CheckContent != nil {
		if err := a.CheckContent(ctx, proto.CloneOf(p)); err != nil {
			return "", err
		}
	}
	return sha, nil
}

func validExternalURL(raw string) bool {
	if !utf8.ValidString(raw) || strings.ContainsAny(raw, "\\\r\n\t") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || (u.Port() != "" && u.Port() != "443") {
		return false
	}
	labels := strings.Split(strings.ToLower(u.Hostname()), ".")
	if len(labels) < 2 {
		return false
	}
	tld := labels[len(labels)-1]
	if tld == "" || tld[0] < 'a' || tld[0] > 'z' {
		return false
	}
	switch tld {
	case "local", "localhost", "internal", "lan":
		return false
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			letter := r >= 'a' && r <= 'z'
			if !letter && r != '-' && (r < '0' || r > '9') {
				return false
			}
		}
	}
	return true
}

func tokenBinding(t ApprovalTarget, b ApprovalBinding) auth.ApprovalProofBinding {
	return auth.ApprovalProofBinding{
		Audience: t.Audience, EffectID: t.EffectID, CapabilityVersion: t.CapabilityVersion,
		Resource: t.Resource, ParamsSHA256: b.ParamsSHA256, ProjectionSHA256: b.ProjectionSHA256,
		Approver: t.Approver, RevocationEpoch: t.RevocationEpoch,
	}
}

// CheckApprovalLifetime 只检查账本中已批准的摘要与凭证，供未派发时恢复到期取消。
// 不访问可能已撤回的原文或工件，也不返回可用于派发的 VerifiedApproval。
func (e Effect) CheckApprovalLifetime(domain string, keys *auth.KernelKeyring, now time.Time) error {
	if e.ApprovalProofID == "" || e.DispatchStage != Ready || e.DeliveryNo != 0 {
		return ErrInvalid
	}
	// Approve 在同一账本时刻核验签发时间不晚于当前时间，并写入 UpdatedAt。
	// 即使轮换后旧公钥已撤下，超过此保守上界也只允许取消，不能据此派发。
	if !e.UpdatedAt.IsZero() && !now.Before(e.UpdatedAt.Add(MaxApprovalTTL)) {
		return auth.ErrApprovalExpired
	}
	return e.verifyStoredApproval(domain, keys)
}

// CheckDispatchApproval 核查首投凭证，只能用于报告已派发动作的审批状态。
// 首投后 UpdatedAt 还会变化，不能用它推断到期时间。真正重投仍需 VerifyDispatch。
func (e Effect) CheckDispatchApproval(domain string, keys *auth.KernelKeyring) error {
	if e.ApprovalProofID == "" || e.DispatchStage != DispatchStarted || e.DeliveryNo <= 0 {
		return ErrInvalid
	}
	return e.verifyStoredApproval(domain, keys)
}

func (e Effect) verifyStoredApproval(domain string, keys *auth.KernelKeyring) error {
	if keys == nil {
		return ErrInvalid
	}
	target := ApprovalTarget{Key: e.Key, Audience: e.AdapterID, CapabilityVersion: e.CapabilityVersion,
		Resource: e.Resource, Approver: e.ApprovalApprover, RevocationEpoch: e.ApprovalRevocationEpoch}
	binding := ApprovalBinding{ParamsSHA256: e.ParamsSHA256, ProjectionSHA256: e.ProjectionSHA256}
	lifetime, err := keys.VerifyApprovalProof(e.ApprovalProofToken, domain, tokenBinding(target, binding))
	if err == nil && lifetime.JTI != e.ApprovalProofID {
		return ErrInvalid
	}
	return err
}

func (a Approval) Sign(ctx context.Context, r *auth.KernelKeyring, in ApprovalInput, ttl time.Duration) (ApprovalProof, error) {
	return a.SignUntil(ctx, r, in, ttl, time.Time{})
}

// SignUntil 在签名时按绝对期限截断，绑定校验耗时不得延长授权。
func (a Approval) SignUntil(ctx context.Context, r *auth.KernelKeyring, in ApprovalInput, ttl time.Duration, deadline time.Time) (ApprovalProof, error) {
	if ttl <= 0 || ttl > MaxApprovalTTL || a.Clock == nil || a.IDs == nil || r == nil {
		return ApprovalProof{}, ErrInvalid
	}
	b, err := a.Bind(ctx, in)
	if err != nil {
		return ApprovalProof{}, err
	}
	id, err := a.IDs.ForSession("proof", in.SessionID)
	if err != nil {
		return ApprovalProof{}, err
	}
	now := a.Clock.Now()
	expires := now.Add(ttl)
	if !deadline.IsZero() && deadline.Before(expires) {
		expires = deadline
	}
	token, err := r.SignApprovalProof(in.Domain, tokenBinding(in.ApprovalTarget, b), auth.KernelTokenLifetime{
		JTI: id, IssuedAt: now, ExpiresAt: expires,
	})
	if err != nil {
		return ApprovalProof{}, err
	}
	return ApprovalProof{Token: token, ID: id}, nil
}

func (a Approval) VerifyApproval(ctx context.Context, v ProofVerifier, token string, in ApprovalInput) (VerifiedApproval, error) {
	return a.verify(ctx, v, token, in, approvalStage)
}

func (a Approval) VerifyDispatch(ctx context.Context, v ProofVerifier, token string, in ApprovalInput) (VerifiedApproval, error) {
	return a.verify(ctx, v, token, in, dispatchStage)
}

func (a Approval) VerifyExecution(ctx context.Context, v ProofVerifier, token string, in ApprovalInput) (VerifiedApproval, error) {
	return a.verify(ctx, v, token, in, executionStage)
}

func (a Approval) verify(ctx context.Context, v ProofVerifier, token string, in ApprovalInput, stage verificationStage) (VerifiedApproval, error) {
	if v == nil {
		return VerifiedApproval{}, ErrInvalid
	}
	b, err := a.Bind(ctx, in)
	if err != nil {
		return VerifiedApproval{}, err
	}
	life, err := v.VerifyApprovalProof(token, in.Domain, tokenBinding(in.ApprovalTarget, b))
	if err != nil {
		return VerifiedApproval{}, err
	}
	if !sameSlot(in.SessionID, life.JTI) || life.ExpiresAt.Sub(life.IssuedAt) > MaxApprovalTTL {
		return VerifiedApproval{}, auth.ErrInvalidKernelToken
	}
	return VerifiedApproval{in.ApprovalTarget, b, life, stage, token}, nil
}
