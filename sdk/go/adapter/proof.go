package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

var (
	// ErrReplayConflict is returned when an approval proof jti is reused for a different effect
	// or for a non-idempotent capability.
	ErrReplayConflict = errors.New("adapter: conflicting approval proof replay")
	// ErrDispatchDeadline is returned when a delivery arrives after its dispatch deadline.
	ErrDispatchDeadline = fmt.Errorf("adapter: dispatch deadline passed; this delivery was not executed: %w", context.DeadlineExceeded)
	// ErrInvalidBinding is returned when command or projection fields cannot be canonically hashed.
	ErrInvalidBinding = errors.New("adapter: invalid command binding")
)

// ReceiptDeduper atomically records (effectID, jti) pairs so approval proofs cannot be replayed
// across effects or non-idempotent operations. Production implementations must persist records
// across restarts and replicas.
type ReceiptDeduper interface {
	Claim(ctx context.Context, effectID, jti string, mode v1.IdempotencyMode) (replay bool, err error)
}

// ProofDeduper records proof identifiers for controlled dispatches.
type ProofDeduper = ReceiptDeduper

// MemDeduper is an in-memory ReceiptDeduper suitable for tests, demos, and single-process runs.
type MemDeduper struct {
	mu       sync.Mutex
	claims   map[string]proofClaim
	previous map[string]proofClaim
	now      func() time.Time
	window   time.Duration
	rotateAt time.Time
}

// NewMemDeduper keeps claims for at least one window, defaulting to the
// maximum approval lifetime plus the allowed clock skew.
// The zero value of MemDeduper never expires claims.
func NewMemDeduper(now func() time.Time, window time.Duration) *MemDeduper {
	if now == nil {
		now = time.Now
	}
	if window <= 0 {
		window = DefaultApprovalProofMaxTTL + clockSkew
	}
	return &MemDeduper{now: now, window: window}
}

type proofClaim struct {
	effectID string
	mode     v1.IdempotencyMode
}

// Claim records (effectID, jti). Returning replay=true permits keyed retries of the same effect;
// callers must still deduplicate side effects by effect_id.
func (d *MemDeduper) Claim(ctx context.Context, effectID, jti string, mode v1.IdempotencyMode) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if effectID == "" || jti == "" || !validIdempotencyMode(mode) {
		return false, ErrInvalidToken
	}
	if d.now != nil {
		if now := d.now(); !now.Before(d.rotateAt) {
			d.previous, d.claims = d.claims, nil
			d.rotateAt = now.Add(d.window)
		}
	}
	prior, ok := d.claims[jti]
	if !ok {
		prior, ok = d.previous[jti]
	}
	if ok {
		const keyed = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		if prior.effectID != effectID || prior.mode != keyed || mode != keyed {
			return false, ErrReplayConflict
		}
		return true, nil
	}
	if d.claims == nil {
		d.claims = make(map[string]proofClaim)
	}
	d.claims[jti] = proofClaim{effectID: effectID, mode: mode}
	return false, nil
}

// CommandInput supplies the trusted command, projection, and approval metadata that the kernel
// approval proof must cryptographically bind to.
type CommandInput struct {
	SessionID         string
	EffectID          string
	Audience          string
	Domain            string
	CapabilityID      string
	CapabilityVersion string
	Recipient         string
	Resource          string
	Approver          string
	RevocationEpoch   uint64
	RequiresPrepare   bool
	ParamsJSON        []byte
	Projection        *v1.SafetyProjection
	Prepared          *v1.PrepareResponse
}

// DigestBinding holds the canonical SHA-256 digests bound inside an approval proof JWT.
type DigestBinding struct {
	ParamsSHA256     string
	ProjectionSHA256 string
}

// ComputeDigestBinding computes ParamsSHA256 and ProjectionSHA256 using the exact formulas
// enforced by the Yanshi kernel approval ledger.
func ComputeDigestBinding(in CommandInput) (DigestBinding, error) {
	if !validText(in.SessionID, in.EffectID, in.CapabilityID, in.Recipient) {
		return DigestBinding{}, ErrInvalidBinding
	}
	var paramsSHA, payloadSHA string
	var err error
	projection := in.Projection
	if in.RequiresPrepare {
		p := in.Prepared
		if p == nil || len(p.ProtoReflect().GetUnknown()) != 0 || p.GetRejectionCode() != "" ||
			p.GetResourceVersion() == "" || len(p.GetImmutableCommand()) == 0 ||
			in.Projection != nil || len(in.ParamsJSON) != 0 {
			return DigestBinding{}, ErrInvalidBinding
		}
		canonical, err := jcs.Canonicalize(p.GetDisplayManifestJcs())
		if err != nil || !bytes.Equal(canonical, p.GetDisplayManifestJcs()) {
			return DigestBinding{}, ErrInvalidBinding
		}
		manifestSHA, err := jcs.ParamsSHA256(p.GetDisplayManifestJcs())
		if err != nil {
			return DigestBinding{}, err
		}
		payloadSHA = sha256Hex(p.GetImmutableCommand())
		paramsSHA = sha256Hex([]byte("yanshi.prepare.v1\x00" + payloadSHA + manifestSHA + p.GetResourceVersion()))
		projection = p.GetSafetyProjection()
	} else {
		if in.Prepared != nil {
			return DigestBinding{}, ErrInvalidBinding
		}
		paramsSHA, err = jcs.ParamsSHA256(in.ParamsJSON)
		if err != nil {
			return DigestBinding{}, err
		}
		payloadSHA = paramsSHA
	}
	projInner, err := hashSafetyProjection(in.Recipient, payloadSHA, projection)
	if err != nil {
		return DigestBinding{}, err
	}
	projSHA := sha256Hex([]byte("yanshi.approval-projection.v1\x00" + projInner + in.SessionID + "\x00" + in.CapabilityID))
	return DigestBinding{
		ParamsSHA256:     paramsSHA,
		ProjectionSHA256: projSHA,
	}, nil
}

func hashSafetyProjection(recipient, payloadSHA string, p *v1.SafetyProjection) (string, error) {
	if p == nil || len(p.ProtoReflect().GetUnknown()) != 0 || recipient == "" ||
		p.GetRecipient() != recipient || !utf8.ValidString(recipient) ||
		!validDigest(payloadSHA) || p.GetPayloadSha256() != payloadSHA {
		return "", ErrInvalidBinding
	}
	for _, text := range p.GetTexts() {
		if !utf8.ValidString(text) {
			return "", ErrInvalidBinding
		}
	}
	for _, raw := range p.GetExternalUrls() {
		if !validExternalURL(raw) {
			return "", ErrInvalidBinding
		}
	}
	projected := struct {
		Texts        []string `json:"texts,omitempty"`
		ArtifactRefs []string `json:"artifact_refs,omitempty"`
		ExternalURLs []string `json:"external_urls,omitempty"`
		Recipient    string   `json:"recipient"`
		PayloadSHA   string   `json:"payload_sha256"`
	}{p.GetTexts(), p.GetArtifactRefs(), p.GetExternalUrls(), p.GetRecipient(), p.GetPayloadSha256()}
	raw, err := json.Marshal(projected)
	if err != nil {
		return "", err
	}
	return jcs.ParamsSHA256(raw)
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

// ProofGuard enforces approval proof validity, dispatch deadlines, JCS digest bindings,
// and replay protection before a capability adapter executes a side effect.
type ProofGuard struct {
	Now      func() time.Time
	Verifier ProofVerifier
	Deduper  ReceiptDeduper
	// ExecutionVerifier defaults to Verifier when it also verifies execution proofs.
	ExecutionVerifier ExecutionProofVerifier
	// Checker is mandatory for controlled dispatch.
	Checker ExecutionChecker
	// MaxCheckWindow limits the time to start after a successful check. Zero uses DefaultMaxCheckWindow.
	MaxCheckWindow time.Duration
}

// Authorize validates req and approvalProof against spec and cmd, claiming the proof jti in Deduper.
// When replay is true, the caller must reuse the idempotency record for req.EffectId.
func (g ProofGuard) Authorize(ctx context.Context, req *v1.DispatchRequest, approvalProof string, spec *v1.AdapterCapabilitySpec, cmd CommandInput) (bool, error) {
	if req == nil || spec == nil || g.Verifier == nil || g.Deduper == nil ||
		approvalProof == "" || len(req.ProtoReflect().GetUnknown()) != 0 ||
		!validIdempotencyMode(spec.GetIdempotencyMode()) ||
		req.GetEffectId() != cmd.EffectID ||
		req.GetCapabilityId() != cmd.CapabilityID || req.GetCapabilityId() != spec.GetCapabilityId() ||
		req.GetCapabilityVersion() != cmd.CapabilityVersion || req.GetCapabilityVersion() != spec.GetCapabilityVersion() ||
		cmd.RequiresPrepare != spec.GetRequiresPrepare() ||
		req.GetDeadline() == nil || req.GetDeadline().CheckValid() != nil {
		return false, ErrInvalidToken
	}
	nowFn := g.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	deadline := req.GetDeadline().AsTime()
	if !nowFn().Before(deadline) {
		return false, ErrDispatchDeadline
	}
	digests, err := ComputeDigestBinding(cmd)
	if err != nil {
		return false, err
	}
	if req.GetParamsSha256() != digests.ParamsSHA256 {
		return false, ErrInvalidToken
	}
	binding := ApprovalProofBinding{
		Audience:          cmd.Audience,
		EffectID:          cmd.EffectID,
		CapabilityVersion: cmd.CapabilityVersion,
		Resource:          cmd.Resource,
		ParamsSHA256:      digests.ParamsSHA256,
		ProjectionSHA256:  digests.ProjectionSHA256,
		Approver:          cmd.Approver,
		RevocationEpoch:   cmd.RevocationEpoch,
	}
	life, err := g.Verifier.VerifyApprovalProof(approvalProof, cmd.Domain, binding)
	if err != nil {
		return false, err
	}
	if err := checkExecutionTime(nowFn(), deadline, life); err != nil {
		return false, err
	}
	replay, err := g.Deduper.Claim(ctx, req.GetEffectId(), life.JTI, spec.GetIdempotencyMode())
	if err != nil {
		return false, err
	}
	if err := checkExecutionTime(nowFn(), deadline, life); err != nil {
		return false, err
	}
	return replay, nil
}

func checkExecutionTime(now, deadline time.Time, life TokenLifetime) error {
	if !now.Before(deadline) {
		return ErrDispatchDeadline
	}
	if now.Add(clockSkew).Before(life.IssuedAt) || !now.Before(life.ExpiresAt) {
		return ErrInvalidToken
	}
	return nil
}

func (b ApprovalProofBinding) valid() bool {
	return validText(b.Audience, b.EffectID, b.CapabilityVersion, b.Resource, b.Approver) &&
		validDigest(b.ParamsSHA256) && validDigest(b.ProjectionSHA256)
}

func validIdempotencyMode(mode v1.IdempotencyMode) bool {
	return mode > v1.IdempotencyMode_IDEMPOTENCY_MODE_UNSPECIFIED && mode <= v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
}

func validText(values ...string) bool {
	for _, value := range values {
		if strings.TrimSpace(value) == "" || !utf8.ValidString(value) {
			return false
		}
	}
	return true
}

func validDigest(value string) bool {
	if len(value) != hex.EncodedLen(sha256.Size) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
