// Package kms defines the public key management and signing SPI for Yanshi's
// role-isolated kernel tokens (step_token, approval_proof, execution_proof).
//
// Implementations may hold local Ed25519 PEM keys (built-in pem-files /
// dev-ephemeral) or delegate signing to a remote company KMS/HSM so private
// key material never leaves hardware boundaries.
package kms

import (
	"context"
	"crypto/ed25519"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// Purpose isolates kernel signing keys by token role.
type Purpose string

const (
	PurposeStepToken      Purpose = "step_token"
	PurposeApprovalProof  Purpose = "approval_proof"
	PurposeExecutionProof Purpose = "execution_proof"
)

// Controlled zero-PII KMS errors.
var (
	ErrNoSigningKey = spi.NewError("kms_no_signing_key", "kms: no active signing key in scope", nil)
	ErrUnknownKey   = spi.NewError("kms_unknown_key", "kms: unknown public key", nil)
	ErrInvalidSig   = spi.NewError("kms_invalid_signature", "kms: signature verification failed", nil)
)

// PublicKey describes a public verification key published in JWKS.
type PublicKey struct {
	KID       string
	Purpose   Purpose
	Domain    string
	Algorithm string
	Key       ed25519.PublicKey
}

// KeyManager abstracts signing, verification, and JWKS publication across local
// keyrings and remote KMS/HSM providers.
type KeyManager interface {
	// ActiveKID returns the active signing key ID for (purpose, domain), so
	// callers (such as JWT signers) can embed kid in the signed header before
	// computing the signing input passed to Sign.
	ActiveKID(ctx context.Context, purpose Purpose, domain string) (string, error)

	// Sign signs payload (e.g. JWT signing input) for (purpose, domain, kid)
	// and returns raw Ed25519 signature bytes.
	Sign(ctx context.Context, purpose Purpose, domain, kid string, payload []byte) ([]byte, error)

	// Verify checks sig over payload using the registered public key for (purpose, domain, kid).
	Verify(ctx context.Context, purpose Purpose, domain, kid string, payload, sig []byte) error

	// PublicKeys returns all active verification keys across purposes and domains.
	PublicKeys(ctx context.Context) ([]PublicKey, error)

	// HasKeys reports whether any key (signing or verification) is configured for purpose.
	HasKeys(purpose Purpose) bool

	// CanSign reports whether an active signing key exists for (purpose, domain).
	CanSign(purpose Purpose, domain string) bool
}

// BuildOptions passes runtime context to a KMS Factory.
type BuildOptions struct {
	Roles      map[spi.Role]bool
	Production spi.ProductionMode
	Now        func() time.Time
}

// Factory constructs a KeyManager from YAML v2 strategies.kms configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (KeyManager, error)
