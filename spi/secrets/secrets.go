// Package secrets defines the public secret-store SPI for Yanshi's symmetric
// gateway secrets (SessionKeySecret, Outbox cursor encryption keys, and
// external credential references such as env:, file:, kms:, or vault:).
package secrets

import (
	"context"
	"log/slog"

	"github.com/ruipengliu/yanshi/spi"
)

// Controlled zero-PII secrets errors.
var (
	ErrNotFound = spi.NewError("secret_not_found", "secrets: secret not found", nil)
	ErrInvalid  = spi.NewError("secret_invalid", "secrets: invalid secret reference or format", nil)
)

// OutboxKeyRing holds symmetric AEAD keys and partition HMAC key used to seal
// and open outbox v2 consumer cursors.
type OutboxKeyRing struct {
	ActiveKID    string
	Keys         map[string][]byte
	PartitionKey []byte
}

// SecretStore resolves runtime secrets and gateway key material without
// hardcoding local filesystem or environment-variable reads in the server.
type SecretStore interface {
	// Resolve retrieves secret bytes referenced by ref (e.g. "env:VAR", "file:/path",
	// "vault:secret/key", or provider-specific URIs).
	Resolve(ctx context.Context, ref string) ([]byte, error)

	// SessionKeySecret returns the HMAC key used for idempotent keyed session creation
	// (nil/empty disables keyed creation).
	SessionKeySecret(ctx context.Context) ([]byte, error)

	// OutboxKeys returns the symmetric key ring for outbox v2 partition handles
	// and cursor tokens (empty ActiveKID indicates unconfigured).
	OutboxKeys(ctx context.Context) (OutboxKeyRing, error)
}

// BuildOptions supplies runtime context to a SecretStore Factory.
type BuildOptions struct {
	Roles      map[spi.Role]bool
	Production spi.ProductionMode
	Logger     *slog.Logger
}

// Factory constructs a SecretStore from YAML v2 strategies.secrets configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (SecretStore, error)
