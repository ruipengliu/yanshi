// Package sandbox defines the public isolated-execution sandbox SPI for Yanshi.
// Built-in implementations include docker, k8s (gVisor/Kata), and remote HTTP SPI;
// company-cloud builds can plug in proprietary microVM or cloud sandbox platforms.
package sandbox

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/blob"
)

// Controlled zero-PII sandbox errors.
var (
	ErrWorkspaceTooLarge = spi.NewError("sandbox_workspace_too_large", "sandbox: workspace exceeds size limit", nil)
	ErrStopConflict      = spi.NewError("sandbox_stop_conflict", "sandbox: stop conflicted with concurrent updates", nil)
)

// ExecRequest describes a command execution inside a sandbox workspace.
type ExecRequest struct {
	Argv    []string
	Stdin   []byte
	Timeout time.Duration
}

// ExecResult reports bounded command output and termination status.
type ExecResult struct {
	ExitCode        int    `json:"exit_code"`
	Stdout          []byte `json:"stdout,omitempty"`
	Stderr          []byte `json:"stderr,omitempty"`
	StdoutTruncated bool   `json:"stdout_truncated,omitempty"`
	StderrTruncated bool   `json:"stderr_truncated,omitempty"`
	TimedOut        bool   `json:"timed_out,omitempty"`
}

// Provider manages isolated sandbox compute lifecycles and workspace persistence.
type Provider interface {
	Ensure(ctx context.Context, id string) error
	Exec(ctx context.Context, id string, req ExecRequest) (*ExecResult, error)
	CopyIn(ctx context.Context, id, path string, r io.Reader) error
	CopyOut(ctx context.Context, id, path string, w io.Writer) error
	ReadFile(ctx context.Context, id, path string, max int) (data []byte, truncated bool, err error)
	Stop(ctx context.Context, id string) error
	Destroy(ctx context.Context, id string) error
}

// BuildOptions passes runtime dependencies to a Sandbox Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Blobs      blob.Store
	Logger     *slog.Logger
}

// Factory constructs a sandbox Provider from YAML v2 strategies.sandbox configuration.
// Returning (nil, nil) indicates sandboxing is disabled (e.g. provider: none).
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Provider, error)
