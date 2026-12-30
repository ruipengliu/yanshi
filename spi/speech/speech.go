// Package speech defines the optional ASR/TTS speech SPI for Yanshi.
//
// Speech transcription and synthesis are stateless audio <-> text product
// adapters decoupled from the core LLM inference SPI (spi/model). Deployments
// that handle voice in a client or business BFF leave strategies.speech
// unconfigured, causing speech endpoints to return HTTP 501 Not Implemented.
package speech

import (
	"context"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// Provider abstracts optional ASR transcription and TTS synthesis.
type Provider interface {
	Transcribe(ctx context.Context, audio []byte, mimeType, language string) (text string, duration time.Duration, err error)
	Synthesize(ctx context.Context, text, voice, format string) (pcm []byte, sampleRate int, err error)
}

// BuildOptions supplies runtime context to a Speech Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Logger     *slog.Logger
}

// Factory constructs an optional Speech Provider from YAML v2 strategies.speech.
// Returning (nil, nil) disables speech endpoints cleanly.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Provider, error)
