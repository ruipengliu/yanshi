// Package realtime defines the public, vendor-neutral multimodal realtime
// duplex stream SPI for Yanshi.
//
// Unlike legacy 16 kHz / 24 kHz fixed-PCM voice gateways, this SPI models
// arbitrary media frames (audio, video, text, opaque data) and negotiated
// codec/sample-rate parameters so enterprise deployments can plug in custom
// realtime multimodal gateways or disable realtime calls completely.
package realtime

import (
	"context"
	"log/slog"

	"github.com/ruipengliu/yanshi/spi"
)

// MediaKind identifies the payload modality carried by a MediaFrame.
type MediaKind string

const (
	MediaAudio MediaKind = "audio"
	MediaVideo MediaKind = "video"
	MediaText  MediaKind = "text"
	MediaData  MediaKind = "data"
)

// MediaFrame is a single chunk of inbound or outbound realtime media.
type MediaFrame struct {
	Kind       MediaKind
	Codec      string // e.g. "pcm16le", "opus", "h264", "utf8"
	SampleRate int    // Hz for audio frames; 0 when not applicable
	Channels   int    // audio channels; 0 when not applicable
	Data       []byte
}

// ControlKind identifies out-of-band duplex session control signals.
type ControlKind string

const (
	ControlMute           ControlKind = "mute"
	ControlUnmute         ControlKind = "unmute"
	ControlCancelResponse ControlKind = "cancel_response"
	ControlSay            ControlKind = "say"
	ControlCustom         ControlKind = "custom"
)

// ControlSignal sends an out-of-band control instruction to a realtime session.
type ControlSignal struct {
	Kind     ControlKind
	Text     string
	Metadata map[string]string
}

// Tool describes a callable function exposed to a realtime model.
type Tool struct {
	Name           string
	Description    string
	ParametersJSON string
}

// Turn represents a text conversation turn used to seed or update session context.
type Turn struct {
	Role string // "user" or "assistant"
	Text string
}

// Config carries negotiated parameters for opening a realtime duplex session.
type Config struct {
	Model            string
	Instructions     string
	Voice            string
	InputCodec       string
	OutputCodec      string
	InputSampleRate  int
	OutputSampleRate int
	Tools            []Tool
	History          []Turn
	Metadata         map[string]string
}

// EventKind identifies a realtime session event emitted by the provider.
type EventKind string

const (
	EventSpeechStarted     EventKind = "speech_started"
	EventUserTranscript    EventKind = "user_transcript"
	EventAssistantText     EventKind = "assistant_text"
	EventMediaFrame        EventKind = "media_frame"
	EventResponseDone      EventKind = "response_done"
	EventResponseCancelled EventKind = "response_cancelled"
	EventToolCall          EventKind = "tool_call"
	EventUsageReport       EventKind = "usage_report"
	EventFailed            EventKind = "failed"
	EventCustom            EventKind = "custom"
)

// Usage reports token usage for one realtime interaction turn.
type Usage struct {
	InputText   uint64
	InputAudio  uint64
	CachedInput uint64
	OutputText  uint64
	OutputAudio uint64
}

// Event is an inbound event streamed from a realtime Provider session.
type Event struct {
	Kind       EventKind
	Frame      *MediaFrame
	ResponseID string
	ToolTurn   uint64
	Text       string
	Final      bool
	CallID     string
	Name       string
	Arguments  string
	Usage      Usage
	Metadata   map[string]string
	Err        error
}

// Session represents an open duplex realtime session. Methods may be called
// concurrently.
type Session interface {
	SendFrame(frame MediaFrame) error
	SendControl(sig ControlSignal) error
	ToolResult(callID, output string) error
	AddContext(turns []Turn) error
	Events() <-chan Event
	Close() error
}

// Provider routes "provider/model" references to realtime duplex sessions.
type Provider interface {
	Has(ref string) bool
	Open(ctx context.Context, ref string, cfg Config) (Session, error)
}

// BuildOptions supplies runtime context to a Realtime Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Logger     *slog.Logger
}

// Factory constructs an optional realtime Provider from YAML v2 strategies.realtime.
// Returning (nil, nil) disables realtime providers cleanly.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Provider, error)
