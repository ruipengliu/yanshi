// Package livebus defines the public data-plane low-latency streaming delta
// bus SPI for Yanshi.
//
// Deltas are ephemeral token/reasoning chunks emitted during model generation;
// durability is always anchored in the committed session EventLog. Built-in
// implementations include an in-process memory bus and a PostgreSQL
// LISTEN/NOTIFY bus; external modules can register Redis Streams or cloud
// pub/sub buses.
package livebus

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/secrets"
)

// Delta carries an ephemeral streaming output chunk or cancellation control frame.
type Delta struct {
	SessionID string `json:"session_id"`
	ExecID    string `json:"exec_id"`
	ExecEpoch uint64 `json:"exec_epoch"`
	// AfterSeq is the event log anchor from which this generation was produced.
	AfterSeq     uint64 `json:"after_seq,omitempty"`
	StreamID     string `json:"stream_id,omitempty"`
	Generation   uint64 `json:"generation,omitempty"`
	ChunkSeq     uint64 `json:"chunk_seq,omitempty"`
	CancelID     string `json:"cancel_id,omitempty"`
	CancelReason string `json:"reason,omitempty"`
	// CancelStarted is forwarded between peers to measure cancellation latency.
	CancelStarted *time.Time `json:"cancel_started,omitempty"`
	Text          string     `json:"text,omitempty"`
	// Reasoning holds ephemeral chain-of-thought deltas accumulated separately from Text.
	Reasoning string `json:"reasoning,omitempty"`
	// Snapshot indicates Text and Reasoning hold the accumulated draft for late subscribers.
	Snapshot bool `json:"snapshot,omitempty"`
	// End marks completion (commit or failure) of the stream generation.
	End bool `json:"end,omitempty"`
}

// StreamKey returns StreamID, falling back to ExecID when unset.
func (d Delta) StreamKey() string {
	if d.StreamID != "" {
		return d.StreamID
	}
	return d.ExecID
}

// Cancellation builds the wire StreamCancelled message when CancelID is set.
func (d Delta) Cancellation() *v1.StreamCancelled {
	if d.CancelID == "" {
		return nil
	}
	return &v1.StreamCancelled{
		StreamId:   d.StreamKey(),
		Generation: d.Generation,
		CancelId:   d.CancelID,
		Reason:     d.CancelReason,
	}
}

// CancelTarget retains only the routing metadata needed to synthesize a cancel
// frame without keeping body text or reasoning payloads in memory.
type CancelTarget struct {
	SessionID, ExecID, StreamID     string
	ExecEpoch, AfterSeq, Generation uint64
}

// CancelTarget extracts routing metadata for future cancellation.
func (d Delta) CancelTarget() CancelTarget {
	return CancelTarget{
		SessionID:  d.SessionID,
		ExecID:     d.ExecID,
		StreamID:   d.StreamID,
		ExecEpoch:  d.ExecEpoch,
		AfterSeq:   d.AfterSeq,
		Generation: d.Generation,
	}
}

// Cancel creates a cancellation control frame for this target.
func (c CancelTarget) Cancel(reason string) Delta {
	d := Delta{
		SessionID:  c.SessionID,
		ExecID:     c.ExecID,
		StreamID:   c.StreamID,
		ExecEpoch:  c.ExecEpoch,
		AfterSeq:   c.AfterSeq,
		Generation: c.Generation,
	}
	d.CancelID = d.StreamKey() + "/" + strconv.FormatUint(d.Generation, 10)
	d.CancelReason = reason
	started := time.Now()
	d.CancelStarted = &started
	return d
}

// Cancel creates a cancellation control frame derived from this delta.
func (d Delta) Cancel(reason string) Delta {
	return d.CancelTarget().Cancel(reason)
}

// Proto converts Delta into its public wire representation.
func (d Delta) Proto() *v1.LiveDelta {
	return &v1.LiveDelta{
		SessionId:  d.SessionID,
		ExecId:     d.ExecID,
		ExecEpoch:  d.ExecEpoch,
		AfterSeq:   d.AfterSeq,
		Text:       d.Text,
		Reasoning:  d.Reasoning,
		Snapshot:   d.Snapshot,
		End:        d.End,
		StreamId:   d.StreamID,
		Generation: d.Generation,
		ChunkSeq:   d.ChunkSeq,
	}
}

// Bus is the core data-plane publish/subscribe contract for ephemeral deltas.
type Bus interface {
	Publish(d Delta)
	// Subscribe returns the session's delta channel and an idempotent cancel func.
	// The channel is closed if a cancellation control frame cannot be enqueued.
	Subscribe(sessionID string) (<-chan Delta, func())
}

// BuildOptions supplies runtime dependencies when constructing a LiveBus via Registry.
type BuildOptions struct {
	Local      Bus
	Production spi.ProductionMode
	Logger     *slog.Logger
	Secrets    secrets.SecretStore
	// OpenFromStorage optionally opens a cross-instance LiveBus sharing the primary
	// storage backend's connection pool when no standalone DSN is configured.
	OpenFromStorage func(ctx context.Context, local Bus, shards int) (Bus, error)
}

// Factory builds a LiveBus strategy from YAML configuration.
// A Bus requiring graceful shutdown should also implement spi.Closer.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Bus, error)
