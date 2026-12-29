// Package config defines the neutral configuration and catalog source
// contracts for Yanshi. Implementations may back these interfaces with local
// files/directories, SIGHUP/polling watchers, or remote cloud config centers.
package config

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"slices"

	"github.com/ruipengliu/yanshi/spi"
)

// ErrNotFound reports that a requested optional configuration document or
// directory does not exist in the underlying source.
var ErrNotFound = errors.New("config: resource not found")

// Snapshot represents an immutable, validated configuration snapshot.
type Snapshot[T any] struct {
	Version string
	Data    T
}

// Source loads and optionally watches typed configuration snapshots.
// Implementations must preserve the previous valid snapshot if a watched
// update fails decoding or validation (fail-closed).
type Source[T any] interface {
	Load(ctx context.Context) (Snapshot[T], error)
	Watch(ctx context.Context, onChange func(Snapshot[T]) error) error
}

// DocumentSnapshot represents raw bytes loaded from either a single document
// (Single) or a logical directory/namespace of named documents (Entries).
type DocumentSnapshot struct {
	Version string
	Single  []byte
	Entries map[string][]byte
}

// Clone returns a deep copy of the snapshot so callers cannot mutate shared buffers.
func (s DocumentSnapshot) Clone() DocumentSnapshot {
	out := DocumentSnapshot{Version: s.Version}
	if s.Single != nil {
		out.Single = slices.Clone(s.Single)
	}
	if s.Entries != nil {
		out.Entries = make(map[string][]byte, len(s.Entries))
		for k, v := range s.Entries {
			out.Entries[k] = slices.Clone(v)
		}
	}
	return out
}

// ComputeDigest deterministically hashes a DocumentSnapshot's content into a
// hex-encoded SHA-256 version string.
func (s DocumentSnapshot) ComputeDigest() string {
	h := sha256.New()
	if s.Single != nil {
		_, _ = h.Write([]byte("single\x00"))
		_, _ = h.Write(s.Single)
	}
	if len(s.Entries) > 0 {
		keys := slices.Sorted(maps.Keys(s.Entries))
		for _, k := range keys {
			_, _ = h.Write([]byte("entry\x00"))
			_, _ = h.Write([]byte(k))
			_, _ = h.Write([]byte{0})
			_, _ = h.Write(s.Entries[k])
			_, _ = h.Write([]byte{0})
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ByteSource is a domain-agnostic configuration source backed by local files,
// directories, or remote cloud config centers.
type ByteSource interface {
	Load(ctx context.Context) (DocumentSnapshot, error)
	Watch(ctx context.Context, onChange func(DocumentSnapshot) error) error
}

// ByteSourceFactory constructs a ByteSource from a strategy-specific config block.
type ByteSourceFactory func(ctx context.Context, raw spi.RawConfig) (ByteSource, error)

// DecodeSource adapts a domain-agnostic ByteSource into a typed Source[T].
// Watch updates are parsed before invoking onChange; parse errors are returned
// immediately without invoking onChange so callers retain their last valid state.
func DecodeSource[T any](raw ByteSource, parse func(DocumentSnapshot) (T, error)) Source[T] {
	return decodedSource[T]{raw: raw, parse: parse}
}

type decodedSource[T any] struct {
	raw   ByteSource
	parse func(DocumentSnapshot) (T, error)
}

func (d decodedSource[T]) Load(ctx context.Context) (Snapshot[T], error) {
	if d.raw == nil {
		return Snapshot[T]{}, errors.New("config: nil byte source")
	}
	doc, err := d.raw.Load(ctx)
	if err != nil {
		return Snapshot[T]{}, err
	}
	val, err := d.parse(doc)
	if err != nil {
		return Snapshot[T]{}, err
	}
	ver := doc.Version
	if ver == "" {
		ver = doc.ComputeDigest()
	}
	return Snapshot[T]{Version: ver, Data: val}, nil
}

func (d decodedSource[T]) Watch(ctx context.Context, onChange func(Snapshot[T]) error) error {
	if d.raw == nil {
		return errors.New("config: nil byte source")
	}
	return d.raw.Watch(ctx, func(doc DocumentSnapshot) error {
		val, err := d.parse(doc)
		if err != nil {
			return err
		}
		ver := doc.Version
		if ver == "" {
			ver = doc.ComputeDigest()
		}
		return onChange(Snapshot[T]{Version: ver, Data: val})
	})
}
