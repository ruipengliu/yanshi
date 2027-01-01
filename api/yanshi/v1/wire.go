package yanshiv1

import (
	"slices"

	"google.golang.org/protobuf/proto"
)

// MarshalEvent serializes an Event using protobuf wire encoding, rejecting
// invalid UTF-8 or otherwise unserializable payloads.
func MarshalEvent(e *Event) ([]byte, error) {
	if e == nil {
		return nil, nil
	}
	return proto.Marshal(e)
}

// UnmarshalEvent decodes a protobuf-encoded Event without lazy decoding.
func UnmarshalEvent(raw []byte) (*Event, error) {
	e := new(Event)
	if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(raw, e); err != nil {
		return nil, err
	}
	return e, nil
}

// CloneEvent validates that e is wire-serializable and returns an isolated deep copy.
func CloneEvent(e *Event) (*Event, error) {
	if e == nil {
		return nil, nil
	}
	if _, err := proto.Marshal(e); err != nil {
		return nil, err
	}
	return proto.CloneOf(e), nil
}

// MarshalSnapshot serializes a SessionSnapshot using deterministic protobuf wire encoding.
func MarshalSnapshot(s *SessionSnapshot) ([]byte, error) {
	if s == nil {
		return nil, nil
	}
	return (proto.MarshalOptions{Deterministic: true}).Marshal(s)
}

// UnmarshalSnapshot decodes a protobuf-encoded SessionSnapshot without lazy decoding.
func UnmarshalSnapshot(raw []byte) (*SessionSnapshot, error) {
	s := new(SessionSnapshot)
	if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(raw, s); err != nil {
		return nil, err
	}
	return s, nil
}

// CloneSnapshot returns an isolated deep copy of s preserving every field.
func CloneSnapshot(s *SessionSnapshot) *SessionSnapshot {
	if s == nil {
		return nil
	}
	return proto.CloneOf(s)
}

// MarshalArchiveManifest serializes a SessionArchiveManifest using protobuf wire encoding.
func MarshalArchiveManifest(m *SessionArchiveManifest) ([]byte, error) {
	if m == nil {
		return nil, nil
	}
	return proto.Marshal(m)
}

// UnmarshalArchiveManifest decodes a protobuf-encoded SessionArchiveManifest without lazy decoding.
func UnmarshalArchiveManifest(raw []byte) (*SessionArchiveManifest, error) {
	m := new(SessionArchiveManifest)
	if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(raw, m); err != nil {
		return nil, err
	}
	return m, nil
}

// CloneArchiveManifest returns an isolated deep copy of m.
func CloneArchiveManifest(m *SessionArchiveManifest) *SessionArchiveManifest {
	if m == nil {
		return nil
	}
	return proto.CloneOf(m)
}

// MarshalInboxItem serializes an InboxItem using protobuf wire encoding.
func MarshalInboxItem(item *InboxItem) ([]byte, error) {
	if item == nil {
		return nil, nil
	}
	return proto.Marshal(item)
}

// CloneInboxItem returns an isolated deep copy of item.
func CloneInboxItem(item *InboxItem) *InboxItem {
	if item == nil {
		return nil
	}
	return proto.CloneOf(item)
}

// CloneNodeCapabilities returns an isolated deep copy of node capability specs.
func CloneNodeCapabilities(caps []*CapabilitySpec) []*CapabilitySpec {
	if len(caps) == 0 {
		return nil
	}
	out := make([]*CapabilitySpec, len(caps))
	for i, c := range caps {
		out[i] = proto.CloneOf(c)
	}
	return out
}

// CloneDispatchSelection returns an isolated deep copy of DispatchSelection.
func CloneDispatchSelection(sel *DispatchSelection) *DispatchSelection {
	if sel == nil {
		return nil
	}
	return proto.CloneOf(sel)
}

// MarshalCapabilitySpec serializes a CapabilitySpec using protobuf wire encoding.
func MarshalCapabilitySpec(c *CapabilitySpec) ([]byte, error) {
	if c == nil {
		return nil, nil
	}
	return proto.Marshal(c)
}

// UnmarshalCapabilitySpec decodes a protobuf-encoded CapabilitySpec.
func UnmarshalCapabilitySpec(raw []byte) (*CapabilitySpec, error) {
	c := new(CapabilitySpec)
	if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(raw, c); err != nil {
		return nil, err
	}
	return c, nil
}

// MarshalDispatchSelection serializes a DispatchSelection using protobuf wire encoding.
func MarshalDispatchSelection(sel *DispatchSelection) ([]byte, error) {
	if sel == nil {
		return nil, nil
	}
	return proto.Marshal(sel)
}

// UnmarshalDispatchSelection decodes a protobuf-encoded DispatchSelection.
func UnmarshalDispatchSelection(raw []byte) (*DispatchSelection, error) {
	sel := new(DispatchSelection)
	if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(raw, sel); err != nil {
		return nil, err
	}
	return sel, nil
}

// CloneContentBlocks returns an isolated deep copy of ContentBlock slice.
func CloneContentBlocks(blocks []*ContentBlock) []*ContentBlock {
	if len(blocks) == 0 {
		return nil
	}
	out := make([]*ContentBlock, len(blocks))
	for i, b := range blocks {
		out[i] = proto.CloneOf(b)
	}
	return out
}

// EqualEvents reports whether two Event values are deeply protobuf-equal.
func EqualEvents(a, b *Event) bool {
	return proto.Equal(a, b)
}

// CloneEvents returns an isolated deep copy of an Event slice.
func CloneEvents(events []*Event) []*Event {
	if events == nil {
		return nil
	}
	out := make([]*Event, len(events))
	for i, e := range events {
		out[i] = proto.CloneOf(e)
	}
	return out
}

// EqualArchiveManifests reports whether two SessionArchiveManifest values are deeply equal.
func EqualArchiveManifests(a, b *SessionArchiveManifest) bool {
	return proto.Equal(a, b)
}

// CloneStrings returns a detached copy of s, preserving nil for empty slices.
func CloneStrings(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	return slices.Clone(s)
}
