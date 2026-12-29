package config

import (
	"context"
	"errors"
	"testing"
)

type fakeByteSource struct {
	doc     DocumentSnapshot
	updates []DocumentSnapshot
}

func (f *fakeByteSource) Load(context.Context) (DocumentSnapshot, error) {
	return f.doc.Clone(), nil
}

func (f *fakeByteSource) Watch(_ context.Context, onChange func(DocumentSnapshot) error) error {
	for _, u := range f.updates {
		_ = onChange(u.Clone())
	}
	return nil
}

func TestDocumentSnapshotDigestDeterministic(t *testing.T) {
	a := DocumentSnapshot{Entries: map[string][]byte{"b.yaml": []byte("2"), "a.yaml": []byte("1")}}
	b := DocumentSnapshot{Entries: map[string][]byte{"a.yaml": []byte("1"), "b.yaml": []byte("2")}}
	if a.ComputeDigest() != b.ComputeDigest() {
		t.Fatal("expected deterministic digest regardless of map iteration order")
	}
	clone := a.Clone()
	clone.Entries["a.yaml"][0] = '9'
	if string(a.Entries["a.yaml"]) != "1" {
		t.Fatal("Clone did not deep-copy entry slices")
	}
}

func TestDecodeSourceFailClosed(t *testing.T) {
	raw := &fakeByteSource{
		doc: DocumentSnapshot{Single: []byte("ok-v1")},
		updates: []DocumentSnapshot{
			{Single: []byte("bad")},
			{Single: []byte("ok-v2")},
		},
	}
	src := DecodeSource(raw, func(doc DocumentSnapshot) (string, error) {
		s := string(doc.Single)
		if s == "bad" {
			return "", errors.New("parse error")
		}
		return s, nil
	})
	initial, err := src.Load(context.Background())
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if initial.Data != "ok-v1" || initial.Version == "" {
		t.Fatalf("unexpected initial snapshot: %+v", initial)
	}
	var seen []string
	if err := src.Watch(context.Background(), func(s Snapshot[string]) error {
		seen = append(seen, s.Data)
		return nil
	}); err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	if len(seen) != 1 || seen[0] != "ok-v2" {
		t.Fatalf("expected only valid update ok-v2, got %v", seen)
	}
}
