package config

import "testing"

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
