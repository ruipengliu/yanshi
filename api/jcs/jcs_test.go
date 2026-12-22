package jcs

import (
	"encoding/json"
	"os"
	"testing"
)

func TestGoldenVectors(t *testing.T) {
	raw, err := os.ReadFile("../../testdata/jcs/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Name         string
		Input        string
		Canonical    string
		ParamsSHA256 string `json:"params_sha256"`
		Reject       bool
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			got, err := Canonicalize([]byte(v.Input))
			hash, hashErr := ParamsSHA256([]byte(v.Input))
			if v.Reject {
				if err == nil || hashErr == nil {
					t.Fatalf("invalid input produced %q or %q", got, hash)
				}
				return
			}
			if err != nil || string(got) != v.Canonical {
				t.Fatalf("canonical = %q, %v; want %q", got, err, v.Canonical)
			}
			if hashErr != nil || hash != v.ParamsSHA256 {
				t.Fatalf("params_sha256 = %q, %v; want %q", hash, hashErr, v.ParamsSHA256)
			}
		})
	}
}

func TestInvalidUTF8(t *testing.T) {
	if got, err := Canonicalize([]byte{'"', 0xff, '"'}); err == nil {
		t.Fatalf("invalid UTF-8 produced %q", got)
	}
}
