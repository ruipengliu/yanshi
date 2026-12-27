package outbox

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestV2TokenScopeAndRotation(t *testing.T) {
	key := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	cfg := TokenConfig{ActiveKID: "old", Keys: map[string][]byte{"old": key(1), "next": key(2)}, PartitionKey: key(3)}
	old, err := NewTokenCodec(cfg)
	if err != nil {
		t.Fatal(err)
	}
	req, err := (Request{BusinessLine: "demo", Shard: 13, Kinds: []Kind{InteractionPending, ExecutionCompleted, InteractionPending}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	handle := old.Handle(req.BusinessLine, req.Shard)
	state := NewStreamState()
	v1 := state.Encode(req, Position{XID: 314159, ID: 8})
	v1Body, _, _ := strings.Cut(v1, ".")
	cleartext, _ := base64.RawURLEncoding.DecodeString(v1Body)
	if !json.Valid(cleartext) || !bytes.Contains(cleartext, []byte(`"xid8":314159`)) {
		t.Fatalf("v1 cursor wire format changed: %s", cleartext)
	}
	token := old.Seal(handle, req, v1)
	kid, body, _ := strings.Cut(token, ".")
	ciphertext, _ := base64.RawURLEncoding.DecodeString(body)
	if kid != "old" || json.Valid(ciphertext) || bytes.Contains(ciphertext, cleartext) || bytes.Contains(ciphertext, []byte(v1)) ||
		old.Seal(handle, req, v1) == token {
		t.Fatal("expected a randomized opaque v2 token")
	}

	cfg.ActiveKID = "next"
	rotated, err := NewTokenCodec(cfg)
	if err != nil {
		t.Fatal(err)
	}
	same, _ := (Request{BusinessLine: "demo", Kinds: []Kind{ExecutionCompleted, InteractionPending}}).Normalize()
	if got, err := rotated.Open(handle, same, token); err != nil || got != v1 {
		t.Fatalf("normalized filter or old kid: %v", err)
	}
	if rotated.Handle(req.BusinessLine, req.Shard) != handle || !strings.HasPrefix(rotated.Seal(handle, req, v1), "next.") {
		t.Fatal("key rotation changed handle or did not select new kid")
	}
	otherLine, otherFilter := req, req
	otherLine.BusinessLine = "other"
	otherFilter.Kinds = []Kind{InteractionPending}
	for _, tc := range []struct {
		handle string
		req    Request
		token  string
	}{
		{handle, otherLine, token},
		{handle, otherFilter, token},
		{rotated.Handle(req.BusinessLine, 99), req, token},
		{handle, req, "next." + body},
	} {
		if _, err := rotated.Open(tc.handle, tc.req, tc.token); !errors.Is(err, ErrCursor) {
			t.Fatalf("scope or key substitution: %v", err)
		}
	}
	delete(cfg.Keys, "old")
	current, err := NewTokenCodec(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := current.Open(handle, req, token); !errors.Is(err, ErrCursor) {
		t.Fatalf("retired kid: %v", err)
	}
}
