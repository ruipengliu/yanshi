package ids

import (
	"strings"
	"testing"
)

func TestSessionAndObjectIDs(t *testing.T) {
	sid, err := SessionID("abc123", "user-1")
	if err != nil || sid != "ses_v1_abc123" {
		t.Fatalf("SessionID = (%q, %v)", sid, err)
	}
	if _, err := SessionID("", "user-1"); err == nil {
		t.Fatal("accepted empty token")
	}
	if _, err := SessionID("abc123", ""); err == nil {
		t.Fatal("accepted empty endUser")
	}

	k1, err := KeyedSessionID([]byte("secret"), "bl", "u1", "k1")
	k2, err2 := KeyedSessionID([]byte("secret"), "bl", "u1", "k1")
	k3, err3 := KeyedSessionID([]byte("secret"), "bl", "u1", "k2")
	if err != nil || err2 != nil || err3 != nil || k1 != k2 || k1 == k3 || !strings.HasPrefix(k1, "ses_v1_") {
		t.Fatalf("KeyedSessionID mismatch: %q %q %q", k1, k2, k3)
	}

	aid, err := WithSession("art", "tok_1", sid)
	if err != nil || aid != "art_v1_tok_1" {
		t.Fatalf("WithSession = (%q, %v)", aid, err)
	}
	if _, err := WithSession("ses", "tok_1", sid); err == nil {
		t.Fatal("accepted reserved prefix ses")
	}
	uid, err := WithEndUser("del", "tok_2", "u1")
	if err != nil || uid != "del_v1_tok_2" {
		t.Fatalf("WithEndUser = (%q, %v)", uid, err)
	}
}
