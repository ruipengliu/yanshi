package httpapi_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestDeadlineAuthorizationAndValidation(t *testing.T) {
	e := newAuthzEnv(t)
	future := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	for _, tc := range []struct {
		who, value string
		want       int
	}{
		{"demo/u1", `"` + future + `"`, 403}, {"demo/u1", `null`, 201},
		{"demo/", `"` + future + `"`, 201}, {"demo/", `"2020-01-01T00:00:00Z"`, 400},
		{"demo/", `"bad"`, 400}, {"demo/", `null`, 201}, {"demo/", `"0001-01-01T00:00:00Z"`, 400},
	} {
		code, body := e.do(t, "POST", "/v1/sessions", e.token(t, tc.who, time.Hour), `{"targetId":"echo","endUser":"u1","deleteAt":`+tc.value+`}`)
		if code != tc.want {
			t.Fatalf("%s %s: %d %s", tc.who, tc.value, code, body)
		}
	}
}

func TestSessionDeletionProgress(t *testing.T) {
	e := newAuthzEnv(t)
	token := e.token(t, "demo/", time.Hour)
	path := "/v1/sessions/" + e.sid
	for _, tc := range []struct {
		who, suffix string
		want        int
	}{
		{"demo/u1", "?reason=erasure", 400}, {"other/", "?reason=erasure", 400},
		{"demo/", "?reason=erasure", 400}, {"demo/", "?reason=retention", 400},
		{"demo/", "?reason=", 400}, {"demo/", "?reason=service", 400},
	} {
		code, body := e.do(t, "DELETE", path+tc.suffix, e.token(t, tc.who, time.Hour), nil)
		if code != tc.want {
			t.Fatalf("delete %s%s as %s: %d %s, want %d", path, tc.suffix, tc.who, code, body, tc.want)
		}
	}
	if code, _ := e.do(t, "GET", path+"/deletion", token, nil); code != 404 {
		t.Fatalf("no tombstone = %d", code)
	}
	if code, body := e.do(t, "DELETE", path, token, nil); code != 202 {
		t.Fatalf("delete: %d %s", code, body)
	}
	if code, _ := e.do(t, "GET", path, token, nil); code != 404 {
		t.Fatalf("deleted session visible: %d", code)
	}
	for _, completed := range []bool{false, true} {
		if completed {
			if err := e.api.Service.Store.Log.Delete(context.Background(), e.sid); err != nil {
				t.Fatal(err)
			}
			if err := e.api.Service.Deletions.Complete(context.Background(), e.sid, time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		code, body := e.do(t, "GET", path+"/deletion", token, nil)
		var progress map[string]any
		if err := json.Unmarshal([]byte(body), &progress); err != nil {
			t.Fatal(err)
		}
		if code != 200 || progress["reason"] != "service" || progress["requestedAt"] == nil || (progress["completedAt"] != nil) != completed {
			t.Fatalf("progress: %d %s", code, body)
		}
	}
}
