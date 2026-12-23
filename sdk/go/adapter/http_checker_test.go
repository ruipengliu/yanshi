package adapter_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type checkTransport func(*http.Request) (*http.Response, error)

func (f checkTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPExecutionChecker(t *testing.T) {
	for _, bad := range []string{"", "/check", "ftp://host", "https:///missing", "http://user@host", "http://host?", "http://host?x", "http://host#", "https://host/x#frag"} {
		if _, err := adapter.NewHTTPExecutionChecker(bad, "", nil); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	req := &v2.ExecutionCheckRequest{RequestId: "id", SessionId: "s", EffectId: "e", ExecutionProof: "proof", DeliveryNo: 1, DispatchEpoch: 1}
	want := &v2.ExecutionCheckResponse{RequestId: "id", RejectionCode: "denied"}
	raw, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ url, path, token string }{
		{"http://127.0.0.1:8080", "/v2/internal/effects/check-execution", "secret"},
		{"https://gateway/", "/v2/internal/effects/check-execution", ""},
		{"https://gateway/a%2Fb", "/a%2Fb", "token"},
	} {
		client := &http.Client{Transport: checkTransport(func(r *http.Request) (*http.Response, error) {
			auth := ""
			if tc.token != "" {
				auth = "Bearer " + tc.token
			}
			if r.Method != "POST" || r.URL.EscapedPath() != tc.path || r.Header.Get("Authorization") != auth || r.Header.Get("Accept") != "application/x-protobuf" || r.Header.Get("Content-Type") != "application/x-protobuf" {
				t.Errorf("request %v", r)
			}
			b, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatal(err)
			}
			got, err := v2.DecodeExecutionCheckRequestProto(b)
			if err != nil || !proto.Equal(got, req) {
				t.Fatalf("request %v %v", got, err)
			}
			w := httptest.NewRecorder()
			w.Write(raw)
			return w.Result(), nil
		})}
		checker, err := adapter.NewHTTPExecutionChecker(tc.url, tc.token, client)
		if err != nil {
			t.Fatal(err)
		}
		got, err := checker.CheckExecution(t.Context(), req)
		if err != nil || !proto.Equal(got, want) || client.CheckRedirect != nil {
			t.Fatalf("response %v %v", got, err)
		}
	}
	for _, tc := range []struct {
		status int
		body   []byte
		cause  error
	}{
		{307, nil, adapter.ErrExecutionDenied}, {503, nil, adapter.ErrExecutionDenied}, {0, nil, io.ErrUnexpectedEOF},
		{200, append(bytes.Clone(raw), raw...), nil}, {200, bytes.Repeat([]byte{1}, (1<<20)+1), nil},
	} {
		calls := 0
		client := &http.Client{Transport: checkTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			if tc.status == 0 {
				return nil, io.ErrUnexpectedEOF
			}
			w := httptest.NewRecorder()
			w.Header().Set("Location", "https://other/")
			w.WriteHeader(tc.status)
			w.Write(tc.body)
			return w.Result(), nil
		})}
		checker, err := adapter.NewHTTPExecutionChecker("https://gateway", "token", client)
		if err != nil {
			t.Fatal(err)
		}
		_, err = checker.CheckExecution(t.Context(), req)
		if err == nil || (tc.cause != nil && !errors.Is(err, tc.cause)) || calls != 1 {
			t.Fatalf("status %d: calls=%d err=%v", tc.status, calls, err)
		}
	}
}

func TestProofDeduperWindow(t *testing.T) {
	now := time.Now()
	var d adapter.ProofDeduper = adapter.NewMemDeduper(func() time.Time { return now }, 0)
	claim := func(id string) error {
		_, err := d.Claim(context.Background(), "effect", id, v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE)
		return err
	}
	if err := claim("first"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(adapter.DefaultApprovalProofMaxTTL - time.Second)
	if err := claim("second"); err != nil {
		t.Fatal(err)
	}
	// The second proof can be claimed 30 seconds before its issue time.
	const skew = 30 * time.Second
	now = now.Add(time.Second + skew)
	if err := claim("second"); !errors.Is(err, adapter.ErrReplayConflict) {
		t.Fatal(err)
	}
	now = now.Add(adapter.DefaultApprovalProofMaxTTL + skew - 2*time.Second)
	if err := claim("second"); !errors.Is(err, adapter.ErrReplayConflict) {
		t.Fatalf("claim lost one second before expiry: %v", err)
	}
	now = now.Add(2 * time.Second)
	if err := claim("first"); err != nil {
		t.Fatal(err)
	}
}

func TestJWKSRejectsAmbiguousKeyFields(t *testing.T) {
	f := newControlled(t, false, true)
	path := filepath.Join(t.TempDir(), "keys.json")
	valid := string(encodeJSON(t, f.keys))
	if err := os.WriteFile(path, []byte(valid), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.LoadVerifierFromJWKSFile(path, f.guard.Now); err != nil {
		t.Fatal(err)
	}
	// Mutate the second key so validation must cover every array element.
	key := string(encodeJSON(t, f.keys.Keys[1]))
	for _, tc := range []struct{ name, field, replacement string }{
		{"duplicate x", `"x":`, `"x":"` + f.keys.Keys[0].X + `","x":`},
		{"duplicate domain", `"yanshi_domain":`, `"yanshi_domain":"other","yanshi_domain":`},
		{"uppercase x", `"x":`, `"X":`},
		{"uppercase kty", `"kty":`, `"KTY":`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badKey := strings.Replace(key, tc.field, tc.replacement, 1)
			body := []byte(strings.Replace(valid, key, badKey, 1))
			if err := os.WriteFile(path, body, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := adapter.LoadVerifierFromJWKSFile(path, f.guard.Now); err == nil {
				t.Error("file accepted ambiguous JWK")
			}
			client := &http.Client{Transport: &jwksTransport{body: body}}
			v := adapter.NewJWKSVerifier("https://issuer.test/keys", client, f.guard.Now, 0)
			if err := v.Refresh(t.Context()); err == nil || v.KeysetSHA256() != "" {
				t.Error("refresh accepted ambiguous JWK")
			}
		})
	}
}

func TestJWKSRefreshRejectsPrivateKey(t *testing.T) {
	f := newControlled(t, false, true)
	endpoint := &jwksTransport{body: bytes.Replace(encodeJSON(t, f.keys), []byte(`"kty":`), []byte(`"d":"private","kty":`), 1)}
	v := adapter.NewJWKSVerifier("https://issuer.test/keys", &http.Client{Transport: endpoint}, f.guard.Now, 0)
	if err := v.Refresh(t.Context()); err == nil || v.KeysetSHA256() != "" {
		t.Fatal("accepted private JWK")
	}
}
