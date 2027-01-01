package auth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	spikms "github.com/ruipengliu/yanshi/spi/kms"
)

type failingKMS struct {
	err error
}

func (f failingKMS) ActiveKID(context.Context, spikms.Purpose, string) (string, error) {
	return "", f.err
}
func (f failingKMS) Sign(context.Context, spikms.Purpose, string, string, []byte) ([]byte, error) {
	return nil, f.err
}
func (f failingKMS) Verify(context.Context, spikms.Purpose, string, string, []byte, []byte) error {
	return f.err
}
func (f failingKMS) PublicKeys(context.Context) ([]spikms.PublicKey, error) {
	return nil, f.err
}
func (f failingKMS) HasKeys(spikms.Purpose) bool         { return true }
func (f failingKMS) CanSign(spikms.Purpose, string) bool { return true }

func TestRemoteKMSJWKSFailsClosedAndRejectsLocalMutation(t *testing.T) {
	kr, err := NewKernelKeyringFromKMS(nil, 0, failingKMS{err: errors.New("kms down")})
	if err != nil {
		t.Fatalf("NewKernelKeyringFromKMS: %v", err)
	}
	if err := kr.GenerateKey(PurposeApprovalProof, "acme", "k1"); err == nil {
		t.Fatal("expected GenerateKey on remote KMS keyring to return error, not succeed or panic")
	}
	if err := kr.PromoteKey(PurposeApprovalProof, "acme", "k1"); err == nil {
		t.Fatal("expected PromoteKey on remote KMS keyring to return error")
	}
	if err := kr.RetireKey(PurposeApprovalProof, "acme", "k1"); err == nil {
		t.Fatal("expected RetireKey on remote KMS keyring to return error")
	}
	if _, err := kr.JWKSContext(t.Context()); err == nil {
		t.Fatal("expected JWKSContext to fail when remote KMS fails")
	}
	w := httptest.NewRecorder()
	kr.JWKSHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/.well-known/yanshi-jwks.json", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("JWKSHandler status = %d, want 503 (body=%s)", w.Code, w.Body.String())
	}
}
