package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
)

type recordingAuthenticator struct{ seen context.Context }

func (a *recordingAuthenticator) Verify(ctx context.Context, _ string) (spiauth.Principal, error) {
	a.seen = ctx
	return spiauth.Principal{}, ctx.Err()
}

func TestSPIAuthenticatorReceivesCanceledRequest(t *testing.T) {
	type traceKey struct{}
	ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), traceKey{}, "test"), time.Minute)
	cancel()
	deadline, _ := ctx.Deadline()
	for _, path := range []string{"http", "node"} {
		t.Run(path, func(t *testing.T) {
			recorder := &recordingAuthenticator{}
			v, n, _, _, err := adaptSPIAuth(spiauth.Result{Authenticator: recorder})
			if err != nil {
				t.Fatal(err)
			}
			switch path {
			case "http":
				handler := auth.Middleware(newDynamicVerifier(v), http.NotFoundHandler())
				r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/sessions", nil)
				r.Header.Set("Authorization", "Bearer test")
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, r)
				if w.Code != http.StatusUnauthorized {
					t.Fatalf("status = %d", w.Code)
				}
			case "node":
				if _, err := newDynamicNodeAuth(n).Authenticate(ctx, &v1.Hello{Token: "test"}); !errors.Is(err, auth.ErrUnauthenticated) {
					t.Fatalf("Authenticate = %v", err)
				}
			}
			seen := recorder.seen
			if seen == nil || !errors.Is(seen.Err(), context.Canceled) || seen.Value(traceKey{}) != "test" {
				t.Fatal("request cancellation or trace value lost")
			}
			if got, ok := seen.Deadline(); !ok || !got.Equal(deadline) {
				t.Fatal("request deadline lost")
			}
		})
	}
}
