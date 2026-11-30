package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"yanshi/internal/service"
	"yanshi/internal/session"
)

func TestExecutionStatusRequiresStoreClock(t *testing.T) {
	for _, store := range []*session.Store{nil, {}} {
		s := &Server{Service: &service.Service{Store: store}, ExecutionNegotiation: http.NotFoundHandler()}
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/sessions/session/executions/exec", nil))
		if w.Code != http.StatusInternalServerError {
			t.Fatalf("execution status without store clock = %d, want 500", w.Code)
		}
	}
}
