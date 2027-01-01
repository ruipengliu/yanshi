package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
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

func TestExecutionDecideRequiresCallback(t *testing.T) {
	store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, Clock: clock.Real{}, IDs: ids.Sequential("id")}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	if err := store.Commit(t.Context(), st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "biz", EndUser: "user", Target: &v1.TargetRef{TargetId: "t", Version: "1"},
	}}}); err != nil {
		t.Fatal(err)
	}
	s := &Server{Service: &service.Service{Store: store}, ExecutionNegotiation: http.NotFoundHandler()}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/sessions/"+st.SessionID+"/executions/exec/decide", nil))
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("decide without callback = %d, want 500", w.Code)
	}
}
