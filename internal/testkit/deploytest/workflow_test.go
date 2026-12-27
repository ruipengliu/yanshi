package deploytest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// 后台探针遇到错误必须由调用方立即收到，不能跳出后台协程后继续提升主库。
func TestMoveStopsAfterFirstWorkflowError(t *testing.T) {
	var posted atomic.Int32
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			posted.Add(1)
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"exec_id":"r"}`)
			return
		}
		if posted.Load() == 1 {
			_, _ = io.WriteString(w, `{"executions":[{"exec_id":"r","status":"done"}]}`)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		if posted.Load() == 2 {
			close(done)
		}
	}))
	defer srv.Close()
	e := &environment{ctx: t.Context(), kernel: srv}
	stop := e.startWorkflowLoad("sid")
	defer stop()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("probe did not report")
	}
	for range 2 {
		n, err := stop()
		if n != 1 || posted.Load() != 2 || err == nil || !strings.Contains(err.Error(), "503") {
			t.Fatalf("finished=%d attempts=%d err=%v", n, posted.Load(), err)
		}
	}
}
