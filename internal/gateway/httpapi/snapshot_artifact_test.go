package httpapi_test

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
)

func TestPrivateSnapshotHTTP(t *testing.T) {
	e := newAuthzFixture(t)
	h := e.api.Handler()
	token := e.token(t, "demo/u1", time.Hour)
	ref, err := e.api.Artifacts.PutExactSnapshot(t.Context(), e.sid, []byte("private"))
	if err != nil {
		t.Fatal(err)
	}
	id, _ := artifact.ParseURI(ref)
	list := "/v2/sessions/" + e.sid + "/artifacts"
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", list, 200}, {"GET", "/v2/artifacts/" + id, 404}, {"GET", "/v2/artifacts/" + id + "/meta", 404}, {"POST", list + "?name=exact-snapshot", 400},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("private"))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/vnd.yanshi.exact-snapshot")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.status || strings.Contains(w.Body.String(), id) || strings.Contains(w.Body.String(), "private") {
			t.Errorf("%s %s 返回 %d 或泄漏快照", tc.method, tc.path, w.Code)
		}
		if tc.path == list && !strings.Contains(w.Body.String(), e.art) {
			t.Error("普通工件不可见")
		}
	}
}
