package httpapi_test

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// 同一个用户拥有多段会话。设备指定调用所属会话时，网关在返回正文前核对，禁止混用。
func TestDownloadBoundToInvocationSession(t *testing.T) {
	e := newAuthzEnv(t)
	token := e.token(t, "demo/u1", time.Minute)
	for _, tc := range []struct {
		name     string
		sessions []string
		want     int
	}{
		{"correct", []string{e.sid}, http.StatusOK},
		{"other", []string{"other"}, http.StatusNotFound},
		{"ambiguous", []string{e.sid, "other"}, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, e.srv.URL+"/v1/artifacts/"+e.art, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+token)
			for _, sid := range tc.sessions {
				req.Header.Add("X-Yanshi-Session", sid)
			}
			resp, err := e.srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			data, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != tc.want {
				t.Fatalf("status = %d, err = %v", resp.StatusCode, err)
			}
			if tc.want == http.StatusOK {
				if string(data) != "hello" || resp.Header.Get("X-Yanshi-Artifact-SHA256") != fmt.Sprintf("%x", sha256.Sum256(data)) {
					t.Fatal("download receipt missing or inconsistent")
				}
			} else if strings.Contains(string(data), "hello") || resp.Header.Get("X-Yanshi-Session") != "" {
				t.Fatal("returned artifact despite wrong invocation scope")
			}
		})
	}
}
