package console

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestRoutes 验证纯 L0 v2 控制台页面、ES 模块与 /sdk/yanshi.js 按正确 MIME 类型返回，并确认旧卡片脚本已移除。
func TestRoutes(t *testing.T) {
	srv := httptest.NewServer(Handler())
	defer srv.Close()
	for _, c := range []struct {
		path, contains, typ string
		code                int
	}{
		{"/call", "Yanshi L0 Inspector", "text/html", 200},
		{"/console", "Yanshi L0 Inspector", "text/html", 200},
		{"/console/", "Yanshi L0 Inspector", "text/html", 200},
		{"/console/app.js", "runScenario", "text/javascript", 200},
		{"/console/controlled.js", "authorizeControlled", "text/javascript", 200},
		{"/console/device.js", "class SimDevice", "text/javascript", 200},
		{"/console/ledger.js", "renderLedger", "text/javascript", 200},
		{"/console/scenarios.js", "export const SCENARIOS", "text/javascript", 200},
		{"/console/console.css", ".yledger", "text/css", 200},
		{"/sdk/yanshi.js", "export", "text/javascript", 200},
		{"/console/cards.js", "", "", 404},
		{"/console/missing.js", "", "", 404},
		{"/other", "", "", 404},
	} {
		res, err := http.Get(srv.URL + c.path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != c.code || !strings.Contains(string(body), c.contains) || !strings.HasPrefix(res.Header.Get("Content-Type"), c.typ) {
			t.Errorf("%s: %d %q, body contains %q: %v", c.path, res.StatusCode, res.Header.Get("Content-Type"), c.contains, strings.Contains(string(body), c.contains))
		}
	}
}
