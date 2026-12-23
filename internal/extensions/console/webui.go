// Package console 提供 yanshi 纯 L0 调试与混沌检查器（/console）。
//
// 控制台基于公开的 yanshi.v2 WebSocket 协议（/v2/connect）与 HTTP API（/v2/*）构建，
// 用于检查 Session、Execution Epoch / State Revision、不可变事实流、三态副作用账本
// （Pending / Succeeded / FailedConfirmed / Outcome Unknown）、设备与沙箱节点网格，
// 以及在 serve -faults 模式下调用 /v2/debug/* 注入故障。
//
// /sdk/yanshi.js 是 sdk/web 的打包产物（pnpm bundle），供浏览器直接使用 @yanshi/client。
package console

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed static
var static embed.FS

// Handler 提供 /console 及其静态模块，以及 /sdk/yanshi.js。
func Handler() http.Handler {
	sub, _ := fs.Sub(static, "static")
	files := http.FileServer(http.FS(sub))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		switch p := r.URL.Path; {
		case p == "/console" || p == "/console/":
			http.ServeFileFS(w, r, sub, "console/index.html")
		case strings.HasPrefix(p, "/console/"):
			files.ServeHTTP(w, r)
		case p == "/sdk/yanshi.js":
			http.ServeFileFS(w, r, sub, "yanshi.js")
		case p == "/call" || p == "/call/":
			http.Redirect(w, r, "/console", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	})
}
