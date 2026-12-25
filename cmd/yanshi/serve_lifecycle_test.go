package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type drainListener struct {
	net.Listener
	closed chan struct{}
}

func (l drainListener) Close() error {
	err := l.Listener.Close()
	close(l.closed)
	return err
}

func TestServeHTTPWaitsForInflightRequest(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	entered, release := make(chan struct{}), make(chan struct{})
	releaseRequest := sync.OnceFunc(func() { close(release) })
	defer releaseRequest()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		_, _ = io.WriteString(w, "done")
	})}
	done, result := make(chan error, 1), make(chan error, 1)
	closed := make(chan struct{})
	go func() { done <- serveRoles(ctx, stop, roleServer{"gateway", drainListener{ln, closed}, srv}) }()
	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + ln.Addr().String() + "/")
		if err == nil {
			defer resp.Body.Close()
			b, readErr := io.ReadAll(resp.Body)
			if readErr != nil || string(b) != "done" {
				err = errors.New("incomplete response")
			}
		}
		result <- err
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("请求失败: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("等待处理器超时")
	}
	stop()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("未关闭监听器")
	}
	select {
	case err := <-done:
		t.Fatalf("处理器仍在使用依赖，服务已提前退出: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	releaseRequest()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("停机未完成")
	}
}

func TestReadinessRequiresServingProcess(t *testing.T) {
	serving := false
	r := &readiness{st: &storage{}, serving: func() bool { return serving }}
	for _, code := range []int{503, 200, 503} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		if w.Code != code {
			t.Fatalf("serving=%t 得到 %d，期望 %d", serving, w.Code, code)
		}
		serving = !serving
	}
}

func TestRoleBindFailurePrecedesStorage(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", "")
	t.Setenv("YANSHI_ADAPTER_URL", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	d := t.TempDir()
	for _, tc := range []struct{ name, roles, flag string }{
		{"gateway", "gateway", "-addr"},
		{"adapter", "worker,adapter", "-adapter-addr"},
		{"peer", "worker", "-peer-addr"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := serve([]string{"-roles=" + tc.roles, tc.flag + "=" + ln.Addr().String(),
				"-targets=" + d, "-mcp=" + d, "-storage=invalid"})
			if err == nil || !strings.Contains(err.Error(), tc.name+" listen") {
				t.Fatalf("监听失败前访问了存储: %v", err)
			}
		})
	}
}

func TestRoleBindFailureReleasesEarlierPorts(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	d := t.TempDir()
	err = serve([]string{"-roles=gateway,adapter", "-addr=" + addr, "-adapter-addr=" + addr,
		"-targets=" + d, "-mcp=" + d, "-storage=invalid"})
	if err == nil || !strings.Contains(err.Error(), "adapter listen") {
		t.Fatalf("同一地址的第二个角色未被拦截: %v", err)
	}
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("启动失败没有归还端口: %v", err)
	}
	ln.Close()
}

func TestListenerLossStopsSiblingBeforeDrain(t *testing.T) {
	listen := func() net.Listener {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	broken, sibling := listen(), listen()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusAccepted)
	})}
	closed, done := make(chan struct{}), make(chan error, 1)
	go func() {
		done <- serveRoles(ctx, cancel,
			roleServer{"adapter", broken, srv},
			roleServer{"gateway", drainListener{sibling, closed}, &http.Server{}},
		)
	}()
	response := make(chan int, 1)
	go func() {
		client := http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + broken.Addr().String())
		if err != nil {
			response <- 0
			return
		}
		defer resp.Body.Close()
		response <- resp.StatusCode
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("处理器未收到请求")
	}
	_ = broken.Close()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("监听失败后，其他角色在等待出错角色的在途请求时仍然接单")
	}
	if ctx.Err() == nil {
		t.Fatal("监听失败后仍报告进程就绪")
	}
	unblock()
	if status := <-response; status != http.StatusAccepted {
		t.Fatalf("在途请求中断: %d", status)
	}
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) || !strings.Contains(err.Error(), "adapter") {
			t.Fatalf("未报告出错角色: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("其他角色未退出")
	}
}

func TestHTTPShutdownTimeout(t *testing.T) {
	if got := httpShutdownTimeout(0); got != 5*time.Second {
		t.Fatalf("0 -> %v, want 5s", got)
	}
	if got := httpShutdownTimeout(2 * time.Second); got != 5*time.Second {
		t.Fatalf("2s -> %v, want 5s", got)
	}
	if got := httpShutdownTimeout(20 * time.Second); got != 20*time.Second {
		t.Fatalf("20s -> %v, want 20s", got)
	}
}
