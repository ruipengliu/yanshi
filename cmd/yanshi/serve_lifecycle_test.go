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
	go func() { done <- serveHTTP(ctx, srv, drainListener{ln, closed}) }()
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

func TestGatewayBindFailurePrecedesStorage(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	d := t.TempDir()
	err = serve([]string{"-roles=gateway", "-addr=" + ln.Addr().String(), "-agents=" + d, "-oneshots=" + d, "-storage=invalid"})
	if err == nil || !strings.Contains(err.Error(), "gateway listen") {
		t.Fatalf("监听失败前访问了存储: %v", err)
	}
}
