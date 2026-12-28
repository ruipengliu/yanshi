package httpsandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
)

func TestHTTPSandboxProvider(t *testing.T) {
	var files = map[string][]byte{}
	var tokenSeen string
	stopStatus := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokenSeen = r.Header.Get(sandboxTokenHdr)
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v2/sandboxes/sbx_1/ensure":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/v2/sandboxes/sbx_1/exec":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(sandbox.ExecResult{ExitCode: 0, Stdout: []byte("ok\n")})
		case r.Method == http.MethodPut && r.URL.Path == "/v2/sandboxes/sbx_1/files":
			data, _ := io.ReadAll(r.Body)
			files[r.URL.Query().Get("path")] = data
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/v2/sandboxes/sbx_1/files":
			_, _ = w.Write(files[r.URL.Query().Get("path")])
		case r.Method == http.MethodPost && r.URL.Path == "/v2/sandboxes/sbx_1/stop":
			w.WriteHeader(stopStatus)
		case r.Method == http.MethodDelete && r.URL.Path == "/v2/sandboxes/sbx_1":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "unexpected", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p, err := New(srv.URL, "secret-tok", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := p.Ensure(ctx, "sbx_1"); err != nil {
		t.Fatal(err)
	}
	if tokenSeen != "secret-tok" {
		t.Fatalf("missing auth header, got %q", tokenSeen)
	}
	res, err := p.Exec(ctx, "sbx_1", sandbox.ExecRequest{Argv: []string{"echo", "ok"}, Timeout: 5 * time.Second})
	if err != nil || res.ExitCode != 0 || string(res.Stdout) != "ok\n" {
		t.Fatalf("exec unexpected: %+v %v", res, err)
	}
	if err := p.CopyIn(ctx, "sbx_1", "../escape", bytes.NewReader([]byte("x"))); err == nil {
		t.Fatal("expected workspace traversal error")
	}
	if err := p.CopyIn(ctx, "sbx_1", "a.txt", bytes.NewReader([]byte("hello world"))); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := p.CopyOut(ctx, "sbx_1", "a.txt", &out); err != nil || out.String() != "hello world" {
		t.Fatalf("copyout unexpected: %q %v", out.String(), err)
	}
	data, trunc, err := p.ReadFile(ctx, "sbx_1", "a.txt", 5)
	if err != nil || !trunc || string(data) != "hello" {
		t.Fatalf("readfile unexpected: %q %v %v", data, trunc, err)
	}
	stopStatus = http.StatusRequestEntityTooLarge
	if err := p.Stop(ctx, "sbx_1"); !errors.Is(err, sandbox.ErrWorkspaceTooLarge) {
		t.Fatalf("expected ErrWorkspaceTooLarge, got %v", err)
	}
	stopStatus = http.StatusConflict
	if err := p.Stop(ctx, "sbx_1"); !errors.Is(err, sandbox.ErrStopConflict) {
		t.Fatalf("expected ErrStopConflict, got %v", err)
	}
	stopStatus = http.StatusOK
	if err := p.Stop(ctx, "sbx_1"); err != nil {
		t.Fatal(err)
	}
	if err := p.Destroy(ctx, "sbx_1"); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPSandboxExecSnakeCaseAndDynamicTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/sandboxes/sbx_2/exec" {
			http.Error(w, "unexpected", http.StatusNotFound)
			return
		}
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"exit_code":137,"stdout":"b3V0","stderr":"ZXJy","stdout_truncated":true,"stderr_truncated":true,"timed_out":true}`))
	}))
	defer srv.Close()

	client := srv.Client()
	client.Timeout = 10 * time.Millisecond
	p, err := New(srv.URL, "", client)
	if err != nil {
		t.Fatal(err)
	}
	res, err := p.Exec(t.Context(), "sbx_2", sandbox.ExecRequest{
		Argv:    []string{"python3", "-c", "pass"},
		Timeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("expected Exec to honor request timeout beyond client default: %v", err)
	}
	if res.ExitCode != 137 || string(res.Stdout) != "out" || string(res.Stderr) != "err" ||
		!res.StdoutTruncated || !res.StderrTruncated || !res.TimedOut {
		t.Fatalf("unexpected decoded ExecResult: %+v", res)
	}
}

