package s3blob

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	spiblob "github.com/ruipengliu/yanshi/spi/blob"
)

func TestSigV4DeterministicHeaders(t *testing.T) {
	fixed := time.Date(2026, 5, 1, 12, 30, 0, 0, time.UTC)
	req := httptest.NewRequest(http.MethodPut, "https://s3.us-east-1.amazonaws.com/my-bucket/prefix/obj_1?b=2&a=1", strings.NewReader("hello"))
	req.Header.Set("Content-Type", "application/octet-stream")
	signRequest(req, "us-east-1", "AKIAEXAMPLE", "SECRETEXAMPLE", "TOK123", sha256Hex([]byte("hello")), fixed)

	if got := req.Header.Get("X-Amz-Date"); got != "20260501T123000Z" {
		t.Fatalf("unexpected X-Amz-Date: %q", got)
	}
	if got := req.Header.Get("X-Amz-Security-Token"); got != "TOK123" {
		t.Fatalf("unexpected X-Amz-Security-Token: %q", got)
	}
	auth := req.Header.Get("Authorization")
	wantPrefix := "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20260501/us-east-1/s3/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature="
	if !strings.HasPrefix(auth, wantPrefix) {
		t.Fatalf("unexpected Authorization header:\ngot:  %s\nwant: %s...", auth, wantPrefix)
	}
	sig := strings.TrimPrefix(auth, wantPrefix)
	if len(sig) != 64 {
		t.Fatalf("expected 64-hex signature, got %q", sig)
	}
}

func TestStoreCRUDAndCopy(t *testing.T) {
	var (
		mu      sync.Mutex
		objects = map[string][]byte{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIA/20260501/us-east-1/s3/aws4_request") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			if src := r.Header.Get("X-Amz-Copy-Source"); src != "" {
				data, ok := objects[src]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				objects[r.URL.Path] = append([]byte(nil), data...)
				w.WriteHeader(http.StatusOK)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if gotHash := r.Header.Get("X-Amz-Content-Sha256"); gotHash != sha256Hex(body) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			objects[r.URL.Path] = body
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			delete(objects, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	st, err := New(Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "yanshi-blobs",
		Prefix:          "prod/v1",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		Client:          srv.Client(),
		Now:             func() time.Time { return time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx := context.Background()
	if err := st.Put(ctx, "art_001", strings.NewReader("payload-one")); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	rc, err := st.Get(ctx, "art_001")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "payload-one" {
		t.Fatalf("got %q, want payload-one", got)
	}

	if err := st.Copy(ctx, "art_001", "archives/ses_1/1-10.yseg"); err != nil {
		t.Fatalf("Copy failed: %v", err)
	}
	rc2, err := st.Get(ctx, "archives/ses_1/1-10.yseg")
	if err != nil {
		t.Fatalf("Get copied failed: %v", err)
	}
	got2, _ := io.ReadAll(rc2)
	_ = rc2.Close()
	if string(got2) != "payload-one" {
		t.Fatalf("copied got %q", got2)
	}

	if err := st.Delete(ctx, "art_001"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := st.Get(ctx, "art_001"); !errors.Is(err, spiblob.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	if err := st.Copy(ctx, "missing", "dst"); !errors.Is(err, spiblob.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on copy missing, got %v", err)
	}
	// Large spooled upload (> memSpoolLimit)
	large := bytes.Repeat([]byte("A"), memSpoolLimit+1024)
	if err := st.Put(ctx, "large_obj", bytes.NewReader(large)); err != nil {
		t.Fatalf("Put large failed: %v", err)
	}
	rc3, err := st.Get(ctx, "large_obj")
	if err != nil {
		t.Fatalf("Get large failed: %v", err)
	}
	got3, _ := io.ReadAll(rc3)
	_ = rc3.Close()
	if !bytes.Equal(got3, large) {
		t.Fatalf("large payload mismatch: len=%d", len(got3))
	}
}

func TestStoreRejectsInvalidKeysAndConfig(t *testing.T) {
	if _, err := New(Config{Endpoint: "ftp://example.com", Bucket: "b", AccessKeyID: "a", SecretAccessKey: "s"}); err == nil {
		t.Fatal("expected invalid scheme error")
	}
	st, err := New(Config{Endpoint: "https://s3.us-east-1.amazonaws.com", Bucket: "b", AccessKeyID: "a", SecretAccessKey: "s"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if st.pathStyle {
		t.Fatal("expected virtual-hosted style default for amazonaws.com")
	}
	for _, bad := range []string{"", "../escape", "/leading", "a//b", "a/./b", "bad key"} {
		if err := st.Put(context.Background(), bad, strings.NewReader("x")); err == nil {
			t.Fatalf("expected error for invalid key %q", bad)
		}
	}
}

func TestStoreProbe(t *testing.T) {
	status := http.StatusOK
	var gotMethod, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()

	st, err := New(Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "yanshi-probe",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		Client:          srv.Client(),
		Now:             func() time.Time { return time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := st.Probe(ctx); err != nil {
		t.Fatalf("Probe(200) = %v, want nil", err)
	}
	if gotMethod != http.MethodHead || gotPath != "/yanshi-probe" {
		t.Fatalf("Probe request = %s %s, want HEAD /yanshi-probe", gotMethod, gotPath)
	}
	status = http.StatusNotFound
	if err := st.Probe(ctx); !errors.Is(err, spiblob.ErrNotFound) {
		t.Fatalf("Probe(404) = %v, want ErrNotFound", err)
	}
	status = http.StatusForbidden
	if err := st.Probe(ctx); !errors.Is(err, errAuthFailed) {
		t.Fatalf("Probe(403) = %v, want errAuthFailed", err)
	}
}
