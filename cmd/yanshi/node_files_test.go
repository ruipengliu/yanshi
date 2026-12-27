package main

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

func TestNodePublishesOnlyCompleteDownloads(t *testing.T) {
	for _, tc := range []struct {
		name, contents, session string
		complete                bool
	}{
		{"short", "pa", "s", false},
		{"different_content", "changed", "s", false},
		{"other_session", "payload", "other", false},
		{"confirmed", "payload", "s", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dest := filepath.Join(dir, "saved")
			if err := os.WriteFile(dest, []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Length", "7")
				w.Header().Set("X-Yanshi-Session", tc.session)
				w.Header().Set("X-Yanshi-Artifact-Name", "record")
				w.Header().Set("X-Yanshi-Artifact-SHA256", fmt.Sprintf("%x", sha256.Sum256([]byte("payload"))))
				_, _ = w.Write([]byte(tc.contents))
			}))
			defer srv.Close()
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			caps := fileCapabilities(root, &kernel.Client{BaseURL: srv.URL})
			exec := nodesdk.NewExecutor(nodesdk.NewMemLedger(), caps...)
			r, err := exec.Execute(t.Context(), &v2.Invoke{CallId: "c", SessionId: "s", Capability: "save_artifact", ArgumentsJson: `{"artifact":"art_1","path":"saved"}`})
			if err != nil || r == nil || r.GetIsError() == tc.complete {
				t.Errorf("unexpected execution result: %v", err)
			}
			want := "old"
			if tc.complete {
				want = "payload"
			}
			if data, err := os.ReadFile(dest); err != nil || string(data) != want {
				t.Errorf("wrong file after download: %v", err)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
				t.Fatalf("temporary file leaked: %v", err)
			}
		})
	}
}

func TestWithinRejectsEscape(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	caps := fileCapabilities(root, nil)
	handlers := map[string]nodesdk.Handler{}
	for _, c := range caps {
		handlers[c.Spec.GetName()] = c.Handler
		if c.Spec.GetName() == "upload_file" && c.Spec.GetIdempotent() {
			t.Fatal("new artifact creation declared idempotent")
		}
	}
	for _, rel := range []string{"../a", "a/../../b", "/a", "a/../b", ""} {
		if _, err := handlers["write_file"](t.Context(), fmt.Sprintf(`{"path":%q,"content":"blocked"}`, rel)); err == nil {
			t.Errorf("accepted invalid path %q", rel)
		}
	}
	if _, err := handlers["write_file"](t.Context(), `{"path":"note","content":"original"}`); err != nil {
		t.Fatal(err)
	}
	if _, err := handlers["write_file"](t.Context(), `{"path":"note"}`); err == nil {
		t.Fatal("missing content must not overwrite a file")
	}
	got, err := handlers["read_file"](t.Context(), `{"path":"note"}`)
	if err != nil || len(got) != 1 || got[0].GetText().GetText() != "original" {
		t.Fatalf("local file mismatch: %v", err)
	}
	if _, err := handlers["list_files"](t.Context(), `{"path":"."}`); err != nil {
		t.Fatal(err)
	}
}
