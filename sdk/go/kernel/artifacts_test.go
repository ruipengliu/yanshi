package kernel_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestArtifactUploadChecksReceipt(t *testing.T) {
	const payload = "private-marker"
	const endpoint = "/v1/sessions/s/artifacts"
	type receipt map[string]any
	for _, tc := range []struct {
		name   string
		change func(receipt)
	}{
		{"ok", nil},
		{"different_session", func(r receipt) { r["sessionId"] = "other" }},
		{"different_id", func(r receipt) { r["uri"] = "artifact://wrong" }},
		{"missing_size", func(r receipt) { delete(r, "size") }},
		{"different_size", func(r receipt) { r["size"] = fmt.Sprint(len(payload) - 1) }},
		{"different_digest", func(r receipt) { r["sha256"] = fmt.Sprintf("%x", sha256.Sum256(nil)) }},
		{"missing_id", func(r receipt) { delete(r, "id") }},
		{"missing_type", func(r receipt) { delete(r, "mimeType") }},
		{"large", func(r receipt) { r["name"] = strings.Repeat("a", kernel.MaxBodyBytes) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(r.Body)
				if err != nil || string(data) != payload || r.URL.Path != endpoint || r.URL.Query().Get("name") != "a+b" || r.Header.Get("Authorization") != "Bearer token" {
					t.Error("invalid upload request")
				}
				out := receipt{"id": "art_a", "uri": "artifact://art_a", "sessionId": "s", "name": "a+b", "mimeType": "text/plain", "size": fmt.Sprint(len(data)), "sha256": fmt.Sprintf("%x", sha256.Sum256(data))}
				if tc.change != nil {
					tc.change(out)
				}
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(out)
			}))
			defer srv.Close()
			c := kernel.Client{BaseURL: srv.URL, TokenSource: func(context.Context) (string, error) { return "token", nil }}
			block, err := c.UploadArtifact(t.Context(), "s", "a+b", "", strings.NewReader(payload))
			if tc.change != nil {
				if block != nil || !errors.Is(err, kernel.ErrInvalidResponse) {
					t.Fatalf("unexpected success: %v", err)
				}
			} else if err != nil || block.GetMedia().GetUri() != "artifact://art_a" || block.GetMedia().GetSize() != uint64(len(payload)) {
				t.Fatalf("valid upload failed: %v", err)
			}
		})
	}
}

func TestArtifactDownloadChecksOwnerAndContents(t *testing.T) {
	const payload = "private-marker"
	for _, tc := range []struct {
		name                  string
		owner, expected, body string
	}{
		{"ok", "s", payload, payload},
		{"wrong_owner", "other", payload, payload},
		{"missing_owner", "", payload, payload},
		{"same_size_corruption", "s", payload, "PRIVATE-MARKER"},
		{"partial", "s", payload, payload[:5]},
		{"no_digest", "s", "", payload},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/artifacts/art_a" || r.Header.Get("X-Yanshi-Session") != "s" {
					t.Error("missing session binding")
				}
				w.Header().Set("X-Yanshi-Session", tc.owner)
				w.Header().Set("X-Yanshi-Artifact-Name", "a%2Bb")
				if tc.expected != "" {
					w.Header().Set("X-Yanshi-Artifact-SHA256", fmt.Sprintf("%x", sha256.Sum256([]byte(tc.expected))))
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			c := kernel.Client{BaseURL: srv.URL}
			body, name, err := c.DownloadArtifact(t.Context(), "s", "artifact://art_a")
			if tc.owner != "s" || tc.expected == "" {
				if body != nil || !errors.Is(err, kernel.ErrInvalidResponse) {
					t.Fatalf("unexpected acceptance: %v", err)
				}
				return
			}
			if err != nil || name != "a+b" {
				t.Fatal(err)
			}
			defer body.Close()
			data, err := io.ReadAll(body)
			if tc.name == "ok" {
				if err != nil || string(data) != payload {
					t.Fatal("valid stream failed")
				}
			} else if !errors.Is(err, kernel.ErrInvalidResponse) {
				t.Fatal("corrupt stream accepted")
			}
		})
	}
}

func TestArtifactRejectsAmbiguousTransport(t *testing.T) {
	const marker = "private-marker"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, marker, http.StatusForbidden)
	}))
	defer srv.Close()
	c := kernel.Client{BaseURL: srv.URL}
	_, err := c.UploadArtifact(t.Context(), "s", marker, "", strings.NewReader("file"))
	var e *kernel.StatusError
	if !errors.As(err, &e) || e.Status != http.StatusForbidden || strings.Contains(err.Error(), marker) {
		t.Fatal("unsafe upload error")
	}
	_, _, err = c.DownloadArtifact(t.Context(), "s", marker)
	if !errors.As(err, &e) || e.Status != http.StatusForbidden || strings.Contains(err.Error(), marker) {
		t.Fatal("unsafe download error")
	}
}

func TestListArtifactsAndGetArtifactMeta(t *testing.T) {
	validSHA := fmt.Sprintf("%x", sha256.Sum256([]byte("payload")))
	t.Run("list_valid_and_fail_closed", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			body  string
			valid bool
		}{
			{"ok", `{"artifacts":[{"id":"art_1","uri":"artifact://art_1","sessionId":"s1","name":"a.txt","mimeType":"text/plain","size":"7","sha256":"` + validSHA + `"}]}`, true},
			{"empty", `{}`, true},
			{"wrong_session", `{"artifacts":[{"id":"art_1","uri":"artifact://art_1","sessionId":"s2","sha256":"` + validSHA + `"}]}`, false},
			{"mismatched_uri", `{"artifacts":[{"id":"art_1","uri":"artifact://other","sessionId":"s1","sha256":"` + validSHA + `"}]}`, false},
			{"bad_sha", `{"artifacts":[{"id":"art_1","uri":"artifact://art_1","sessionId":"s1","sha256":"not-hex"}]}`, false},
			{"duplicate_key", `{"artifacts":[],"artifacts":[]}`, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v1/sessions/s1/artifacts" {
						http.NotFound(w, r)
						return
					}
					w.Header().Set("Content-Type", kernel.ContentTypeJSON)
					_, _ = io.WriteString(w, tc.body)
				}))
				defer srv.Close()
				c := kernel.Client{BaseURL: srv.URL, HTTP: srv.Client()}
				list, err := c.ListArtifacts(t.Context(), "s1")
				if (err == nil) != tc.valid {
					t.Fatalf("valid=%v err=%v", tc.valid, err)
				}
				if tc.valid && tc.name == "ok" && (len(list) != 1 || list[0].GetId() != "art_1" || list[0].GetSize() != 7) {
					t.Fatalf("unexpected artifacts: %+v", list)
				}
			})
		}
	})

	t.Run("get_meta_valid_and_fail_closed", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			arg   string
			body  string
			valid bool
		}{
			{"bare_id", "art_1", `{"id":"art_1","uri":"artifact://art_1","sessionId":"s1","sha256":"` + validSHA + `"}`, true},
			{"uri_prefix", "artifact://art_1", `{"id":"art_1","uri":"artifact://art_1","sessionId":"s1","sha256":"` + validSHA + `"}`, true},
			{"wrong_id", "art_1", `{"id":"art_2","uri":"artifact://art_2","sessionId":"s1","sha256":"` + validSHA + `"}`, false},
			{"wrong_uri", "art_1", `{"id":"art_1","uri":"artifact://art_2","sessionId":"s1","sha256":"` + validSHA + `"}`, false},
			{"missing_sha", "art_1", `{"id":"art_1","uri":"artifact://art_1","sessionId":"s1"}`, false},
			{"duplicate_key", "art_1", `{"id":"art_1","id":"art_1","uri":"artifact://art_1","sha256":"` + validSHA + `"}`, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v1/artifacts/art_1/meta" {
						http.NotFound(w, r)
						return
					}
					w.Header().Set("Content-Type", kernel.ContentTypeJSON)
					_, _ = io.WriteString(w, tc.body)
				}))
				defer srv.Close()
				c := kernel.Client{BaseURL: srv.URL, HTTP: srv.Client()}
				meta, err := c.GetArtifactMeta(t.Context(), tc.arg)
				if (err == nil) != tc.valid {
					t.Fatalf("valid=%v err=%v", tc.valid, err)
				}
				if tc.valid && (meta.GetId() != "art_1" || meta.GetSha256() != validSHA) {
					t.Fatalf("unexpected meta: %+v", meta)
				}
			})
		}
		c := kernel.Client{BaseURL: "http://example.invalid"}
		if _, err := c.GetArtifactMeta(t.Context(), "artifact://"); !errors.Is(err, kernel.ErrInvalidRequest) {
			t.Fatalf("expected ErrInvalidRequest for empty URI, got %v", err)
		}
	})
}
