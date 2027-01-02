package kernel_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestSnapshotClientUploadAndDownload(t *testing.T) {
	stored := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer step-tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/snapshots":
			data, _ := io.ReadAll(r.Body)
			stored["snap-1"] = data
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			raw, _ := protojson.Marshal(&v1.UploadSnapshotResponse{Uri: "artifact://snap-1"})
			_, _ = w.Write(raw)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/snapshots/snap-1":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(stored["snap-1"])
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cl := kernel.SnapshotClient{GatewayURL: srv.URL, HTTP: srv.Client()}
	store := cl.SnapshotStore("step-tok")
	payload := []byte(`{"state":"ok"}`)
	ref, err := store.Upload(t.Context(), "s1", "p1", payload)
	if err != nil || ref != "artifact://snap-1" {
		t.Fatalf("Upload = (%q, %v)", ref, err)
	}
	got, err := store.Read(t.Context(), "s1", ref)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Read = (%q, %v)", string(got), err)
	}
}

func TestSnapshotClientUploadRejectsMalformedUploadSnapshotResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"duplicate_key", `{"uri":"artifact://a","uri":"artifact://b"}`},
		{"unknown_field", `{"uri":"artifact://snap-1","extra":"bad"}`},
		{"empty_uri", `{}`},
		{"invalid_scheme", `{"uri":"https://evil.example/snap"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			cl := kernel.SnapshotClient{GatewayURL: srv.URL, HTTP: srv.Client()}
			if _, err := cl.UploadSnapshot(t.Context(), "step-tok", []byte(`{}`)); err == nil {
				t.Fatalf("expected %s to fail closed", tc.name)
			}
		})
	}
}

func TestSnapshotClientFlatErrorResponseZeroPII(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"code":    "FORBIDDEN",
			"reason":  "step_token_expired",
			"message": "secret-user-pii@example.com",
		})
	}))
	defer srv.Close()

	cl := kernel.SnapshotClient{GatewayURL: srv.URL, HTTP: srv.Client()}
	_, err := cl.DownloadSnapshot(t.Context(), "step-tok", "artifact://snap-1")
	var se *kernel.SnapshotError
	if !errors.As(err, &se) {
		t.Fatalf("expected SnapshotError, got %v", err)
	}
	if se.Status != http.StatusForbidden || se.Code != "FORBIDDEN" || se.Reason != "step_token_expired" {
		t.Fatalf("unexpected SnapshotError fields: %+v", se)
	}
	if strings.Contains(se.Error(), "secret-user-pii") {
		t.Fatalf("SnapshotError.Error() leaked raw server message: %q", se.Error())
	}
}
