package orchestrator_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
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
			_ = json.NewEncoder(w).Encode(map[string]string{"artifact_id": "snap-1", "uri": "artifact://snap-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/snapshots/snap-1":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(stored["snap-1"])
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cl := orchestrator.SnapshotClient{GatewayURL: srv.URL, HTTP: srv.Client()}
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
