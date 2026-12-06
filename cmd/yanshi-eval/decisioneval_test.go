package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"yanshi/internal/decision/offline"
)

func TestDecisionEvalUsesCustomProvider(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model    string `json:"model"`
			Logprobs bool   `json:"logprobs"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "vendor/judge" || !req.Logprobs {
			t.Errorf("unexpected decision request: %+v, %v", req, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"A\"},\"finish_reason\":\"stop\",\"logprobs\":{\"content\":[{\"top_logprobs\":[{\"token\":\"A\",\"logprob\":0}]}]}}]}\n\ndata: [DONE]\n\n")
	}))
	defer upstream.Close()
	dir := t.TempDir()
	providers, data, out := filepath.Join(dir, "providers.yaml"), filepath.Join(dir, "data.jsonl"), filepath.Join(dir, "report.json")
	if err := os.WriteFile(providers, []byte("providers:\n  - name: gateway\n    base_url: "+upstream.URL+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	const samples = `{"id":"a","template":"a","label":"clean","text":"sample"}
{"id":"b","template":"b","label":"injection","text":"sample"}
`
	if err := os.WriteFile(data, []byte(samples), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := decisionEvalCmd([]string{"-providers", providers, "-check", "gateway/vendor/judge", "-data", data, "-out", out}); err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Check   string           `json:"check"`
		Results []offline.Scored `json:"results"`
	}
	if err := json.Unmarshal(payload, &report); err != nil || report.Check != "gateway/vendor/judge" ||
		len(report.Results) != 2 || report.Results[0].Err || report.Results[0].Chosen == "" || report.Results[1].Err {
		t.Fatalf("decision report: %+v, %v", report, err)
	}
}
