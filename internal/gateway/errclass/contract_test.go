package errclass_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ruipengliu/yanshi/internal/gateway/errclass"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type errorCodeContract struct {
	Version int `json:"version"`
	Codes   []struct {
		Key        string `json:"key"`
		HTTPStatus int    `json:"http_status"`
		HTTPCode   string `json:"http_code"`
		WSCode     string `json:"ws_code"`
		Retryable  bool   `json:"retryable"`
	} `json:"codes"`
}

func TestErrorCodesGoldenContract(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "errors", "codes.json"))
	if err != nil {
		t.Fatalf("read testdata/errors/codes.json: %v", err)
	}
	var doc errorCodeContract
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal codes.json: %v", err)
	}
	sampleByKey := map[string]error{
		"invalid_argument":            service.ErrInvalid,
		"forbidden":                   policy.ErrDenied,
		"not_found":                   service.ErrNotFound,
		"gone_as_not_found":           session.ErrGone,
		"conflict":                    service.ErrConflict,
		"source_erased":               service.ErrSourceErased,
		"too_large":                   artifact.ErrTooLarge,
		"unavailable":                 storage.ErrUnavailable,
		"overloaded":                  service.ErrOverloaded,
		"interaction_index_not_ready": service.ErrInteractionIndexNotReady,
		"input_index_not_ready":       service.ErrInputIndexNotReady,
		"timeout":                     context.DeadlineExceeded,
		"internal":                    errors.New("unexpected boom"),
	}
	for _, tc := range doc.Codes {
		sample, ok := sampleByKey[tc.Key]
		if !ok {
			t.Fatalf("missing sample error for golden key %q", tc.Key)
		}
		got := errclass.Classify(sample)
		if got.HTTPStatus != tc.HTTPStatus || got.HTTPCode != tc.HTTPCode || got.WSCode != tc.WSCode {
			t.Fatalf("key=%s: got=(status=%d http=%q ws=%q), want=(status=%d http=%q ws=%q)",
				tc.Key, got.HTTPStatus, got.HTTPCode, got.WSCode, tc.HTTPStatus, tc.HTTPCode, tc.WSCode)
		}
	}
}
