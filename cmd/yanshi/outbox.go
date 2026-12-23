package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
)

func loadOutboxTokens(path string) (*outbox.TokenCodec, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read outbox key file: %w", err)
	}
	var config outbox.TokenConfig
	if err := json.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("invalid outbox key file")
	}
	return outbox.NewTokenCodec(config)
}
