package main

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func configureA2A(ctx context.Context, path, token string, logger *slog.Logger) (a2a.Handler, func(), error) {
	if token == "" {
		return a2a.Handler{}, nil, errors.New("A2A requires YANSHI_ADAPTER_TOKEN")
	}
	dsn, jwksPath := os.Getenv("YANSHI_A2A_DSN"), os.Getenv("YANSHI_A2A_JWKS_FILE")
	if dsn == "" || jwksPath == "" {
		return a2a.Handler{}, nil, errors.New("A2A requires its own YANSHI_A2A_DSN and YANSHI_A2A_JWKS_FILE")
	}
	file, err := os.Open(path)
	if err != nil {
		return a2a.Handler{}, nil, errors.New("open A2A registrations")
	}
	defer file.Close()
	registrations, err := readA2ARegistrations(file)
	if err != nil {
		return a2a.Handler{}, nil, err
	}
	clk := clock.Real{}
	var jwks auth.JWKS
	data, err := os.ReadFile(jwksPath)
	if err != nil || json.Unmarshal(data, &jwks) != nil {
		return a2a.Handler{}, nil, errors.New("read A2A JWKS")
	}
	verifier, err := auth.NewKernelVerifierFromJWKS(clk, 0, jwks)
	if err != nil {
		return a2a.Handler{}, nil, errors.New("invalid A2A JWKS")
	}
	store, err := a2a.OpenPG(ctx, dsn)
	if err != nil {
		return a2a.Handler{}, nil, errors.New("open A2A private store")
	}
	adapter, err := a2a.New(registrations, store, verifier, clk, nil)
	if err != nil {
		store.Close()
		return a2a.Handler{}, nil, err
	}
	cleanupCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			pruneCtx, stop := context.WithTimeout(cleanupCtx, 10*time.Second)
			err := adapter.Prune(pruneCtx)
			stop()
			if err != nil && cleanupCtx.Err() == nil {
				logger.Warn("A2A claim cleanup failed")
			}
			select {
			case <-cleanupCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return a2a.Handler{Adapter: adapter, Token: token}, func() {
		cancel()
		<-done
		store.Close()
	}, nil
}

// 多读一个字节才能区分文件结尾与读取上限。登记中含有凭据，不在错误里回显原文。
func readA2ARegistrations(r io.Reader) ([]a2a.Registration, error) {
	const maxBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	var entries []a2a.Registration
	if err != nil || len(data) > maxBytes || jsonv2.Unmarshal(data, &entries, jsonv2.RejectUnknownMembers(true),
		jsonv2.MatchCaseInsensitiveNames(true), json.MatchCaseSensitiveDelimiter(true)) != nil || entries == nil {
		return nil, errors.New("invalid A2A registrations")
	}
	return entries, nil
}
