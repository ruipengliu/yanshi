package builtins

import (
	"context"
	"fmt"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/s3blob"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
)

// fsBlobFactory constructs the local filesystem artifact blob store.
func fsBlobFactory(_ context.Context, raw spi.RawConfig, _ spiblob.BuildOptions) (spiblob.Store, error) {
	var cfg FSBlobConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	dir := strings.TrimSpace(cfg.Dir)
	if dir == "" {
		dir = "data/artifacts"
	}
	return fsblob.Store{Dir: dir}, nil
}

// s3BlobFactory constructs the zero-SDK S3-compatible blob store.
func s3BlobFactory(ctx context.Context, raw spi.RawConfig, opts spiblob.BuildOptions) (spiblob.Store, error) {
	var cfg S3BlobConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(cfg.Timeout, 0)
	if err != nil {
		return nil, err
	}
	accessKey, err := server.ResolveCredential(ctx, opts.Secrets, cfg.AccessKey, "env:YANSHI_S3_ACCESS_KEY_ID")
	if err != nil {
		return nil, fmt.Errorf("blob s3 access_key: %w", err)
	}
	secretKey, err := server.ResolveCredential(ctx, opts.Secrets, cfg.SecretKey, "env:YANSHI_S3_SECRET_ACCESS_KEY")
	if err != nil {
		return nil, fmt.Errorf("blob s3 secret_key: %w", err)
	}
	sessionToken, err := server.ResolveCredential(ctx, opts.Secrets, cfg.SessionToken, "env:YANSHI_S3_SESSION_TOKEN")
	if err != nil {
		return nil, fmt.Errorf("blob s3 session_token: %w", err)
	}
	return s3blob.New(s3blob.Config{
		Endpoint:        cfg.Endpoint,
		Region:          cfg.Region,
		Bucket:          cfg.Bucket,
		Prefix:          cfg.Prefix,
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		SessionToken:    sessionToken,
		PathStyle:       cfg.PathStyle,
		Timeout:         timeout,
	})
}
