package builtins

import (
	"context"
	"os"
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
func s3BlobFactory(_ context.Context, raw spi.RawConfig, _ spiblob.BuildOptions) (spiblob.Store, error) {
	var cfg S3BlobConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(cfg.Timeout, 0)
	if err != nil {
		return nil, err
	}
	accessEnv := strings.TrimSpace(cfg.AccessKeyEnv)
	if accessEnv == "" {
		accessEnv = "YANSHI_S3_ACCESS_KEY_ID"
	}
	secretEnv := strings.TrimSpace(cfg.SecretKeyEnv)
	if secretEnv == "" {
		secretEnv = "YANSHI_S3_SECRET_ACCESS_KEY" //nolint:gosec // G101: environment variable name, not a secret
	}
	var sessionToken string
	if tokEnv := strings.TrimSpace(cfg.SessionTokenEnv); tokEnv != "" {
		sessionToken = os.Getenv(tokEnv)
	} else {
		sessionToken = os.Getenv("YANSHI_S3_SESSION_TOKEN")
	}
	return s3blob.New(s3blob.Config{
		Endpoint:        cfg.Endpoint,
		Region:          cfg.Region,
		Bucket:          cfg.Bucket,
		Prefix:          cfg.Prefix,
		AccessKeyID:     os.Getenv(accessEnv),
		SecretAccessKey: os.Getenv(secretEnv),
		SessionToken:    sessionToken,
		PathStyle:       cfg.PathStyle,
		Timeout:         timeout,
	})
}
