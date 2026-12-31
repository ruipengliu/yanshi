package builtins

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

func nonePolicyFactory(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
	return nil, nil
}

func httpPolicyFactory(_ context.Context, raw spi.RawConfig, _ spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
	var cfg PolicyHTTPConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(cfg.Timeout, 3*time.Second)
	if err != nil {
		return nil, err
	}
	tokEnv := strings.TrimSpace(cfg.TokenEnv)
	if tokEnv == "" {
		tokEnv = "YANSHI_POLICY_TOKEN" //nolint:gosec // G101: environment variable name, not a secret
	}
	client, err := httpadapter.NewPolicyClient(strings.TrimSpace(cfg.URL), os.Getenv(tokEnv), timeout, nil)
	if err != nil {
		return nil, fmt.Errorf("strategies.policy: %w", err)
	}
	return client, nil
}
