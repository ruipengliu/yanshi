package builtins

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const (
	defaultProdAdmissionMaxReady         = 2000
	defaultProdAdmissionMaxActivePerUser = 32
	defaultProdAdmissionMaxWait          = 30 * time.Second
)

func nonePolicyFactory(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
	return nil, nil
}

func httpPolicyFactory(ctx context.Context, raw spi.RawConfig, opts spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
	var cfg PolicyHTTPConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(cfg.Timeout, 3*time.Second)
	if err != nil {
		return nil, err
	}
	token, err := server.ResolveCredential(ctx, opts.Secrets, cfg.Token, "env:YANSHI_POLICY_TOKEN")
	if err != nil {
		return nil, fmt.Errorf("strategies.policy token: %w", err)
	}
	client, err := httpadapter.NewPolicyClient(strings.TrimSpace(cfg.Endpoint), token, timeout, nil)
	if err != nil {
		return nil, fmt.Errorf("strategies.policy: %w", err)
	}
	return client, nil
}

type queueDepthsStats func(ctx context.Context) ([]storage.WorkDepth, error)

func (f queueDepthsStats) Depths(ctx context.Context) ([]workqueue.Depth, error) {
	return f(ctx)
}

type queueAdmissionController struct {
	inner            *workqueue.QueueAdmission
	maxReady         int
	maxActivePerUser int
}

var (
	_ spipolicy.AdmissionController = (*queueAdmissionController)(nil)
	_ spipolicy.QueueLimiter        = (*queueAdmissionController)(nil)
)

func (q *queueAdmissionController) Admit(ctx context.Context, req spipolicy.AdmissionRequest) error {
	if q == nil || q.inner == nil {
		return nil
	}
	return q.inner.Admit(ctx, req)
}

func (q *queueAdmissionController) QueueLimits() (maxReady, maxActivePerUser int) {
	if q == nil {
		return 0, 0
	}
	return q.maxReady, q.maxActivePerUser
}

func queueAdmissionFactory(_ context.Context, raw spi.RawConfig, opts spipolicy.BuildOptions) (spipolicy.AdmissionController, error) {
	var cfg QueueAdmissionConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	prodGateway := bool(opts.Production) && opts.Roles[spi.RoleGateway]

	maxReady := 0
	if cfg.MaxReady != nil {
		maxReady = *cfg.MaxReady
	} else if prodGateway {
		maxReady = defaultProdAdmissionMaxReady
	}
	maxActive := 0
	if cfg.MaxActivePerUser != nil {
		maxActive = *cfg.MaxActivePerUser
	} else if prodGateway {
		maxActive = defaultProdAdmissionMaxActivePerUser
	}
	maxWait, err := server.ParseDuration(cfg.MaxWait, 0)
	if err != nil {
		return nil, err
	}
	resumeWait, err := server.ParseDuration(cfg.ResumeWait, 0)
	if err != nil {
		return nil, err
	}
	if prodGateway && strings.TrimSpace(cfg.MaxWait) == "" && strings.TrimSpace(cfg.ResumeWait) == "" {
		maxWait = defaultProdAdmissionMaxWait
	}

	var inner *workqueue.QueueAdmission
	if maxWait > 0 {
		if opts.QueueDepths == nil {
			return nil, errors.New("admission.max_wait requires workqueue depth statistics from storage")
		}
		inner = &workqueue.QueueAdmission{
			Stats:      queueDepthsStats(opts.QueueDepths),
			MaxWait:    maxWait,
			ResumeWait: resumeWait,
			Clock:      funcClock{now: opts.Now},
		}
	}
	if inner == nil && maxReady == 0 && maxActive == 0 {
		return nil, nil
	}
	return &queueAdmissionController{
		inner:            inner,
		maxReady:         maxReady,
		maxActivePerUser: maxActive,
	}, nil
}
