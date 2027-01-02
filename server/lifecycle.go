package server

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ruipengliu/yanshi/spi"
)

type managedComponent struct {
	name    string
	starter spi.Starter
	ready   spi.ReadinessChecker
	closer  spi.Closer
	started bool
}

// LifecycleManager coordinates ordered startup, aggregated readiness probes,
// and reverse-order (LIFO) graceful teardown across stateful strategy providers.
type LifecycleManager struct {
	mu         sync.Mutex
	components []managedComponent
}

// Register adds a named provider to the lifecycle manager. Any combination of
// spi.Lifecycle, spi.Starter, spi.ReadinessChecker, and spi.Closer is supported.
func (m *LifecycleManager) Register(name string, component any) {
	if component == nil {
		return
	}
	var c managedComponent
	c.name = name
	if s, ok := component.(spi.Starter); ok {
		c.starter = s
	}
	if r, ok := component.(spi.ReadinessChecker); ok {
		c.ready = r
	}
	if cl, ok := component.(spi.Closer); ok {
		c.closer = cl
	}
	if c.starter == nil && c.ready == nil && c.closer == nil {
		return
	}
	m.mu.Lock()
	m.components = append(m.components, c)
	m.mu.Unlock()
}

// RegisterCloser registers a plain cleanup function in LIFO shutdown order.
func (m *LifecycleManager) RegisterCloser(name string, fn func(context.Context) error) {
	if fn == nil {
		return
	}
	m.Register(name, closerFunc(fn))
}

// RegisterCleanup registers a context-free cleanup callback in LIFO shutdown order.
func (m *LifecycleManager) RegisterCleanup(name string, fn func()) {
	if fn == nil {
		return
	}
	m.RegisterCloser(name, func(context.Context) error {
		fn()
		return nil
	})
}

// RegisterReadiness registers an additional readiness check for /readyz aggregation.
func (m *LifecycleManager) RegisterReadiness(name string, fn func(context.Context) error) {
	if fn == nil {
		return
	}
	m.Register(name, readyFunc(fn))
}

// StartAll starts all registered starters in registration order. If any starter
// fails, previously started components are closed in reverse order before returning.
func (m *LifecycleManager) StartAll(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.components {
		c := &m.components[i]
		if c.started {
			continue
		}
		if c.starter == nil {
			c.started = true
			continue
		}
		if err := c.starter.Start(ctx); err != nil {
			var closeErrs []error
			for j := i - 1; j >= 0; j-- {
				if m.components[j].closer != nil && m.components[j].started {
					if cerr := m.components[j].closer.Close(ctx); cerr != nil {
						closeErrs = append(closeErrs, fmt.Errorf("rollback %s: %w", m.components[j].name, cerr))
					}
					m.components[j].started = false
				}
			}
			return errors.Join(append([]error{fmt.Errorf("start %s: %w", c.name, err)}, closeErrs...)...)
		}
		c.started = true
	}
	return nil
}

// ReadyAll evaluates every registered ReadinessChecker and returns the first failure.
func (m *LifecycleManager) ReadyAll(ctx context.Context) error {
	m.mu.Lock()
	checkers := make([]managedComponent, len(m.components))
	copy(checkers, m.components)
	m.mu.Unlock()
	for _, c := range checkers {
		if c.ready == nil {
			continue
		}
		if err := c.ready.Ready(ctx); err != nil {
			return fmt.Errorf("%s not ready: %w", c.name, err)
		}
	}
	return nil
}

// CloseAll closes all registered closers in reverse registration order (LIFO).
func (m *LifecycleManager) CloseAll(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var errs []error
	for i := len(m.components) - 1; i >= 0; i-- {
		c := &m.components[i]
		if c.closer == nil {
			continue
		}
		if err := c.closer.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close %s: %w", c.name, err))
		}
		c.started = false
	}
	return errors.Join(errs...)
}

func (m *LifecycleManager) len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.components)
}

// probeRange 对 [from..len) 的新增组件顺序执行 Start（幂等）并在非离线模式下执行 Ready 探测；
// 失败时仅返回错误，不提前回滚更早启动的组件，交由外层 CloseAll 统一逆序关闭。
func (m *LifecycleManager) probeRange(ctx context.Context, from int, offline bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if from < 0 {
		from = 0
	}
	for i := from; i < len(m.components); i++ {
		c := &m.components[i]
		if !c.started {
			if c.starter != nil {
				if err := c.starter.Start(ctx); err != nil {
					return fmt.Errorf("start %s: %w", c.name, err)
				}
			}
			c.started = true
		}
		if !offline && c.ready != nil {
			if err := c.ready.Ready(ctx); err != nil {
				return fmt.Errorf("%s not ready: %w", c.name, err)
			}
		}
	}
	return nil
}

type closerFunc func(context.Context) error

func (f closerFunc) Close(ctx context.Context) error { return f(ctx) }

type readyFunc func(context.Context) error

func (f readyFunc) Ready(ctx context.Context) error { return f(ctx) }
