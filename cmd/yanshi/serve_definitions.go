package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

// loadServeTargets 从逗号分隔的目录加载 L0 Execution Target 注册表。
// 当使用默认目录 "targets" 且目录不存在时返回空注册表，便于纯运维或按需接入启动；
// 显式指定的目录不存在时立即报错。
func loadServeTargets(dirsSpec string, explicit bool) (*target.MemRegistry, error) {
	reg, err := target.NewRegistry()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(dirsSpec) == "" {
		return reg, nil
	}
	for _, raw := range strings.Split(dirsSpec, ",") {
		dir := strings.TrimSpace(raw)
		if dir == "" {
			continue
		}
		info, err := os.Stat(filepath.Clean(dir)) //nolint:gosec // G703: operator-supplied CLI config path
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && !explicit && dir == "targets" {
				continue
			}
			return nil, fmt.Errorf("load targets %q: %w", dir, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("targets path %q must be a directory", dir)
		}
		loaded, err := target.LoadDir(dir)
		if err != nil {
			return nil, fmt.Errorf("load targets %q: %w", dir, err)
		}
		for _, t := range loaded.ListAll("") {
			if err := reg.Register(t); err != nil {
				return nil, fmt.Errorf("register target %s/%s@%s: %w", t.BusinessLine, t.ID, t.Version, err)
			}
		}
	}
	return reg, nil
}
