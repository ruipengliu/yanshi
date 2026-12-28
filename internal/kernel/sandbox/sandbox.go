// Package sandbox 实现云端代码沙箱：每个 Session 一个，以虚拟 Node 的身份接入。
package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// NodePrefix 是沙箱虚拟 Node ID 的前缀。
const NodePrefix = capname.SandboxNodePrefix

// NodeID 返回 Session 的沙箱 Node ID。
func NodeID(sessionID string) string { return capname.SandboxNodeID(sessionID) }

// IsNode 判断 Node ID 是否属于沙箱。
func IsNode(nodeID string) bool { return capname.IsSandboxNode(nodeID) }

// Workspace 是沙箱内工作区的挂载点。
const Workspace = "/workspace"

// WorkspacePath 把相对路径解析为工作区内的绝对路径，拒绝越界。
func WorkspacePath(rel string) (string, error) {
	if rel == "" {
		return "", fmt.Errorf("path is required")
	}
	p := path.Clean(path.Join(Workspace, rel))
	if strings.HasPrefix(rel, Workspace+"/") {
		p = path.Clean(rel)
	}
	if p != Workspace && !strings.HasPrefix(p, Workspace+"/") {
		return "", fmt.Errorf("path %q is outside %s", rel, Workspace)
	}
	return p, nil
}

// ErrWorkspaceTooLarge 表示 Stop 时工作区超过可保存的上限：计算资源没有释放，上一次保存的工作区不变。
// 控制器的空闲回收遇到它时重新记一次活跃，稍后再试（K8s Provider 同时在后续执行的输出中提示模型清理）。
var ErrWorkspaceTooLarge = tracing.NewError("sandbox_workspace_too_large", "sandbox: workspace exceeds the size that can be saved")

// ErrStopConflict 表示 Stop 的条件写重试预算用完，控制器须保留后续回收机会。
var ErrStopConflict = tracing.NewError("sandbox_stop_conflict", "sandbox: stop conflicted with concurrent updates")

type ExecRequest struct {
	Argv    []string
	Stdin   []byte
	Timeout time.Duration
}

type ExecResult struct {
	ExitCode        int    `json:"exit_code"`
	Stdout          []byte `json:"stdout,omitempty"`
	Stderr          []byte `json:"stderr,omitempty"`
	StdoutTruncated bool   `json:"stdout_truncated,omitempty"`
	StderrTruncated bool   `json:"stderr_truncated,omitempty"`
	TimedOut        bool   `json:"timed_out,omitempty"`
}

// Provider 管理沙箱的计算资源与工作区。开发用 docker 子包，生产用 k8s 子包。
// 隔离运行时经 RuntimeClass 选择，默认 gVisor。
type Provider interface {
	// Ensure 确保沙箱在运行，并挂载其工作区（不存在时创建）。幂等。
	Ensure(ctx context.Context, id string) error
	// Exec 在工作区中执行命令；超时在沙箱内强制执行。
	Exec(ctx context.Context, id string, req ExecRequest) (*ExecResult, error)
	// CopyIn 把 r 的内容写入工作区文件（覆盖，按需创建目录）。
	CopyIn(ctx context.Context, id, path string, r io.Reader) error
	// CopyOut 把工作区文件的内容写入 w。
	CopyOut(ctx context.Context, id, path string, w io.Writer) error
	// ReadFile 至多读取 max 字节；文件更长时 truncated 为 true。
	ReadFile(ctx context.Context, id, path string, max int) (data []byte, truncated bool, err error)
	// Stop 释放计算资源，保留工作区。
	Stop(ctx context.Context, id string) error
	// Destroy 删除沙箱及其工作区。
	Destroy(ctx context.Context, id string) error
}

// Activity 记录沙箱的最近活跃时间，供空闲回收使用；多个控制器实例共享。
type Activity interface {
	Touch(ctx context.Context, id string, at time.Time) error
	// ClaimIdle 认领最近活跃早于 before 的沙箱（删除其记录并返回），至多 limit 个。
	ClaimIdle(ctx context.Context, before time.Time, limit int) ([]string, error)
	// Delete 删除活跃记录（沙箱销毁时）。
	Delete(ctx context.Context, id string) error
	// DeleteIfIdle 仅在最近活跃时间不晚于 notAfter 时删除记录，避免回收过程抹除并发续租。
	DeleteIfIdle(ctx context.Context, id string, notAfter time.Time) (bool, error)
}

// LimitedBuffer 只保留前 Max 个字节，其余丢弃并标记截断。
type LimitedBuffer struct {
	Max       int
	buf       bytes.Buffer
	Truncated bool
}

func (b *LimitedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if room := b.Max - b.buf.Len(); room < len(p) {
		b.Truncated = true
		if room < 0 {
			room = 0
		}
		p = p[:room]
	}
	b.buf.Write(p)
	return n, nil
}

func (b *LimitedBuffer) Bytes() []byte { return b.buf.Bytes() }
