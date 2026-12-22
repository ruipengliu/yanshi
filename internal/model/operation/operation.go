// Package operation 定义具名操作可向模型流网关申请的请求级权限。
package operation

import (
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
)

var (
	ErrIdentityExpired = errors.New("operation identity expired")
	ErrDenied          = errors.New("operation is outside the grant")
	ErrDeleted         = errors.New("model subject deleted")
	ErrDeletionCheck   = errors.New("model deletion check failed")
	ErrQuotaCheck      = errors.New("model quota check failed")
	ErrNotConfigured   = errors.New("operation admission is not configured")
)

type Request struct {
	BusinessLine, EndUser string
	Name, Version, Model  string
}

// Response 仅包含已审核的正文及用量。失败时正文为空。
type Response struct {
	Text  string
	Usage *v1.Usage
}

// Handle 只能使用在入口固定的调用权限。
type Handle interface {
	Generate(*model.Request) (*Response, error)
}

type Admitter interface {
	Selection() Request
	Preflight(Request) error
	Begin(Request) (Handle, error)
}
