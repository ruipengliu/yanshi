package oneshot

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
	"yanshi/internal/model/operation"
	"yanshi/internal/oneshotapi"
)

const (
	DefaultMax      = 8
	DefaultWait     = 2 * time.Second
	DefaultDeadline = 60 * time.Second
	// SchemaInstruction 与修复说明是平台提示，不能拼入校验库返回的模型原文。
	SchemaInstruction = "\n只输出符合以下 JSON Schema 的 JSON 值，不要输出 Markdown 代码围栏或其他文字：\n"
	RepairInstruction = "\n上一次输出未通过校验，错误类别：%s。请根据原始输入重新生成符合上述 JSON Schema 的 JSON 值。"
)

var ErrInternal = oneshotapi.ErrInternal

// ValidateLimits 在启动时保证单次调用不能占满受限提供商；每个进程的容量须由部署静态分摊。
func ValidateLimits(max, providerMax int, wait, deadline time.Duration) error {
	if max <= 0 || (providerMax > 0 && max >= providerMax) {
		return errors.New("oneshot concurrency must be positive and below limited model concurrency")
	}
	if wait < 0 || deadline <= 0 {
		return errors.New("oneshot wait must be nonnegative and deadline must be positive")
	}
	return nil
}

type Request = oneshotapi.Request

type Result = oneshotapi.Result

// Service 负责提示词与 Schema 修复。入口已固定本次请求使用的声明版本。
type Service struct {
	Lookup func(name, version string) (*Def, error)
}

// systemPrompt 同时用于构造调用与受信装配时的摘要，保持旧请求前缀一致。
func (d *Def) systemPrompt(category string) string {
	system := d.Instructions
	if d.HasSchema() {
		system += SchemaInstruction + d.schemaJSON
		if category != "" {
			system += fmt.Sprintf(RepairInstruction, category)
		}
	}
	return system
}

func (d *Def) SystemDigests() [][sha256.Size]byte {
	digests := [][sha256.Size]byte{sha256.Sum256([]byte(d.systemPrompt("")))}
	if d.HasSchema() {
		for _, category := range []string{invalidJSON, schemaMismatch} {
			digests = append(digests, sha256.Sum256([]byte(d.systemPrompt(category))))
		}
	}
	return digests
}

func (s *Service) Call(ctx context.Context, req Request, access operation.Admitter) (*Result, error) {
	if s == nil {
		return nil, ErrNotFound
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	selected := access.Selection()
	d, err := s.Lookup(req.Name, selected.Version)
	if err != nil {
		return nil, ErrNotFound
	}
	op := operation.Request{BusinessLine: req.BusinessLine, EndUser: req.EndUser, Name: req.Name, Version: selected.Version, Model: selected.Model}
	admission, err := access.Begin(op)
	if err != nil {
		return nil, err
	}
	in := &model.Request{Model: selected.Model, System: d.systemPrompt("")}
	result := &Result{Name: d.Name, Version: d.Version, Model: selected.Model, Usage: &v1.Usage{}}

	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		resp, callErr := admission.Generate(in)
		if resp != nil {
			result.Usage.InputTokens += resp.Usage.GetInputTokens()
			result.Usage.OutputTokens += resp.Usage.GetOutputTokens()
			result.Usage.CachedInputTokens += resp.Usage.GetCachedInputTokens()
		}
		if callErr != nil {
			return result, callErr
		}
		if resp == nil {
			return result, ErrProvider
		}
		output, category := d.ValidateOutput(resp.Text)
		if category == "" {
			result.Output = output
			return result, nil
		}
		if attempt == 1 {
			return result, ErrSchema
		}
		// 同一声明与原始输入再调用一次，不回送未通过校验的输出。
		in.System = d.systemPrompt(category)
	}
	return result, ErrSchema
}
