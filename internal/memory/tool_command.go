package memory

import (
	"context"
	"crypto/sha256"
	"time"
)

type toolCommandKey struct{}

type toolCommand struct {
	Subject
	Name string
	Args [sha256.Size]byte
}

// WithToolCommand 记录 Worker 已核准执行的命令。预检查不会取得这个凭证。
func WithToolCommand(ctx context.Context, who Subject, name, args string) context.Context {
	return context.WithValue(ctx, toolCommandKey{}, toolCommand{who, name, sha256.Sum256([]byte(args))})
}

func ToolCommandMatches(ctx context.Context, who Subject, name, args string) bool {
	got, ok := ctx.Value(toolCommandKey{}).(toolCommand)
	return ok && got == (toolCommand{who, name, sha256.Sum256([]byte(args))})
}

type writeCommand struct {
	category   Category
	content    [sha256.Size]byte
	replaces   string
	validUntil time.Time
}

// ToolEditor 限制执行句柄能写入的类别、正文、替换目标和有效期。
func (s *Authority) ToolEditor(ctx context.Context, who Subject, r WriteRequest, o WriteOptions) Editor {
	return &editor{readView: s.reader(ctx, who), command: &writeCommand{r.Category, sha256.Sum256([]byte(r.Content)), o.Replaces, o.ValidUntil}}
}

func (c *writeCommand) matches(r WriteRequest, o WriteOptions) bool {
	return c == nil || c.category == r.Category && c.content == sha256.Sum256([]byte(r.Content)) &&
		c.replaces == o.Replaces && c.validUntil.Equal(o.ValidUntil) && o.Recorded.IsZero()
}

func (s *Authority) ToolForgetter(ctx context.Context, who Subject, id string) Forgetter {
	return forgetter{ctx: ctx, authority: s, subject: who, target: id}
}
