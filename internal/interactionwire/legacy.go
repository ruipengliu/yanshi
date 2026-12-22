// Package interactionwire 提供持久历史与 v1 客户端共用的交互格式。
package interactionwire

import (
	"crypto/sha256"
	"encoding/hex"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// MaxPayloadBytes 限制向端侧公开的交互载荷和兼容结果容器。
const MaxPayloadBytes = 4 << 20

// Answer 是 v1 回答入口接收的载荷，业务层解释选项与字段。
type Answer struct {
	Selected []string          `json:"selected,omitempty"`
	Values   map[string]string `json:"values,omitempty"`
	Text     string            `json:"text,omitempty"`
}

// CardInputID 保留 v1 动作回执使用的持久输入 ID。
func CardInputID(a *v1.CardAction) string {
	hash := sha256.Sum256([]byte(a.GetCallId() + "\x00" + a.GetAction()))
	return "card_" + hex.EncodeToString(hash[:8])
}

// Card 返回 v1 调用结果中随附的卡片。
func Card(content []*v1.ContentBlock) *v1.Card {
	for _, b := range content {
		if c := b.GetCard(); c != nil {
			return c
		}
	}
	return nil
}
