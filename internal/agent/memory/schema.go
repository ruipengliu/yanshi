// Package memory 实现入口 A 的六类记忆、历史与召回策略。
package memory

import (
	"time"

	kernel "yanshi/internal/memory"
)

type (
	Category          = kernel.Category
	Memory            = kernel.Memory
	Vector            = kernel.Vector
	Scope             = kernel.Scope
	Hit               = kernel.Hit
	Store             = kernel.Store
	Access            = kernel.Access
	Grant             = kernel.Grant
	Grants            = kernel.Grants
	DisclosureChecker = kernel.DisclosureChecker
)

var (
	ErrNotFound = kernel.ErrNotFound
	ErrRejected = kernel.ErrRejected
	ErrLimit    = kernel.ErrLimit
	Everything  = kernel.Everything
)

func NewMemGrants() *kernel.MemGrants { return kernel.NewMemGrants() }

const (
	Profile      Category = "profile"
	Preference   Category = "preference"
	Relationship Category = "relationship"
	Interest     Category = "interest"
	Plan         Category = "plan"
	// Health 是健康信息（敏感个人信息）：只有声明已取得用户单独同意的业务线可以写入与召回（ADR-0022）。
	Health Category = "health"
)

// Categories 是全部类别及其说明（用于工具描述与界面）。
var Categories = []struct {
	Category    Category
	Description string
}{
	{Profile, "基本信息：称呼、职业、常驻城市"},
	{Preference, "偏好：回答风格、饮食与生活偏好"},
	{Relationship, "人际关系：家人、同事及其联系方式"},
	{Interest, "兴趣：关注的话题与爱好"},
	{Plan, "长期事项：计划、正在进行的事"},
	{Health, "健康：过敏、饮食禁忌、慢性病与用药等与安全相关的信息"},
}

func ValidCategory(c Category) bool {
	for _, x := range Categories {
		if x.Category == c {
			return true
		}
	}
	return false
}

// validAt 失效与过期的条目只供兼容组件的历史查询。
func validAt(m *Memory, at time.Time) bool {
	return m.SupersededBy == "" && (m.ValidUntil.IsZero() || at.Before(m.ValidUntil))
}
