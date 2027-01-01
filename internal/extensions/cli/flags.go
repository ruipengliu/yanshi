package cli

import (
	"flag"

	"github.com/ruipengliu/yanshi/internal/platform/cliflags"
)

// PrivateStringVar 转发至 internal/platform/cliflags，保持向后兼容。
func PrivateStringVar(fs *flag.FlagSet, dst *string, name, value, usage string) {
	cliflags.PrivateStringVar(fs, dst, name, value, usage)
}

// PrivateString 转发至 internal/platform/cliflags，保持向后兼容。
func PrivateString(fs *flag.FlagSet, name, value, usage string) *string {
	return cliflags.PrivateString(fs, name, value, usage)
}
