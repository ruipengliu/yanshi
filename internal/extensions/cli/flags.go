package cli

import "flag"

// PrivateStringVar 不把运行环境中的值写进帮助文本和解析错误。
// flag 在注册时保存 DefValue，所以先以空串注册，再设置实际值。显式空串仍可清除默认值。
func PrivateStringVar(fs *flag.FlagSet, dst *string, name, value, usage string) {
	fs.StringVar(dst, name, "", usage)
	*dst = value
}

func PrivateString(fs *flag.FlagSet, name, value, usage string) *string {
	var dst string
	PrivateStringVar(fs, &dst, name, value, usage)
	return &dst
}
