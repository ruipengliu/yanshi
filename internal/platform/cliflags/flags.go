// Package cliflags provides privacy-safe command-line flag helpers shared by server and cmd.
package cliflags

import "flag"

// PrivateStringVar 不把运行环境中的值写进帮助文本和解析错误。
// flag 在注册时保存 DefValue，所以先以空串注册，再设置实际值。显式空串仍可清除默认值。
func PrivateStringVar(fs *flag.FlagSet, dst *string, name, value, usage string) {
	fs.StringVar(dst, name, "", usage)
	*dst = value
}

// PrivateString 注册隐藏默认值的字符串参数，避免环境变量中的路径或凭据出现在帮助与报错输出中。
func PrivateString(fs *flag.FlagSet, name, value, usage string) *string {
	var dst string
	PrivateStringVar(fs, &dst, name, value, usage)
	return &dst
}
