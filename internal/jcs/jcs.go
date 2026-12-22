// Package jcs 转发公开契约包 github.com/ruipengliu/yanshi/api/jcs，确保服务端与 SDK 共用单一 RFC 8785 实现。
package jcs

import apijcs "github.com/ruipengliu/yanshi/api/jcs"

// Canonicalize 拒绝重复键、非法 Unicode 和会在双精度转换时丢失十进制精度的裸数。
func Canonicalize(raw []byte) ([]byte, error) {
	return apijcs.Canonicalize(raw)
}

// ParamsSHA256 返回规范化 JSON 的 SHA-256（小写十六进制）。
func ParamsSHA256(raw []byte) (string, error) {
	return apijcs.ParamsSHA256(raw)
}
