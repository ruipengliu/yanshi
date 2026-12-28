package tracing

import (
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"regexp"
	"strings"
)

type safeCoder interface {
	error
	SafeErrorCode() string
}

type sqlStater interface {
	error
	SQLState() string
}

var (
	safeCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,47}$`)
	sqlStatePattern = regexp.MustCompile(`^[a-zA-Z0-9]{5}$`)
)

type codedSentinel struct {
	code string
	msg  string
}

func (e codedSentinel) Error() string         { return e.msg }
func (e codedSentinel) SafeErrorCode() string { return e.code }

// NewError 构造带有固定受控错误码的哨兵错误，确保操作日志输出可读类别而非 internal_error。
func NewError(code, message string) error {
	return codedSentinel{code: code, msg: message}
}

func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	}
	return false
}

// ErrorCode 只记录错误类别，不读取错误原文。SafeErrorCode 的实现须返回固定枚举，
// 不能从用户输入或错误消息中提取；这里额外限制字符集与长度。
func ErrorCode(err error) string {
	switch {
	case err == nil || isTypedNil(err):
		return "none"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "eof"
	}
	if e, ok := errors.AsType[net.Error](err); ok && !isTypedNil(e) && e.Timeout() {
		return "network_timeout"
	}
	if e, ok := errors.AsType[safeCoder](err); ok && !isTypedNil(e) {
		if code := e.SafeErrorCode(); safeCodePattern.MatchString(code) {
			return code
		}
	}
	if e, ok := errors.AsType[sqlStater](err); ok && !isTypedNil(e) {
		if code := e.SQLState(); sqlStatePattern.MatchString(code) {
			return "pg_" + strings.ToLower(code)
		}
	}
	return "internal_error"
}
