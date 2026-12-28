package tracing

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
)

type unreadableError struct{}

func (unreadableError) Error() string { panic("分类器不应读取错误文本") }

type codedError struct {
	unreadableError
	code string
}

func (e codedError) SafeErrorCode() string { return e.code }

type stateError struct {
	unreadableError
	state string
}

func (e stateError) SQLState() string { return e.state }

func TestErrorCode(t *testing.T) {
	const pii = "alice@example.com 13800138000 token=secret 用户输入"
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, "none"},
		{"typed nil dns", (*net.DNSError)(nil), "none"},
		{"typed nil coded", (*codedError)(nil), "none"},
		{"typed nil state", (*stateError)(nil), "none"},
		{"canceled", fmt.Errorf("%s: %w", pii, context.Canceled), "canceled"},
		{"deadline", errors.Join(io.EOF, context.DeadlineExceeded), "timeout"},
		{"eof", io.EOF, "eof"},
		{"unexpected", fmt.Errorf("%s: %w", pii, io.ErrUnexpectedEOF), "eof"},
		{"network", &net.DNSError{Name: pii, IsTimeout: true}, "network_timeout"},
		{"dns", &net.DNSError{Name: pii}, "internal_error"},
		{"safe", errors.Join(errors.New(pii), codedError{code: "retry_2-later"}), "retry_2-later"},
		{"sentinel", fmt.Errorf("%s: %w", pii, NewError("shard_unavailable", "shard_unavailable")), "shard_unavailable"},
		{"limit", codedError{code: strings.Repeat("a", 48)}, strings.Repeat("a", 48)},
		{"sql", errors.Join(errors.New(pii), stateError{state: "42P01"}), "pg_42p01"},
		{"sql numeric", stateError{state: "23505"}, "pg_23505"},
		{"private", errors.New(pii), "internal_error"},
		{"looks like code", errors.New("secret_token"), "internal_error"},
		{"unreadable", unreadableError{}, "internal_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ErrorCode(tc.err); got != tc.want {
				t.Fatalf("ErrorCode = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestErrorCodeRejectsInvalidCodes(t *testing.T) {
	for _, code := range []string{"", "13800138000", "550e8400-e29b-41d4-a716-446655440000", "-bad", "_bad", "alice@example.com", "token=secret", "用户输入", "A", "a b", "ok\n", "a.b", strings.Repeat("a", 49)} {
		if got := ErrorCode(codedError{code: code}); got != "internal_error" {
			t.Errorf("SafeErrorCode(%q) = %q", code, got)
		}
	}
	for _, state := range []string{"", "1234", "123456", "42_01", "A B01", "a-b01", "42P01\n", "中12", "K0000"} {
		if got := ErrorCode(stateError{state: state}); got != "internal_error" {
			t.Errorf("SQLState(%q) = %q", state, got)
		}
	}
}
