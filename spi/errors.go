package spi

import "fmt"

// Error is a structured strategy error carrying a controlled, PII-free error
// code suitable for operational logging and metrics.
type Error struct {
	Code    string
	Message string
	Cause   error
}

// NewError constructs a controlled strategy error.
func NewError(code, message string, cause error) *Error {
	return &Error{Code: code, Message: message, Cause: cause}
}

// Error implements the error interface without exposing raw secret material.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	switch {
	case e.Message != "" && e.Code != "":
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	case e.Message != "":
		return e.Message
	case e.Code != "":
		return e.Code
	case e.Cause != nil:
		return e.Cause.Error()
	default:
		return "strategy error"
	}
}

// ErrorCode returns the controlled error code for zero-PII observability.
func (e *Error) ErrorCode() string {
	if e == nil {
		return ""
	}
	return e.Code
}

// SafeErrorCode satisfies internal/platform/tracing's controlled error-code
// interface so spi.Error sentinels flow directly into zero-PII logs and metrics.
func (e *Error) SafeErrorCode() string { return e.ErrorCode() }

// Unwrap exposes the underlying error for errors.Is and errors.As.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}
