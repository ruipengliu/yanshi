package errclass

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestClassifyScrubsSensitiveMarkersAndHandlesBareOverloaded(t *testing.T) {
	const secret = "SENSITIVE_MARKER_99"
	wrapped := []error{
		fmt.Errorf("%w: %s", service.ErrNotFound, secret),
		fmt.Errorf("%w: %s", session.ErrGone, secret),
		fmt.Errorf("%w: %s", service.ErrInvalid, secret),
		fmt.Errorf("%w: %s", service.ErrConflict, secret),
		fmt.Errorf("%w: %s", service.ErrInputIndexNotReady, secret),
		fmt.Errorf("%w: %s", service.ErrInteractionIndexNotReady, secret),
		fmt.Errorf("%w: %s", policy.ErrCheckUnavailable, secret),
		fmt.Errorf("%w: %s", policy.ErrDenied, secret),
		fmt.Errorf("%w: %s", ErrForbidden, secret),
		fmt.Errorf("%w: %s", artifact.ErrTooLarge, secret),
		fmt.Errorf("%w: %s", service.ErrOverloaded, secret),
		fmt.Errorf("%w: %s", context.DeadlineExceeded, secret),
		errors.New(secret),
	}
	for _, err := range wrapped {
		res := Classify(err)
		if strings.Contains(res.Message, secret) || strings.Contains(res.HTTPCode, secret) || strings.Contains(res.WSCode, secret) || strings.Contains(res.Reason, secret) {
			t.Fatalf("Classify(%v) leaked secret into %+v", err, res)
		}
	}

	// 裸 service.ErrOverloaded 与带 RetryAt 的 *service.OverloadedError 均正确分类。
	bare := Classify(service.ErrOverloaded)
	if bare.HTTPStatus != 503 || bare.HTTPCode != HTTPOverloaded || bare.WSCode != WSUnavailable || bare.HasRetryAt {
		t.Fatalf("bare ErrOverloaded = %+v", bare)
	}
	retryAt := time.Date(2026, 6, 1, 0, 0, 10, 0, time.UTC)
	withRetry := Classify(&service.OverloadedError{RetryAt: retryAt})
	if withRetry.HTTPStatus != 503 || withRetry.HTTPCode != HTTPOverloaded || withRetry.WSCode != WSUnavailable || !withRetry.HasRetryAt || !withRetry.RetryAt.Equal(retryAt) {
		t.Fatalf("OverloadedError = %+v", withRetry)
	}
}
