package node

import (
	"context"
	"errors"
	"strings"
)

// TokenSource returns a currently valid bearer token. Implementations should cache tokens and refresh before expiry.
type TokenSource func(ctx context.Context) (string, error)

func tokenOf(ctx context.Context, src TokenSource, fixed string) (string, error) {
	if src == nil {
		return fixed, nil
	}
	token, err := src(ctx)
	if err == nil && strings.TrimSpace(token) == "" {
		return "", errors.New("empty node token")
	}
	return token, err
}
