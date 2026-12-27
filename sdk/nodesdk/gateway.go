package nodesdk

import (
	"context"
	"errors"
	"net/url"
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

// APIBaseFromGateway derives the HTTP(S) API base URL from a gateway WebSocket URL (e.g. ws://host/v2/connect).
func APIBaseFromGateway(gateway string) (string, error) {
	u, err := url.Parse(gateway)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	case "http", "https":
	default:
		return "", errors.New("invalid gateway scheme")
	}
	if u.Host == "" || u.User != nil {
		return "", errors.New("invalid gateway authority")
	}
	u.Path, u.RawPath, u.RawQuery, u.Fragment, u.RawFragment = "", "", "", "", ""
	u.ForceQuery = false
	return strings.TrimRight(u.String(), "/"), nil
}
