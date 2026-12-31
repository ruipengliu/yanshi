package ids

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// Session 每次只消耗一个 ID，保留模拟测试中生成器的调用轨迹。
func (g Generator) Session(endUser string) (string, error) {
	return SessionID(g(), endUser)
}

// SessionID 生成 v1 格式会话 ID（ses_v1_<token>）。
func SessionID(token, endUser string) (string, error) {
	if !validToken(token) || endUser == "" {
		return "", fmt.Errorf("ids: session needs a token and EndUser")
	}
	return "ses_v1_" + token, nil
}

// ValidSessionID 校验 v1 格式的 SessionID（ses_v1_<token>）。
func ValidSessionID(id string) bool {
	tok, ok := strings.CutPrefix(id, "ses_v1_")
	return ok && validToken(tok)
}

// KeyedSessionID 用密钥派生 Session ID，避免从公开的 ID 验证猜测的幂等键。
func KeyedSessionID(secret []byte, businessLine, endUser, key string) (string, error) {
	if len(secret) == 0 {
		return "", fmt.Errorf("ids: session key secret is required")
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte("yanshi.session-key.v1\x00" + businessLine + "\x00" + endUser + "\x00" + key))
	return SessionID(hex.EncodeToString(mac.Sum(nil)[:16]), endUser)
}

func (g Generator) ForSession(prefix, sessionID string) (string, error) {
	return WithSession(prefix, g(), sessionID)
}

// WithSession 生成与指定会话关联的对象 ID。
func WithSession(prefix, token, sessionID string) (string, error) {
	if !ValidSessionID(sessionID) || !validPrefix(prefix) || prefix == "ses" || !validToken(token) {
		return "", fmt.Errorf("ids: invalid object prefix, token or session")
	}
	return prefix + "_v1_" + token, nil
}

func (g Generator) ForEndUser(prefix, endUser string) (string, error) {
	return WithEndUser(prefix, g(), endUser)
}

// WithEndUser 生成与 EndUser 关联的对象 ID。
func WithEndUser(prefix, token, endUser string) (string, error) {
	if !validPrefix(prefix) || prefix == "ses" || !validToken(token) || endUser == "" {
		return "", fmt.Errorf("ids: invalid object prefix, token or EndUser")
	}
	return prefix + "_v1_" + token, nil
}

func validPrefix(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < 'a' || c > 'z' {
			return false
		}
	}
	return true
}

func validToken(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}
