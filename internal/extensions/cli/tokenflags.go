package cli

import (
	"context"
	"flag"
	"os"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// TokenFlags 为 chat 与 node 提供令牌：-token 使用固定令牌；-key 用业务线私钥自行签发，
// 即在开发时扮演业务线服务端（docs/guides/api.md）。都不给时不带令牌（serve -auth none）。
type TokenFlags struct {
	token, key, audience *string
	ttl                  *time.Duration
}

func AddTokenFlags(fs *flag.FlagSet) *TokenFlags {
	return &TokenFlags{
		token:    fs.String("token", os.Getenv("YANSHI_TOKEN"), "访问令牌（也可用环境变量 YANSHI_TOKEN）"),
		key:      fs.String("key", os.Getenv("YANSHI_KEY"), "业务线私钥文件（yanshi keygen 生成）；给出时自行签发令牌，业务线取自密钥"),
		audience: fs.String("audience", "yanshi", "令牌的 aud，须与 serve -auth-audience 一致"),
		ttl:      fs.Duration("token-ttl", time.Hour, "自行签发的令牌有效期"),
	}
}

// Source 返回令牌来源与生效的业务线（-key 时取自密钥，否则为 businessLine）。
func (f *TokenFlags) Source(businessLine, endUser string) (nodesdk.TokenSource, string, error) {
	switch {
	case *f.key != "":
		k, err := auth.LoadSigningKey(*f.key)
		if err != nil {
			return nil, "", err
		}
		return Signer(k, *f.audience, endUser, *f.ttl), k.BusinessLine, nil
	case *f.token != "":
		t := *f.token
		return func(context.Context) (string, error) { return t, nil }, businessLine, nil
	}
	return nil, businessLine, nil
}

// Signer 缓存签发的令牌，在到期前一分钟重新签发。
func Signer(k *auth.SigningKey, audience, endUser string, ttl time.Duration) nodesdk.TokenSource {
	var mu sync.Mutex
	var token string
	var exp time.Time
	return func(context.Context) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if now := time.Now(); token == "" || now.After(exp.Add(-time.Minute)) {
			t, err := k.Sign(audience, endUser, ttl, now)
			if err != nil {
				return "", err
			}
			token, exp = t, now.Add(ttl)
		}
		return token, nil
	}
}
