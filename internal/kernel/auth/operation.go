package auth

import "context"

// VerifierUnwrapper 允许热替换校验器包装层向 OperationPrincipal 暴露当前生效的底层校验器。
type VerifierUnwrapper interface {
	UnwrapVerifier() Verifier
}

// OperationPrincipal 只接受当前入口校验器确认的身份。服务令牌的 scope 和签发
// 业务线、部署 audience 已经由入口 Verifier 校验，调用方无法用自报 Principal 替换它。
func OperationPrincipal(ctx context.Context, verifier Verifier) (Principal, bool) {
	p, ok := FromContext(ctx)
	if !ok {
		return Principal{}, false
	}
	for {
		u, wrapped := verifier.(VerifierUnwrapper)
		if !wrapped || u == nil {
			break
		}
		verifier = u.UnwrapVerifier()
	}
	switch v := verifier.(type) {
	case *JWT:
		if v != nil && p.verified != nil && p.verified.issuer == v &&
			p.BusinessLine == p.verified.businessLine && p.EndUser == p.verified.endUser &&
			p.Expires.Equal(p.verified.expires) && p.claims == p.verified.claims && !p.Unrestricted {
			return p, true
		}
	case *ExternalVerifier:
		if v != nil && p.verified != nil && p.verified.issuer == v &&
			p.BusinessLine == p.verified.businessLine && p.EndUser == p.verified.endUser &&
			p.Expires.Equal(p.verified.expires) && p.claims == p.verified.claims && !p.Unrestricted {
			return p, true
		}
	case Insecure:
		if p.Unrestricted && p.verified != nil && p.verified.issuer == nil {
			return p, true
		}
	}
	return Principal{}, false
}

// ClaimOperation 对一次完成入口鉴权的请求只授权一次句柄签发。
func (p Principal) ClaimOperation() bool {
	return p.verified != nil && p.verified.operationIssued.CompareAndSwap(false, true)
}
