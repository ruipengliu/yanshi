package memory

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/jcs"
	"yanshi/internal/lifecycle"
	"yanshi/internal/policy"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/session"
)

// SourceWrite 是待核验的命令，调用方分别从模型记录和已接受的最终命令取参数。
type SourceWrite struct {
	RunID, CommandID, Destination, Resource string
	Capability                              *v1.CapabilityVersion
	ConsumedSeq                             uint64
	Binding                                 *v1.SourceBinding
	ModelParams, Params                     []byte
	Digest                                  string
}

// SourceWriteVerifier 是调用入口使用的回读校验接口。
type SourceWriteVerifier interface {
	VerifySourceWrite(context.Context, *session.Store, *session.State, SourceWrite) (policy.TaintContext, string, error)
}

// SourceVerifier 只核验来源绑定。装配层注册命令分类，验证器负责保留其标签。
type SourceVerifier struct {
	Classify func(Category, string) ([]string, bool)
}

// VerifySourceWrite 回读原始事件并核对实际命令。返回的污点交给披露裁决核对权威撤回与许可。
func (v SourceVerifier) VerifySourceWrite(ctx context.Context, store *session.Store, st *session.State, w SourceWrite) (policy.TaintContext, string, error) {
	var empty policy.TaintContext
	b := w.Binding
	if v.Classify == nil || store == nil || store.Log == nil || st == nil || st.Created == nil || st.Closed != nil || st.SupersededRuns[w.RunID] ||
		w.RunID == "" || w.CommandID == "" || w.Destination != "memory" ||
		w.Capability.GetCapabilityId() != capname.MemorySaveCapability || w.Capability.GetCapabilityVersion() == "" ||
		b.GetRuleVersion() != decisionstep.SourceRuleVersion || len(b.ProtoReflect().GetUnknown()) != 0 ||
		b.GetEventSeq() == 0 || b.GetEventSeq() > w.ConsumedSeq || w.ConsumedSeq > st.Seq {
		return empty, "", policy.ErrDenied
	}
	model, modelOK := decisionstep.ParseSourceWriteParams(w.ModelParams)
	params, paramsOK := decisionstep.ParseSourceWriteParams(w.Params)
	if !modelOK || !paramsOK || model.Category != params.Category {
		return empty, "", policy.ErrDenied
	}
	if store.Deletions != nil {
		if deleted, err := lifecycle.Deleted(ctx, store.Deletions, st.SessionID); err != nil || deleted {
			return empty, "", policy.ErrDenied
		}
	}
	events, err := store.Log.Read(ctx, st.SessionID, b.GetEventSeq()-1, 1)
	if err != nil {
		return empty, "", err
	}
	if len(events) != 1 || events[0].GetSeq() != b.GetEventSeq() || events[0].GetSessionId() != st.SessionID {
		return empty, "", policy.ErrDenied
	}
	e := events[0]
	env := e.GetEnvelope()
	bl, eu := st.Created.GetBusinessLine(), st.Created.GetEndUser()
	if (env.GetBusinessLine() != "" && env.GetBusinessLine() != bl) || (env.GetEndUser() != "" && env.GetEndUser() != eu) {
		return empty, "", policy.ErrDenied
	}
	delegated := ""
	if parent := st.Created.GetParent(); parent != nil {
		delegated = session.DelegatedInputID(parent.GetCallId())
	}
	texts, inputID := decisionstep.DirectSourceText(e, w.RunID, delegated)
	if !slices.ContainsFunc(texts, func(source decisionstep.SourceText) bool {
		return source.Selector == b.GetSelector() && source.Text == params.Content &&
			fmt.Sprintf("%x", sha256.Sum256([]byte(source.Text))) == b.GetSourceSha256()
	}) {
		return empty, "", policy.ErrDenied
	}
	paramsSHA, err := jcs.ParamsSHA256(w.Params)
	if err != nil {
		return empty, "", policy.ErrDenied
	}
	digest := sourceWriteDigest(st, w, paramsSHA)
	if w.Digest != "" && digest != w.Digest {
		return empty, "", policy.ErrDenied
	}

	bounds := st.CreatedDisclosureBounds()
	if _, known := v1.Provenance_name[int32(st.CreatedEnvelope.GetProvenance())]; !known {
		return empty, "", policy.ErrDenied
	}
	source := session.TaintFromEnvelope(env)
	if source.Untrusted() {
		return empty, "", policy.ErrDenied
	}
	if inputID == "" {
		inputID = fmt.Sprintf("%s:%d", st.SessionID, e.GetSeq())
	}
	source.Sources = append(source.Sources, policy.SourceRef{Kind: "input", ID: inputID})
	labels, known := v.Classify(Category(params.Category), params.Content)
	if !known {
		return empty, "", policy.ErrDenied
	}
	return policy.Merge(policy.Merge(bounds, source), policy.DeclareConsentLabels(labels, bl)), digest, nil
}

func sourceWriteDigest(st *session.State, w SourceWrite, paramsSHA string) string {
	// 定长数组固定字段次序，也避免对带分隔符的标识产生歧义。
	raw, _ := json.Marshal([]any{st.SessionID, st.Created.GetBusinessLine(), st.Created.GetEndUser(),
		w.RunID, w.CommandID, w.Destination, w.Resource, w.Capability.GetCapabilityId(), w.Capability.GetCapabilityVersion(),
		w.ConsumedSeq, w.Binding.GetEventSeq(), w.Binding.GetSelector(), w.Binding.GetSourceSha256(),
		w.Binding.GetRuleVersion(), paramsSHA})
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

type sourceWriteKey struct{}
type sourceWritePrecheckKey struct{}
type sourceWriteCheck func(context.Context, WriteRequest) (policy.DisclosureRequest, error)

// WithSourceWritePrecheck 让预检按整块原文校验，不为实际写入提供授权。
func WithSourceWritePrecheck(ctx context.Context) context.Context {
	return context.WithValue(ctx, sourceWritePrecheckKey{}, true)
}

// WithSourceWriteCheck 传递内核对已开始调用的实时核验，避免 Memory 仅凭执行前的一次判定写入。
func WithSourceWriteCheck(ctx context.Context, check func(context.Context, WriteRequest) (policy.DisclosureRequest, error)) context.Context {
	return context.WithValue(ctx, sourceWriteKey{}, sourceWriteCheck(check))
}

func BoundSourceWrite(ctx context.Context) bool {
	_, bound := ctx.Value(sourceWriteKey{}).(sourceWriteCheck)
	return bound
}

func WholeSourceWrite(ctx context.Context) bool {
	whole, _ := ctx.Value(sourceWritePrecheckKey{}).(bool)
	return whole || BoundSourceWrite(ctx)
}
