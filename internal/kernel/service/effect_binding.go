package service

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type disclosureBinding struct {
	Exit                 policy.ExitKind
	Kind                 v1.EffectKind
	Taint                policy.TaintContext
	ArtifactRefs         []string
	RequiresApproval     bool
	ApprovalParams       []string `json:",omitempty"`
	CanonicalizerVersion string   `json:",omitempty"`
	PolicyVersion        string   `json:",omitempty"`
	Operation            string   `json:",omitempty"`
	ReceiverID           string   `json:",omitempty"`
	SessionSeq           uint64
}

// disclosureRecord 是效果随提案保存的授权证据。摘要检测误配和内容损坏，
// 不能替代可信日志或派发前的权限复查。字段语义改变时必须递增版本。
type disclosureRecord struct {
	Version     int
	InputPrefix bool
	Binding     disclosureBinding
	SHA256      string
}

const disclosureVersion = 1

func (r *disclosureRecord) digest(st *session.State, id string, inputs []string) (string, error) {
	raw, err := json.Marshal(struct {
		SessionID, BusinessLine, EndUser, EffectID string
		InputIDs                                   []string
		Binding                                    disclosureBinding
	}{st.SessionID, st.Created.GetBusinessLine(), st.Created.GetEndUser(), id, inputs, r.Binding})
	if err != nil {
		return "", err
	}
	return sha256Hex(raw), nil
}

// 对不可变日志前缀只保存引用。显式业务线、代次和版本引用始终原样保存。
// 只有完整绑定了该前缀中的所有普通输入，才允许写入缩减后的证据。
func (r *disclosureRecord) bindInputs(st *session.State) ([]string, error) {
	const minInputs = 4
	sources := r.Binding.Taint.Sources
	if len(sources) < minInputs {
		return nil, nil
	}
	ids := st.InputSourcesThrough(r.Binding.SessionSeq)
	if len(ids) < minInputs {
		return nil, nil
	}
	history := make(map[string]bool, len(ids))
	for _, input := range ids {
		history[input] = false
	}
	var kept []policy.SourceRef
	for _, src := range sources {
		if _, ok := history[src.ID]; ok && src == (policy.SourceRef{Kind: "input", ID: src.ID}) {
			history[src.ID] = true
			continue
		}
		kept = append(kept, src)
	}
	for _, included := range history {
		if !included {
			return nil, policy.ErrDenied
		}
	}
	r.InputPrefix = true
	r.Binding.Taint.Sources = kept
	return ids, nil
}

func encodeDisclosure(st *session.State, id string, b disclosureBinding) ([]byte, error) {
	if id == "" || st.Created == nil || b.SessionSeq == 0 || b.SessionSeq != st.Seq {
		return nil, policy.ErrDenied
	}
	record := disclosureRecord{Version: disclosureVersion, Binding: b}
	prefix, err := record.bindInputs(st)
	if err != nil {
		return nil, err
	}
	record.SHA256, err = record.digest(st, id, prefix)
	if err != nil {
		return nil, err
	}
	return json.Marshal(record)
}

func effectDisclosure(ctx context.Context, store *session.Store, st *session.State, id string) (*disclosureBinding, error) {
	data, err := st.EffectDisclosure(ctx, store.History(), id)
	if err != nil {
		return nil, err
	}
	return decodeDisclosure(st, id, data)
}

func effectDisclosureInTx(ctx context.Context, store *session.Store, view storage.SessionView, st *session.State, id string) (*disclosureBinding, error) {
	data, err := st.EffectDisclosure(ctx, viewLogAdapter{store: store, view: view}, id)
	if err != nil {
		return nil, err
	}
	return decodeDisclosure(st, id, data)
}

type viewLogAdapter struct {
	store *session.Store
	view  storage.SessionView
}

func (a viewLogAdapter) Append(context.Context, storage.Scope, uint64, []storage.OutboxEnvelope, ...*v1.Event) (uint64, error) {
	return 0, storage.ErrInvalid
}

func (a viewLogAdapter) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	return a.store.ReadHistoryPageInTx(ctx, sid, a.view, after, limit)
}

func (a viewLogAdapter) Wait(context.Context, string, uint64) (uint64, error) {
	return 0, storage.ErrInvalid
}

func (a viewLogAdapter) Delete(context.Context, string) error {
	return storage.ErrInvalid
}

// 缺失、版本未知或不能按原归属重建的证据不能用于审批、派发或重试。
func decodeDisclosure(st *session.State, id string, data []byte) (*disclosureBinding, error) {
	var record disclosureRecord
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&record) != nil || record.Version != disclosureVersion || id == "" || st.Created == nil {
		return nil, policy.ErrDenied
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, policy.ErrDenied
	}
	b := &record.Binding
	if b.SessionSeq == 0 || b.SessionSeq > st.Seq {
		return nil, policy.ErrDenied
	}
	var ids []string
	if record.InputPrefix {
		ids = st.InputSourcesThrough(b.SessionSeq)
		if len(ids) == 0 {
			return nil, policy.ErrDenied
		}
	}
	digest, err := record.digest(st, id, ids)
	if err != nil || record.SHA256 != digest {
		return nil, policy.ErrDenied
	}
	if record.InputPrefix {
		b.Taint.Sources = slices.Grow(b.Taint.Sources, len(ids))
		for _, input := range ids {
			b.Taint.Sources = append(b.Taint.Sources, policy.SourceRef{Kind: "input", ID: input})
		}
	}
	return b, nil
}
