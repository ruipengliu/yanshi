package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

const (
	// EffectResultMediaType 标识经受控 Session Artifact 保存的效果结果体（v2.EffectResultBody 的 protojson）。
	EffectResultMediaType = "application/vnd.yanshi.effect-result+json"
	// MaxInlineEffectResultBytes 是 DecideRequest.effect_results 单条内联结果的体积上限。
	MaxInlineEffectResultBytes = 32 << 10
	// MaxTotalInlineEffectResultBytes 是单次 DecideRequest 内联效果结果的总体积上限。
	MaxTotalInlineEffectResultBytes = 128 << 10
)

type artifactReader interface {
	Open(ctx context.Context, sessionID, id string) (*artifact.Meta, io.ReadCloser, error)
}

type artifactWriter interface {
	PutImmutable(ctx context.Context, sessionID, name, mimeType string, data []byte) (*artifact.Meta, error)
	DeleteSession(ctx context.Context, sessionID string) error
}

// StoreEffectResultArtifact 将能力、端侧节点或子执行的完整结果体写入 Session 作用域的不可变工件，
// 绝不将结果正文内联进不可变事件日志；写入前后复查删除墓碑。
func (s *Service) StoreEffectResultArtifact(ctx context.Context, sid, effectID string, deliveryNo int64, body *v2.EffectResultBody) (ref, sha256Hex, mediaType string, err error) {
	if s == nil {
		return "", "", "", ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return "", "", "", err
	}
	writer, ok := s.Artifacts.(artifactWriter)
	if !ok || body == nil {
		return "", "", "", nil
	}
	raw, err := protojson.Marshal(body)
	if err != nil {
		return "", "", "", err
	}
	if deliveryNo <= 0 {
		deliveryNo = 1
	}
	// protojson 在不同进程中可插入不同空白，重放前先消除这一差异。
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return "", "", "", err
	}
	meta, err := writer.PutImmutable(ctx, sid, fmt.Sprintf("effect-%s-%d.json", effectID, deliveryNo), EffectResultMediaType, compact.Bytes())
	if err != nil {
		return "", "", "", err
	}
	post := context.WithoutCancel(ctx)
	if delErr := s.checkExecutionDeletion(post, sid); delErr != nil {
		if errors.Is(delErr, session.ErrGone) {
			_ = writer.DeleteSession(post, sid)
		}
		return "", "", "", delErr
	}
	return artifact.URI(meta.ID), meta.SHA256, EffectResultMediaType, nil
}

func (s *Service) populateEffectResultViews(ctx context.Context, st *session.State, facts []*v2.Event) ([]*v2.EffectResultView, error) {
	if s == nil || st == nil || st.Created == nil || len(facts) == 0 {
		return nil, nil
	}
	bl, eu := st.Created.GetBusinessLine(), st.Created.GetEndUser()
	var views []*v2.EffectResultView
	var usedBytes int64
	for _, fact := range facts {
		ev := fact.GetEffectEvidenceRecorded()
		if ev == nil || ev.GetEvidenceRef() == "" || ev.GetEvidenceMediaType() != EffectResultMediaType {
			continue
		}
		view := &v2.EffectResultView{
			EffectId:          ev.GetEffectId(),
			EvidenceRef:       ev.GetEvidenceRef(),
			EvidenceSha256:    ev.GetEvidenceSha256(),
			EvidenceMediaType: ev.GetEvidenceMediaType(),
		}
		id, ok := artifact.ParseURI(view.EvidenceRef)
		reader, canRead := s.Artifacts.(artifactReader)
		if !ok || !canRead {
			view.InlineOmitted = true
			views = append(views, view)
			continue
		}
		if err := summary.CheckSources(ctx, s.RevocationChecker, bl, eu, []summary.SourceVersion{{Kind: "artifact", ID: id}}); err != nil {
			if errors.Is(err, summary.ErrRevoked) {
				view.InlineOmitted = true
				views = append(views, view)
				continue
			}
			return nil, err
		}
		meta, err := s.executionArtifact(ctx, st.SessionID, view.EvidenceRef)
		if err != nil {
			if errors.Is(err, artifact.ErrNotFound) || errors.Is(err, ErrInvalid) {
				view.InlineOmitted = true
				views = append(views, view)
				continue
			}
			return nil, err
		}
		if (view.EvidenceSha256 != "" && meta.SHA256 != view.EvidenceSha256) ||
			meta.Size > MaxInlineEffectResultBytes ||
			usedBytes+meta.Size > MaxTotalInlineEffectResultBytes {
			view.InlineOmitted = true
			views = append(views, view)
			continue
		}
		_, rc, err := reader.Open(ctx, st.SessionID, id)
		if err != nil {
			if errors.Is(err, artifact.ErrNotFound) {
				view.InlineOmitted = true
				views = append(views, view)
				continue
			}
			return nil, err
		}
		raw, readErr := io.ReadAll(io.LimitReader(rc, MaxInlineEffectResultBytes+1))
		_ = rc.Close()
		if readErr != nil || int64(len(raw)) > MaxInlineEffectResultBytes || usedBytes+int64(len(raw)) > MaxTotalInlineEffectResultBytes {
			view.InlineOmitted = true
			views = append(views, view)
			continue
		}
		sum := sha256.Sum256(raw)
		if view.EvidenceSha256 != "" && hex.EncodeToString(sum[:]) != view.EvidenceSha256 {
			view.InlineOmitted = true
			views = append(views, view)
			continue
		}
		body := &v2.EffectResultBody{}
		if protojson.Unmarshal(raw, body) != nil {
			view.InlineOmitted = true
			views = append(views, view)
			continue
		}
		usedBytes += int64(len(raw))
		view.InlineBody = body
		views = append(views, view)
	}
	return views, nil
}
