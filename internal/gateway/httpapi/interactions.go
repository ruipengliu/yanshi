package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

const (
	maxInteractionResponseHTTPBytes   = 128 << 10
	maxInteractionResponseInlineBytes = 64 << 10
)

type interactionResponseRequest struct {
	Version        uint64          `json:"version"`
	ResponseID     string          `json:"response_id"`
	Response       json.RawMessage `json:"response,omitempty"`
	ResponseRef    string          `json:"response_ref,omitempty"`
	ResponseSHA256 string          `json:"response_sha256,omitempty"`
	DataLabels     []string        `json:"data_labels,omitempty"`
}

// respondInteraction 处理原生 EFFECT_KIND_INTERACTION 的端侧或服务侧响应提交，
// 严格从认证主体推导 responder 与 provenance，并在写任何工件或日志之前执行输入内容安全审核。
func (s *Server) respondInteraction(w http.ResponseWriter, r *http.Request) {
	if s.Service == nil || s.Service.Effects == nil {
		s.fail(w, service.ErrExecutionConfiguration)
		return
	}
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxInteractionResponseHTTPBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.fail(w, artifact.ErrTooLarge)
			return
		}
		s.fail(w, fmt.Errorf("%w: %w", service.ErrInvalid, err))
		return
	}
	var req interactionResponseRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		s.fail(w, fmt.Errorf("%w: %w", service.ErrInvalid, err))
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		s.fail(w, fmt.Errorf("%w: trailing request body", service.ErrInvalid))
		return
	}

	interactionID := r.PathValue("interaction_id")
	if interactionID == "" || req.Version == 0 || req.ResponseID == "" {
		s.fail(w, fmt.Errorf("%w: interaction_id, version and response_id are required", service.ErrInvalid))
		return
	}
	inlineRaw := bytes.TrimSpace(req.Response)
	hasInline := len(inlineRaw) > 0
	hasRef := req.ResponseRef != "" || req.ResponseSHA256 != ""
	if hasInline == hasRef {
		s.fail(w, fmt.Errorf("%w: provide either response or response_ref+response_sha256", service.ErrInvalid))
		return
	}
	if hasInline {
		if len(inlineRaw) > maxInteractionResponseInlineBytes {
			s.fail(w, artifact.ErrTooLarge)
			return
		}
		if !json.Valid(inlineRaw) {
			s.fail(w, fmt.Errorf("%w: invalid response json", service.ErrInvalid))
			return
		}
	} else if req.ResponseRef == "" || req.ResponseSHA256 == "" {
		s.fail(w, fmt.Errorf("%w: response_ref and response_sha256 must both be set", service.ErrInvalid))
		return
	}

	p := principal(r)
	var responder string
	var provenance v2.Provenance
	if !p.Service() && (!p.Unrestricted || p.EndUser != "") {
		responder = p.EndUser
		provenance = v2.Provenance_PROVENANCE_USER_DIRECT
	} else {
		var row effect.Effect
		var err error
		if strings.ContainsRune(interactionID, 0) {
			err = effect.ErrNotFound
		} else {
			row, err = s.Service.Effects.Get(r.Context(), effect.Key{SessionID: st.SessionID, EffectID: interactionID})
		}
		if err != nil {
			if errors.Is(err, effect.ErrNotFound) {
				if p.Unrestricted && p.EndUser == "" {
					responder = st.Created.GetEndUser()
					provenance = v2.Provenance_PROVENANCE_USER_DIRECT
				} else {
					s.fail(w, fmt.Errorf("%w: interaction %s", service.ErrNotFound, interactionID))
					return
				}
			} else {
				s.fail(w, err)
				return
			}
		} else {
			responder = row.Recipient
			provenance = v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
		}
	}

	blocks, err := s.interactionModerationBlocks(r, st, hasInline, inlineRaw, req.ResponseRef)
	if err != nil {
		s.fail(w, err)
		return
	}
	if len(blocks) > 0 {
		if err := s.Service.ModerateInteractionBlocks(r.Context(), st, blocks); err != nil {
			s.fail(w, err)
			return
		}
	}

	ref := req.ResponseRef
	shaHex := req.ResponseSHA256
	if hasInline {
		sum := sha256.Sum256(inlineRaw)
		shaHex = hex.EncodeToString(sum[:])
		if existing, found, findErr := s.Service.FindInteractionResponse(r.Context(), st.SessionID, interactionID, req.ResponseID, shaHex); findErr != nil {
			s.fail(w, findErr)
			return
		} else if found {
			ref = existing.ResponseRef
		} else if s.Artifacts != nil {
			meta, putErr := s.Artifacts.Put(r.Context(), st.SessionID,
				fmt.Sprintf("interaction-%s-%s.json", interactionID, req.ResponseID), "application/json", bytes.NewReader(inlineRaw))
			if putErr != nil {
				s.fail(w, putErr)
				return
			}
			ref = artifact.URI(meta.ID)
			shaHex = meta.SHA256
		}
	}

	if err := s.Service.RespondInteraction(owned(r), st.SessionID, service.InteractionResponse{
		EffectID:       interactionID,
		InteractionID:  interactionID,
		ResponseID:     req.ResponseID,
		Responder:      responder,
		ResponseSHA256: shaHex,
		ResponseRef:    ref,
		Version:        req.Version,
		Provenance:     provenance,
		DataLabels:     req.DataLabels,
	}); err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"interaction_id":  interactionID,
		"response_id":     req.ResponseID,
		"response_sha256": shaHex,
		"response_ref":    ref,
	})
}

func (s *Server) interactionModerationBlocks(r *http.Request, st *session.State, hasInline bool, inlineRaw []byte, ref string) ([]*v2.ContentBlock, error) {
	if hasInline {
		var root any
		dec := json.NewDecoder(bytes.NewReader(inlineRaw))
		dec.UseNumber()
		if err := dec.Decode(&root); err != nil {
			return nil, fmt.Errorf("%w: invalid response json", service.ErrInvalid)
		}
		var texts []string
		collectInteractionStrings(root, &texts)
		if len(texts) == 0 {
			return nil, nil
		}
		return []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: strings.Join(texts, "\n")}}}}, nil
	}
	if s.Artifacts == nil {
		return nil, nil
	}
	id, ok := artifact.ParseURI(ref)
	if !ok {
		return nil, fmt.Errorf("%w: invalid response_ref", service.ErrInvalid)
	}
	meta, rc, err := s.Artifacts.Open(r.Context(), st.SessionID, id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	switch {
	case strings.HasPrefix(meta.MimeType, "image/"), strings.HasPrefix(meta.MimeType, "audio/"):
		if meta.Size < 0 {
			return nil, fmt.Errorf("%w: invalid artifact size", service.ErrInvalid)
		}
		return []*v2.ContentBlock{{Kind: &v2.ContentBlock_Media{Media: &v2.Media{
			Uri: ref, Name: meta.Name, MimeType: meta.MimeType, Size: uint64(meta.Size),
		}}}}, nil
	case meta.MimeType == "application/json" && meta.Size <= maxInteractionResponseInlineBytes:
		data, err := io.ReadAll(io.LimitReader(rc, maxInteractionResponseInlineBytes+1))
		if err != nil || int64(len(data)) > maxInteractionResponseInlineBytes {
			return nil, artifact.ErrTooLarge
		}
		var root any
		if json.Unmarshal(data, &root) == nil {
			var texts []string
			collectInteractionStrings(root, &texts)
			if len(texts) > 0 {
				return []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: strings.Join(texts, "\n")}}}}, nil
			}
		}
	case strings.HasPrefix(meta.MimeType, "text/") && meta.Size <= maxInteractionResponseInlineBytes:
		data, err := io.ReadAll(io.LimitReader(rc, maxInteractionResponseInlineBytes+1))
		if err != nil || int64(len(data)) > maxInteractionResponseInlineBytes {
			return nil, artifact.ErrTooLarge
		}
		if len(bytes.TrimSpace(data)) > 0 {
			return []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: string(data)}}}}, nil
		}
	}
	return nil, nil
}

func collectInteractionStrings(v any, out *[]string) {
	switch x := v.(type) {
	case string:
		if strings.TrimSpace(x) != "" {
			*out = append(*out, x)
		}
	case []any:
		for _, item := range x {
			collectInteractionStrings(item, out)
		}
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			collectInteractionStrings(x[k], out)
		}
	}
}
