package httpapi

import (
	"errors"
	"fmt"
	"io"
	"net/http"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

const maxInteractionResponseHTTPBytes = 128 << 10

// respondInteraction 处理原生 EFFECT_KIND_INTERACTION 的端侧或服务侧响应提交，
// 严格从认证主体推导 responder 与 provenance，并在写任何工件或日志之前执行输入内容安全审核。
func (s *Server) respondInteraction(w http.ResponseWriter, r *http.Request) {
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
	var req v1.RespondInteractionRequest
	if err := decodeObject(body, &req); err != nil {
		s.fail(w, err)
		return
	}

	result, err := s.Service.SubmitInteractionResponse(owned(r), r.PathValue("id"), principal(r), service.InteractionSubmission{
		InteractionID: r.PathValue("interaction_id"), Version: req.Version, ResponseID: req.ResponseId, Inline: req.Response,
		ResponseRef: req.ResponseRef, ResponseSHA256: req.ResponseSha256, DataLabels: req.DataLabels,
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
