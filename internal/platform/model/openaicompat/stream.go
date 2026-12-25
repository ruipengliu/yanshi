package openaicompat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func (p *Provider) decodeStream(r io.Reader, modelID string, onDelta func(model.Delta)) (*model.Response, error) {
	out := &model.Response{Model: modelID, Usage: &v2.Usage{}}
	var text, reasoning strings.Builder
	calls := map[int]*model.ToolCall{}
	sigs := map[int]string{}
	sawDone := false
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			sawDone = true
			break
		}
		var c wireChunk
		if err := json.Unmarshal([]byte(data), &c); err != nil {
			return nil, fmt.Errorf("model %s: bad stream chunk: %w", modelID, err)
		}
		if c.Error != nil {
			var err error = &model.ProviderError{Model: modelID, Code: model.ErrorCode([]byte(data))}
			if contextOverflow(c.Error.Message) {
				err = fmt.Errorf("%w: %w", model.ErrContextOverflow, err)
			}
			return nil, err
		}
		if c.Model != "" {
			out.Model = c.Model
		}
		if c.Usage != nil {
			out.Usage = &v2.Usage{InputTokens: c.Usage.PromptTokens, OutputTokens: c.Usage.CompletionTokens}
			if d := c.Usage.PromptTokensDetails; d != nil {
				out.Usage.CachedInputTokens = d.CachedTokens
			}
			if d := c.Usage.CompletionTokensDetails; d != nil {
				out.Usage.ReasoningTokens = d.ReasoningTokens
			}
		}
		for _, ch := range c.Choices {
			if lp := ch.Logprobs; lp != nil {
				for _, pos := range lp.Content {
					top := map[string]float64{}
					for _, t := range pos.TopLogprobs {
						top[t.Token] = t.Logprob
					}
					out.Logprobs = append(out.Logprobs, top)
				}
			}
			if d := ch.Delta.ReasoningContent; d != "" {
				reasoning.WriteString(d)
				if onDelta != nil {
					onDelta(model.Delta{Reasoning: d})
				}
			}
			if d := ch.Delta.Content; d != "" {
				text.WriteString(d)
				if onDelta != nil {
					onDelta(model.Delta{Text: d})
				}
			}
			if ch.FinishReason != "" {
				out.FinishReason = ch.FinishReason
			}
			for i, tc := range ch.Delta.ToolCalls {
				idx := i
				if tc.Index != nil {
					idx = *tc.Index
				} else if tc.ID != "" {
					// 省略 index 时按非空 id 归并，避免并行工具调用在不同 chunk 上都落到 0 号槽位。
					found := -1
					for k, existing := range calls {
						if existing.CallId == tc.ID {
							found = k
							break
						}
					}
					if found >= 0 {
						idx = found
					} else if existing := calls[idx]; existing != nil && existing.CallId != "" && existing.CallId != tc.ID {
						idx = len(calls)
						for calls[idx] != nil {
							idx++
						}
					}
				}
				call := calls[idx]
				if call == nil {
					call = &model.ToolCall{}
					calls[idx] = call
				}
				if tc.ID != "" {
					call.CallId = tc.ID
				}
				if tc.Function.Name != "" {
					call.Capability = tc.Function.Name
				}
				call.ArgumentsJson += tc.Function.Arguments
				if tc.ExtraContent != nil && tc.ExtraContent.Google != nil && tc.ExtraContent.Google.ThoughtSignature != "" {
					sigs[idx] = tc.ExtraContent.Google.ThoughtSignature
				}
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("model %s: read stream: %w", modelID, err)
	}
	if !sawDone && out.FinishReason == "" {
		return nil, fmt.Errorf("model %s: %w: stream ended before completion", modelID, io.ErrUnexpectedEOF)
	}
	if text.Len() > 0 {
		out.Content = model.TextBlocks(text.String())
	}
	out.Reasoning = strings.ToValidUTF8(reasoning.String(), "\uFFFD")
	idxs := make([]int, 0, len(calls))
	for i := range calls {
		idxs = append(idxs, i)
	}
	sort.Ints(idxs)
	for _, i := range idxs {
		c := calls[i]
		if c.ArgumentsJson == "" {
			c.ArgumentsJson = "{}"
		}
		if p != nil && sigs[i] != "" {
			p.thoughtSigs.record(c.CallId, c.Capability, c.ArgumentsJson, sigs[i])
		}
		out.ToolCalls = append(out.ToolCalls, c)
	}
	return out, nil
}

// requestID 返回提供商在响应头中给出的请求 ID（排查时向提供商查询）。
func requestID(resp *http.Response) string {
	for _, h := range []string{"X-Request-Id", "Request-Id", "X-Tc-Requestid"} {
		if v := resp.Header.Get(h); v != "" {
			return model.SafeCode(v)
		}
	}
	return ""
}

// contextOverflow 识别"上下文超长"错误。各供应商没有统一的错误码，只能按文本匹配：
// OpenAI 与 vLLM 使用 context_length_exceeded / "maximum context length"。
// 该兼容端点的具体形式尚未用真实请求确认。
func contextOverflow(body string) bool {
	b := strings.ToLower(body)
	for _, s := range []string{"context_length_exceeded", "maximum context length", "context length", "context window", "too many tokens", "prompt is too long"} {
		if strings.Contains(b, s) {
			return true
		}
	}
	return false
}

// Embed 调用 OpenAI 兼容的 /embeddings 接口。火山方舟的多模态嵌入模型（doubao-embedding-vision-*）
// 只提供 /embeddings/multimodal：一次请求的全部输入合成一个向量，所以每段文本单独请求（multimodalEmbed）。
func (p *Provider) Embed(ctx context.Context, modelID string, texts []string) ([][]float32, error) {
	if strings.Contains(modelID, "embedding-vision") {
		return p.multimodalEmbed(ctx, modelID, texts)
	}
	body, err := json.Marshal(map[string]any{"model": modelID, "input": texts, "encoding_format": "float"})
	if err != nil {
		return nil, err
	}
	resp, err := p.postEmbed(ctx, "/embeddings", modelID, body)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		Data []struct {
			Index     *int      `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("embed %s: %w", modelID, err)
	}
	vecs := make([][]float32, len(texts))
	for pos, d := range out.Data {
		idx := pos
		if d.Index != nil {
			idx = *d.Index
		}
		if idx < 0 || idx >= len(vecs) {
			return nil, fmt.Errorf("embed %s: index %d out of range", modelID, idx)
		}
		vecs[idx] = d.Embedding
	}
	for i, v := range vecs {
		if len(v) == 0 {
			return nil, fmt.Errorf("embed %s: no embedding for input %d", modelID, i)
		}
	}
	return vecs, nil
}

// multimodalEmbedConcurrency 是多模态嵌入的并发请求数：每段文本一次请求，单次召回只嵌入少量文本。
const multimodalEmbedConcurrency = 4

func (p *Provider) multimodalEmbed(ctx context.Context, modelID string, texts []string) ([][]float32, error) {
	vecs := make([][]float32, len(texts))
	errs := make([]error, len(texts))
	sem := make(chan struct{}, multimodalEmbedConcurrency)
	var wg sync.WaitGroup
	for i, text := range texts {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			vecs[i], errs[i] = p.multimodalEmbedOne(ctx, modelID, text)
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return vecs, nil
}

func (p *Provider) multimodalEmbedOne(ctx context.Context, modelID, text string) ([]float32, error) {
	body, err := json.Marshal(map[string]any{"model": modelID, "input": []map[string]string{{"type": "text", "text": text}}})
	if err != nil {
		return nil, err
	}
	resp, err := p.postEmbed(ctx, "/embeddings/multimodal", modelID, body)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		Data struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("embed %s: %w", modelID, err)
	}
	if len(out.Data.Embedding) == 0 {
		return nil, fmt.Errorf("embed %s: no embedding", modelID)
	}
	return out.Data.Embedding, nil
}

// postEmbed 发出嵌入请求；非 200 时返回 ProviderError（不含正文：它可能回显输入）。
func (p *Provider) postEmbed(ctx context.Context, path, modelID string, body []byte) (*http.Response, error) {
	endpoint := p.endpoint(path)
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, p.transportError(err, endpoint)
	}
	hreq.Header.Set("Content-Type", "application/json")
	p.setHeaders(hreq)
	resp, err := p.do(hreq, modelID)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("embed: %w", &model.ProviderError{Model: modelID, Status: resp.StatusCode, Code: model.ErrorCode(b),
			RequestID: requestID(resp), RetryAfter: model.RetryAfter(resp.Header, time.Now())})
	}
	return resp, nil
}
