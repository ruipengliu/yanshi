package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// ModelGatewayClient calls Yanshi v2's managed /v2/model/chat/completions endpoint using a short-lived step_token.
type ModelGatewayClient struct {
	// GatewayURL is the base URL of the Yanshi gateway (for example, "https://gateway.example.com").
	GatewayURL string
	// HTTP is the HTTP client used for requests. When nil, http.DefaultClient is used.
	HTTP *http.Client
}

// ModelCallOptions configures per-call headers sent to /v2/model/chat/completions.
type ModelCallOptions struct {
	// Traceparent propagates a W3C traceparent header so gateway spans link to the caller's trace.
	Traceparent string
	// StreamGeneration sets X-Yanshi-Stream-Generation when the caller manages stream cancellation epochs.
	StreamGeneration uint64
}

// ChatMessage represents a single OpenAI-compatible chat message sent to /v2/model/chat/completions.
type ChatMessage struct {
	Role       string         `json:"role"`
	Content    any            `json:"content,omitempty"`
	ToolCalls  []ChatToolCall `json:"tool_calls,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
}

// ChatToolCall represents a function tool call emitted by an assistant message.
type ChatToolCall struct {
	Index    *int             `json:"index,omitempty"`
	ID       string           `json:"id,omitempty"`
	Type     string           `json:"type,omitempty"`
	Function ChatToolFunction `json:"function"`
}

// ChatToolFunction identifies the called function name and JSON arguments.
type ChatToolFunction struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

// ChatTool declares a function tool available to the model.
type ChatTool struct {
	Type     string             `json:"type"`
	Function ChatToolDefinition `json:"function"`
}

// ChatToolDefinition describes a named function tool and its JSON Schema parameters.
type ChatToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// ChatStreamOptions configures optional streaming behavior such as usage reporting.
type ChatStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// ChatCompletionRequest is an OpenAI-compatible chat completion request accepted by /v2/model/chat/completions.
type ChatCompletionRequest struct {
	Model               string             `json:"model"`
	Messages            []ChatMessage      `json:"messages"`
	Tools               []ChatTool         `json:"tools,omitempty"`
	Stream              bool               `json:"stream,omitempty"`
	StreamOptions       *ChatStreamOptions `json:"stream_options,omitempty"`
	MaxTokens           int                `json:"max_tokens,omitempty"`
	MaxCompletionTokens int                `json:"max_completion_tokens,omitempty"`
	Temperature         *float64           `json:"temperature,omitempty"`
	TopP                *float64           `json:"top_p,omitempty"`
	Stop                []string           `json:"stop,omitempty"`
	ToolChoice          json.RawMessage    `json:"tool_choice,omitempty"`
	ResponseFormat      json.RawMessage    `json:"response_format,omitempty"`
	Seed                *int64             `json:"seed,omitempty"`
}

// ChatCompletionUsage reports token accounting returned by the model gateway.
type ChatCompletionUsage struct {
	PromptTokens     uint64 `json:"prompt_tokens"`
	CompletionTokens uint64 `json:"completion_tokens"`
	TotalTokens      uint64 `json:"total_tokens"`
}

// ChatCompletionMessage is a response message or streaming delta from the model gateway.
type ChatCompletionMessage struct {
	Role             string         `json:"role,omitempty"`
	Content          *string        `json:"content,omitempty"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
	ToolCalls        []ChatToolCall `json:"tool_calls,omitempty"`
}

// ChatCompletionChoice is a single completion choice in a unary or streaming response.
type ChatCompletionChoice struct {
	Index        int                    `json:"index"`
	Message      *ChatCompletionMessage `json:"message,omitempty"`
	Delta        *ChatCompletionMessage `json:"delta,omitempty"`
	FinishReason *string                `json:"finish_reason"`
}

// ChatCompletionResponse is the decoded JSON response of a unary chat completion call.
type ChatCompletionResponse struct {
	ID      string                 `json:"id"`
	Object  string                 `json:"object"`
	Created int64                  `json:"created"`
	Model   string                 `json:"model"`
	Choices []ChatCompletionChoice `json:"choices"`
	Usage   *ChatCompletionUsage   `json:"usage,omitempty"`
}

// ChatCompletionChunk is a single SSE JSON event emitted during streaming chat completions.
type ChatCompletionChunk struct {
	ID      string                 `json:"id"`
	Object  string                 `json:"object"`
	Created int64                  `json:"created"`
	Model   string                 `json:"model"`
	Choices []ChatCompletionChoice `json:"choices"`
	Usage   *ChatCompletionUsage   `json:"usage,omitempty"`
	Error   *ModelGatewayErrorBody `json:"error,omitempty"`
}

// ModelGatewayErrorBody holds the structured error payload returned by the model gateway.
type ModelGatewayErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ModelGatewayError is returned when the model gateway replies with a non-200 HTTP status or stream error.
type ModelGatewayError struct {
	Status  int
	Code    string
	Message string
}

func (e *ModelGatewayError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("model gateway error (status=%d, code=%s): %s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("model gateway HTTP status %d", e.Status)
}

func (c ModelGatewayClient) httpClient() *http.Client {
	base := c.HTTP
	if base == nil {
		base = http.DefaultClient
	}
	if base.CheckRedirect != nil {
		return base
	}
	cp := *base
	cp.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &cp
}

func (c ModelGatewayClient) buildRequest(ctx context.Context, stepToken string, req ChatCompletionRequest, stream bool, opts ModelCallOptions) (*http.Request, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return nil, errors.New("orchestrator: model gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return nil, errors.New("orchestrator: step token is required")
	}
	req.Stream = stream
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v2/model/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+stepToken)
	if stream {
		httpReq.Header.Set("Accept", "text/event-stream")
	} else {
		httpReq.Header.Set("Accept", "application/json")
	}
	if opts.Traceparent != "" {
		httpReq.Header.Set("traceparent", opts.Traceparent)
	}
	if opts.StreamGeneration > 0 {
		httpReq.Header.Set("X-Yanshi-Stream-Generation", strconv.FormatUint(opts.StreamGeneration, 10))
	}
	return httpReq, nil
}

func decodeModelGatewayHTTPError(status int, body []byte) error {
	var env struct {
		Error *ModelGatewayErrorBody `json:"error"`
	}
	if json.Unmarshal(body, &env) == nil && env.Error != nil {
		return &ModelGatewayError{Status: status, Code: env.Error.Code, Message: env.Error.Message}
	}
	return &ModelGatewayError{Status: status}
}

// ChatCompletions executes a unary chat completion request against /v2/model/chat/completions.
func (c ModelGatewayClient) ChatCompletions(ctx context.Context, stepToken string, req ChatCompletionRequest, opts ...ModelCallOptions) (*ChatCompletionResponse, error) {
	var callOpts ModelCallOptions
	if len(opts) > 0 {
		callOpts = opts[0]
	}
	httpReq, err := c.buildRequest(ctx, stepToken, req, false, callOpts)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxHTTPBody {
		return nil, errors.New("orchestrator: model gateway response exceeded maximum size")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, decodeModelGatewayHTTPError(resp.StatusCode, raw)
	}
	var out ChatCompletionResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("orchestrator: decode model response: %w", err)
	}
	return &out, nil
}

// StreamChatCompletions streams SSE chunks from /v2/model/chat/completions and invokes onChunk for each event.
func (c ModelGatewayClient) StreamChatCompletions(ctx context.Context, stepToken string, req ChatCompletionRequest, onChunk func(ChatCompletionChunk) error, opts ...ModelCallOptions) error {
	var callOpts ModelCallOptions
	if len(opts) > 0 {
		callOpts = opts[0]
	}
	httpReq, err := c.buildRequest(ctx, stepToken, req, true, callOpts)
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
		return decodeModelGatewayHTTPError(resp.StatusCode, raw)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		data = strings.TrimLeft(data, " ")
		if data == "[DONE]" {
			return nil
		}
		var chunk ChatCompletionChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return fmt.Errorf("orchestrator: decode model stream chunk: %w", err)
		}
		if chunk.Error != nil {
			return &ModelGatewayError{Status: resp.StatusCode, Code: chunk.Error.Code, Message: chunk.Error.Message}
		}
		if onChunk != nil {
			if err := onChunk(chunk); err != nil {
				return err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return fmt.Errorf("orchestrator: model stream ended before [DONE]: %w", io.ErrUnexpectedEOF)
}

// MaxSnapshotArtifactBytes is the maximum size allowed for spilled exact snapshot artifacts.
const MaxSnapshotArtifactBytes = 16 << 20

// SnapshotArtifactStore adapts a ModelGatewayClient and step_token to ArtifactUploader and ArtifactReader.
type SnapshotArtifactStore struct {
	Client    ModelGatewayClient
	StepToken string
	Options   ModelCallOptions
}

// Upload stores an exact snapshot artifact via POST /v2/model/snapshots.
func (s SnapshotArtifactStore) Upload(ctx context.Context, _, _ string, data []byte) (string, error) {
	return s.Client.UploadSnapshot(ctx, s.StepToken, data, s.Options)
}

// Read retrieves an exact snapshot artifact via GET /v2/model/snapshots/{id}.
func (s SnapshotArtifactStore) Read(ctx context.Context, _, ref string) ([]byte, error) {
	return s.Client.DownloadSnapshot(ctx, s.StepToken, ref, s.Options)
}

// SnapshotStore returns an ArtifactUploader and ArtifactReader backed by /v2/model/snapshots using stepToken.
func (c ModelGatewayClient) SnapshotStore(stepToken string, opts ...ModelCallOptions) SnapshotArtifactStore {
	var callOpts ModelCallOptions
	if len(opts) > 0 {
		callOpts = opts[0]
	}
	return SnapshotArtifactStore{Client: c, StepToken: stepToken, Options: callOpts}
}

// UploadSnapshot uploads an exact snapshot payload to POST /v2/model/snapshots using a short-lived step_token.
func (c ModelGatewayClient) UploadSnapshot(ctx context.Context, stepToken string, data []byte, opts ...ModelCallOptions) (string, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return "", errors.New("orchestrator: model gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return "", errors.New("orchestrator: step token is required")
	}
	if len(data) == 0 || len(data) > MaxSnapshotArtifactBytes {
		return "", errors.New("orchestrator: snapshot size out of bounds")
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v2/model/snapshots"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("Content-Type", "application/octet-stream")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+stepToken)
	if len(opts) > 0 && opts[0].Traceparent != "" {
		httpReq.Header.Set("traceparent", opts[0].Traceparent)
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
	if err != nil || len(raw) > MaxHTTPBody {
		return "", errors.New("orchestrator: snapshot upload response unreadable")
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", decodeModelGatewayHTTPError(resp.StatusCode, raw)
	}
	var out struct {
		URI string `json:"uri"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("orchestrator: decode snapshot upload response: %w", err)
	}
	if !strings.HasPrefix(out.URI, "artifact://") || out.URI == "artifact://" {
		return "", errors.New("orchestrator: invalid snapshot artifact URI")
	}
	return out.URI, nil
}

// DownloadSnapshot retrieves an exact snapshot artifact from GET /v2/model/snapshots/{id} using a short-lived step_token.
func (c ModelGatewayClient) DownloadSnapshot(ctx context.Context, stepToken, ref string, opts ...ModelCallOptions) ([]byte, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return nil, errors.New("orchestrator: model gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return nil, errors.New("orchestrator: step token is required")
	}
	id, ok := strings.CutPrefix(ref, "artifact://")
	if !ok || id == "" || strings.ContainsAny(id, "/?#\\") {
		return nil, errors.New("orchestrator: invalid snapshot artifact reference")
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v2/model/snapshots/" + url.PathEscape(id)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Accept", "application/octet-stream")
	httpReq.Header.Set("Authorization", "Bearer "+stepToken)
	if len(opts) > 0 && opts[0].Traceparent != "" {
		httpReq.Header.Set("traceparent", opts[0].Traceparent)
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxSnapshotArtifactBytes+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, decodeModelGatewayHTTPError(resp.StatusCode, raw)
	}
	if len(raw) > MaxSnapshotArtifactBytes {
		return nil, errors.New("orchestrator: snapshot artifact exceeded maximum size")
	}
	return raw, nil
}

// MaxSpeechAudioBytes bounds audio payloads sent to /v2/model/speech/transcribe or returned by /v2/model/speech/synthesize.
const MaxSpeechAudioBytes = 25 << 20

func (c ModelGatewayClient) applyCallHeaders(req *http.Request, stepToken string, opts []ModelCallOptions) {
	req.Header.Set("Authorization", "Bearer "+stepToken)
	if len(opts) > 0 {
		if opts[0].Traceparent != "" {
			req.Header.Set("traceparent", opts[0].Traceparent)
		}
		if opts[0].StreamGeneration > 0 {
			req.Header.Set("X-Yanshi-Stream-Generation", strconv.FormatUint(opts[0].StreamGeneration, 10))
		}
	}
}

// Transcribe submits raw audio bytes to POST /v2/model/speech/transcribe using a short-lived step_token.
func (c ModelGatewayClient) Transcribe(ctx context.Context, stepToken string, audio []byte, opts ...ModelCallOptions) (string, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return "", errors.New("orchestrator: model gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return "", errors.New("orchestrator: step token is required")
	}
	if len(audio) == 0 || len(audio) > MaxSpeechAudioBytes {
		return "", errors.New("orchestrator: audio size out of bounds")
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v2/model/speech/transcribe"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(audio))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("Content-Type", "application/octet-stream")
	httpReq.Header.Set("Accept", "application/json")
	c.applyCallHeaders(httpReq, stepToken, opts)
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
	if err != nil || len(raw) > MaxHTTPBody {
		return "", errors.New("orchestrator: transcribe response unreadable")
	}
	if resp.StatusCode != http.StatusOK {
		return "", decodeModelGatewayHTTPError(resp.StatusCode, raw)
	}
	var out struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("orchestrator: decode transcribe response: %w", err)
	}
	return out.Text, nil
}

// Synthesize requests WAV audio from POST /v2/model/speech/synthesize using a short-lived step_token.
func (c ModelGatewayClient) Synthesize(ctx context.Context, stepToken, text string, opts ...ModelCallOptions) ([]byte, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return nil, errors.New("orchestrator: model gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return nil, errors.New("orchestrator: step token is required")
	}
	if strings.TrimSpace(text) == "" {
		return nil, errors.New("orchestrator: text is required")
	}
	body, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return nil, err
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v2/model/speech/synthesize"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "audio/wav")
	c.applyCallHeaders(httpReq, stepToken, opts)
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxSpeechAudioBytes+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, decodeModelGatewayHTTPError(resp.StatusCode, raw)
	}
	if len(raw) > MaxSpeechAudioBytes {
		return nil, errors.New("orchestrator: synthesized audio exceeded maximum size")
	}
	return raw, nil
}

// CancelStream cancels an active managed model stream via POST /v2/model/streams/{key}/cancel.
func (c ModelGatewayClient) CancelStream(ctx context.Context, stepToken, streamKey string, generation uint64, opts ...ModelCallOptions) error {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return errors.New("orchestrator: model gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return errors.New("orchestrator: step token is required")
	}
	if streamKey == "" || strings.ContainsAny(streamKey, "/?#\\") || generation == 0 {
		return errors.New("orchestrator: valid stream key and positive generation are required")
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v2/model/streams/" + url.PathEscape(streamKey) + "/cancel"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	callOpts := ModelCallOptions{StreamGeneration: generation}
	if len(opts) > 0 {
		callOpts.Traceparent = opts[0].Traceparent
	}
	c.applyCallHeaders(httpReq, stepToken, []ModelCallOptions{callOpts})
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
		return decodeModelGatewayHTTPError(resp.StatusCode, raw)
	}
	return nil
}
