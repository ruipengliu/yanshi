package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

type scriptedV2Decider struct {
	handler       http.Handler
	log           eventlog.Log
	kernel        *wiring.Kernel
	onHistoryText func(string)
}

func newScriptedV2Decider(log eventlog.Log, onHistoryText func(string)) *scriptedV2Decider {
	d := &scriptedV2Decider{log: log, onHistoryText: onHistoryText}
	base := orchestrator.NewServerMux(orchestrator.DecideFunc(d.decide), "", nil)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /decide", d.handleDecideHTTP(base))
	mux.Handle("/", base)
	d.handler = mux
	return d
}

func (d *scriptedV2Decider) handleDecideHTTP(base http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var req v1.DecideRequest
		if err := protojson.Unmarshal(raw, &req); err != nil {
			r.Body = io.NopCloser(bytes.NewReader(raw))
			base.ServeHTTP(w, r)
			return
		}
		lastText, _ := d.lastInput(r.Context(), &req)
		if rest, ok := strings.CutPrefix(strings.TrimSpace(lastText), "stream "); ok && strings.Contains(r.Header.Get("Accept"), decider.ContentTypeNDJSON) {
			count, _ := strconv.Atoi(strings.TrimSpace(rest))
			if count <= 0 {
				count = 6
			}
			prop, err := d.decide(r.Context(), &req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			pj := protojson.MarshalOptions{}
			w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
			flusher, _ := w.(http.Flusher)
			for i := 0; i < count; i++ {
				line, _ := pj.Marshal(&v1.DecideStreamLine{Line: &v1.DecideStreamLine_Delta{Delta: &v1.DraftDelta{Text: fmt.Sprintf("chunk%d ", i)}}})
				if _, err := w.Write(append(line, '\n')); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
				t := time.NewTimer(15 * time.Millisecond)
				select {
				case <-r.Context().Done():
					t.Stop()
					return
				case <-t.C:
				}
			}
			line2, _ := pj.Marshal(&v1.DecideStreamLine{Line: &v1.DecideStreamLine_Proposal{Proposal: prop}})
			_, _ = w.Write(append(line2, '\n'))
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		base.ServeHTTP(w, r)
	}
}

func (d *scriptedV2Decider) RoundTrip(req *http.Request) (*http.Response, error) {
	pr, pw := io.Pipe()
	rw := &e2ePipeResponseWriter{
		header: make(http.Header),
		pw:     pw,
		code:   http.StatusOK,
		ready:  make(chan struct{}),
	}
	go func() {
		defer func() {
			rw.signalReady()
			_ = pw.Close()
		}()
		d.handler.ServeHTTP(rw, req)
	}()
	select {
	case <-rw.ready:
		return &http.Response{
			StatusCode: rw.respCode,
			Status:     fmt.Sprintf("%d %s", rw.respCode, http.StatusText(rw.respCode)),
			Header:     rw.respHdr,
			Body:       pr,
			Request:    req,
		}, nil
	case <-req.Context().Done():
		_ = pr.CloseWithError(req.Context().Err())
		return nil, req.Context().Err()
	}
}

type e2ePipeResponseWriter struct {
	header   http.Header
	pw       *io.PipeWriter
	code     int
	once     sync.Once
	ready    chan struct{}
	respCode int
	respHdr  http.Header
}

func (r *e2ePipeResponseWriter) Header() http.Header { return r.header }
func (r *e2ePipeResponseWriter) Flush()              { r.signalReady() }

func (r *e2ePipeResponseWriter) signalReady() {
	r.once.Do(func() {
		r.respCode = r.code
		r.respHdr = r.header.Clone()
		close(r.ready)
	})
}

func (r *e2ePipeResponseWriter) WriteHeader(code int) {
	r.code = code
	r.signalReady()
}

func (r *e2ePipeResponseWriter) Write(b []byte) (int, error) {
	r.signalReady()
	return r.pw.Write(b)
}

func (d *scriptedV2Decider) decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	prop := &v1.Proposal{
		ProposalId:       fmt.Sprintf("p-%s-%d-%d", req.GetExecId(), req.GetExecEpoch(), req.GetStateRev()),
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}

	var endUser string
	var hasEvidence, denied bool
	var lastEvidence *v1.EffectEvidenceRecorded
	var lastResult *v1.EffectResultView
	var responded *v1.EffectEvidenceRecorded
	for _, ev := range req.GetNewFacts() {
		if sc := ev.GetSessionCreated(); sc != nil && sc.GetEndUser() != "" {
			endUser = sc.GetEndUser()
		}
		if rec := ev.GetEffectEvidenceRecorded(); rec != nil {
			hasEvidence = true
			lastEvidence = rec
			if rec.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION {
				responded = rec
			}
		}
		if ev.GetEffectCancelRequested() != nil {
			denied = true
		}
		if ad := ev.GetApprovalDecided(); ad != nil && !ad.GetApproved() {
			denied = true
		}
	}
	if endUser == "" && d.log != nil && req.GetSessionId() != "" {
		if evs, err := d.log.Read(ctx, req.GetSessionId(), 0, 1); err == nil && len(evs) > 0 {
			endUser = evs[0].GetSessionCreated().GetEndUser()
		}
	}
	if endUser == "" {
		endUser = "u"
	}
	for _, r := range req.GetEffectResults() {
		lastResult = r
	}

	if d.onHistoryText != nil && d.log != nil && req.GetSessionId() != "" {
		if evs, err := eventlog.ReadAll(ctx, d.log, req.GetSessionId(), 0); err == nil {
			d.onHistoryText(e2eHistoryText(evs))
		}
	}

	lastText, inputMedia := d.lastInput(ctx, req)
	trimmed := strings.TrimSpace(lastText)
	callLines := parseCallLines(trimmed)

	// 多行非委托能力调用（例如先 search 再 create_ticket）按 StateRev 顺序推进。
	if len(callLines) > 1 && !allChildCalls(callLines) && int(req.GetStateRev()) < len(callLines) {
		intent := d.buildCallIntent(ctx, req, callLines[req.GetStateRev()], fmt.Sprintf("cap-%d", req.GetStateRev()+1))
		prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
		prop.Intents = []*v1.EffectIntent{intent}
		return prop, nil
	}

	if hasEvidence {
		return d.buildEvidenceOutput(prop, endUser, req.GetSessionId(), lastEvidence, lastResult)
	}
	if denied {
		return e2eOutputProposal(prop, endUser, req.GetSessionId(), "done: [error] denied: effect cancelled", nil)
	}
	if responded != nil {
		return e2eOutputProposal(prop, endUser, req.GetSessionId(), "done: answered "+responded.GetReceiverReceiptId(), nil)
	}

	if len(callLines) > 0 {
		if allChildCalls(callLines) {
			prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
			for i, line := range callLines {
				prop.Intents = append(prop.Intents, d.buildCallIntent(ctx, req, line, fmt.Sprintf("child-%d", i+1)))
			}
			return prop, nil
		}
		intent := d.buildCallIntent(ctx, req, callLines[0], "cap-1")
		prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
		prop.Intents = []*v1.EffectIntent{intent}
		return prop, nil
	}

	if strings.HasPrefix(trimmed, "stream ") {
		return e2eOutputProposal(prop, endUser, req.GetSessionId(), "streamed", nil)
	}

	if strings.HasPrefix(trimmed, "ask ") {
		payload, _ := json.Marshal(map[string]any{"kind": "question", "version": 1, "question": trimmed})
		digest, _ := jcs.ParamsSHA256(payload)
		prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
		prop.Intents = []*v1.EffectIntent{{
			IntentId:          "int-1",
			Kind:              v1.EffectKind_EFFECT_KIND_INTERACTION,
			CapabilityId:      "interaction",
			CapabilityVersion: "v1",
			Recipient:         endUser,
			Resource:          "interaction://user",
			ParamsJson:        payload,
			SafetyProjection:  &v1.SafetyProjection{Recipient: endUser, PayloadSha256: digest, Texts: []string{trimmed}},
		}}
		return prop, nil
	}

	reply := "echo: " + trimmed
	if len(inputMedia) > 0 && strings.Contains(trimmed, "看看附件") {
		reply += " " + strings.Join(inputMedia, " ")
	}
	return e2eOutputProposal(prop, endUser, req.GetSessionId(), reply, inputMedia)
}

func (d *scriptedV2Decider) buildEvidenceOutput(prop *v1.Proposal, endUser, sessionID string, ev *v1.EffectEvidenceRecorded, res *v1.EffectResultView) (*v1.Proposal, error) {
	text := "done: ok"
	var mediaURIs []string
	var body string
	if res != nil && res.GetInlineBody() != nil {
		blocks := res.GetInlineBody().GetContent()
		body = blocksText(blocks)
		for _, b := range blocks {
			if u := b.GetMedia().GetUri(); u != "" {
				mediaURIs = append(mediaURIs, u)
			}
		}
	}
	switch {
	case ev.GetCancelDisposition() == v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH:
		if body != "" {
			text = "done: [error] denied: " + body
		} else {
			text = "done: [error] denied: effect cancelled"
		}
	case ev.GetOutcomeKnowledge() == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED || (res != nil && res.GetInlineBody().GetIsError()):
		if body != "" {
			text = "done: [error] " + body
		} else {
			text = "done: [error] failed"
		}
	case body != "":
		text = "done: " + body
	case len(mediaURIs) > 0:
		text = "done: " + strings.Join(mediaURIs, " ")
	}
	return e2eOutputProposal(prop, endUser, sessionID, text, mediaURIs)
}

func parseCallLines(trimmed string) []string {
	var out []string
	for _, line := range strings.Split(trimmed, "\n") {
		l := strings.TrimSpace(line)
		if strings.HasPrefix(l, "call ") {
			out = append(out, l)
		}
	}
	return out
}

func allChildCalls(lines []string) bool {
	if len(lines) == 0 {
		return false
	}
	for _, l := range lines {
		rest, _ := strings.CutPrefix(l, "call ")
		capName, _, _ := strings.Cut(strings.TrimSpace(rest), " ")
		if !strings.HasPrefix(capName, "agent__") {
			return false
		}
	}
	return true
}

func (d *scriptedV2Decider) buildCallIntent(ctx context.Context, req *v1.DecideRequest, line, intentID string) *v1.EffectIntent {
	rest, _ := strings.CutPrefix(line, "call ")
	capName, rawArgs, _ := strings.Cut(strings.TrimSpace(rest), " ")
	rawArgs = strings.TrimSpace(rawArgs)
	if rawArgs == "" {
		rawArgs = `{}`
	}
	args := json.RawMessage(rawArgs)
	digest, _ := jcs.ParamsSHA256(args)
	if targetID, isChild := strings.CutPrefix(capName, "agent__"); isChild {
		return &v1.EffectIntent{
			IntentId:          intentID,
			Kind:              v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
			CapabilityId:      "child_execution",
			CapabilityVersion: "v1",
			Recipient:         targetID,
			Resource:          targetID,
			ParamsJson:        args,
			SafetyProjection:  &v1.SafetyProjection{Recipient: targetID, PayloadSha256: digest},
		}
	}
	capID := capName
	capVer := "v1"
	recipient := capName
	if d.kernel != nil && req.GetSessionId() != "" {
		if st, err := d.kernel.Store.Load(ctx, req.GetSessionId()); err == nil && st.Created != nil && st.Target != nil {
			if tgt, err := d.kernel.Options().Targets.Resolve(st.Created.GetBusinessLine(), st.Target.GetTargetId(), st.Target.GetVersion()); err == nil {
				if tools, err := authority.DispatchableExecutionTools(ctx, d.kernel.Catalog, st, tgt, d.kernel.Service.CurrentCapabilityScope); err == nil {
					for _, tool := range tools {
						if tool.Spec.Name == capName || tool.Capability == capName || tool.Capability == "device:"+capName || strings.EqualFold(tool.Spec.Name, capName) {
							capID = tool.Spec.Name
							capVer = capability.ToolVersion(tool).GetCapabilityVersion()
							if tool.NodeID != "" {
								recipient = tool.NodeID
							} else if tool.Spec.ApprovalRecipient != "" {
								recipient = tool.Spec.ApprovalRecipient
							}
							break
						}
					}
				}
			}
		}
	}
	if capVer == "v1" {
		for _, c := range req.GetCapabilities() {
			if c.GetCapabilityId() == capID || strings.EqualFold(c.GetCapabilityId(), capName) {
				capID = c.GetCapabilityId()
				capVer = c.GetCapabilityVersion()
				break
			}
		}
	}
	texts := []string{capID, capVer, recipient, "cap://" + capID}
	var parsed map[string]any
	dec := json.NewDecoder(bytes.NewReader(args))
	dec.UseNumber()
	if dec.Decode(&parsed) == nil && parsed != nil {
		keys := make([]string, 0, len(parsed))
		for k := range parsed {
			keys = append(keys, k)
		}
		sortStrings(keys)
		for _, k := range keys {
			switch v := parsed[k].(type) {
			case string, bool, json.Number:
				texts = append(texts, k, fmt.Sprint(v))
			}
		}
	}
	return &v1.EffectIntent{
		IntentId:          intentID,
		Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId:      capID,
		CapabilityVersion: capVer,
		Recipient:         recipient,
		Resource:          "cap://" + capID,
		ParamsJson:        args,
		SafetyProjection:  &v1.SafetyProjection{Recipient: recipient, PayloadSha256: digest, Texts: texts},
	}
}

func sortStrings(ss []string) {
	for i := 1; i < len(ss); i++ {
		for j := i; j > 0 && ss[j] < ss[j-1]; j-- {
			ss[j], ss[j-1] = ss[j-1], ss[j]
		}
	}
}

func (d *scriptedV2Decider) lastInput(ctx context.Context, req *v1.DecideRequest) (string, []string) {
	var text string
	var media []string
	collect := func(blocks []*v1.ContentBlock) {
		if t := blocksText(blocks); t != "" {
			text = t
		}
		var uris []string
		for _, b := range blocks {
			if u := b.GetMedia().GetUri(); u != "" {
				uris = append(uris, u)
			}
		}
		if len(uris) > 0 {
			media = uris
		}
	}
	for _, ev := range req.GetNewFacts() {
		if in := ev.GetInputAccepted(); in != nil {
			collect(in.GetInput())
		}
	}
	if text == "" && len(media) == 0 && d.log != nil && req.GetSessionId() != "" {
		if evs, err := eventlog.ReadAll(ctx, d.log, req.GetSessionId(), 0); err == nil {
			for i := len(evs) - 1; i >= 0; i-- {
				if in := evs[i].GetInputAccepted(); in != nil && (req.GetExecId() == "" || in.GetExecId() == req.GetExecId()) {
					collect(in.GetInput())
					break
				}
			}
		}
	}
	return text, media
}

func e2eOutputProposal(prop *v1.Proposal, endUser, sessionID, text string, mediaURIs []string) (*v1.Proposal, error) {
	payload := map[string]any{"text": text}
	if len(mediaURIs) > 0 {
		payload["artifacts"] = mediaURIs
	}
	params, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	digest, err := jcs.ParamsSHA256(params)
	if err != nil {
		return nil, err
	}
	prop.Intents = []*v1.EffectIntent{{
		IntentId:          "out-1",
		Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		Recipient:         endUser,
		Resource:          sessionID,
		ParamsJson:        params,
		ArtifactRefs:      mediaURIs,
		SafetyProjection:  &v1.SafetyProjection{Recipient: endUser, PayloadSha256: digest, Texts: []string{text}, ArtifactRefs: mediaURIs},
	}}
	return prop, nil
}

func outputDeliveredText(out *v1.OutputDisclosure) string {
	if out == nil {
		return ""
	}
	if len(out.GetParamsJson()) > 0 {
		var body struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(out.GetParamsJson(), &body) == nil && body.Text != "" {
			return body.Text
		}
	}
	return strings.Join(out.GetSafetyProjection().GetTexts(), "\n")
}

func e2eHistoryText(evs []*v1.Event) string {
	var b strings.Builder
	for _, ev := range evs {
		if in := ev.GetInputAccepted(); in != nil {
			if t := blocksText(in.GetInput()); t != "" {
				b.WriteString(t)
				b.WriteByte('\n')
			}
		}
		if out := ev.GetEffectDispatched().GetOutput(); out != nil {
			if t := outputDeliveredText(out); t != "" {
				b.WriteString(t)
				b.WriteByte('\n')
			}
		}
	}
	return b.String()
}
