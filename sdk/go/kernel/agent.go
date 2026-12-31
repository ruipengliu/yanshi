package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// SimpleAgent is a progressive-disclosure helper built on top of Client for
// request/reply conversations against a single Yanshi execution target.
// Advanced callers can drop down to Client directly at any time.
type SimpleAgent struct {
	Client   *Client
	TargetID string
	// TargetVersion optionally pins a target version on newly created sessions.
	TargetVersion string
}

// NewSimpleAgent constructs a SimpleAgent backed by client and targeting targetID.
func NewSimpleAgent(client *Client, targetID string) *SimpleAgent {
	return &SimpleAgent{Client: client, TargetID: targetID}
}

// Ask creates a new session, submits text, streams durable events until the
// execution produces a final output or suspends, and returns (sessionID, reply, err).
func (a *SimpleAgent) Ask(ctx context.Context, businessLine, endUser, text string) (string, string, error) {
	if a == nil || a.Client == nil || a.TargetID == "" {
		return "", "", ErrInvalidRequest
	}
	sid, err := a.Client.CreateSession(ctx, CreateSessionRequest{
		BusinessLine:  businessLine,
		EndUser:       endUser,
		TargetID:      a.TargetID,
		TargetVersion: a.TargetVersion,
	})
	if err != nil {
		return "", "", err
	}
	reply, err := a.AskInSession(ctx, sid, text)
	return sid, reply, err
}

// AskInSession submits text to an existing session and waits for the resulting
// execution's delivered output text over SSE.
func (a *SimpleAgent) AskInSession(ctx context.Context, sessionID, text string) (string, error) {
	if a == nil || a.Client == nil || sessionID == "" {
		return "", ErrInvalidRequest
	}
	sub, err := a.Client.SubmitInput(ctx, sessionID, SubmitInputRequest{Text: text})
	if err != nil {
		return "", err
	}
	return a.WaitReply(ctx, sessionID, sub.ExecID, 0, nil)
}

var errReplyComplete = errors.New("reply complete")

func extractOutputText(out *v1.OutputDelivered) string {
	if texts := out.GetSafetyProjection().GetTexts(); len(texts) > 0 {
		return strings.Join(texts, "")
	}
	if len(out.GetParamsJson()) > 0 {
		var body struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(out.GetParamsJson(), &body) == nil && body.Text != "" {
			return body.Text
		}
	}
	return ""
}

// WaitReply streams session events starting after cursor until execID emits an
// OutputDelivered, OutputBlocked, or terminal ExecutionSuspended event.
// Optional onDelta receives ephemeral live draft chunks while streaming.
func (a *SimpleAgent) WaitReply(ctx context.Context, sessionID, execID string, after uint64, onDelta func(string)) (string, error) {
	if a == nil || a.Client == nil || sessionID == "" {
		return "", ErrInvalidRequest
	}
	var reply strings.Builder
	var found bool
	_, err := a.Client.StreamSession(ctx, sessionID, after, StreamHandler{
		Delta: func(d *v1.LiveDelta) error {
			if onDelta != nil && (execID == "" || d.GetExecId() == execID) && d.GetText() != "" {
				onDelta(d.GetText())
			}
			return nil
		},
		Event: func(ev *v1.Event) error {
			if out := ev.GetOutputDelivered(); out != nil && (execID == "" || out.GetExecId() == execID) {
				reply.WriteString(extractOutputText(out))
				found = true
				return errReplyComplete
			}
			if blk := ev.GetOutputBlocked(); blk != nil && (execID == "" || blk.GetExecId() == execID) {
				return errors.New("output blocked by policy")
			}
			if susp := ev.GetExecutionSuspended(); susp != nil && (execID == "" || susp.GetExecId() == execID) {
				if susp.GetReason() != "" && susp.GetReason() != "waiting_effects" {
					return errReplyComplete
				}
			}
			return nil
		},
	})
	if errors.Is(err, errReplyComplete) {
		if found {
			return reply.String(), nil
		}
		return "", nil
	}
	return reply.String(), err
}
