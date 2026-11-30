package modelgw

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"yanshi/internal/moderation"
)

// SpeechProvider 是网关所需的无状态语音能力，厂商实现仍由装配层选择。
type SpeechProvider interface {
	Recognize(context.Context, []byte) (string, time.Duration, error)
	Synthesize(context.Context, string) ([]byte, int, error)
}

var ErrSpeechProvider = errors.New("speech provider unavailable")

func (g *Gateway) Transcribe(ctx context.Context, a Admission, audio []byte) (string, error) {
	if g.Speech == nil {
		return "", ErrNotConfigured
	}
	callCtx, finish, err := g.start(ctx, a, g.ASRModel, "speech")
	if err != nil {
		return "", err
	}
	defer finish()
	text, duration, err := g.Speech.Recognize(callCtx, audio)
	if err != nil {
		return "", errors.Join(ErrSpeechProvider, err)
	}
	g.recordSpeech(callCtx, a, g.ASRModel, uint64((duration+time.Second-1)/time.Second), 0)
	if err := g.finishSpeech(callCtx, a); err != nil {
		return "", err
	}
	return strings.TrimSpace(text), nil
}

func (g *Gateway) Synthesize(ctx context.Context, a Admission, text string) ([]byte, int, error) {
	if g.Speech == nil {
		return nil, 0, ErrNotConfigured
	}
	callCtx, finish, err := g.start(ctx, a, g.TTSModel, "speech")
	if err != nil {
		return nil, 0, err
	}
	defer finish()
	if g.Moderator == nil && !a.authorizedReply {
		return nil, 0, moderation.ErrUnavailable
	}
	v, err := moderation.Check(callCtx, g.Moderator, moderation.ForOutput(a.Scope.BusinessLine, a.Scope.SessionID, text))
	if err != nil {
		return nil, 0, err
	}
	if v.Block {
		return nil, 0, moderation.ErrRejected
	}
	pcm, rate, err := g.Speech.Synthesize(callCtx, text)
	if err != nil {
		return nil, 0, errors.Join(ErrSpeechProvider, err)
	}
	g.recordSpeech(callCtx, a, g.TTSModel, 0, uint64(utf8.RuneCountInString(text)))
	if err := g.finishSpeech(callCtx, a); err != nil {
		return nil, 0, err
	}
	return pcm, rate, nil
}

// SynthesizeReply 仅供已核对来源的旧朗读路由，沿用部署显式关闭内容审核的配置。
func (g *Gateway) SynthesizeReply(ctx context.Context, a Admission, text string) ([]byte, int, error) {
	a.authorizedReply = true
	return g.Synthesize(ctx, a, text)
}

func (g *Gateway) recordSpeech(ctx context.Context, a Admission, ref string, input, output uint64) {
	if g.Meter == nil {
		return
	}
	meterCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	g.Meter.Speech(meterCtx, a.Scope, "speech_"+g.id(), a.Agent, ref, input, output, g.Now())
}

func (g *Gateway) finishSpeech(ctx context.Context, a Admission) error {
	if err := g.CheckDeletion(context.WithoutCancel(ctx), a.Scope); err != nil {
		return err
	}
	return ctx.Err()
}
