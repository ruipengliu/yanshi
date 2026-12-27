package modelgw

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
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
	call, err := g.openCall(callCtx, a, modelstream.Speech)
	if err != nil {
		return "", err
	}
	defer call.close()
	if err := call.startProvider(a); err != nil {
		return "", err
	}
	text, duration, err := g.Speech.Recognize(call.ctx, audio)
	if err != nil {
		return "", errors.Join(ErrSpeechProvider, err, call.complete("", nil))
	}
	var secs uint64
	if duration > 0 {
		q := duration / time.Second
		if duration%time.Second != 0 {
			q++
		}
		if q > 0 {
			secs = uint64(q)
		}
	}
	if err := g.recordSpeech(call, a, g.ASRModel, secs, 0); err != nil {
		return "", err
	}
	if err := g.finishSpeech(call, a); err != nil {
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
	if g.Moderator != nil && a.BeforeProvider != nil {
		// 审核服务也会收到正文。完成审核后仍须在合成前复核。
		if err := a.BeforeProvider(callCtx); err != nil {
			return nil, 0, err
		}
	}
	v, err := moderation.Check(callCtx, g.Moderator, moderation.ForOutput(a.Scope.BusinessLine, a.Scope.SessionID, text))
	if err != nil {
		return nil, 0, err
	}
	if v.Block {
		return nil, 0, moderation.ErrRejected
	}
	call, err := g.openCall(callCtx, a, modelstream.Speech)
	if err != nil {
		return nil, 0, err
	}
	defer call.close()
	if err := call.startProvider(a); err != nil {
		return nil, 0, err
	}
	pcm, rate, err := g.Speech.Synthesize(call.ctx, text)
	if err != nil {
		return nil, 0, errors.Join(ErrSpeechProvider, err, call.complete("", nil))
	}
	var output uint64
	if runes := utf8.RuneCountInString(text); runes > 0 {
		output = uint64(runes)
	}
	if err := g.recordSpeech(call, a, g.TTSModel, 0, output); err != nil {
		return nil, 0, err
	}
	if err := g.finishSpeech(call, a); err != nil {
		return nil, 0, err
	}
	return pcm, rate, nil
}

// SynthesizeReply 仅供已核对来源的旧朗读路由，沿用部署显式关闭内容审核的配置。
func (g *Gateway) SynthesizeReply(ctx context.Context, a Admission, text string) ([]byte, int, error) {
	a.authorizedReply = true
	return g.Synthesize(ctx, a, text)
}

func (g *Gateway) recordSpeech(call *streamCall, a Admission, ref string, input, output uint64) error {
	if call.lease != nil {
		var receipt *usage.Entry
		if g.Meter != nil && g.Meter.Store != nil {
			receipt = call.receipt(a, usage.Speech, ref, input, 0, output)
		}
		return call.complete(modelstream.ProviderCompleted, receipt)
	}
	if g.Meter != nil && g.Meter.Store != nil {
		meterCtx, cancel := context.WithTimeout(context.WithoutCancel(call.ctx), 10*time.Second)
		defer cancel()
		g.Meter.Speech(meterCtx, a.Scope, "speech_"+g.id(), a.TargetID, ref, input, output, g.Now())
	}
	return nil
}

func (g *Gateway) finishSpeech(call *streamCall, a Admission) error {
	if err := g.CheckDeletion(context.WithoutCancel(call.ctx), a.Scope); err != nil {
		return err
	}
	return call.err()
}
