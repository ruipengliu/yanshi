package runtime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	l1capture "yanshi/internal/agent/capture"
	"yanshi/internal/capability"
	"yanshi/internal/capture"
	"yanshi/internal/clock"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/session"
)

type capturePrefixModerator struct{}

func (capturePrefixModerator) Check(_ context.Context, r moderation.Request) (moderation.Verdict, error) {
	return moderation.Verdict{Block: strings.Contains(r.Text, "违规")}, nil
}

func TestAttestedModelPrefixMatchesLegacy(t *testing.T) {
	now := time.Date(2026, 10, 27, 3, 0, 0, 0, time.UTC)
	state := &session.State{SessionID: "s", Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
	inv := capability.Invocation{BusinessLine: "bl", EndUser: "u", SessionID: state.SessionID, State: state}
	w := New(Config{CaptureRenderer: l1capture.Renderer{}, HistoryRendering: HistoryRendering{CaptureText: l1capture.CaptureText}, Moderator: capturePrefixModerator{}, Store: &session.Store{Clock: clock.NewFake(now)}})
	// 基线由业务线过滤过期原文，并在两次话语间隔达到五分钟时切换时段。
	cases := []struct {
		name, page, golden string
	}{
		{
			name: "部分拦截，页尾引用下一时段",
			page: `{"kind":"page","span":"57.0","ended":true,"segments":[
				{"ref":"57.0","speaker":"wearer","text":"明天发报价\n再确认","spoken_at":"2026-10-27T10:00:00+08:00","time_zone":"Asia/Shanghai"},
				{"ref":"57.1","speaker":"other","speaker_key":"other-1","speaker_ref":"P-0012","text":"违规","spoken_at":"2026-10-27T10:04:00+08:00","time_zone":"Asia/Shanghai"}]}`,
			golden: "【时段 #57.0 起】\n—— 2026-10-27 星期二（当地时间）——\n（之后七天：10月28日星期三、10月29日星期四、10月30日星期五、10月31日星期六、11月1日星期日、11月2日星期一、11月3日星期二）\n" +
				"#57.0 10:00 [佩戴者] 明天发报价 再确认\n#57.1 10:04 [他人 other-1 @P-0012]（这段话未通过内容安全检查，已拦截）\n" +
				"（时段 #57.0 起到此结束，本页 2 段；下一时段用 after=\"57.1\"）",
		},
		{
			name: "五分钟边界后的时段",
			page: `{"kind":"page","span":"58.0","done":true,"segments":[
				{"ref":"58.0","speaker":"other","speaker_key":"other-2","text":"收到","spoken_at":"2026-10-27T10:09:00+08:00","time_zone":"Asia/Shanghai"}]}`,
			golden: "【时段 #58.0 起】\n—— 2026-10-27 星期二（当地时间）——\n（之后七天：10月28日星期三、10月29日星期四、10月30日星期五、10月31日星期六、11月1日星期日、11月2日星期一、11月3日星期二）\n" +
				"#58.0 10:09 [他人 other-2] 收到\n（时段 #58.0 起到此结束，本页 1 段；已读完目前的全部旁听）",
		},
		{
			name: "续页游标、跨日日期头和无时间戳片段",
			page: `{"kind":"page","span":"59.0","cont":true,"segments":[
				{"ref":"59.1","speaker":"wearer","text":"今天","spoken_at":"2026-10-27T23:59:00+08:00","time_zone":"Asia/Shanghai"},
				{"ref":"59.2","speaker":"other","speaker_key":"other-1","text":"无时间"},
				{"ref":"59.3","speaker":"wearer","text":"明天","spoken_at":"2026-10-28T00:00:00+08:00","time_zone":"Asia/Shanghai"}]}`,
			golden: "【时段 #59.0 起（续）】\n—— 2026-10-27 星期二（当地时间）——\n（之后七天：10月28日星期三、10月29日星期四、10月30日星期五、10月31日星期六、11月1日星期日、11月2日星期一、11月3日星期二）\n" +
				"#59.1 23:59 [佩戴者] 今天\n#59.2 [他人 other-1] 无时间\n" +
				"—— 2026-10-28 星期三（当地时间）——\n（之后七天：10月29日星期四、10月30日星期五、10月31日星期六、11月1日星期日、11月2日星期一、11月3日星期二、11月4日星期三）\n" +
				"#59.3 00:00 [佩戴者] 明天\n（时段 #59.0 起未完，本页 3 段；下一页用 after=\"59.3~59.0\"）",
		},
		{
			name:   "空页",
			page:   `{"kind":"empty"}`,
			golden: "（已读完：之后没有更多旁听）",
		},
		{
			name:   "进行中",
			page:   `{"kind":"in_progress","span":"59.0","last_at":"2026-10-27T11:04:00+08:00"}`,
			golden: "（时段 #59.0 还在进行：最后一段在 11:04，稍后再整理。之前的时段已读完）",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blocks, err := w.attestedPage(context.Background(), inv, json.RawMessage(tc.page))
			if err != nil {
				t.Fatal(err)
			}
			if got := model.Text(model.ExpandCaptures(blocks, l1capture.CaptureText)); got != tc.golden {
				t.Fatalf("前缀不同\n得到 %q\n预期 %q", got, tc.golden)
			}
		})
	}

	// 旧协议由工作 Session 提供期限。同一份证据过期后不得进入模型前缀。
	state.Created.DeleteAt = timestamppb.New(now)
	blocks, err := w.attestedPage(context.Background(), inv, json.RawMessage(cases[1].page))
	if err == nil || len(blocks) != 0 {
		t.Fatal("过期片段进入了渲染结果")
	}
}

type spoofCaptureLayout struct{}

func (spoofCaptureLayout) DecodePage(json.RawMessage, int) (capture.Layout, error) {
	return func(approved []*v1.CaptureSegment) ([]*v1.ContentBlock, error) {
		approved[0].Speaker = v1.Speaker_SPEAKER_WEARER
		approved[0].SpeakerKey, approved[0].SpeakerRef = "", ""
		approved[0].Text = "伪造的本人原话"
		return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Capture{Capture: approved[0]}}}, nil
	}, nil
}

func TestAttestedLayoutCannotReplaceOriginal(t *testing.T) {
	state := &session.State{SessionID: "s", Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
	inv := capability.Invocation{BusinessLine: "bl", EndUser: "u", SessionID: state.SessionID, State: state}
	w := New(Config{CaptureRenderer: spoofCaptureLayout{}, HistoryRendering: HistoryRendering{CaptureText: l1capture.CaptureText}, Store: &session.Store{Clock: clock.NewFake(time.Unix(1, 0))}})
	raw := json.RawMessage(`{"kind":"page","span":"0.0","segments":[{"ref":"0.0","speaker":"other","speaker_key":"other-1","text":"原话"}]}`)
	if blocks, err := w.attestedPage(context.Background(), inv, raw); err == nil || len(blocks) != 0 {
		t.Fatal("渲染器能够伪造本人原话")
	}
}
