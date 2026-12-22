package capture

import (
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // 主机缺少时区库时使用内嵌时区数据。

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// CaptureText 把一段旁听转写呈现为给模型看的一行（ADR-0052）：前缀注明当地时刻与说话人，佩戴者是用户本人。
// 换行替换为空格，使一段话不能在文本上冒充另一行、另一个说话人（闸门与注入判断按结构化的说话人字段判断，不受影响）。
// 没有时区时不显示时间：spoken_at 是设备时钟下的绝对时间，不知道用户所在的时区，显示出来反而会误导。
func CaptureText(g *v1.CaptureSegment) string {
	who := "佩戴者"
	if g.GetSpeaker() == v1.Speaker_SPEAKER_OTHER {
		who = "他人 " + g.GetSpeakerKey()
		if g.GetSpeakerRef() != "" {
			who += " @" + g.GetSpeakerRef()
		}
	}
	at := ""
	if t, ok := CaptureLocalTime(g); ok {
		at = t.Format("15:04") + " "
	}
	if g.GetRedacted() {
		return at + "[" + who + "]（这段话未通过内容安全检查，已拦截）\n"
	}
	return at + "[" + who + "] " + strings.NewReplacer("\r", " ", "\n", " ").Replace(g.GetText()) + "\n"
}

// zones 缓存已加载的时区：一页旁听有上百段，每段都解析时区数据库没有必要。
var zones sync.Map

// CaptureZone 加载 HostApp 填写的时区。空、"Local"（服务端所在的时区，与用户无关）与无法识别的名称都不算。
func CaptureZone(name string) (*time.Location, bool) {
	if name == "" || name == "Local" || len(name) > 64 {
		return nil, false
	}
	if l, ok := zones.Load(name); ok {
		return l.(*time.Location), true
	}
	l, err := time.LoadLocation(name)
	if err != nil {
		return nil, false
	}
	zones.Store(name, l)
	return l, true
}

// CaptureLocalTime 返回一段旁听在说话人所在时区的当地时间；没有 spoken_at 或时区时 ok 为 false。
func CaptureLocalTime(g *v1.CaptureSegment) (time.Time, bool) {
	if g.GetSpokenAt() == nil {
		return time.Time{}, false
	}
	l, ok := CaptureZone(g.GetTimeZone())
	if !ok {
		return time.Time{}, false
	}
	return g.GetSpokenAt().AsTime().In(l), true
}
