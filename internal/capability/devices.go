package capability

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/node"
)

// ListDevices 是平台能力 list_devices 的白名单条目与工具名：列出用户已接入的设备、是否在线，以及本 Run 能对它调用的
// 工具（docs/design/m1-device-nodes.md §5）。设备只以 "<标签>__<能力>" 工具出现时，模型无从得知用户有哪些设备：
// 没有设备时一个工具都没有，白名单只放行部分能力时也看不全，问起来只能去猜或编造。
//
// 它不在 Registry 中，由 Catalog.Tools 构造：要列出的工具取决于本次白名单的设备通配与委托的交集（LimitDeviceList）。
const ListDevices = "list_devices"

const listDevicesDescription = "列出用户已接入的设备：名称、类型、是否在线，以及你能对它调用的工具。" +
	"用户问有哪些设备、某台设备在不在线时调用；以它的结果为准，不要猜测或编造设备。"

// deviceList 实现 list_devices。
type deviceList struct {
	nodes node.Directory
	// globs 是本次白名单的设备通配（去掉了 "device:" 前缀）。
	globs []string
	// callable 非 nil 时，只列出其中的工具名：本 Run 最终可用的工具（LimitDeviceList）。
	callable map[string]bool
}

func (deviceList) Spec() Spec {
	return Spec{Name: ListDevices, Description: listDevicesDescription, InputSchema: json.RawMessage(`{"type":"object","properties":{}}`),
		Idempotent: true, Risk: v1.Risk_RISK_LOW}
}

// Invoke 直接查询 Node 目录，不经 Catalog 的缓存（NodeCacheTTL）：用户问"在不在线"要的是此刻的状态，缓存期内
// 设备上下线不会反映出来。只在被调用时查一次，不在每次解析工具时查，所以不增加目录的负载。
func (d deviceList) Invoke(ctx context.Context, inv Invocation) ([]*v1.ContentBlock, error) {
	var nodes []*node.Info
	if d.nodes != nil {
		var err error
		nodes, err = d.nodes.List(ctx, node.Scope{BusinessLine: inv.BusinessLine, EndUser: inv.EndUser})
		if err != nil {
			return nil, fmt.Errorf("list devices: %w", err)
		}
	}
	var lines []string
	for _, n := range nodes { // Directory.List 按标签排序：结果确定
		if !isDevice(n) {
			continue
		}
		var tools []string
		for _, cs := range n.Capabilities {
			name := n.Label + "__" + cs.GetName()
			if matchAny(d.globs, cs.GetName()) && (d.callable == nil || d.callable[name]) {
				tools = append(tools, name)
			}
		}
		slices.Sort(tools)
		tools = slices.Compact(tools)
		var b strings.Builder
		b.WriteString("- " + n.Label)
		if n.Kind != "" {
			b.WriteString("（" + n.Kind + "）")
		}
		if n.Online {
			b.WriteString("，在线；")
		} else {
			b.WriteString("，离线（调用时会等它上线）；")
		}
		if len(tools) == 0 {
			b.WriteString("你没有可对它调用的工具")
		} else {
			b.WriteString("可用工具：" + strings.Join(tools, "、"))
		}
		lines = append(lines, b.String())
	}
	if len(lines) == 0 {
		return text("用户还没有接入任何设备。"), nil
	}
	return text(fmt.Sprintf("共 %d 台设备：\n%s", len(lines), strings.Join(lines, "\n"))), nil
}

// LimitDeviceList 把 tools 中 list_devices 列出的工具收窄到 tools 本身：只列出本 Run 确实能调用的工具名。
// Catalog.Tools 返回之前调用一次；委托的子 Session 与祖先的工具取交集之后再调用一次（runtime.Worker.tools），
// 否则子 Agent 会在结果中看到祖先不允许、调用时并不存在的工具。
func LimitDeviceList(tools []Tool) {
	i := slices.IndexFunc(tools, func(t Tool) bool { return t.Spec.Name == ListDevices })
	if i < 0 {
		return
	}
	d, ok := tools[i].Local.(deviceList)
	if !ok {
		return
	}
	names := make(map[string]bool, len(tools))
	for _, t := range tools {
		names[t.Spec.Name] = true
	}
	d.callable = names
	tools[i].Local = d
}

// isDevice 报告 Node 是否是用户的设备：平台的 ID 与标签不属于设备（node.Hub.Connect 已拒绝，这里防御此前写入的登记）。
func isDevice(n *node.Info) bool {
	return !node.Reserved(n.NodeID) && n.Label != SandboxLabel && n.Label != AgentLabel
}
