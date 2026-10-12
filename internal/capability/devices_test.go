package capability_test

import (
	"context"
	"strings"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/model"
	"yanshi/internal/node"
)

type deviceFixture struct {
	t     *testing.T
	ctx   context.Context
	clk   *clock.Fake
	dir   node.Directory
	scope node.Scope
	gens  map[string]uint64
}

func newDeviceFixture(t *testing.T) *deviceFixture {
	clk := clock.NewFake(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	return &deviceFixture{t: t, ctx: context.Background(), clk: clk, dir: node.NewMemDirectory(clk),
		scope: node.Scope{BusinessLine: "bl", EndUser: "u"}, gens: map[string]uint64{}}
}

func (f *deviceFixture) register(id, label, kind string, caps ...string) {
	f.t.Helper()
	var specs []*v1.CapabilitySpec
	for _, c := range caps {
		specs = append(specs, &v1.CapabilitySpec{Name: c, InputSchemaJson: `{"type":"object"}`})
	}
	_, gen, err := f.dir.Register(f.ctx, node.Info{NodeID: id, Scope: f.scope, Label: label, Kind: kind, Capabilities: specs})
	if err != nil {
		f.t.Fatal(err)
	}
	f.gens[id] = gen
}

func (f *deviceFixture) offline(id string) {
	f.t.Helper()
	if err := f.dir.SetOffline(f.ctx, id, f.gens[id]); err != nil {
		f.t.Fatal(err)
	}
}

// list 解析 allow 下的 list_devices 并调用，返回结果文字。
func (f *deviceFixture) list(c *capability.Catalog, allow ...string) string {
	f.t.Helper()
	tool, err := c.Resolve(f.ctx, capability.Target{Scope: f.scope, SessionID: "s"}, allow, capability.ListDevices)
	if err != nil || tool == nil || tool.Local == nil {
		f.t.Fatalf("resolve list_devices = %v, %v", tool, err)
	}
	return invoke(f.t, f.ctx, f.scope, tool)
}

func invoke(t *testing.T, ctx context.Context, scope node.Scope, tool *capability.Tool) string {
	t.Helper()
	out, err := tool.Local.Invoke(ctx, capability.Invocation{SessionID: "s", CallID: "c", Arguments: "{}",
		BusinessLine: scope.BusinessLine, EndUser: scope.EndUser})
	if err != nil {
		t.Fatal(err)
	}
	return model.Text(out)
}

func TestListDevicesSpec(t *testing.T) {
	f := newDeviceFixture(t)
	c := &capability.Catalog{Local: capability.NewRegistry(), Nodes: f.dir}
	tools, err := c.Tools(f.ctx, capability.Target{Scope: f.scope}, []string{"list_devices"})
	if err != nil || len(tools) != 1 {
		t.Fatalf("tools = %v, %v", tools, err)
	}
	s := tools[0].Spec
	if s.Name != "list_devices" || !s.Idempotent || s.Risk != v1.Risk_RISK_LOW || tools[0].Local == nil || tools[0].RequiresApproval() {
		t.Fatalf("spec %+v", s)
	}
	if got := f.list(c, "list_devices"); got != "用户还没有接入任何设备。" {
		t.Fatalf("no devices: %q", got)
	}
}

// 有设备时逐台列出标签、类型、在线状态与本 Run 能调用的工具（按白名单的设备通配过滤）；设备按标签、工具按名称排序。
func TestListDevicesLists(t *testing.T) {
	f := newDeviceFixture(t)
	f.register("n1", "macbook", "pc", "read_file", "list_dir", "send_message")
	f.register("n2", "iphone", "phone", "set_alarm", "send_sms")
	f.register("n3", "watch", "watch", "get_heart_rate")
	f.offline("n2")
	c := &capability.Catalog{Local: capability.NewRegistry(), Nodes: f.dir}
	got := f.list(c, "list_devices", "device:*alarm*", "device:read_file", "device:list_dir")
	want := "共 3 台设备：\n" +
		"- iphone（phone），离线（调用时会等它上线）；可用工具：iphone__set_alarm\n" +
		"- macbook（pc），在线；可用工具：macbook__list_dir、macbook__read_file\n" +
		"- watch（watch），在线；你没有可对它调用的工具"
	if got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	// 没有任何设备通配：设备照样列出，只是没有可调用的工具。
	if got := f.list(c, "list_devices"); !strings.Contains(got, "- macbook（pc），在线；你没有可对它调用的工具") || strings.Contains(got, "__") {
		t.Fatalf("without device globs: %q", got)
	}
}

// staticDir 原样返回给定的登记，模拟此前写入、未经 Hub 校验的记录。
type staticDir struct {
	node.Directory
	list []*node.Info
}

func (d staticDir) List(context.Context, node.Scope) ([]*node.Info, error) { return d.list, nil }

// 平台的 Node ID 与沙箱、委托的标签不是设备，不列出（Hub 已拒绝这样接入，这里防御此前写入的登记）。
func TestListDevicesSkipsPlatformNodes(t *testing.T) {
	f := newDeviceFixture(t)
	caps := []*v1.CapabilitySpec{{Name: "read_file"}}
	dir := staticDir{list: []*node.Info{
		{NodeID: "@user", Label: "me", Kind: "user", Online: true, Capabilities: caps},
		{NodeID: "n2", Label: "agent", Kind: "pc", Online: true, Capabilities: caps},
		{NodeID: "n3", Label: "macbook", Kind: "pc", Online: true, Capabilities: caps},
		{NodeID: "n1", Label: "sandbox", Kind: "pc", Online: true, Capabilities: caps},
		{NodeID: "sbx_s1", Label: "box", Kind: "sandbox", Online: true, Capabilities: caps},
	}}
	got := f.list(&capability.Catalog{Local: capability.NewRegistry(), Nodes: dir}, "list_devices", "device:*")
	if got != "共 1 台设备：\n- macbook（pc），在线；可用工具：macbook__read_file" {
		t.Fatalf("platform nodes listed: %q", got)
	}
}

// 没有 Node 目录（Catalog.Nodes 为 nil）时 list_devices 仍可用，回答没有设备。
func TestListDevicesWithoutDirectory(t *testing.T) {
	f := newDeviceFixture(t)
	if got := f.list(&capability.Catalog{Local: capability.NewRegistry()}, "list_devices", "device:*"); got != "用户还没有接入任何设备。" {
		t.Fatalf("got %q", got)
	}
}

// 在线状态不经 Node 列表的缓存：缓存期内设备下线、上线，结果立即反映。缓存期内新登记的设备列出，但它的工具要到缓存
// 过期、确实能调用之后才列出。
func TestListDevicesBypassesCache(t *testing.T) {
	f := newDeviceFixture(t)
	f.register("n1", "macbook", "pc", "read_file")
	dir := &countingDir{Directory: f.dir}
	c := &capability.Catalog{Local: capability.NewRegistry(), Nodes: dir, NodeCacheTTL: 10 * time.Second, Clock: f.clk}
	allow := []string{"list_devices", "device:*"}
	target := capability.Target{Scope: f.scope, SessionID: "s"}
	tool, err := c.Resolve(f.ctx, target, allow, capability.ListDevices)
	if err != nil || tool == nil {
		t.Fatal(tool, err)
	}
	if got := invoke(t, f.ctx, f.scope, tool); !strings.Contains(got, "macbook（pc），在线；可用工具：macbook__read_file") {
		t.Fatalf("online: %q", got)
	}
	f.offline("n1")
	if got := f.list(c, allow...); !strings.Contains(got, "macbook（pc），离线") {
		t.Fatalf("went offline within the cache TTL: %q", got)
	}
	f.register("n1", "macbook", "pc", "read_file")
	f.register("n2", "iphone", "phone", "set_alarm")
	got := f.list(c, allow...)
	if !strings.Contains(got, "macbook（pc），在线") || !strings.Contains(got, "- iphone（phone），在线；你没有可对它调用的工具") {
		t.Fatalf("back online / new device within the cache TTL: %q", got)
	}
	f.clk.Advance(10 * time.Second)
	if got := f.list(c, allow...); !strings.Contains(got, "iphone（phone），在线；可用工具：iphone__set_alarm") {
		t.Fatalf("after the TTL: %q", got)
	}
}

// LimitDeviceList 把列出的工具收窄到给定的工具列表：委托的子 Run 与祖先取交集之后，结果中只出现确实能调用的工具。
func TestLimitDeviceList(t *testing.T) {
	f := newDeviceFixture(t)
	f.register("n1", "macbook", "pc", "read_file", "write_file")
	c := &capability.Catalog{Local: capability.NewRegistry(), Nodes: f.dir}
	tools, err := c.Tools(f.ctx, capability.Target{Scope: f.scope}, []string{"list_devices", "device:*"})
	if err != nil {
		t.Fatal(err)
	}
	var kept []capability.Tool
	for _, tool := range tools {
		if tool.Spec.Name != "macbook__write_file" {
			kept = append(kept, tool)
		}
	}
	capability.LimitDeviceList(kept)
	if got := invoke(t, f.ctx, f.scope, &kept[0]); !strings.Contains(got, "可用工具：macbook__read_file") || strings.Contains(got, "write_file") {
		t.Fatalf("narrowed: %q", got)
	}
	// 原来的列表不受影响（Local 是值，收窄的是副本）。
	if got := invoke(t, f.ctx, f.scope, &tools[0]); !strings.Contains(got, "macbook__write_file") {
		t.Fatalf("original: %q", got)
	}
}
