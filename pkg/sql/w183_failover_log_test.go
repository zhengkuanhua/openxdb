// W18-3：failover 候选失败日志的地址可观测性测试。
//
// 背景（W18-2 三节点真机复测日志错位）：
//
//	`sql: failover candidate node-a failed for region 9223372036854777247:
//	 dial tcp 192.168.100.202:7791: connect: connection refused`
//
// 候选名是 node-a，拨号地址却属另一台主机（201=node-a / 202=node-b /
// 203=node-c）。旧日志只打候选名、不打其注册地址，无法区分两种成因：
//  1. 注册表里该 node id 的地址本身指向别的主机（同 node_id 重复注册、ADD NODE
//     填了别人地址、镜像数据目录带来的陈旧 m:nodes）——属部署/注册表污染；
//  2. 日志字段配错（候选名与实际拨号目标不同步），属代码缺陷。
//
// 修复后日志形如 `candidate node-a (addr=192.168.100.201:7791) failed for region`
// `...: dial tcp 192.168.100.202:7791: ... [addr-mismatch: dial=192.168.100.202:7791]`，
// 有 addr-mismatch 即指向成因 1，无标记说明候选名与拨号目标自洽。
package sql

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// TestW183DialTargetFromErr 覆盖网路拨号错误文本的目标地址提取（含 IPv4/IPv6/无拨号）。
func TestW183DialTargetFromErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"ipv4", errors.New("dial tcp 192.168.100.202:7791: connect: connection refused"), "192.168.100.202:7791"},
		{"ipv4-timeout", errors.New("dial tcp 10.0.0.9:7791: i/o timeout"), "10.0.0.9:7791"},
		{"ipv6", errors.New("dial tcp [::1]:7791: connect: connection refused"), "[::1]:7791"},
		{"wrapped", fmt.Errorf("cluster: push failed: %w", errors.New("dial tcp 192.168.100.203:7791: connect: connection refused")), "192.168.100.203:7791"},
		{"no-dial", errors.New("sql: stale region epoch 1 (term 0) < known 9 (term 0) (rid=3)"), ""},
		{"nil", nil, ""},
	}
	for _, c := range cases {
		if got := dialTargetFromErr(c.err); got != c.want {
			t.Fatalf("%s: dialTargetFromErr = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestW183FailoverTargetAddrHint 校验候选日志后缀：已注册打地址、地址与拨号不一致
// 打 addr-mismatch 标记、未注册明确标注（而非静默省略）。
func TestW183FailoverTargetAddrHint(t *testing.T) {
	mgr := cluster.NewManager("node-a")
	// 本机条目由 RegisterSelf 写入（RegisterPeer 对自身 ID 直接忽略）；
	// failover 候选常含本机，日志必须同样能解析出自身链路地址。
	mgr.RegisterSelf("192.168.100.201:7791")
	mgr.RegisterPeer("node-b", "192.168.100.202:7791")
	e := &Executor{selfID: "node-a", mgr: mgr}

	// 情形 1：注册地址与拨号目标一致 → 只带地址，无 mismatch 标记。
	hint := e.failoverTargetAddrHint("node-a", errors.New("dial tcp 192.168.100.201:7791: connect: connection refused"))
	if !strings.Contains(hint, "addr=192.168.100.201:7791") {
		t.Fatalf("候选日志应带注册地址，实际 %q", hint)
	}
	if strings.Contains(hint, "addr-mismatch") {
		t.Fatalf("地址与拨号一致时不应标 addr-mismatch，实际 %q", hint)
	}

	// 情形 2：候选名 node-a 却拨 202（node-b 的地址）→ 必须标 addr-mismatch，
	// 这正是 W18-2 复测里"候选节点名与集群地址错位"的可观测形态。
	hint = e.failoverTargetAddrHint("node-a", errors.New("dial tcp 192.168.100.202:7791: connect: connection refused"))
	if !strings.Contains(hint, "addr=192.168.100.201:7791") {
		t.Fatalf("候选日志应带注册地址，实际 %q", hint)
	}
	if !strings.Contains(hint, "[addr-mismatch: dial=192.168.100.202:7791]") {
		t.Fatalf("地址与拨号不一致时必须标注 mismatch，实际 %q", hint)
	}

	// 情形 3：非网络错误（如 epoch 拒绝）→ 只带地址，不误标 mismatch。
	hint = e.failoverTargetAddrHint("node-b", errors.New("sql: stale region epoch 1 (term 0) < known 9 (term 0) (rid=3)"))
	if !strings.Contains(hint, "addr=192.168.100.202:7791") || strings.Contains(hint, "addr-mismatch") {
		t.Fatalf("非拨号错误的后缀不符合预期: %q", hint)
	}

	// 情形 4：候选未注册 → 明确标注，便于识别注册表缺项而非脏地址。
	hint = e.failoverTargetAddrHint("node-z", errors.New("dial tcp 192.168.100.209:7791: connect: connection refused"))
	if !strings.Contains(hint, "addr=<unregistered>") {
		t.Fatalf("未注册候选应显式标注，实际 %q", hint)
	}

	// 情形 5：未装配集群（单机）→ 后缀为空，日志保持旧形态（零回归）。
	bare := &Executor{selfID: "node-a"}
	if got := bare.failoverTargetAddrHint("node-a", errors.New("boom")); got != "" {
		t.Fatalf("单机模式不应改变日志形态，实际 %q", got)
	}
}

// TestW183RegisterPeerAddrChangeKeepsLatest 注册表地址变更留痕不改变覆盖语义：
// 节点换地址后 NodeAddr 返回最新地址（failover 拨号依赖此路径），旧地址不再生效。
func TestW183RegisterPeerAddrChangeKeepsLatest(t *testing.T) {
	mgr := cluster.NewManager("node-a")
	mgr.RegisterPeer("node-b", "192.168.100.202:7791")
	mgr.RegisterPeer("node-b", "192.168.100.212:7791")
	addr, err := mgr.NodeAddr("node-b")
	if err != nil {
		t.Fatalf("NodeAddr: %v", err)
	}
	if addr != "192.168.100.212:7791" {
		t.Fatalf("地址变更后应取最新地址，实际 %q", addr)
	}
}
