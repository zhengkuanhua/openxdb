package cluster

// v2.0.9 R2 F2-b 回归（cluster 侧）：节点状态派生与心跳 tick 同源。
//
// 背景（D4.5 §11 R2 FAIL）：注册表里的 NodeInfo.State 只是"上一次心跳 tick 写下的
// 快照"，两次 tick 之间（或心跳循环未启动、已被 Stop 之后）它恒定不变。SHOW NODES
// 直接回显该字段，于是运维会看到「日志已判 DOWN、SHOW NODES 仍显示 UP」的矛盾。
//
// F2-b 的修法是新增 DerivedState/EffectiveState：状态按 LastSeen + everUp 在读取
// 时刻现算，且派生规则与 heartbeatLoop.tick 的离线判定逐条对齐（本节点恒 UP、
// 未注册恒 UP、显式 DOWN 粘性、EverUp=false 防护、now-LastSeen>timeout 判 DOWN）。
// 本用例锁死两点：
//  1. 四种派生分支 + 超时口径的读写一致（SetHeartbeatTimeout / HeartbeatTimeout）；
//  2. 同一份注册表下，「派生结论」与「跑一轮真实 tick 写下的结论」完全一致——
//     若将来有人改了 tick 的判定而不同步派生逻辑，本用例会立即失败。

import (
	"reflect"
	"testing"
	"time"
)

// v209r2DeadAddr 返回一个必然拒绝连接的本地地址（tick 探活失败即交给超时判定）。
const v209r2DeadAddr = "127.0.0.1:1"

// TestR2F2DerivedStateSameSourceAsHeartbeatTick 校验派生状态口径与心跳 tick 同源。
func TestR2F2DerivedStateSameSourceAsHeartbeatTick(t *testing.T) {
	m := NewManager("node-a")

	// 超时口径：默认值、显式设置、d<=0 回落默认值（StartHeartbeat 与派生共用）。
	if got := m.HeartbeatTimeout(); got != DefaultHeartbeatTimeout {
		t.Fatalf("默认 HeartbeatTimeout = %s，期望 %s", got, DefaultHeartbeatTimeout)
	}
	const timeout = 2 * time.Second
	m.SetHeartbeatTimeout(timeout)
	if got := m.HeartbeatTimeout(); got != timeout {
		t.Fatalf("SetHeartbeatTimeout 后 = %s，期望 %s", got, timeout)
	}
	m.SetHeartbeatTimeout(0)
	if got := m.HeartbeatTimeout(); got != DefaultHeartbeatTimeout {
		t.Fatalf("SetHeartbeatTimeout(0) 后 = %s，期望回落默认 %s", got, DefaultHeartbeatTimeout)
	}
	m.SetHeartbeatTimeout(timeout)

	now := time.Now()
	nowMs := now.UnixMilli()
	staleMs := now.Add(-30 * time.Second).UnixMilli()
	// node-b 心跳新鲜；node-c 心跳已超时；node-d 注册后从未收到 PONG。
	m.SetNodes([]NodeInfo{
		{ID: "node-a", Addr: "127.0.0.1:9", Role: RoleData, State: StateUp, LastSeen: nowMs},
		{ID: "node-b", Addr: v209r2DeadAddr, Role: RoleData, State: StateUp, LastSeen: nowMs},
		{ID: "node-c", Addr: v209r2DeadAddr, Role: RoleData, State: StateUp, LastSeen: staleMs},
		{ID: "node-d", Addr: v209r2DeadAddr, Role: RoleData, State: StateUp, LastSeen: 0},
	})
	m.MarkHeartbeat("node-b", nowMs)   // everUp=true + 新鲜 → UP
	m.MarkHeartbeat("node-c", staleMs) // everUp=true + 超时 → DOWN
	// node-d 不 MarkHeartbeat：everUp=false，走启动竞态防护 → UP。

	want := map[string]NodeState{
		"node-a": StateUp,   // 本节点恒 UP
		"node-b": StateUp,   // 心跳新鲜
		"node-c": StateDown, // 心跳超时
		"node-d": StateUp,   // EverUp=false 启动竞态防护
		"ghost":  StateUp,   // 未注册视作本地（单机语义）
	}
	for id, expect := range want {
		if got := m.DerivedState(id, now); got != expect {
			t.Fatalf("DerivedState(%s) = %q，期望 %q", id, got, expect)
		}
		if got := m.EffectiveState(id); got != expect {
			t.Fatalf("EffectiveState(%s) = %q，期望 %q", id, got, expect)
		}
		if got := m.IsDown(id); got != (expect == StateDown) {
			t.Fatalf("IsDown(%s) = %v，与派生状态 %q 不一致", id, got, expect)
		}
	}

	// 显式 DOWN 粘性：权重高于 LastSeen 新鲜度；收到 PONG 后（MarkHeartbeat）才回 UP。
	m.MarkDown("node-b")
	if got := m.EffectiveState("node-b"); got != StateDown {
		t.Fatalf("MarkDown 后 EffectiveState(node-b) = %q，期望 DOWN（显式 DOWN 粘性）", got)
	}
	m.MarkHeartbeat("node-b", time.Now().UnixMilli())
	if got := m.EffectiveState("node-b"); got != StateUp {
		t.Fatalf("收到新 PONG 后 EffectiveState(node-b) = %q，期望回 UP", got)
	}

	// 同源验证：先取派生结论，再跑一轮真实 tick（三个对端均为拒绝连接的死地址），
	// tick 写回的 DOWN 集合必须与派生 DOWN 集合完全一致。
	before := map[string]bool{}
	for _, n := range m.ListNodes() {
		before[n.ID] = m.DerivedState(n.ID, time.Now()) == StateDown
	}
	h := newHeartbeatLoop(m, time.Second, m.HeartbeatTimeout())
	h.tick()
	h.stop()
	after := map[string]bool{}
	for _, n := range m.ListNodes() {
		after[n.ID] = n.State == StateDown
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("派生 DOWN 集合 %v 与心跳 tick 判定 %v 不一致（两处口径分叉）", before, after)
	}
	if !after["node-c"] {
		t.Fatalf("心跳超时的 node-c 经 tick 后应为 DOWN，实际 %v", m.ListNodes())
	}
	if after["node-b"] || after["node-d"] || after["node-a"] {
		t.Fatalf("新鲜 / EverUp=false / 本节点不得被判 DOWN，实际 %v", after)
	}
}
