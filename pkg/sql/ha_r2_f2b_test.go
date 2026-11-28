package sql

// v2.0.9 R2 F2-b 回归：均衡统计只计活节点（DOWN 节点 region 单列 pending_failover）、
// SHOW NODES 状态改由心跳 LastSeen 实时派生（补 last_seen 列）。
//
// 覆盖面的由来（D4.5 §11 R2 FAIL）：
//   - 均衡极差把 DOWN 节点名下的陈旧归属也算进来，一个"不参与迁移的节点"支配了
//     max-min：计数偏高 → 每轮空跑（假不收敛）；计数偏低 → 判据提前收敛（假收敛），
//     真实偏斜被掩盖。修复后 min/max/spread/converged 只在活节点集合上计算，
//     DOWN 节点名下的 region 单列为 pending_failover（待回迁），不参与判定。
//   - SHOW NODES 回显注册表里的 State 快照，而该字段只在上一次心跳 tick 时被改写：
//     两次 tick 之间（乃至心跳循环未启动时）运维会看到"日志已判 DOWN、SHOW NODES
//     仍显示 UP"的矛盾。修复后 state 按 LastSeen + everUp 现算，与 heartbeatLoop.tick
//     的离线判定、均衡统计的 IsDown 完全同源，并原样输出 last_seen 作为派生依据。
//
// 本文件用例：
//   - TestR2F2LiveOnlySpread：node-c 30 / node-b 11 / node-a 10，node-c DOWN 时
//     spread=1 converged=true（旧实现 spread=20 假不收敛）；置 UP 后 spread=20
//     converged=false；两轮 pending_failover 分别为 30 与 0。
//   - TestR2F2ShowNodesHeartbeatSameSource：超时→DOWN、新鲜→UP、EverUp=false→UP、
//     显式 MarkDown 粘性→DOWN；SHOW NODES 逐行与 EffectiveState 一致。

import (
	"bytes"
	"reflect"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// r2f2bAssign 把一批 region 的归属整体置为 owner（只改路由视图，构造计数用）。
func r2f2bAssign(t *testing.T, ex *Executor, ids []uint64, owner string) {
	t.Helper()
	for _, rid := range ids {
		if err := ex.router.SetRegionNode(storage.ID(rid), owner); err != nil {
			t.Fatalf("SetRegionNode(%d, %s): %v", rid, owner, err)
		}
	}
}

// r2f2bObsWant 一轮均衡打点的期望值（round 与 summary 两处必须一致）。
type r2f2bObsWant struct {
	alive     int
	down      string
	pending   int
	minCount  int
	maxCount  int
	spread    int
	converged bool
	nodes     map[string]int
}

// r2f2bCheckObs 校验本轮 balance round / balance summary 两条打点的活节点口径。
func r2f2bCheckObs(t *testing.T, buf *bytes.Buffer, want r2f2bObsWant) {
	t.Helper()
	rounds := v209BalLogLines(buf, "sql: balance round:")
	if len(rounds) != 1 {
		t.Fatalf("balance round 打点行数 = %d，期望 1（log=%q）", len(rounds), buf.String())
	}
	summaries := v209BalLogLines(buf, "sql: balance summary:")
	if len(summaries) != 1 {
		t.Fatalf("balance summary 打点行数 = %d，期望 1（log=%q）", len(summaries), buf.String())
	}
	for _, line := range []string{rounds[0], summaries[0]} {
		fields, nodes := v209BalLogParse(t, line)
		if got := v209BalLogInt(t, fields, "alive_nodes", line); got != want.alive {
			t.Fatalf("alive_nodes = %d，期望 %d（line=%q）", got, want.alive, line)
		}
		if got := fields["down"]; got != want.down {
			t.Fatalf("down = %q，期望 %q（line=%q）", got, want.down, line)
		}
		if got := v209BalLogInt(t, fields, "pending_failover", line); got != want.pending {
			t.Fatalf("pending_failover = %d，期望 %d（line=%q）", got, want.pending, line)
		}
		if got := v209BalLogInt(t, fields, "min", line); got != want.minCount {
			t.Fatalf("min = %d，期望 %d（line=%q）", got, want.minCount, line)
		}
		if got := v209BalLogInt(t, fields, "max", line); got != want.maxCount {
			t.Fatalf("max = %d，期望 %d（line=%q）", got, want.maxCount, line)
		}
		if got := v209BalLogInt(t, fields, "spread", line); got != want.spread {
			t.Fatalf("spread = %d，期望 %d（line=%q）", got, want.spread, line)
		}
		if got := v209BalLogBool(t, fields, "converged", line); got != want.converged {
			t.Fatalf("converged = %v，期望 %v（line=%q）", got, want.converged, line)
		}
		if !reflect.DeepEqual(nodes, want.nodes) {
			t.Fatalf("nodes 计数 = %v，期望 %v（DOWN 节点不得出现在计数里；line=%q）", nodes, want.nodes, line)
		}
		if want.down != "-" {
			if _, ok := nodes[want.down]; ok {
				t.Fatalf("DOWN 节点 %s 不应出现在 nodes={} 计数里：%q", want.down, line)
			}
		}
	}
}

// TestR2F2LiveOnlySpread F2-b 验收：均衡计数 / 极差 / 收敛判定只计活节点。
//
// 布局：node-a(本机)=10、node-b=11、node-c=30。
//   - node-c DOWN：counts={node-a:10,node-b:11} → spread=1 converged=true，
//     node-c 名下 30 个 region 单列 pending_failover=30（旧实现把 30 计进极差，
//     spread=20 恒判不收敛，均衡每轮空跑）。
//   - node-c UP：counts={node-a:10,node-b:11,node-c:30} → spread=20 converged=false，
//     pending_failover 归零（DOWN 节点重新参与统计）。
func TestR2F2LiveOnlySpread(t *testing.T) {
	addrB := v209StartNode(t, "node-b")
	addrC := v209StartNode(t, "node-c")
	eng, ex := v209EnvWithSelfNode(t, "node-a",
		v209Peer{"node-b", addrB}, v209Peer{"node-c", addrC})
	// 本用例只考察「存活口径」本身：把心跳超时拉长，避免 LastSeen 随时间推进
	// 影响派生结果（存活与否完全由显式 State 决定），保证可复现。
	ex.mgr.SetHeartbeatTimeout(time.Hour)

	// 51 个显式 region：按 10 / 11 / 30 分布到 a / b / c。
	boundaries := make([]int64, 0, 50)
	for i := int64(2); i <= 51; i++ {
		boundaries = append(boundaries, i)
	}
	v209CreateSplit(t, eng, "users", 52, boundaries)
	ids := r2f1ExplicitRegionIDs(t, eng, "users")
	if len(ids) != 51 {
		t.Fatalf("显式 region 数 = %d，期望 51", len(ids))
	}
	r2f2bAssign(t, ex, ids[0:10], "node-a")
	r2f2bAssign(t, ex, ids[10:21], "node-b")
	r2f2bAssign(t, ex, ids[21:51], "node-c")
	if counts := ex.balanceRegionCounts(); counts["node-a"] != 10 || counts["node-b"] != 11 || counts["node-c"] != 30 {
		t.Fatalf("基线计数 = %v，期望 node-a=10 node-b=11 node-c=30", counts)
	}

	// 第一轮：node-c DOWN → 只按活节点判收敛，node-c 的 30 个 region 转 pending。
	r2f1MarkDown(t, ex, "node-c")
	buf := v209BalLogCapture(t)
	v209MustExec(t, eng, "BALANCE")
	r2f2bCheckObs(t, buf, r2f2bObsWant{
		alive: 2, down: "node-c", pending: 30,
		minCount: 10, maxCount: 11, spread: 1, converged: true,
		nodes: map[string]int{"node-a": 10, "node-b": 11},
	})

	// 第二轮：node-c 回 UP → 重新进入统计，极差回到 20，判据不再收敛。
	// 本机仍是活节点里最闲的（10 <= min(11,30)+1），故不会触发迁移，可复现。
	buf.Reset()
	r2f2MarkAllUp(t, ex)
	v209MustExec(t, eng, "BALANCE")
	r2f2bCheckObs(t, buf, r2f2bObsWant{
		alive: 3, down: "-", pending: 0,
		minCount: 10, maxCount: 30, spread: 20, converged: false,
		nodes: map[string]int{"node-a": 10, "node-b": 11, "node-c": 30},
	})
}

// r2f2bShowNodes 执行 SHOW NODES 并把结果整理为 node_id → (state, last_seen)。
func r2f2bShowNodes(t *testing.T, eng *Engine) map[string][2]string {
	t.Helper()
	res := v209MustExec(t, eng, "SHOW NODES")
	wantCols := []string{"node_id", "addr", "role", "state", "last_seen"}
	if !reflect.DeepEqual(res.Columns, wantCols) {
		t.Fatalf("SHOW NODES 列 = %v，期望 %v（F2-b 补 last_seen 列）", res.Columns, wantCols)
	}
	out := map[string][2]string{}
	for _, row := range res.Rows {
		if len(row) != len(wantCols) {
			t.Fatalf("SHOW NODES 行列数 = %d，期望 %d（row=%v）", len(row), len(wantCols), row)
		}
		out[row[0].S] = [2]string{row[3].S, row[4].S}
	}
	return out
}

// TestR2F2ShowNodesHeartbeatSameSource F2-b 验收：SHOW NODES 的 state 由心跳数据源
// 现算，与 EffectiveState 逐行一致；四种派生分支各覆盖一次。
func TestR2F2ShowNodesHeartbeatSameSource(t *testing.T) {
	eng, ex := v209Env(t, "node-a",
		v209Peer{"node-b", v209DeadAddr(t)},
		v209Peer{"node-c", v209DeadAddr(t)},
		v209Peer{"node-d", v209DeadAddr(t)})
	const timeout = 2 * time.Second
	ex.mgr.SetHeartbeatTimeout(timeout)
	if got := ex.mgr.HeartbeatTimeout(); got != timeout {
		t.Fatalf("HeartbeatTimeout() = %s，期望 %s（派生与心跳须同口径）", got, timeout)
	}

	now := time.Now()
	nowMs := now.UnixMilli()
	staleMs := now.Add(-30 * time.Second).UnixMilli()
	// node-a 本机；node-b 心跳新鲜；node-c 心跳已超时；node-d 注册但从未收到 PONG。
	ex.mgr.SetNodes([]cluster.NodeInfo{
		{ID: "node-a", Role: cluster.RoleData, State: cluster.StateUp, LastSeen: nowMs},
		{ID: "node-b", Role: cluster.RoleData, State: cluster.StateUp, LastSeen: nowMs},
		{ID: "node-c", Role: cluster.RoleData, State: cluster.StateUp, LastSeen: staleMs},
		{ID: "node-d", Role: cluster.RoleData, State: cluster.StateUp, LastSeen: 0},
	})
	ex.mgr.MarkHeartbeat("node-b", nowMs)   // everUp=true，LastSeen 新鲜 → UP
	ex.mgr.MarkHeartbeat("node-c", staleMs) // everUp=true，LastSeen 超时 → DOWN
	// node-d 不调用 MarkHeartbeat：everUp=false，走启动竞态防护 → UP。

	rows := r2f2bShowNodes(t, eng)

	// 逐行一致性：SHOW NODES 与 EffectiveState 对同一节点必须给出同一结论。
	for id, cells := range rows {
		if want := string(ex.mgr.EffectiveState(id)); cells[0] != want {
			t.Fatalf("SHOW NODES[%s].state = %q，EffectiveState = %q（状态源必须同源）", id, cells[0], want)
		}
	}

	// 分支覆盖：超时→DOWN、新鲜→UP、EverUp=false→UP、本机→UP。
	if got := rows["node-c"][0]; got != string(cluster.StateDown) {
		t.Fatalf("node-c(心跳超时) state = %q，期望 DOWN", got)
	}
	if got := rows["node-b"][0]; got != string(cluster.StateUp) {
		t.Fatalf("node-b(心跳新鲜) state = %q，期望 UP", got)
	}
	if got := rows["node-d"][0]; got != string(cluster.StateUp) {
		t.Fatalf("node-d(EverUp=false) state = %q，期望 UP（启动竞态防护）", got)
	}
	if got := rows["node-a"][0]; got != string(cluster.StateUp) {
		t.Fatalf("node-a(本机) state = %q，期望 UP", got)
	}

	// 反例守卫：注册表里 node-c 的 State 快照仍是 UP，旧实现会原样回显 UP。
	if n, ok := ex.mgr.GetNode("node-c"); !ok || n.State != cluster.StateUp {
		t.Fatalf("前置条件：注册表 node-c.State 快照应为 UP（陈旧快照），实际 %v/%v", n.State, ok)
	}

	// last_seen 列如实暴露派生依据：从未收到 PONG 输出 "-"，否则为本地时间。
	if got := rows["node-d"][1]; got != "-" {
		t.Fatalf("node-d last_seen = %q，期望 \"-\"（从未收到心跳）", got)
	}
	wantSeen := time.UnixMilli(staleMs).Format("2006-01-02 15:04:05")
	if got := rows["node-c"][1]; got != wantSeen {
		t.Fatalf("node-c last_seen = %q，期望 %q", got, wantSeen)
	}

	// 显式 MarkDown 粘性：心跳新鲜也必须判 DOWN（与 heartbeatLoop.tick 一致），
	// 且 SHOW NODES 同步反映该结论。
	ex.mgr.MarkDown("node-b")
	rows = r2f2bShowNodes(t, eng)
	if got := rows["node-b"][0]; got != string(cluster.StateDown) {
		t.Fatalf("显式 MarkDown 后 SHOW NODES[node-b].state = %q，期望 DOWN", got)
	}
	if want := string(ex.mgr.EffectiveState("node-b")); rows["node-b"][0] != want {
		t.Fatalf("MarkDown 后 SHOW NODES[node-b].state = %q，EffectiveState = %q", rows["node-b"][0], want)
	}
}
