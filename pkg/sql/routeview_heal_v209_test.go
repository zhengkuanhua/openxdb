package sql

// v2.0.9 R2 F3+（自愈）回归用例：未收敛必动作 + 归属视图按权威值覆盖。
//
// 缺陷背景（D4.5 §11.11 P5 真机现场）：三机 43 region 终态 node-a/c 为 {15,14,14}，
// node-b 长停 {16,14,13}；node-b 每 tick 输出
// `converged=false spread=3 ... reason=converged migrated=0 action=skip-no-spread`，
// 判定未收敛却自称收敛且不做任何动作；三端视图差异（含 region -9223372036854775782）
// 永久残留，只能人工 BALANCE / 重启缓解。
//
// 根因两条：
//  1. 收敛口径错：balanceRun 只比"本机 vs 最轻对端"（localCount <= minRegions+1）
//     就判定无事可做并把 reason 硬编码为 converged，而 converged 字段按全局活节点
//     极差计算——同一行自相矛盾，且该分支不落任何动作；
//  2. 自愈通道缺失：均衡是"推式"的，既不纠正他端陈旧视图，也无人纠正自己，更不会
//     请最重节点重分配，"我不动、他也不动"的僵局无人打破。
//
// 本文件覆盖的验收点：
//   - TestV209ReconcileRouteViewOwnersPicksAuthoritative：多数票覆盖 / 高纪元不被降级 /
//     各端一致不改写 / 1:1 并列时两端各自裁决得到同一结论；
//   - TestV209RouteViewHealOverridesStaleOwner：陈旧端经对端权威视图改写 owner 并落盘，
//     重复执行幂等；
//   - TestV209BalanceNotConvergedMustAct：全局极差 > 阈值且本机无超额可迁时，不得输出
//     reason=converged，必须落重同步/重分配动作并计数；
//   - TestV209BalanceConvergedKeepsConvergedReason：真收敛时仍输出 reason=converged，
//     防止"反向过纠"把正常收敛判成未收敛；
//   - TestV209PeerRebalanceRequestTriggersBalance：对端重分配请求能驱动本机跑一轮均衡；
//     自动均衡关闭时请求被忽略（等价 v2.0.8 仅手动 BALANCE）。

import (
	"net"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/storage/btree"
)

// v209RouteViewPeer 起一个只提供归属视图拉取的进程内集群节点，返回监听地址与其
// router 句柄（可在建表拿到 region id 之后再注入视图）。
func v209RouteViewPeer(t *testing.T, id string) (string, *sharding.Router) {
	t.Helper()
	r := sharding.NewRouter()
	srv := cluster.NewServer(btree.NewKV(32), id)
	srv.SetRouter(r)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("%s listen: %v", id, err)
	}
	addr, err := srv.Serve(ln)
	if err != nil {
		t.Fatalf("%s Serve: %v", id, err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return addr, r
}

// v209ExplicitRegionIDs 表当前显式 region id（升序，便于按位置指派 owner）。
func v209ExplicitRegionIDs(t *testing.T, eng *Engine, table string) []storage.ID {
	t.Helper()
	rs, err := eng.ListRegions(table)
	if err != nil {
		t.Fatalf("ListRegions(%s): %v", table, err)
	}
	ids := make([]storage.ID, 0, len(rs))
	for _, r := range rs {
		if r.Explicit {
			ids = append(ids, r.RegionID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if len(ids) == 0 {
		t.Fatalf("ListRegions(%s): 无显式 region", table)
	}
	return ids
}

// v209AssignOwners 建表切分出 len(owners) 个 region，并按顺序写入归属，构造任意布局。
func v209AssignOwners(t *testing.T, ex *Executor, eng *Engine, table string, owners ...string) []storage.ID {
	t.Helper()
	bounds := make([]int64, 0, len(owners)-1)
	for i := 1; i < len(owners); i++ {
		bounds = append(bounds, int64(i*4))
	}
	v209CreateSplit(t, eng, table, 8+4*len(owners), bounds)
	ids := v209ExplicitRegionIDs(t, eng, table)
	if len(ids) != len(owners) {
		t.Fatalf("region 数 = %d, want %d", len(ids), len(owners))
	}
	for i, owner := range owners {
		if err := ex.router.SetRegionNode(ids[i], owner); err != nil {
			t.Fatalf("SetRegionNode(%d, %q): %v", ids[i], owner, err)
		}
	}
	return ids
}

// v209RegisterNodes 在建表之后把本节点与对端登记进集群注册表（ListNodes / 存活判定
// 的数据源）。必须在建表之后调用：建表时 implicitRouteOwner 取 ListNodes 中字典序最小
// 的节点，若先登记 node-a，隐式整表 region 会被判给 node-a，本机 INSERT 直接打远端。
func v209RegisterNodes(t *testing.T, ex *Executor, selfID string, peers ...v209Peer) {
	t.Helper()
	now := time.Now().UnixMilli()
	nodes := []cluster.NodeInfo{
		{ID: selfID, Role: cluster.RoleData, State: cluster.StateUp, DataReady: true, LastSeen: now},
	}
	for _, p := range peers {
		ex.mgr.RegisterPeer(p.id, p.addr)
		nodes = append(nodes, cluster.NodeInfo{
			ID: p.id, Addr: p.addr, Role: cluster.RoleData, State: cluster.StateUp,
			DataReady: true, LastSeen: now,
		})
	}
	ex.mgr.SetNodes(nodes)
}

// v209RouteView 构造对端归属视图（单条 region）。
func v209RouteView(rid storage.ID, node string, epoch uint64) []sharding.RegionInfo {
	return []sharding.RegionInfo{{
		RegionID: rid, TableID: 1, Node: node, RegionEpoch: epoch, Explicit: true,
	}}
}

// TestV209ReconcileRouteViewOwnersPicksAuthoritative 覆盖权威 owner 裁决的四条规则。
func TestV209ReconcileRouteViewOwnersPicksAuthoritative(t *testing.T) {
	const rid storage.ID = 7
	self := func(node string, epoch uint64) map[storage.ID]sharding.RegionInfo {
		return map[storage.ID]sharding.RegionInfo{
			rid: {RegionID: rid, TableID: 1, Node: node, RegionEpoch: epoch, Explicit: true},
		}
	}

	cases := []struct {
		name     string
		self     map[storage.ID]sharding.RegionInfo
		peers    []map[storage.ID]sharding.RegionInfo
		wantTo   string
		wantEpo  uint64
		wantNoop bool
	}{
		{
			name:    "多数票覆盖（两端认为 node-a，本机认为 node-b）",
			self:    self("node-b", 3),
			peers:   []map[storage.ID]sharding.RegionInfo{self("node-a", 3), self("node-a", 3)},
			wantTo:  "node-a",
			wantEpo: 4,
		},
		{
			// v2.6.0 A-4：本机是唯一主张者、全体存活对端一致指向他人时，不再用
			// 不可比的本地 epoch 死守，改判交由统一裁决（授权层用快照 owner 兜底，
			// 防止把 term 内已接管给别人的归属改回去）。
			name:    "本机单方高纪元不再压过对端共识（A-4 单方主张）",
			self:    self("node-b", 9),
			peers:   []map[storage.ID]sharding.RegionInfo{self("node-a", 2), self("node-a", 2)},
			wantTo:  "node-a",
			wantEpo: 3,
		},
		{
			// 本机主张被至少一个存活对端背书时，高纪元仍受保护，不得降级。
			name:     "本机纪元更高且有一端背书时不降级",
			self:     self("node-b", 9),
			peers:    []map[storage.ID]sharding.RegionInfo{self("node-b", 2), self("node-a", 2)},
			wantNoop: true,
		},
		{
			name:    "对端纪元更高时覆盖（哪怕对端只有一票）",
			self:    self("node-b", 1),
			peers:   []map[storage.ID]sharding.RegionInfo{self("node-a", 5)},
			wantTo:  "node-a",
			wantEpo: 6,
		},
		{
			name:     "各端一致不改写",
			self:     self("node-a", 3),
			peers:    []map[storage.ID]sharding.RegionInfo{self("node-a", 3), self("node-a", 3)},
			wantNoop: true,
		},
		{
			name:     "对端无该 region 时不改写（只有一端有值不算分歧）",
			self:     self("node-b", 3),
			peers:    []map[storage.ID]sharding.RegionInfo{{}},
			wantNoop: true,
		},
		{
			name:     "本机无归属（Node 为空）不参与改写",
			self:     self("", 0),
			peers:    []map[storage.ID]sharding.RegionInfo{self("node-a", 3), self("node-a", 3)},
			wantNoop: true,
		},
		{
			name:    "1:1 并列时按 NodeID 字典序裁决（两端各自裁决结论一致）",
			self:    self("node-b", 2),
			peers:   []map[storage.ID]sharding.RegionInfo{self("node-a", 2)},
			wantTo:  "node-a",
			wantEpo: 3,
		},
	}

	for _, c := range cases {
		got := reconcileRouteViewOwners(c.self, c.peers)
		if c.wantNoop {
			if len(got) != 0 {
				t.Fatalf("%s: 期望不改写，实得 %+v", c.name, got)
			}
			continue
		}
		if len(got) != 1 {
			t.Fatalf("%s: 改写条数 = %d, want 1 (%+v)", c.name, len(got), got)
		}
		if got[0].To != c.wantTo || got[0].Epoch != c.wantEpo {
			t.Fatalf("%s: 改写 = {to:%s epoch:%d}, want {to:%s epoch:%d}",
				c.name, got[0].To, got[0].Epoch, c.wantTo, c.wantEpo)
		}
	}

	// 裁决对称性：多数方视角不改写、少数方视角改写，两端最终落到同一 owner。
	if got := reconcileRouteViewOwners(self("node-a", 2),
		[]map[storage.ID]sharding.RegionInfo{self("node-b", 2)}); len(got) != 0 {
		t.Fatalf("多数方（node-a）不该改写，实得 %+v", got)
	}
}

// TestV209RouteViewHealOverridesStaleOwner 陈旧端按对端权威视图改写归属：
// 现场形态就是"单侧陈旧"——node-b 的 {16,14,13} 与 a/c 的 {15,14,14} 只差少量 region。
func TestV209RouteViewHealOverridesStaleOwner(t *testing.T) {
	addrA, rA := v209RouteViewPeer(t, "node-a")
	addrC, rC := v209RouteViewPeer(t, "node-c")
	eng, ex := v209Env(t, "node-b")

	ids := v209AssignOwners(t, ex, eng, "heal_t", "node-b", "node-b")
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: addrA},
		v209Peer{id: "node-c", addr: addrC},
	)
	stale, consistent := ids[0], ids[1]

	// 对端权威视图：stale 归 node-a（epoch 5）；consistent 三端一致归 node-b。
	rA.SetRegions(1, append(v209RouteView(stale, "node-a", 5), v209RouteView(consistent, "node-b", 5)...))
	rC.SetRegions(1, append(v209RouteView(stale, "node-a", 5), v209RouteView(consistent, "node-b", 5)...))

	buf := v209BalLogCapture(t)
	if healed := ex.healRouteViewsFromPeers("unit-heal"); healed != 1 {
		t.Fatalf("heal 条数 = %d, want 1（陈旧条目应被纠正，日志：%q）", healed, buf.String())
	}
	rg, found := ex.router.FindRegion(stale)
	if !found {
		t.Fatalf("FindRegion(%d) 未命中", stale)
	}
	if rg.Node != "node-a" {
		t.Fatalf("陈旧条目 owner = %q, want node-a（陈旧端必须按权威值自愈）", rg.Node)
	}
	if rg.RegionEpoch != 6 {
		t.Fatalf("自愈后 epoch = %d, want 6（权威 epoch+1）", rg.RegionEpoch)
	}
	if rg2, _ := ex.router.FindRegion(consistent); rg2.Node != "node-b" {
		t.Fatalf("一致条目 owner 被误改 = %q, want node-b", rg2.Node)
	}
	if lines := v209BalLogLines(buf, "sql: route view heal(unit-heal): rid="); len(lines) != 1 {
		t.Fatalf("自愈日志条数 = %d, want 1 (%q)", len(lines), buf.String())
	}

	// 幂等：各端此时已一致，再跑一次不得继续改写。
	if healed := ex.healRouteViewsFromPeers("unit-heal"); healed != 0 {
		t.Fatalf("重复自愈条数 = %d, want 0（幂等）", healed)
	}
}

// TestV209BalanceNotConvergedMustAct 覆盖主缺陷：未收敛必动作且不得自称 converged。
//
// 现场等价布局：node-a 4 / node-b 2 / node-c 1，本机 node-b 位于中间、无超额可迁，
// 全局极差 3 > balanceConvergedSpread。旧实现在此输出 reason=converged +
// action=skip-no-spread 后直接返回，视图差异与偏斜永久残留。
func TestV209BalanceNotConvergedMustAct(t *testing.T) {
	eng, ex := v209Env(t, "node-b")
	v209AssignOwners(t, ex, eng, "skew_t",
		"node-a", "node-a", "node-a", "node-a", "node-b", "node-b", "node-c")
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: v209DeadAddr(t)},
		v209Peer{id: "node-c", addr: v209DeadAddr(t)},
	)

	buf := v209BalLogCapture(t)
	if _, err := ex.balanceRun(false); err != nil {
		t.Fatalf("balanceRun: %v", err)
	}

	summaries := v209BalLogLines(buf, "sql: balance summary:")
	if len(summaries) != 1 {
		t.Fatalf("balance summary 条数 = %d, want 1 (%q)", len(summaries), buf.String())
	}
	sf, _ := v209BalLogParse(t, summaries[0])
	if got := sf["reason"]; got != "peer-imbalance-resync" {
		t.Fatalf("summary reason = %q, want peer-imbalance-resync（未收敛不得输出 converged）", got)
	}
	if got := v209BalLogInt(t, sf, "spread", summaries[0]); got <= balanceConvergedSpread {
		t.Fatalf("summary spread = %d, 构造未收敛失败", got)
	}
	if v209BalLogBool(t, sf, "converged", summaries[0]) {
		t.Fatalf("构造场景应为 converged=false，实得 true")
	}

	rounds := v209BalLogLines(buf, "sql: balance round:")
	if len(rounds) != 1 {
		t.Fatalf("balance round 条数 = %d, want 1 (%q)", len(rounds), buf.String())
	}
	rf, _ := v209BalLogParse(t, rounds[0])
	if got := rf["action"]; got != "resync-request-rebalance:node-a" {
		t.Fatalf("round action = %q, want resync-request-rebalance:node-a（必须落重同步/重分配动作）", got)
	}
	// 关键回归断言：整轮不得出现 reason=converged。
	if lines := v209BalLogLines(buf, "reason=converged"); len(lines) != 0 {
		t.Fatalf("未收敛场景出现 reason=converged: %q", lines)
	}
	// 强制动作必须真实执行（计数 + 动作日志），不能只打点。
	// v2.6.0 A-6：重同步已改为后台 goroutine（跨节点 RPC 不得占用 balanceMu），
	// 因此这里改为限时轮询等待，而不是同步断言。
	deadline := time.Now().Add(5 * time.Second)
	for atomic.LoadInt64(&ex.routeHeals) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := atomic.LoadInt64(&ex.routeHeals); n != 1 {
		t.Fatalf("强制动作次数 = %d, want 1", n)
	}
	for len(v209BalLogLines(buf, "but no local excess: resync done")) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if lines := v209BalLogLines(buf, "but no local excess: resync done"); len(lines) != 1 {
		t.Fatalf("缺少 resync 动作日志（%q）", buf.String())
	}
}

// TestV209BalanceConvergedKeepsConvergedReason 真收敛时不得被过纠成"未收敛"：
// {4,3,3} 极差 1、本机 node-b 无超额可迁，仍应输出 reason=converged 且不触发强制动作。
func TestV209BalanceConvergedKeepsConvergedReason(t *testing.T) {
	eng, ex := v209Env(t, "node-b")
	v209AssignOwners(t, ex, eng, "conv_t",
		"node-a", "node-a", "node-a", "node-a",
		"node-b", "node-b", "node-b",
		"node-c", "node-c", "node-c")
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: v209DeadAddr(t)},
		v209Peer{id: "node-c", addr: v209DeadAddr(t)},
	)

	buf := v209BalLogCapture(t)
	if _, err := ex.balanceRun(false); err != nil {
		t.Fatalf("balanceRun: %v", err)
	}
	summaries := v209BalLogLines(buf, "sql: balance summary:")
	if len(summaries) != 1 {
		t.Fatalf("balance summary 条数 = %d, want 1 (%q)", len(summaries), buf.String())
	}
	sf, _ := v209BalLogParse(t, summaries[0])
	if got := sf["reason"]; got != "converged" {
		t.Fatalf("真收敛场景 reason = %q, want converged（不得过纠）", got)
	}
	if n := atomic.LoadInt64(&ex.routeHeals); n != 0 {
		t.Fatalf("收敛态不应触发强制动作，次数 = %d", n)
	}
}

// TestV209PeerRebalanceRequestTriggersBalance 对端重分配请求的受理语义：
// 自动均衡开启 → 异步跑一轮均衡并落"triggered by peer request"日志；
// 关闭 → 直接忽略（等价 v2.0.8 仅手动 BALANCE）。
func TestV209PeerRebalanceRequestTriggersBalance(t *testing.T) {
	eng, ex := v209Env(t, "node-b")
	v209AssignOwners(t, ex, eng, "peer_t", "node-b", "node-b", "node-b", "node-a")
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: v209StartNode(t, "node-a")})
	t.Cleanup(func() { eng.StopAutoBalance() })

	// 关闭态：请求被忽略。
	bufOff := v209BalLogCapture(t)
	if err := ex.HandlePeerRebalanceRequest("unit-peer-off"); err != nil {
		t.Fatalf("HandlePeerRebalanceRequest(off): %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if lines := v209BalLogLines(bufOff, "balance triggered by peer request"); len(lines) != 0 {
		t.Fatalf("自动均衡关闭时不应触发均衡: %q", lines)
	}

	// 开启态：请求驱动一轮均衡（周期拉长到 1h，避免后台 tick 干扰断言）。
	eng.EnableDefaultAutoBalance(time.Hour)
	bufOn := v209BalLogCapture(t)
	if err := ex.HandlePeerRebalanceRequest("unit-peer-on"); err != nil {
		t.Fatalf("HandlePeerRebalanceRequest(on): %v", err)
	}
	if !v209WaitCond(t, 10*time.Second, func() bool {
		return len(v209BalLogLines(bufOn, "balance triggered by peer request (unit-peer-on)")) > 0
	}) {
		t.Fatalf("对端请求未驱动均衡（日志：%q）", bufOn.String())
	}
}
