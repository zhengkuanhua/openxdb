package sql

// v2.0.9 R2 回归用例归并（P11）：F1 / F2-a / F2-b / F3 原分散在 ha_r2_f1_test.go、
// ha_r2_f2_test.go、ha_r2_f2b_test.go、ha_r2_f3_test.go 四个文件，本文件按缺陷编号
// 顺序归并为单一回归入口，用例名与断言保持不变，便于 `go test ./pkg/sql -run TestR2F` 一把跑全。
import (
	"errors"
	"fmt"
	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// ---- FF1 ----
// v2.0.9 R2 F1-a 回归：failover 重指派的目标选择由"首个持有副本的存活节点"
// 改为"存活节点中 region 负载最少者"，并在同一轮内计数自增实现分摊。
//
// 覆盖面的由来（D4.5 §11 R2 FAIL）：宕机后该节点的整批 region 全部落到注册表
// 里第一个存活远端，离线瞬间布局从均衡态塌成极端偏斜，只能等异步均衡慢拉，
// 复验中表现为 spread 17→9 且迟迟不收敛。
//
// 本文件用例：
//   - TestR2F1LeastLoadedTargetSelection/ordering：目标排序规则（负载升序 →
//     平手远端优先 → 本机兜底）与同轮计数自增的交替分摊；
//   - TestR2F1LeastLoadedTargetSelection/three-node-failover：三节点无偏斜
//     （两存活节点负载均为 0、且都持有全部副本）时宕机重指派必须均摊，
//     单节点不得全收。

// r2f1ExplicitRegionIDs 返回表当前全部显式 region 的 ID（升序，保证可复现）。
func r2f1ExplicitRegionIDs(t *testing.T, eng *Engine, table string) []uint64 {
	t.Helper()
	rs, err := eng.ListRegions(table)
	if err != nil {
		t.Fatalf("ListRegions(%s): %v", table, err)
	}
	ids := make([]uint64, 0, len(rs))
	for _, r := range rs {
		if r.Explicit {
			ids = append(ids, uint64(r.RegionID))
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// r2f1MarkDown 把 downID 标记为 DOWN、其余节点置为 UP（模拟宕机后的注册表视图）。
func r2f1MarkDown(t *testing.T, ex *Executor, downID string) {
	t.Helper()
	now := time.Now().UnixMilli()
	nodes := make([]cluster.NodeInfo, 0, 4)
	for _, n := range ex.mgr.ListNodes() {
		if n.ID == downID {
			n.State = cluster.StateDown
		} else {
			n.State = cluster.StateUp
		}
		n.LastSeen = now
		nodes = append(nodes, n)
	}
	ex.mgr.SetNodes(nodes)
}

// r2f1Equal 比较两个节点序列是否完全一致。
func r2f1Equal(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// TestR2F1LeastLoadedTargetSelection F1-a 验收：目标 = 存活节点中 region 负载
// 最少者；同一轮内每个 region 成功后计数自增，使整批 region 在存活节点间分摊。
func TestR2F1LeastLoadedTargetSelection(t *testing.T) {
	t.Run("ordering", func(t *testing.T) {
		e := &Executor{selfID: "node-a"}
		e.mgr = cluster.NewManager("node-a")
		e.mgr.SetNodes([]cluster.NodeInfo{
			{ID: "node-a", State: cluster.StateUp},
			{ID: "node-b", State: cluster.StateUp},
			{ID: "node-c", State: cluster.StateUp},
		})

		// 负载升序：a(0) → c(1) → b(3)。
		plan := &failoverTargetPlan{
			counts: map[string]int{"node-a": 0, "node-b": 3, "node-c": 1},
			selfID: "node-a",
			downID: "node-d",
		}
		if got := e.failoverTargets(plan); !r2f1Equal(got, []string{"node-a", "node-c", "node-b"}) {
			t.Fatalf("负载序 = %v，期望 [node-a node-c node-b]", got)
		}

		// 负载平手：远端优先、本机兜底（沿用 P1 原"优先交给存活远端"语义）。
		tie := &failoverTargetPlan{counts: map[string]int{}, selfID: "node-a", downID: "node-d"}
		if got := e.failoverTargets(tie); !r2f1Equal(got, []string{"node-b", "node-c", "node-a"}) {
			t.Fatalf("平手序 = %v，期望 [node-b node-c node-a]", got)
		}

		// 同轮计数自增：连续取最闲目标并计数，必须在 b/c/a 之间轮转补齐，
		// 而不是把整批 region 压在第一个远端（node-b）上。
		seq := make([]string, 0, 4)
		for i := 0; i < 4; i++ {
			tgt := e.failoverTargets(tie)[0]
			tie.take(tgt)
			seq = append(seq, tgt)
		}
		if !r2f1Equal(seq, []string{"node-b", "node-c", "node-a", "node-b"}) {
			t.Fatalf("同轮分摊序 = %v，期望 [node-b node-c node-a node-b]", seq)
		}
	})

	t.Run("three-node-failover", func(t *testing.T) {
		addrB := v209StartNode(t, "node-b")
		addrC := v209StartNode(t, "node-c")
		eng, ex := v209EnvWithSelfNode(t, "node-a",
			v209Peer{"node-b", addrB}, v209Peer{"node-c", addrC})

		// 5 个显式 region：宕机前 a/c 负载均为 0（全部归属 node-b），完全无偏斜。
		v209CreateSplit(t, eng, "users", 50, []int64{10, 20, 30, 40})
		ids := r2f1ExplicitRegionIDs(t, eng, "users")
		if len(ids) != 5 {
			t.Fatalf("显式 region 数 = %d，期望 5", len(ids))
		}
		for _, rid := range ids {
			v209MustExec(t, eng, fmt.Sprintf("ASSIGN REGION %d TO NODE 'node-b'", rid))
		}

		// 让 node-c 也持有全部副本（ASSIGN 不删源，这里把本机副本按副本语义
		// 复制给 c），使 a、c 都具备接管资格 —— 目标选择因此完全由负载决定，
		// 而不是"谁持有副本"。
		rs, err := eng.ListRegions("users")
		if err != nil {
			t.Fatalf("ListRegions(users): %v", err)
		}
		for _, r := range rs {
			if !r.Explicit {
				continue
			}
			rows, err := ex.b1ScanRegion("node-a", r)
			if err != nil {
				t.Fatalf("扫描本机 region %d 副本: %v", r.RegionID, err)
			}
			if len(rows) == 0 {
				t.Fatalf("region %d 在本机无副本行，无法构造三副本基线", r.RegionID)
			}
			if err := ex.mgr.PushRegionReplica("node-c", r, rows, nil, "node-a"); err != nil {
				t.Fatalf("PushRegionReplica(node-c, region=%d): %v", r.RegionID, err)
			}
		}

		base := ex.balanceRegionCounts()
		if base["node-a"] != 0 || base["node-c"] != 0 {
			t.Fatalf("基线应无偏斜(a=0,c=0)，实际 a=%d c=%d", base["node-a"], base["node-c"])
		}

		// node-b 宕机 → 整批（5 个）region 重指派。
		r2f1MarkDown(t, ex, "node-b")
		moved, err := ex.FailoverDownNode("node-b")
		if err != nil {
			t.Fatalf("FailoverDownNode(node-b): %v", err)
		}
		if moved != len(ids) {
			t.Fatalf("重指派 region 数 = %d，期望 %d", moved, len(ids))
		}

		after := ex.balanceRegionCounts()
		a, c := after["node-a"], after["node-c"]
		if after["node-b"] != 0 {
			t.Fatalf("node-b 仍残留 %d 个 region 归属", after["node-b"])
		}
		// 单节点不得全收：两个存活节点都必须分到 region。
		if a == 0 || c == 0 {
			t.Fatalf("宕机 region 全部落入单节点（a=%d, c=%d），未按负载分摊", a, c)
		}
		// 无偏斜基线 + 均摊：两者差值不超过 1（5 个 region → 2/3）。
		if diff := a - c; diff > 1 || diff < -1 {
			t.Fatalf("分摊不均：a=%d, c=%d（极差 %d > 1）", a, c, diff)
		}
	})
}

// TestR2F1HoldsScanDownAware 持有校验的 DOWN 感知（F1-b ①②）：
//   - 远端节点不可达时必须把「联系不上」与「未持有该 region」分开——不可达以
//     isNodeUnreachable 错误上抛，绝不能再被折算成 (false, nil)「未持有」；
//   - 可达但存储里没有该 region 键空间时仍是 (false, nil)，属正常结论不是故障；
//   - 不可达打点按节点限频：连续多次探测同一失联节点只输出 1 条明细，
//     避免 failover/均衡/副本补齐三条链路每轮各刷一条把真实信号淹没；
//   - 注入钩子上抛的不可达错误在 holdsRegion 链路原样透传。
func TestR2F1HoldsScanDownAware(t *testing.T) {
	resetUnreachableLog()
	addrC := v209StartNode(t, "node-c") // 可达，但本地存储为空（未持有）
	deadB := v209DeadAddr(t)            // 端口监听后立即关闭：连接被拒（不可达）
	eng, ex := v209Env(t, "node-a",
		v209Peer{id: "node-b", addr: deadB},
		v209Peer{id: "node-c", addr: addrC})

	v209CreateSplit(t, eng, "users", 30, []int64{5, 10, 15, 20, 25})
	regions, err := eng.ListRegions("users")
	if err != nil {
		t.Fatalf("ListRegions(users): %v", err)
	}
	var rg sharding.RegionInfo
	found := false
	for _, r := range regions {
		if r.Explicit {
			rg, found = r, true
			break
		}
	}
	if !found {
		t.Fatal("precondition: users 没有显式 region")
	}

	// ① 本节点路径：只返回 (bool, nil)，不得引入不可达错误。
	if _, err := ex.regionHoldsLocalTarget(rg, "node-a"); err != nil {
		t.Fatalf("本节点持有校验不应报错: %v", err)
	}

	// ② 可达但未持有：仍是 (false, nil) —— 未持有不是故障。
	holds, err := ex.regionHoldsLocalTarget(rg, "node-c")
	if err != nil {
		t.Fatalf("可达但未持有不应报错（未持有不是故障）: %v", err)
	}
	if holds {
		t.Fatalf("node-c 空存储不应持有 region %d", rg.RegionID)
	}

	// ③ 不可达：必须显式区分，且不得被当成「未持有」。
	for i := 0; i < 3; i++ {
		holds, err := ex.regionHoldsLocalTarget(rg, "node-b")
		if err == nil {
			t.Fatalf("第 %d 次探测：不可达被吞成未持有 (holds=%v, err=nil)", i+1, holds)
		}
		if holds {
			t.Fatalf("第 %d 次探测：不可达节点不应被判为持有", i+1)
		}
		if !isNodeUnreachable(err) {
			t.Fatalf("第 %d 次探测：错误未被标记为节点不可达: %v", i+1, err)
		}
		if !isTargetUnreachable(err) {
			t.Fatalf("第 %d 次探测：isTargetUnreachable 应为 true: %v", i+1, err)
		}
		if isHeldElsewhere(err) {
			t.Fatalf("第 %d 次探测：不可达不得归为「未持有」(isHeldElsewhere): %v", i+1, err)
		}
		if isNoLiveCopy(err) {
			t.Fatalf("第 %d 次探测：不可达不得归为「无存活副本」: %v", i+1, err)
		}
	}

	// ④ 按节点限频：3 次探测只落 1 条明细。
	if got := ex.unreachableLogCount("holds", "node-b"); got != 1 {
		t.Fatalf("不可达打点未按节点限频：holds/node-b 输出 %d 条，want 1", got)
	}
	// 未持有是正常结论，不得占用不可达打点额度。
	if got := ex.unreachableLogCount("holds", "node-c"); got != 0 {
		t.Fatalf("未持有不应产生不可达打点：holds/node-c 输出 %d 条，want 0", got)
	}

	// ⑤ 注入钩子的不可达错误在 holdsRegion 链路透传（不被折成 false, nil）。
	ex.holdsChecker = func(sharding.RegionInfo, string) (bool, error) {
		return false, errNodeUnreachable("node-b", rg.RegionID,
			errors.New("dial tcp 127.0.0.1:9: connectex: No connection could be made"))
	}
	if _, err := ex.holdsRegion(rg, "node-b"); !isNodeUnreachable(err) {
		t.Fatalf("holdsRegion 应透传不可达错误，实际: %v", err)
	}
	ex.holdsChecker = nil
}

// TestR2F1BalanceSkipUnreachableTarget 均衡遇到不可达目标时按候选跳过（F1-b ③）：
// 目标节点不可达不得让整轮均衡中止（否则失联节点会把后续 region 的均衡全部挡住，
// 现场表现为 spread 降一次就停摆），必须跳过该候选继续用存活候选摊平；
// 不可达明细按节点限频，多轮下来同一节点只输出 1 条。
func TestR2F1BalanceSkipUnreachableTarget(t *testing.T) {
	resetUnreachableLog()
	addrC := v209StartNode(t, "node-c")
	deadB := v209DeadAddr(t)
	eng, ex := v209Env(t, "node-a",
		v209Peer{id: "node-b", addr: deadB},
		v209Peer{id: "node-c", addr: addrC})

	// 6 个 region 全在本节点；候选按节点 ID 排序，首个目标必是不可达的 node-b。
	v209CreateSplit(t, eng, "users", 30, []int64{5, 10, 15, 20, 25})
	if got := v209RegionCount(t, eng, "users"); got != 6 {
		t.Fatalf("precondition: users regions = %d, want 6", got)
	}

	n, err := ex.balanceOnce()
	if err != nil {
		t.Fatalf("balanceOnce: 目标不可达不得整轮中止报错，got %v", err)
	}
	if n != 3 {
		t.Fatalf("balanceOnce migrated = %d, want 3（跳过不可达候选后由 node-c 摊平到 3/3）", n)
	}
	after := ex.balanceRegionCounts()
	if after["node-a"] != 3 || after["node-c"] != 3 || after["node-b"] != 0 {
		t.Fatalf("counts = %v, want node-a=3 node-c=3 node-b=0（不可达节点不得接收 region）", after)
	}
	// 存活节点之间必须真正收敛（极差 <= balanceConvergedSpread），
	// 而不是"跳过即停"留下继续偏斜。
	if spread := after["node-a"] - after["node-c"]; spread > balanceConvergedSpread {
		t.Fatalf("存活节点未收敛：极差 %d > %d", spread, balanceConvergedSpread)
	}

	// 第二轮：node-b 会被再次探测（它仍是最闲候选），但不得再刷日志、
	// 不得报错、不得迁移（存活节点间已收敛）。
	n2, err2 := ex.balanceOnce()
	if err2 != nil {
		t.Fatalf("balanceOnce(2): want nil, got %v", err2)
	}
	if n2 != 0 {
		t.Fatalf("balanceOnce(2) migrated = %d, want 0（已收敛）", n2)
	}
	if got := ex.unreachableLogCount("balance-migrate", "node-b"); got != 1 {
		t.Fatalf("不可达打点未按节点限频：balance-migrate/node-b 输出 %d 条，want 1", got)
	}
	after2 := ex.balanceRegionCounts()
	if after2["node-a"] != 3 || after2["node-c"] != 3 || after2["node-b"] != 0 {
		t.Fatalf("counts(2) = %v, want node-a=3 node-c=3 node-b=0", after2)
	}
}

//   - 非 isHeldElsewhere 的真实错误（如推送失败）不得被吞成最后统一的
//     no live data copy，须原样透传；
//   - 仅当所有候选都是"未持有"时才返回 no live data copy，且不污染路由。
func TestR2F1ErrorPropagation(t *testing.T) {
	// newCase：三节点（a 本机 / b 宕机 owner / c 存活）构造，本机持有 1 行数据
	// 作为数据源；holds 控制各候选的持有校验结果。
	newCase := func(holds func(target string) bool) *Executor {
		e := newP1Executor(&fakeEpochSrc{}, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-a")
		e.mgr.RegisterSelf("127.0.0.1:9")
		e.mgr.RegisterPeer("node-b", "127.0.0.1:1")
		e.mgr.RegisterPeer("node-c", "127.0.0.1:2")
		e.tm = &p1TxnMgr{rows: []storage.KVPair{{Key: []byte("k"), Value: []byte("v")}}}
		// 探活固定可达：本用例覆盖 holds 结果与错误传播，不让 R7-4 快判提前筛掉候选。
		allowAllReach(e)
		e.router.SetRegions(1, []sharding.RegionInfo{regionOf(1, "node-b", 0)})
		e.holdsChecker = func(rg sharding.RegionInfo, target string) (bool, error) {
			return holds(target), nil
		}
		return e
	}

	t.Run("real-error-transparent", func(t *testing.T) {
		// node-c 持有校验通过（最闲远端 → 首个候选），但其端点不可达，
		// 推送必然失败 —— 这是真实故障，不能被误报成 no live data copy。
		e := newCase(func(target string) bool { return target == "node-c" })
		rg, ok := e.router.FindRegion(1)
		if !ok {
			t.Fatal("region 1 不在路由视图中")
		}
		err := e.failoverRegionP1(rg, "node-b")
		if err == nil {
			t.Fatal("推送失败应返回错误，实际返回 nil")
		}
		if isNoLiveCopy(err) {
			t.Fatalf("真实错误被吞成 no live data copy: %v", err)
		}
	})

	t.Run("no-live-copy", func(t *testing.T) {
		// 全部候选都只是"未持有"：这才是 no live data copy，且路由不得改动。
		e := newCase(func(string) bool { return false })
		rg, ok := e.router.FindRegion(1)
		if !ok {
			t.Fatal("region 1 不在路由视图中")
		}
		err := e.failoverRegionP1(rg, "node-b")
		if err == nil || !isNoLiveCopy(err) {
			t.Fatalf("全部候选未持有应报 no live data copy，实际: %v", err)
		}
		if rg2, _ := e.router.FindRegion(1); rg2.Node != "node-b" {
			t.Fatalf("region owner 被污染为 %s，期望保持 node-b", rg2.Node)
		}
	})
}

// ---- FF2 ----
// v2.0.9 R2 F2-a 回归（落地 D2）：failoverDone 由布尔升级为「down 节点 + clusterEpoch」
// 的完成记录，HandleNodeUp 在回迁成功后复位并打点。
//
// 覆盖面的由来（D4.5 §11 R2 FAIL）：P5 三机复验的 R2 二轮/三轮宕机完全不重指派
// （granted=0），根因是 failoverDone 为布尔且全仓无复位点——同一节点第一次宕机后
// 该条目永久置位，之后的宕机全被幂等短路，整批 region 无人接管。
//
// 本文件用例：
//   - TestR2F2FailoverDoneReset：回迁成功后记录被复位（无该键 + 打点
//     `failover done reset`），同一节点二次宕机 moved>0（修复前恒为 0）；
//   - TestR2F2FailoverIdempotentSameEpoch：同代次重复触发返回 0 且不重复搬迁
//     （即使仍有待搬迁 region 也短路），代次前进后允许重新处理。

// r2f2MarkAllUp 把全部节点置为 UP（模拟节点重新上线后的注册表视图）。
func r2f2MarkAllUp(t *testing.T, ex *Executor) {
	t.Helper()
	now := time.Now().UnixMilli()
	nodes := make([]cluster.NodeInfo, 0, 4)
	for _, n := range ex.mgr.ListNodes() {
		n.State = cluster.StateUp
		n.LastSeen = now
		nodes = append(nodes, n)
	}
	ex.mgr.SetNodes(nodes)
}

// r2f2ForceOwnership 直接把本机路由视图中该 region 的归属置为 nodeID。
// 测试构造专用：ASSIGN REGION 有"已归属远端即拒绝"的前置校验（execAssignRegion），
// 无法把已重指派出去的 region 二次归属，这里只改归属视图（数据侧 node-a 仍保有
// 全量行、node-c 保有副本，重指派时数据源充足）。
func r2f2ForceOwnership(t *testing.T, ex *Executor, rid uint64, nodeID string) {
	t.Helper()
	if err := ex.router.SetRegionNode(storage.ID(rid), nodeID); err != nil {
		t.Fatalf("SetRegionNode(%d, %s): %v", rid, nodeID, err)
	}
}

// r2f2Setup 构造 F2-a 基线环境：5 个显式 region 全部归属 node-b，node-a（本机）
// 与 node-c 均持有全部副本，故 failover 的目标选择只由负载决定（沿用 F1-a 场景），
// 且每个 region 都有存活数据副本可用。
func r2f2Setup(t *testing.T) (*Engine, *Executor, []uint64) {
	t.Helper()
	addrB := v209StartNode(t, "node-b")
	addrC := v209StartNode(t, "node-c")
	eng, ex := v209EnvWithSelfNode(t, "node-a",
		v209Peer{"node-b", addrB}, v209Peer{"node-c", addrC})

	v209CreateSplit(t, eng, "users", 50, []int64{10, 20, 30, 40})
	ids := r2f1ExplicitRegionIDs(t, eng, "users")
	if len(ids) != 5 {
		t.Fatalf("显式 region 数 = %d，期望 5", len(ids))
	}
	for _, rid := range ids {
		v209MustExec(t, eng, fmt.Sprintf("ASSIGN REGION %d TO NODE 'node-b'", rid))
	}
	rs, err := eng.ListRegions("users")
	if err != nil {
		t.Fatalf("ListRegions(users): %v", err)
	}
	for _, r := range rs {
		if !r.Explicit {
			continue
		}
		rows, err := ex.b1ScanRegion("node-a", r)
		if err != nil {
			t.Fatalf("扫描本机 region %d 副本: %v", r.RegionID, err)
		}
		if len(rows) == 0 {
			t.Fatalf("region %d 在本机无副本行，无法构造多副本基线", r.RegionID)
		}
		if err := ex.mgr.PushRegionReplica("node-c", r, rows, nil, "node-a"); err != nil {
			t.Fatalf("PushRegionReplica(node-c, region=%d): %v", r.RegionID, err)
		}
	}
	return eng, ex, ids
}

// TestR2F2FailoverDoneReset F2-a 验收：HandleNodeUp 回迁成功后复位完成记录，
// 使同一节点第二次宕机仍能被重新重指派。
func TestR2F2FailoverDoneReset(t *testing.T) {
	_, ex, ids := r2f2Setup(t)
	src := &v209EpochSource{}
	ex.SetEpochSource(src)

	// 一轮：node-b 宕机 → 整批 region 重指派，完成记录写入且命中当前代次。
	r2f1MarkDown(t, ex, "node-b")
	moved, err := ex.FailoverDownNode("node-b")
	if err != nil {
		t.Fatalf("首轮 FailoverDownNode(node-b): %v", err)
	}
	if moved != len(ids) {
		t.Fatalf("首轮重指派 region 数 = %d，期望 %d", moved, len(ids))
	}
	doneEpoch, hit := ex.failoverDoneEpoch("node-b")
	if !hit {
		t.Fatalf("首轮失败后完成记录应命中当前代次，实际 epoch=%d hit=%v", doneEpoch, hit)
	}
	if want := src.Epoch(); doneEpoch != want {
		t.Fatalf("完成记录 epoch = %d，期望当前 clusterEpoch %d", doneEpoch, want)
	}

	// 节点回 UP：数据未丢，HandleNodeUp 走路由同步 + 回迁通道，回迁成功后必须
	// 复位完成记录并打点。
	r2f2MarkAllUp(t, ex)
	buf := v209BalLogCapture(t)
	if _, err := ex.HandleNodeUp("node-b"); err != nil {
		t.Fatalf("HandleNodeUp(node-b): %v", err)
	}
	if _, ok := ex.failoverDoneEpoch("node-b"); ok {
		t.Fatalf("回迁成功后完成记录应被复位，仍残留 failoverDone[node-b]")
	}
	resetLines := v209BalLogLines(buf, "sql: failover done reset")
	if len(resetLines) != 1 {
		t.Fatalf("`failover done reset` 打点行数 = %d，期望 1（log=%q）", len(resetLines), buf.String())
	}
	if !strings.Contains(resetLines[0], "node=node-b") {
		t.Fatalf("复位打点未标注节点：%q", resetLines[0])
	}

	// 二轮：把 1 个 region 重新归属 node-b（模拟节点恢复后重新接管该 region），
	// 再次宕机。修复前 failoverDone 永久置位 → moved=0（P5 R2 二/三轮 granted=0
	// 的复现点）；复位后必须重新重指派。
	r2f2ForceOwnership(t, ex, ids[0], "node-b")
	r2f1MarkDown(t, ex, "node-b")
	moved2, err := ex.FailoverDownNode("node-b")
	if err != nil {
		t.Fatalf("二轮 FailoverDownNode(node-b): %v", err)
	}
	if moved2 == 0 {
		t.Fatalf("复位后二轮宕机必须能重新重指派，实际 moved=0（failoverDone 未复位）")
	}
	if got, want := ex.balanceRegionCounts()["node-b"], 0; got != want {
		t.Fatalf("二轮重指派后 node-b 仍残留 %d 个 region 归属", got)
	}
}

// TestR2F2FailoverIdempotentSameEpoch F2-a 验收：幂等键 = down 节点 + clusterEpoch。
// 同代次重复触发返回 0 且不重复搬迁（即使仍存在待搬迁 region）；代次前进后
// 完成记录失效，允许重新处理。
func TestR2F2FailoverIdempotentSameEpoch(t *testing.T) {
	_, ex, ids := r2f2Setup(t)
	src := &v209EpochSource{}
	ex.SetEpochSource(src)

	// 一轮：node-b 宕机 → 整批重指派，记录 epoch = E。
	r2f1MarkDown(t, ex, "node-b")
	moved1, err := ex.FailoverDownNode("node-b")
	if err != nil || moved1 != len(ids) {
		t.Fatalf("首轮 FailoverDownNode(node-b) = (%d, %v)，期望 (%d, nil)", moved1, err, len(ids))
	}
	epochE := src.Epoch()
	if doneEpoch, hit := ex.failoverDoneEpoch("node-b"); !hit || doneEpoch != epochE {
		t.Fatalf("首轮完成记录 = (epoch=%d, hit=%v)，期望 (epoch=%d, hit=true)", doneEpoch, hit, epochE)
	}

	// 制造"仍有待搬迁 region"的场景：把 1 个 region 的归属重新置为 node-b 后再宕机。
	// 同代次内重复触发必须短路返回 0——这个 region 不会被搬走。
	r2f2MarkAllUp(t, ex)
	r2f2ForceOwnership(t, ex, ids[0], "node-b")
	r2f1MarkDown(t, ex, "node-b")

	moved2, err := ex.FailoverDownNode("node-b")
	if err != nil {
		t.Fatalf("同代次重复 FailoverDownNode(node-b): %v", err)
	}
	if moved2 != 0 {
		t.Fatalf("同代次重复触发必须幂等返回 0（不得重复搬迁），实际 moved=%d", moved2)
	}
	if got := ex.balanceRegionCounts()["node-b"]; got != 1 {
		t.Fatalf("同代次短路后 node-b 应仍持有 1 个 region（未搬迁），实际 %d", got)
	}
	if doneEpoch, hit := ex.failoverDoneEpoch("node-b"); !hit || doneEpoch != epochE {
		t.Fatalf("同代次重复触发不应改动完成记录，实际 (epoch=%d, hit=%v)", doneEpoch, hit)
	}

	// 代次前进：完成记录不再命中当前代次（幂等键按 epoch 失效），允许重新处理。
	src.AcquireEpoch()
	if doneEpoch, hit := ex.failoverDoneEpoch("node-b"); hit {
		t.Fatalf("代次前进后完成记录不应再命中（done_epoch=%d cluster_epoch=%d）", doneEpoch, src.Epoch())
	}
	moved3, err := ex.FailoverDownNode("node-b")
	if err != nil {
		t.Fatalf("代次前进后 FailoverDownNode(node-b): %v", err)
	}
	if moved3 == 0 {
		t.Fatalf("代次前进后必须允许重新重指派，实际 moved=0")
	}
	if got := ex.balanceRegionCounts()["node-b"]; got != 0 {
		t.Fatalf("代次前进后重指派完毕，node-b 仍残留 %d 个 region 归属", got)
	}
	if doneEpoch, hit := ex.failoverDoneEpoch("node-b"); !hit || doneEpoch != src.Epoch() {
		t.Fatalf("新代次完成后记录应更新为 (epoch=%d, hit=true)，实际 (epoch=%d, hit=%v)",
			src.Epoch(), doneEpoch, hit)
	}
}

// ---- FF2B ----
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
func r2f2bCheckObs(t *testing.T, buf v209BalLogSink, want r2f2bObsWant) {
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

// ---- FF3 ----
// v2.0.9 R2 F3 回归（P10）：迁移/重指派落定后，向全对端做**全量覆盖式**权威归属
// 广播，把迁移期间不可达、视图仍留陈旧 owner 的对端覆盖为落定后的归属；同时新增
// `SHOW REGION ROUTES CONSISTENCY` 做跨节点归属视图比对（一致时 0 行差异）。
//
// 覆盖面的由来（D4.5 §11 R2 FAIL）：P5 三机复验中迁移/重指派落定后只做增量广播
// （broadcastRegionViewEpoch，仅含本次变更条目），对"迁移期间不可达 → 重启后仍按
// 旧视图路由"的对端没有任何纠偏入口，陈旧 owner 会长期残留并导致读路径打到错误
// owner；且全仓缺少一个能直接观测"各节点归属视图是否一致"的语句，问题只能靠人工
// dumpregions 比对发现。
//
// 本文件用例：
//   - TestR2F3AuthoritativeOwnerBroadcast：陈旧端 owner 被覆盖；覆盖只同步路由，
//     对端副本条数不变；对端不可达时登记待补推，恢复后补推成功并清除登记；
//   - TestR2F3ConsistencyStmt：归属视图一致时 CONSISTENCY 输出 0 行；注入 1 条
//     陈旧 owner 后可检出（owner_mismatch）。
//
// 代码路径：r2f3Setup -> r2f3InjectStaleOwner -> broadcastAuthoritativeRouteView /
// flushPendingRouteView -> execShowRegionRoutesConsistency

// r2f3Setup 复用 F2-a 基线并做一次真实重指派：node-b 宕机后整批 region 由存活
// 节点接管，落定后权威视图全部指向 node-a（本机）。node-c 仍持有全部副本行，
// 用于验证"权威广播只同步路由、不动副本数据"。
func r2f3Setup(t *testing.T) (*Engine, *Executor, []uint64) {
	t.Helper()
	addrB := v209StartNode(t, "node-b")
	addrC := v209StartNode(t, "node-c")
	eng, ex := v209EnvWithSelfNode(t, "node-a",
		v209Peer{"node-b", addrB}, v209Peer{"node-c", addrC})

	v209CreateSplit(t, eng, "users", 50, []int64{10, 20, 30, 40})
	ids := r2f1ExplicitRegionIDs(t, eng, "users")
	if len(ids) != 5 {
		t.Fatalf("显式 region 数 = %d，期望 5", len(ids))
	}
	for _, rid := range ids {
		v209MustExec(t, eng, fmt.Sprintf("ASSIGN REGION %d TO NODE 'node-b'", rid))
	}
	// node-c 持有全部副本行（数据侧），用于"副本条数不变"断言。
	rs, err := eng.ListRegions("users")
	if err != nil {
		t.Fatalf("ListRegions(users): %v", err)
	}
	for _, r := range rs {
		if !r.Explicit {
			continue
		}
		rows, err := ex.b1ScanRegion("node-a", r)
		if err != nil {
			t.Fatalf("扫描本机 region %d 副本: %v", r.RegionID, err)
		}
		if len(rows) == 0 {
			t.Fatalf("region %d 在本机无副本行，无法构造多副本基线", r.RegionID)
		}
		if err := ex.mgr.PushRegionReplica("node-c", r, rows, nil, "node-a"); err != nil {
			t.Fatalf("PushRegionReplica(node-c, region=%d): %v", r.RegionID, err)
		}
	}
	return eng, ex, ids
}

// r2f3OwnerOn 读取指定节点当前归属视图中该 region 的 owner。
func r2f3OwnerOn(t *testing.T, ex *Executor, nodeID string, rid uint64) (string, bool) {
	t.Helper()
	routes, err := ex.mgr.FetchRouteView(nodeID)
	if err != nil {
		t.Fatalf("FetchRouteView(%s): %v", nodeID, err)
	}
	for _, rg := range routes {
		if uint64(rg.RegionID) == rid {
			return rg.Node, true
		}
	}
	return "", false
}

// r2f3InjectStaleOwner 把对端归属视图灌成"陈旧状态"：以本机权威全量视图为基础，
// 仅把指定 region 的 owner 改回 staleOwner，再以权威同步下发。
//
// 为何不用"把对端判 DOWN 后不广播"制造陈旧：增量广播对宕机节点仍会尝试推送，
// 陈旧状态不可靠；这里直接构造"对端视图 owner 停留在旧归属"的确定性现场，
// 这正是 F3 要覆盖的故障态（迁移期间不可达 → 恢复后视图陈旧）。
func r2f3InjectStaleOwner(t *testing.T, ex *Executor, nodeID string, rid uint64, staleOwner string) {
	t.Helper()
	routes, err := ex.authoritativeRouteView()
	if err != nil {
		t.Fatalf("authoritativeRouteView: %v", err)
	}
	hit := false
	for i := range routes {
		if uint64(routes[i].RegionID) == rid {
			routes[i].Node = staleOwner
			hit = true
		}
	}
	if !hit {
		t.Fatalf("权威视图中不存在 region %d，无法注入陈旧 owner", rid)
	}
	if err := ex.mgr.SyncRouteViewToEpochWithImplicit(nodeID, routes, nil, ex.selfID, ex.clusterTermForRouteSync()); err != nil {
		t.Fatalf("注入陈旧归属视图到 %s: %v", nodeID, err)
	}
	if owner, ok := r2f3OwnerOn(t, ex, nodeID, rid); !ok || owner != staleOwner {
		t.Fatalf("注入后 %s 上 region %d 的 owner = (%q, %v)，期望 %q", nodeID, rid, owner, ok, staleOwner)
	}
}

// r2f3Row 是 `SHOW REGION ROUTES CONSISTENCY` 的一行差异输出。
type r2f3Row struct {
	regionID uint64
	node     string
	expected string
	actual   string
	detail   string
}

// r2f3ConsistencyRows 执行 `SHOW REGION ROUTES CONSISTENCY` 并解析差异行。
func r2f3ConsistencyRows(t *testing.T, eng *Engine) []r2f3Row {
	t.Helper()
	res := v209MustExec(t, eng, "SHOW REGION ROUTES CONSISTENCY")
	if len(res.Columns) != 6 {
		t.Fatalf("CONSISTENCY 列数 = %d，期望 6（region_id/table_id/node/expected_owner/actual_owner/detail）", len(res.Columns))
	}
	out := make([]r2f3Row, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) != 6 {
			t.Fatalf("CONSISTENCY 行宽 = %d，期望 6", len(row))
		}
		out = append(out, r2f3Row{
			regionID: uint64(row[0].I),
			node:     row[2].S,
			expected: row[3].S,
			actual:   row[4].S,
			detail:   row[5].S,
		})
	}
	return out
}

// r2f3RowsFor 过滤出指定 region 的差异行。
func r2f3RowsFor(rows []r2f3Row, rid uint64) []r2f3Row {
	out := make([]r2f3Row, 0, len(rows))
	for _, r := range rows {
		if r.regionID == rid {
			out = append(out, r)
		}
	}
	return out
}

// r2f3RowsOnNode 过滤出针对指定节点的差异行。
func r2f3RowsOnNode(rows []r2f3Row, nodeID string) []r2f3Row {
	out := make([]r2f3Row, 0, len(rows))
	for _, r := range rows {
		if r.node == nodeID {
			out = append(out, r)
		}
	}
	return out
}

// r2f3RegionRowCount 统计指定 region 在指定节点上的物理行数（副本条数）。
func r2f3RegionRowCount(t *testing.T, ex *Executor, nodeID string, rg sharding.RegionInfo) int {
	t.Helper()
	rows, err := ex.b1ScanRegion(nodeID, rg)
	if err != nil {
		t.Fatalf("扫描 %s 上 region %d 行: %v", nodeID, rg.RegionID, err)
	}
	return len(rows)
}

// TestR2F3AuthoritativeOwnerBroadcast F3 验收：落定后全量覆盖式广播把陈旧端
// owner 覆盖为权威归属；广播只同步路由，对端副本条数不变；对端不可达时登记
// 待补推，恢复后补推成功并清除登记。
func TestR2F3AuthoritativeOwnerBroadcast(t *testing.T) {
	eng, ex, ids := r2f3Setup(t)
	src := &v209EpochSource{}
	ex.SetEpochSource(src)

	// 一轮真实重指派：node-b 宕机，整批 region 由存活节点接管（数据随之落定）。
	r2f1MarkDown(t, ex, "node-b")
	moved, err := ex.FailoverDownNode("node-b")
	if err != nil {
		t.Fatalf("FailoverDownNode(node-b): %v", err)
	}
	if moved == 0 {
		t.Fatalf("node-b 宕机后必须发生重指派，实际 moved=0")
	}
	rid := ids[0]
	rg, ok := ex.router.FindRegion(storage.ID(rid))
	if !ok {
		t.Fatalf("重指派后路由表中找不到 region %d", rid)
	}
	authoritative := rg.Node
	if authoritative == "" || authoritative == "node-b" {
		t.Fatalf("region %d 重指派后归属 = %q，期望存活节点", rid, authoritative)
	}

	// ---- 场景 1：陈旧端 owner 被覆盖，且副本条数不变 ----
	r2f3InjectStaleOwner(t, ex, "node-c", rid, "node-b")
	beforeRows := r2f3RegionRowCount(t, ex, "node-c", rg)

	pushed, err := ex.broadcastAuthoritativeRouteView("test-f3-stale-overwrite")
	if err != nil {
		t.Fatalf("broadcastAuthoritativeRouteView: %v", err)
	}
	if pushed == 0 {
		t.Fatalf("权威归属广播成功对端数 = 0，期望至少 1（node-c 在线）")
	}
	if owner, ok := r2f3OwnerOn(t, ex, "node-c", rid); !ok || owner != authoritative {
		t.Fatalf("陈旧端 node-c 上 region %d 的 owner = (%q, %v)，期望被覆盖为权威归属 %q",
			rid, owner, ok, authoritative)
	}
	afterRows := r2f3RegionRowCount(t, ex, "node-c", rg)
	if beforeRows != afterRows {
		t.Fatalf("权威归属广播不应改变对端副本条数：广播前 %d 行，广播后 %d 行", beforeRows, afterRows)
	}
	if afterRows == 0 {
		t.Fatalf("node-c 上 region %d 副本行数为 0，副本条数不变断言失去意义", rid)
	}

	// ---- 场景 2：对端不可达 → 登记待补推；恢复后补推成功 ----
	r2f3InjectStaleOwner(t, ex, "node-c", rid, "node-b")
	r2f1MarkDown(t, ex, "node-c")
	if _, err := ex.broadcastAuthoritativeRouteView("test-f3-peer-down"); err != nil {
		t.Fatalf("对端不可达时广播不应返回错误（仅登记待补推），实际: %v", err)
	}
	if !ex.routeViewPendingNode("node-c") {
		t.Fatalf("对端不可达时必须登记待补推，实际 RouteViewPendingNodes=%v", ex.RouteViewPendingNodes())
	}
	// 读不到视图不得被伪装成"一致"：CONSISTENCY 必须把该节点单列为 node_unreachable。
	rows := r2f3RowsOnNode(r2f3ConsistencyRows(t, eng), "node-c")
	if len(rows) != 1 || !strings.HasPrefix(rows[0].detail, "node_unreachable") {
		t.Fatalf("不可达节点在 CONSISTENCY 中应单列 1 行 node_unreachable，实际 %+v", rows)
	}

	// 节点恢复：补推后陈旧 owner 被覆盖、登记清除。
	r2f2MarkAllUp(t, ex)
	if err := ex.flushPendingRouteView("node-c"); err != nil {
		t.Fatalf("flushPendingRouteView(node-c): %v", err)
	}
	if ex.routeViewPendingNode("node-c") {
		t.Fatalf("补推成功后待补推登记必须清除，实际 RouteViewPendingNodes=%v", ex.RouteViewPendingNodes())
	}
	if owner, ok := r2f3OwnerOn(t, ex, "node-c", rid); !ok || owner != authoritative {
		t.Fatalf("补推后 node-c 上 region %d 的 owner = (%q, %v)，期望 %q", rid, owner, ok, authoritative)
	}
	// 补推同样只同步路由：副本条数仍不变。
	if got := r2f3RegionRowCount(t, ex, "node-c", rg); got != beforeRows {
		t.Fatalf("补推不应改变对端副本条数：期望 %d 行，实际 %d 行", beforeRows, got)
	}

	// 补推后归属视图一致：CONSISTENCY 无差异行。
	if rows := r2f3ConsistencyRows(t, eng); len(rows) != 0 {
		t.Fatalf("补推后归属视图应完全一致，CONSISTENCY 差异行 = %d（%+v）", len(rows), rows)
	}
}

// TestR2F3ConsistencyStmt F3 验收：SHOW REGION ROUTES CONSISTENCY 在归属视图
// 一致时输出 0 行；注入 1 条陈旧 owner 后可检出 owner_mismatch。
func TestR2F3ConsistencyStmt(t *testing.T) {
	eng, ex, ids := r2f3Setup(t)
	ex.SetEpochSource(&v209EpochSource{})

	r2f1MarkDown(t, ex, "node-b")
	if _, err := ex.FailoverDownNode("node-b"); err != nil {
		t.Fatalf("FailoverDownNode(node-b): %v", err)
	}
	// 三端可达后才做基线：CONSISTENCY 只比对可达节点的归属视图，宕机节点
	// 单独以 node_unreachable 呈现（见 TestR2F3AuthoritativeOwnerBroadcast），
	// 故这里先让 node-b 回 UP，避免基线被不可达行污染。
	r2f2MarkAllUp(t, ex)
	// 落定后的全量广播：三端视图收敛到权威归属。
	if _, err := ex.broadcastAuthoritativeRouteView("test-f3-consistency-baseline"); err != nil {
		t.Fatalf("broadcastAuthoritativeRouteView: %v", err)
	}

	// 一致态：0 差异行。
	if rows := r2f3ConsistencyRows(t, eng); len(rows) != 0 {
		t.Fatalf("归属视图一致时 CONSISTENCY 差异行应为 0，实际 %d（%+v）", len(rows), rows)
	}

	// 注入 1 条陈旧 owner：必须恰好检出 1 行 owner_mismatch，且指向该 region。
	rid := ids[0]
	rg, ok := ex.router.FindRegion(storage.ID(rid))
	if !ok {
		t.Fatalf("路由表中找不到 region %d", rid)
	}
	r2f3InjectStaleOwner(t, ex, "node-c", rid, "node-b")
	rows := r2f3ConsistencyRows(t, eng)
	if len(rows) != 1 {
		t.Fatalf("注入 1 条陈旧 owner 后差异行 = %d，期望 1（%+v）", len(rows), rows)
	}
	got := rows[0]
	if got.regionID != rid || got.node != "node-c" || got.detail != "owner_mismatch" {
		t.Fatalf("差异行 = %+v，期望 region=%d node=node-c detail=owner_mismatch", got, rid)
	}
	if got.expected != rg.Node || got.actual != "node-b" {
		t.Fatalf("差异行 owner 列 = (expected=%q, actual=%q)，期望 (%q, node-b)", got.expected, got.actual, rg.Node)
	}

	// 权威广播纠偏后重新归零：CONSISTENCY 与修复动作形成闭环。
	if _, err := ex.broadcastAuthoritativeRouteView("test-f3-consistency-heal"); err != nil {
		t.Fatalf("纠偏广播: %v", err)
	}
	if rows := r2f3ConsistencyRows(t, eng); len(rows) != 0 {
		t.Fatalf("纠偏后差异行应为 0，实际 %d（%+v）", len(rows), rows)
	}
}

// 编译期断言：F3 观测入口在 Executor 上可用（防止后续重构悄悄摘掉观测能力）。
var _ = func(ex *Executor) []string { return ex.RouteViewPendingNodes() }

// 编译期断言：cluster.StateDown 参与不可达判定（广播跳过依据）。
var _ = cluster.StateDown
