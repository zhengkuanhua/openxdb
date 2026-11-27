package sql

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

import (
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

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
