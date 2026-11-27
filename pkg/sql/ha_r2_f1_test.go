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

// TestR2F1ErrorPropagation 候选循环错误语义（F1-a 修正）：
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
