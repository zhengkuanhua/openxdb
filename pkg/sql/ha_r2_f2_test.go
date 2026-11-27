package sql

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

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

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
