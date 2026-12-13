package sql

// v2.6.0 R6：接管标记（SourceOwner 指向原主）在"原主已回 UP"后必须被对账清理。
//
// 真机 20261213 E 组复现：202 四端口完整隔离 → failover 把 region 6449 交给
// node-c（SourceOwner=node-b）；隔离解除、三机 UP（alive_nodes=3 down=-）后，
// node-b 因重启是"启动即 UP"，没有 DOWN→UP 转换，HandleNodeUp(node-b) 永不回调，
// rejoinOwnedRegions 不跑，于是 203 本地读该 region 永久返回：
//   PARTIAL_READ: region ... served by a failover takeover on node-c
//   (source owner node-b: state down ...)
// 修复口径：均衡轮周期对账，原主未 DOWN 且仍有 stale 标记时补一次 HandleNodeUp；
// 原主仍 DOWN 时保持标记（此时本地副本确实是降级镜像，读拦截语义不变）。
//
// 用例覆盖：
//   - TestR6PendingTakeoverOwnersSelectsUpOwner：只挑"非空且非本机且未 DOWN"的原主。
//   - TestR6PendingTakeoverOwnersCooldown：冷却窗口内只触发一次，过期后可再触发。
//   - TestR6PendingTakeoverOwnersSkipsDownOwner：原主仍 DOWN 时不触发（零回归）。

import (
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

// newR6Executor 构造三节点执行器：仅用于接管标记对账的选择逻辑；peerAvailable
// 控制远端探活结果（false → 远端判 DOWN，等价"原主尚未恢复"）。
func newR6Executor(t *testing.T, peerAvailable bool) *Executor {
	t.Helper()
	e := newR1Executor(t, true, !peerAvailable)
	if !peerAvailable {
		// 原主尚未恢复：集群侧已把 node-b 判 DOWN（生产顺序：心跳超时/探测失败
		// → MarkDown），此时接管标记是"真实的降级副本"，对账不得触发回迁。
		e.mgr.MarkDown("node-b")
	}
	rg1 := regionOf(1, "node-a", 2)
	rg1.TableID = 1
	rg2 := regionOf(2, "node-a", 2)
	rg2.TableID = 2
	rg2.SourceOwner = "node-b" // 对端接管标记：原主 node-b
	rg3 := regionOf(3, "node-a", 2)
	rg3.TableID = 3
	rg3.SourceOwner = "node-a" // 自持错记（R5 已处理），对账不应选中
	e.router.SetRegions(1, []sharding.RegionInfo{rg1, rg2, rg3})
	return e
}

// TestR6PendingTakeoverOwnersSelectsUpOwner 原主已 UP 时，对账必须选中它，
// 且只选 SourceOwner 非空、非本机的条目。
func TestR6PendingTakeoverOwnersSelectsUpOwner(t *testing.T) {
	e := newR6Executor(t, true)
	now := time.Now()
	got := e.pendingTakeoverOwners(now)
	if len(got) != 1 || got[0] != "node-b" {
		t.Fatalf("pendingTakeoverOwners = %v, want [node-b]", got)
	}
}

// TestR6PendingTakeoverOwnersCooldown 同一原主在冷却窗口内只返回一次，
// 窗口过后可以再次补触发（回迁失败后仍能重试）。
func TestR6PendingTakeoverOwnersCooldown(t *testing.T) {
	e := newR6Executor(t, true)
	now := time.Now()
	if got := e.pendingTakeoverOwners(now); len(got) != 1 {
		t.Fatalf("first pendingTakeoverOwners = %v, want [node-b]", got)
	}
	if got := e.pendingTakeoverOwners(now.Add(takeoverReconcileInterval - time.Second)); len(got) != 0 {
		t.Fatalf("pendingTakeoverOwners within cooldown = %v, want empty", got)
	}
	got := e.pendingTakeoverOwners(now.Add(takeoverReconcileInterval + time.Second))
	if len(got) != 1 || got[0] != "node-b" {
		t.Fatalf("pendingTakeoverOwners after cooldown = %v, want [node-b]", got)
	}
}

// TestR6PendingTakeoverOwnersSkipsDownOwner 原主仍 DOWN 时不得触发对账：
// 此时细节标记是"真实的降级接管"，读路径照旧拦截，不做任何回迁尝试。
func TestR6PendingTakeoverOwnersSkipsDownOwner(t *testing.T) {
	e := newR6Executor(t, false)
	if got := e.pendingTakeoverOwners(time.Now()); len(got) != 0 {
		t.Fatalf("pendingTakeoverOwners with down owner = %v, want empty", got)
	}
	// 对端不可达时读闸门仍按降级副本拒绝（R5/R2 语义零回归）。
	asPartialReadError(t, e.partialReadGuard(2, false, "test"))
}

// TestR6PendingTakeoverOwnersSkipsSyntheticOwner 路由自愈哨兵（route-view-heal）
// 与未注册 ID 都不是节点，不得作为原主触发 HandleNodeUp（真机 R6 首轮即命中
// 该哨兵并报 "node not registered: route-view-heal"）。
func TestR6PendingTakeoverOwnersSkipsSyntheticOwner(t *testing.T) {
	e := newR6Executor(t, true)
	rg4 := regionOf(4, "node-a", 2)
	rg4.TableID = 4
	rg4.SourceOwner = routeViewHealSource
	rg5 := regionOf(5, "node-a", 2)
	rg5.TableID = 5
	rg5.SourceOwner = "node-x" // 未注册节点
	e.router.SetRegions(1, []sharding.RegionInfo{rg4, rg5})

	if got := e.pendingTakeoverOwners(time.Now()); len(got) != 0 {
		t.Fatalf("pendingTakeoverOwners with synthetic/unknown owners = %v, want empty", got)
	}
}
