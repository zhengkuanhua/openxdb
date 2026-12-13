package sql

// v2.6.0 R7-2：孤儿 region 认领仲裁。
//
// 真机 20261213 18:12 现场（R7-1 首次部署后）：全量副本部署下"本机物理持有数据"
// 对三个节点同时为真，三机在同一个均衡轮里各自把同一批孤儿 region 认领成自己：
//   201 -> 8 orphan regions -> node-a
//   202 -> 4 orphan regions -> node-b
//   203 -> 8 orphan regions -> node-c
// 同一批孤儿被多节点同时改写 owner，属 owner 冲突 / epoch 竞争，必须收敛。
//
// 修复口径：认领权按"UP 节点中 ID 字典序最小者"唯一确定，其余节点跳过并累计等待；
// 仲裁者长期不认领（例如它并不持有该 region 数据）时，等待超过门槛的持有者接替。
// 用例覆盖：仲裁者认领 / 非仲裁者跳过 / 非仲裁者超时接替 / 仲裁者 DOWN 时顺位接替。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

// newR7ArbiterExecutor 构造"本机 self 为集群成员之一、集群里另含 peers"的执行器，
// 路由中放一个 owner 为空的孤儿 region 10（本机持有由 holdsFn 注入）。
func newR7ArbiterExecutor(t *testing.T, self string, peers ...string) *Executor {
	t.Helper()
	e := newR1Executor(t, true, false)
	e.selfID = self
	e.mgr = cluster.NewManager(self)
	e.mgr.RegisterSelf("127.0.0.1:0")
	for i, p := range peers {
		e.mgr.RegisterPeer(p, "127.0.0.1:9"+string(rune('1'+i)))
	}
	rg := regionOf(10, "", 0)
	rg.TableID = 10
	e.router.SetRegions(10, []sharding.RegionInfo{rg})
	return e
}

// holdsYes 本机物理持有该 region 数据（全量副本部署下的真实情形）。
func holdsYes(sharding.RegionInfo) (bool, error) { return true, nil }

// TestR7ArbiterAdoptsOnSmallestNode 仲裁者（ID 最小且 UP）拥有认领权。
func TestR7ArbiterAdoptsOnSmallestNode(t *testing.T) {
	e := newR7ArbiterExecutor(t, "node-a", "node-b", "node-c")
	if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 1 {
		t.Fatalf("adopted = %d, want 1 (arbiter node-a)", n)
	}
	rg, ok := e.router.FindRegion(10)
	if !ok || rg.Node != "node-a" {
		t.Fatalf("rid=10 owner = %q, want node-a", rg.Node)
	}
}

// TestR7ArbiterSkipsNonArbiter 非仲裁者即使本地持有数据也不得认领（否则三机争抢）。
func TestR7ArbiterSkipsNonArbiter(t *testing.T) {
	e := newR7ArbiterExecutor(t, "node-b", "node-a", "node-c")
	if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 0 {
		t.Fatalf("adopted = %d, want 0 (node-b is not the arbiter)", n)
	}
	rg, ok := e.router.FindRegion(10)
	if !ok || rg.Node != "" {
		t.Fatalf("rid=10 owner = %q, want empty (unchanged)", rg.Node)
	}
}

// TestR7ArbiterTakesOverAfterWait 仲裁者长期不认领时，等待超门槛的持有者接替。
func TestR7ArbiterTakesOverAfterWait(t *testing.T) {
	e := newR7ArbiterExecutor(t, "node-b", "node-a", "node-c")
	for i := 0; i < orphanAdoptTakeoverRounds; i++ {
		if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 0 {
			t.Fatalf("round %d adopted = %d, want 0 within wait window", i+1, n)
		}
	}
	if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 1 {
		t.Fatalf("adopted after %d rounds = %d, want 1 (takeover)", orphanAdoptTakeoverRounds, n)
	}
	rg, ok := e.router.FindRegion(10)
	if !ok || rg.Node != "node-b" {
		t.Fatalf("rid=10 owner = %q, want node-b", rg.Node)
	}
}

// TestR7ArbiterDownFallsBack 原仲裁者 DOWN 时，顺位节点立即取得认领权（不留空窗）。
func TestR7ArbiterDownFallsBack(t *testing.T) {
	e := newR7ArbiterExecutor(t, "node-b", "node-a", "node-c")
	e.mgr.MarkDown("node-a")
	if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 1 {
		t.Fatalf("adopted = %d, want 1 (node-b becomes arbiter after node-a down)", n)
	}
	rg, ok := e.router.FindRegion(10)
	if !ok || rg.Node != "node-b" {
		t.Fatalf("rid=10 owner = %q, want node-b", rg.Node)
	}
}

// TestR7ArbiterClearsWaitWhenOwned region 已恢复归属后，等待计数必须清零，
// 避免后续重新变成孤儿时被历史轮次直接顶过门槛。
func TestR7ArbiterClearsWaitWhenOwned(t *testing.T) {
	e := newR7ArbiterExecutor(t, "node-b", "node-a", "node-c")
	if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 0 {
		t.Fatalf("adopted = %d, want 0", n)
	}
	rg := regionOf(10, "node-c", 5)
	rg.TableID = 10
	e.router.SetRegions(10, []sharding.RegionInfo{rg})
	if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 0 {
		t.Fatalf("adopted = %d, want 0 for owned region", n)
	}
	orphan := regionOf(10, "", 0)
	orphan.TableID = 10
	e.router.SetRegions(10, []sharding.RegionInfo{orphan})
	if n := e.adoptOrphanRegionOwners("test", holdsYes); n != 0 {
		t.Fatalf("adopted = %d, want 0 (wait counter must have been cleared)", n)
	}
}
