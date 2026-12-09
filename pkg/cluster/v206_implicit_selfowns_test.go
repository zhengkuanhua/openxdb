// v2.0.6 纯转发节点隐式整表归属：节点级归属语义边界用例。
//
// 缺陷背景（真机 192.168.100.201 v1.14 复测）：节点被自动平衡迁空本地全部显式
// region 后成为纯转发节点。运行期新建表的隐式整表 region（rid = tableID|1<<63）
// 归属由确定性规则判给该节点并经权威视图下发，但写路径仍以
// target region missing from local route view 拒写。
//
// 修复位置的选择（本文件锁住该设计决策）：**不**把隐式整表归属计入节点级
// self_owns。节点级归属（clusterOwned）是"本机是否持有显式分片"的粗粒度事实，
// 其 false 正是纯转发/陈旧主的判据；若隐式归属把 self_owns 提为 true，db 层
// copyTrackWriteFenceLocked 会对"仅持有隐式整表归属的脑裂陈旧主"短路复制轨
// fencing，破坏 T3/脑裂演练契约（TestP1BrainSplitDrill 实测因此失败）。
// 因此隐式归属只在 region 粒度（Router.RegionNode / RegionOwnershipForWrite）
// 生效，节点级归属语义保持原样。
package cluster

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v206ImplicitRoute 构造某表的隐式整表 region 视图条目（归属 owner）。
func v206ImplicitRoute(tableID uint64, owner string) sharding.RegionInfo {
	tid := storage.ID(tableID)
	return sharding.RegionInfo{
		RegionID: sharding.ImplicitRegionID(tid),
		TableID:  tid,
		State:    sharding.StateActive,
		Explicit: false,
		Node:     owner,
	}
}

// TestV206ImplicitOwnerDoesNotRaiseSelfOwns 隐式整表归属不计入节点级 self_owns。
func TestV206ImplicitOwnerDoesNotRaiseSelfOwns(t *testing.T) {
	srv, _ := newP9NotifyServer(t, nil)
	if srv.selfOwnsAny() {
		t.Fatalf("selfOwnsAny must be false without any region")
	}
	// 本机被登记为隐式整表 region 的 owner。
	srv.router.SetImplicitRegionOwner(storage.ID(57), "node-b")
	if srv.selfOwnsAny() {
		t.Fatalf("implicit table ownership must NOT count as node-level self owns " +
			"(否则仅持有隐式归属的脑裂陈旧主会被复制轨 fencing 短路)")
	}
	// 显式 region 归属本机时，节点级归属照常成立（零回归）。
	if err := srv.router.UpsertRegion(sharding.RegionInfo{
		RegionID: storage.ID(3), TableID: storage.ID(9), State: sharding.StateActive,
		Explicit: true, Node: "node-b", Local: true,
	}); err != nil {
		t.Fatalf("seed explicit region: %v", err)
	}
	if !srv.selfOwnsAny() {
		t.Fatalf("explicit self-owned region must keep self_owns true")
	}
}

// TestV206AuthoritativeSyncKeepsSelfOwnsFalseWithImplicitOnly 权威视图只携带
// 隐式归属时，接收端仍上报 self_owns=false（节点级归属不被隐式归属提权）。
func TestV206AuthoritativeSyncKeepsSelfOwnsFalseWithImplicitOnly(t *testing.T) {
	srv, rec := newP9NotifyServer(t, nil)
	if _, err := srv.applyRouteSync(&RegionPushReq{
		SrcID:         "node-a",
		Authoritative: true,
		ClusterEpoch:  9,
		ImplicitRoutes: []sharding.RegionInfo{
			v206ImplicitRoute(57, "node-b"),
		},
	}); err != nil {
		t.Fatalf("applyRouteSync: %v", err)
	}
	if rec.calls != 1 {
		t.Fatalf("notify calls = %d, want 1", rec.calls)
	}
	if rec.selfOwns {
		t.Fatalf("notify selfOwns = true, want false: 隐式归属只走 region 粒度")
	}
	if rec.term != 9 || !rec.authoritative {
		t.Fatalf("notify = (auth=%v term=%d), want (true,9)", rec.authoritative, rec.term)
	}
	// 归属本身仍必须学到（region 粒度可用）。
	if owner, ok := srv.router.ImplicitRegionOwner(storage.ID(57)); !ok || owner != "node-b" {
		t.Fatalf("implicit owner = %q/%v, want node-b/true", owner, ok)
	}
}
