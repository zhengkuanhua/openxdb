// v2.0.6 纯转发节点隐式整表归属写路径用例。
//
// 缺陷背景（真机 192.168.100.201 v1.14 复测）：该节点被自动平衡迁空本地全部显式
// region，成为纯转发节点。运行期新建表的隐式整表 region（rid = tableID|1<<63）归属
// 按确定性规则判给该节点，权威视图也下发了归属（Router.implicit 已学到
// owner==self），但 RegionOwnershipForWrite 对"非显式 region"一律 known=false，
// db 层据此退回节点级 fence：纯转发节点 forwardOnlyLocked() → ErrRegionViewMissing
// "region ... unknown on this forward-only node"，该表在全集群不可写。
//
// 本文件锁住收口口径：隐式整表归属一旦可确认，就按"归属可判定"上报；
// 但 owned/known 只描述 region 粒度事实，是否真可写仍由 db 层节点级归属裁决。
package sql

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v206Rid 某表隐式整表 region ID。
func v206Rid(tableID uint64) storage.ID {
	return sharding.ImplicitRegionID(storage.ID(tableID))
}

// TestV206ForwardOnlyImplicitOwnerWritable 纯转发节点学到"本机即隐式 owner"后，
// 写路径必须按归属可判定上报（owned=true, known=true），而不是视图缺失。
func TestV206ForwardOnlyImplicitOwnerWritable(t *testing.T) {
	e := v204Env(t, "node-a", true) // 纯转发节点形态
	rid := v206Rid(57)
	v204SeedTable(t, e, 57, "probe_rep")

	// 前置：尚未学到归属 → 保守不可判定（纯转发节点绝不本地写）。
	if owned, known := e.RegionOwnershipForWrite(uint64(rid)); owned || known {
		t.Fatalf("precondition: ownership = (%v,%v), want (false,false) before learning", owned, known)
	}
	if _, kind := e.routeDecision(rid); kind != routeUnassigned {
		t.Fatalf("precondition: routeDecision = %v, want routeUnassigned on forward-only node", kind)
	}

	// 权威视图下发"该表隐式 region 归本机"（202 建表后推送的形态）。
	if err := e.LearnImplicitRoutesFromPeers([]sharding.RegionInfo{
		e.implicitRegionRouteFor(57, "node-a"),
	}); err != nil {
		t.Fatalf("learn implicit route: %v", err)
	}

	if _, kind := e.routeDecision(rid); kind != routeLocalOwned {
		t.Fatalf("routeDecision = %v, want routeLocalOwned after learning owner==self", kind)
	}
	owned, known := e.RegionOwnershipForWrite(uint64(rid))
	if !owned || !known {
		t.Fatalf("ownership = (%v,%v), want (true,true): implicit owner==self 必须可判定，"+
			"否则 db 层报 target region missing from local route view", owned, known)
	}
}

// TestV206ImplicitOwnerPeerForwards 隐式归属在对端：本机只转发，不本地写。
func TestV206ImplicitOwnerPeerForwards(t *testing.T) {
	e := v204Env(t, "node-c", true)
	rid := v206Rid(58)
	v204SeedTable(t, e, 58, "probe_peer")
	if err := e.LearnImplicitRoutesFromPeers([]sharding.RegionInfo{
		e.implicitRegionRouteFor(58, "node-a"),
	}); err != nil {
		t.Fatalf("learn implicit route: %v", err)
	}
	owned, known := e.RegionOwnershipForWrite(uint64(rid))
	if owned || !known {
		t.Fatalf("ownership = (%v,%v), want (false,true): 归属对端应转发", owned, known)
	}
}

// TestV206ImplicitOwnerUnreachableKnown 隐式归属节点不在注册表：归属仍可判定
// （明确不在本机），必须报 owner 不可达，而不是误报视图缺失。
func TestV206ImplicitOwnerUnreachableKnown(t *testing.T) {
	e := v204Env(t, "node-c", true)
	rid := v206Rid(59)
	v204SeedTable(t, e, 59, "probe_gone")
	if err := e.LearnImplicitRoutesFromPeers([]sharding.RegionInfo{
		e.implicitRegionRouteFor(59, "node-x"), // 未在任何注册表中
	}); err != nil {
		t.Fatalf("learn implicit route: %v", err)
	}
	owned, known := e.RegionOwnershipForWrite(uint64(rid))
	if owned || !known {
		t.Fatalf("ownership = (%v,%v), want (false,true): owner 不可达不等于视图缺失", owned, known)
	}
}

// TestV206ExplicitUnknownOwnerStaysConservative 显式 region 的 owner 不可见时
// 保持 v1.21.0 的保守口径（不可判定），修复不得放宽显式分区。
func TestV206ExplicitUnknownOwnerStaysConservative(t *testing.T) {
	e := v204Env(t, "node-c", true)
	if err := e.router.UpsertRegion(sharding.RegionInfo{
		RegionID: storage.ID(9601), TableID: storage.ID(7601), State: sharding.StateActive,
		Explicit: true, Node: "node-x",
	}); err != nil {
		t.Fatalf("seed explicit region: %v", err)
	}
	owned, known := e.RegionOwnershipForWrite(9601)
	if owned || known {
		t.Fatalf("explicit unknown owner = (%v,%v), want (false,false) 保守不变", owned, known)
	}
}

// TestV206LocalCreateRegistersSelfOwnedRoute 纯转发节点本地建表后，隐式归属
// 登记为本机（region 粒度通道），且不越权改动节点级归属语义。
func TestV206LocalCreateRegistersSelfOwnedRoute(t *testing.T) {
	e := v204Env(t, "node-a", true)
	calls := 0
	e.SetClusterOwnershipNotify(func(term uint64, selfOwns, authoritative bool) {
		calls++
	})
	v204SeedTable(t, e, 60, "probe_new")
	// 本机是字典序最小节点 → 归属判给本机。
	e.learnImplicitRouteLocal(60)
	if owner, ok := e.router.ImplicitRegionOwner(storage.ID(60)); !ok || owner != "node-a" {
		t.Fatalf("implicit owner = %q/%v, want node-a/true", owner, ok)
	}
	if calls != 0 {
		t.Fatalf("learnImplicitRouteLocal must not touch node-level ownership, calls=%d", calls)
	}
	owned, known := e.RegionOwnershipForWrite(uint64(v206Rid(60)))
	if !owned || !known {
		t.Fatalf("ownership = (%v,%v), want (true,true) right after local create", owned, known)
	}
}

// TestV206LocalCreatePeerOwner 归属判给对端时本机只登记对端归属，不自我授权。
func TestV206LocalCreatePeerOwner(t *testing.T) {
	e := v204Env(t, "node-c", true)
	v204SeedTable(t, e, 61, "probe_peer2")
	e.learnImplicitRouteLocal(61)
	if owner, ok := e.router.ImplicitRegionOwner(storage.ID(61)); !ok || owner != "node-a" {
		t.Fatalf("implicit owner = %q/%v, want node-a/true", owner, ok)
	}
	owned, known := e.RegionOwnershipForWrite(uint64(v206Rid(61)))
	if owned || !known {
		t.Fatalf("peer-owned implicit = (%v,%v), want (false,true) 转发", owned, known)
	}
}
