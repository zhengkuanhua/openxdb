package sql

// v2.6.0 A-3 回归用例：归属视图"按高水位统一改判"（对端背书放行）。
//
// 缺陷背景（20261217 三机真机复跑后）：202 与 201/203 对 20 条 region 的 owner
// 判定相反，观察 60s 不收敛，三端日志只有 `reject low-epoch self claim`，没有任何
// 一条"改判给别人"的运行时记录。根因是闸门口径把两类语义混为一谈：
//   - 恢复节点本机单方抢回 owner（A-2 要挡的）——必须拒绝；
//   - 对端多数/高纪元视图把 owner 判给本机或判给第三方（统一裁决）——必须放行，
//     否则三端各自固守本机记录，永久僵持。
//
// 本文件覆盖：
//   - reconcile 在"本机主张无对端支持 / 对端背书"两种情形下给出正确的 PeerBacked；
//   - authorizeRouteViewHeal 对 PeerBacked 改判不再按 term 冻结/低纪元自我声明拒绝；
//   - 三端 1:1:1 分歧时按节点字典序收敛到同一权威值。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

func a3Views(rid storage.ID, selfOwner, peerA, peerC string, selfEpoch, peerEpoch uint64) (map[storage.ID]sharding.RegionInfo, []map[storage.ID]sharding.RegionInfo) {
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: selfOwner, RegionEpoch: selfEpoch},
	}
	pA := map[storage.ID]sharding.RegionInfo{rid: {RegionID: rid, Node: peerA, RegionEpoch: peerEpoch}}
	pC := map[storage.ID]sharding.RegionInfo{rid: {RegionID: rid, Node: peerC, RegionEpoch: peerEpoch}}
	return self, []map[storage.ID]sharding.RegionInfo{pA, pC}
}

// TestRouteViewHealA3PeerBackedChange 对端两票一致时，改判必须判定为 PeerBacked。
func TestRouteViewHealA3PeerBackedChange(t *testing.T) {
	const rid = storage.ID(101)
	self, peers := a3Views(rid, "node-b", "node-a", "node-a", 100, 100)
	out := reconcileRouteViewOwners(self, peers)
	if len(out) != 1 {
		t.Fatalf("改写条数 = %d, want 1 (%+v)", len(out), out)
	}
	ch := out[0]
	if ch.To != "node-a" {
		t.Fatalf("权威 owner = %q, want node-a（对端两票）", ch.To)
	}
	if !ch.PeerBacked {
		t.Fatal("对端背书的改判必须标记 PeerBacked=true")
	}

	// 本机主张与对端分歧、且权威值只听本机（无对端票）时不可能是 PeerBacked：
	// 用"对端各投不同 owner"构造 1:1:1，权威值由字典序裁决，仍带对端票。
	self2, peers2 := a3Views(rid, "node-c", "node-a", "node-b", 100, 100)
	out2 := reconcileRouteViewOwners(self2, peers2)
	if len(out2) != 1 {
		t.Fatalf("1:1:1 分歧改写条数 = %d, want 1 (%+v)", len(out2), out2)
	}
	if out2[0].To != "node-a" || !out2[0].PeerBacked {
		t.Fatalf("1:1:1 分歧应按字典序收敛到 node-a 且 PeerBacked=true，得到 %+v", out2[0])
	}
}

// TestRouteViewHealA3AuthorizeAllowsPeerBacked 对端背书的统一裁决必须穿透 A-2 闸门：
// 既不受"term 内第二 owner"冻结，也不受"低纪元自我声明"限制。
func TestRouteViewHealA3AuthorizeAllowsPeerBacked(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-a")

	// term 1000 内该 region 曾被记录为 node-b 接管；现在对端一致改判给 node-a（本机）。
	e.recordRegionEpochOwner(55, 1000, 1005, "node-b")
	ch := routeViewOwnerChange{RegionID: 55, From: "node-b", To: "node-a", Epoch: 1006, PeerBacked: true, AuthorityEpoch: 1005}
	ok, epoch := e.authorizeRouteViewHeal(ch)
	if !ok {
		t.Fatal("对端背书的统一裁决必须放行（否则三端永久僵持）")
	}
	if epoch != 1006 {
		t.Fatalf("授权后 epoch = %d, want 1006（水位取 max(全局授权 1000, 快照 regionEpoch 1005) + 1）", epoch)
	}

	// 同一 region 上的"本机单方主张"仍必须被拒绝（A-2 防线不得回退）。
	selfClaim := routeViewOwnerChange{RegionID: 55, From: "node-a", To: "node-a", Epoch: 900}
	if ok, _ := e.authorizeRouteViewHeal(selfClaim); ok {
		t.Fatal("本机单方低纪元自我声明仍必须被拒绝")
	}
}

// TestRouteViewHealA3AuthorizeAllowsPeerBackedRemote 对端背书把 owner 判给第三方时，
// 同样不得被 term 冻结挡住。
func TestRouteViewHealA3AuthorizeAllowsPeerBackedRemote(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-b")

	e.recordRegionEpochOwner(77, 1000, 1005, "node-c")
	ch := routeViewOwnerChange{RegionID: 77, From: "node-b", To: "node-a", Epoch: 1006, PeerBacked: true, AuthorityEpoch: 1005}
	if ok, _ := e.authorizeRouteViewHeal(ch); !ok {
		t.Fatal("对端背书把 owner 判给第三方必须放行")
	}

	// 无对端背书的同 term 第二 owner 仍拒绝（A-2/F5 防线保留）。
	bare := routeViewOwnerChange{RegionID: 77, From: "node-c", To: "node-a", Epoch: 0}
	if ok, _ := e.authorizeRouteViewHeal(bare); ok {
		t.Fatal("无对端背书的同 term 第二 owner 必须被拒绝")
	}

	// 对端背书但权威纪元低于本机接管水位 → 判为陈旧另一端的视图，仍必须拒绝。
	stale := routeViewOwnerChange{RegionID: 77, From: "node-b", To: "node-a", Epoch: 6, PeerBacked: true, AuthorityEpoch: 5}
	if ok, _ := e.authorizeRouteViewHeal(stale); ok {
		t.Fatal("对端陈旧视图（权威纪元低于接管水位）必须被拒绝")
	}
}

// TestRouteViewHealA3ConvergesAcrossThreeNodes 三端各自持不同 owner 时，按同一套
// 规则各自裁决必须得到同一结论（幂等收敛，不会来回改）。
func TestRouteViewHealA3ConvergesAcrossThreeNodes(t *testing.T) {
	const rid = storage.ID(202)

	// 视角 1：本机 node-a 认为 owner=node-b，对端分别是 node-a / node-c。
	self, peers := a3Views(rid, "node-b", "node-a", "node-c", 70, 70)
	out := reconcileRouteViewOwners(self, peers)
	if len(out) != 1 || out[0].To != "node-a" {
		t.Fatalf("视角 1 应收敛到 node-a，得到 %+v", out)
	}

	// 收敛后本机 owner=node-a，再跑一轮必须不再改写（幂等）。
	self2 := map[storage.ID]sharding.RegionInfo{rid: {RegionID: rid, Node: "node-a", RegionEpoch: out[0].Epoch}}
	if again := reconcileRouteViewOwners(self2, peers); len(again) != 0 {
		t.Fatalf("收敛后重复自愈不应再改写，得到 %+v", again)
	}
}
