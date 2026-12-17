package sql

// v2.6.0 A-4 回归用例：单方主张不得压过全体对端共识。
//
// 缺陷背景（20261217 A-3 部署后）：三机 owner 视图分歧从 20 条降到 4 条即不再收敛，
// 201/203 一致认为 owner=node-c，202 独自认为 owner=node-a（自己）且本地 regionEpoch
// 更高，于是 reconcile 的"本地纪元更新不降级"分支永久跳过，两端各自固守。根因是三端
// regionEpoch 各自自增、彼此不可比：用本地 epoch 大小永远判不出谁更新。
//
// A-4 判据：本机主张若**没有任何存活对端背书**、而除本机与权威值之外不存在第三个
// 候选 owner（len(tally)==2），则该主张属于单方自声明，必须服从对端共识；改判携带
// SoloClaim=true，穿透"本机快照纪元更高即判陈旧"的比较，epoch 由全局水位抬升后在
// 三端全局可比。
//
// 本文件覆盖：
//   - SoloClaim 在"本机高纪元单方主张 + 对端两票一致"时生成改判；
//   - SoloClaim 改判穿透本机快照纪元比较放行；
//   - A-2 term 冻结场景（本机主张有对端背书）不被 A-4 放宽；
//   - 对端之间存在第三候选时不启用 SoloClaim（不自判胜）。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// TestRouteViewHealA4SoloClaimOverriddenByPeers 本机单方高纪元主张 vs 对端两票一致，
// 必须改判给对端共识并标记 SoloClaim。
func TestRouteViewHealA4SoloClaimOverriddenByPeers(t *testing.T) {
	const rid = storage.ID(401)
	// 本机 node-a 自称 owner 且本地 epoch 更高（6000）；对端两票一致指向 node-c（5000）。
	self, peers := a3Views(rid, "node-a", "node-c", "node-c", 6000, 5000)
	out := reconcileRouteViewOwners(self, peers)
	if len(out) != 1 {
		t.Fatalf("改写条数 = %d, want 1（单方主张必须服从对端共识，%+v）", len(out), out)
	}
	ch := out[0]
	if ch.From != "node-a" || ch.To != "node-c" {
		t.Fatalf("改判 %q -> %q, want node-a -> node-c", ch.From, ch.To)
	}
	if !ch.SoloClaim {
		t.Fatal("本机无对端背书且对端一致指向他人时，必须标记 SoloClaim=true")
	}
	if !ch.PeerBacked {
		t.Fatal("权威值来自两票对端，PeerBacked 必须为 true")
	}
	if ch.AuthorityEpoch != 5000 {
		t.Fatalf("AuthorityEpoch = %d, want 5000（对端声明的 regionEpoch）", ch.AuthorityEpoch)
	}
}

// TestRouteViewHealA4SoloClaimAuthorizePasses 单方主张改判必须穿透"本机快照纪元更高
// 即判陈旧"的比较，否则 4 条 region 会永久钉在本机。
func TestRouteViewHealA4SoloClaimAuthorizePasses(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-a")
	// 本机快照记录 owner=node-a、regionEpoch=6000（高于对端声明的 5000）。
	e.recordRegionEpochOwner(401, 1000, 6000, "node-a")

	ch := routeViewOwnerChange{
		RegionID: 401, From: "node-a", To: "node-c",
		Epoch: 5001, PeerBacked: true, AuthorityEpoch: 5000, SoloClaim: true,
	}
	ok, epoch := e.authorizeRouteViewHeal(ch)
	if !ok {
		t.Fatal("单方主张被对端共识否决时必须放行（否则视图永不收敛）")
	}
	if epoch != 6001 {
		t.Fatalf("授权后 epoch = %d, want 6001（水位取 max(全局 1000, 快照 6000)+1）", epoch)
	}

	// 对照：同样的请求去掉 SoloClaim 后属于"对端陈旧视图"，必须继续被拒绝（A-3 防线）。
	stale := ch
	stale.SoloClaim = false
	if ok, _ := e.authorizeRouteViewHeal(stale); ok {
		t.Fatal("非单方主张的陈旧对端视图仍必须被拒绝（A-3 防线不得回退）")
	}
}

// TestRouteViewHealA4SelfBackedClaimKeepsFreeze A-2 term 冻结场景（本机主张有对端背书、
// 对端视图陈旧）必须保持"不改判"。
func TestRouteViewHealA4SelfBackedClaimKeepsFreeze(t *testing.T) {
	const rid = storage.ID(402)
	// 本机 node-b：owner=node-c（regionEpoch=1005）；对端 node-a/node-c 陈旧一致认为
	// 归 node-a（epoch=5）。本机主张被对端 node-c 背书，不属单方主张。
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-c", RegionEpoch: 1005},
	}
	pA := map[storage.ID]sharding.RegionInfo{rid: {RegionID: rid, Node: "node-a", RegionEpoch: 5}}
	pC := map[storage.ID]sharding.RegionInfo{rid: {RegionID: rid, Node: "node-c", RegionEpoch: 5}}
	out := reconcileRouteViewOwners(self, []map[storage.ID]sharding.RegionInfo{pA, pC})
	if len(out) != 0 {
		t.Fatalf("陈旧对端视图不得覆盖本机较新归属，改写条数 = %d, want 0 (%+v)", len(out), out)
	}
}

// TestRouteViewHealA4NoSoloWhenThirdCandidate 对端之间分歧（存在第三候选）时不启用
// SoloClaim，避免本机在多方分歧里自判胜。
func TestRouteViewHealA4NoSoloWhenThirdCandidate(t *testing.T) {
	const rid = storage.ID(403)
	// 本机 node-a 自称且 epoch 更高；对端分别是 node-c 与 node-d（三种主张并存）。
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-a", RegionEpoch: 6000},
	}
	pC := map[storage.ID]sharding.RegionInfo{rid: {RegionID: rid, Node: "node-c", RegionEpoch: 5000}}
	pD := map[storage.ID]sharding.RegionInfo{rid: {RegionID: rid, Node: "node-d", RegionEpoch: 5000}}
	out := reconcileRouteViewOwners(self, []map[storage.ID]sharding.RegionInfo{pC, pD})
	for _, ch := range out {
		if ch.SoloClaim {
			t.Fatalf("存在第三候选时不得启用 SoloClaim：%+v", ch)
		}
	}
	if len(out) != 0 {
		t.Fatalf("本机纪元更高且对端分歧时不得改判，改写条数 = %d, want 0 (%+v)", len(out), out)
	}
}
