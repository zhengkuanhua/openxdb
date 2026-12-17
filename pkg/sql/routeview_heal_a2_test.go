package sql

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

// TestRouteViewHealA2RejectLowEpochSelfClaim 恢复节点不得用低于已知全局 epoch 的
// 自我声明参与 owner 竞争（v2.6.0 A-2 / baseline F3）。
//
// 现场等价：node-b 重启后取得授权纪元 1000 之前，试图以自己记录的 epoch 900
// 把自己声明成 region owner；旧实现直接放行，于是低纪元视图落盘并与多数派分叉。
func TestRouteViewHealA2RejectLowEpochSelfClaim(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-b")

	ch := routeViewOwnerChange{RegionID: 42, From: "", To: "node-b", Epoch: 900}
	ok, _ := e.authorizeRouteViewHeal(ch)
	if ok {
		t.Fatal("低纪元自我声明（900 <= floor 1000）必须被拒绝")
	}

	// 同一 region 上更高的自我声明仍必须服从已记录的接管快照。
	e.recordRegionEpochOwner(42, 1000, 1001, "node-c")
	ch2 := routeViewOwnerChange{RegionID: 42, From: "node-c", To: "node-b", Epoch: 2000}
	if ok, _ := e.authorizeRouteViewHeal(ch2); ok {
		t.Fatal("接管 term 内把 owner 改判给自己必须被拒绝")
	}
}

// TestRouteViewHealA2RaiseEpochToGlobalFloor 改写 epoch 不再沿用对端条目自增值，
// 统一由全局授权纪元抬升（水位 + 1）。
func TestRouteViewHealA2RaiseEpochToGlobalFloor(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-b")

	ch := routeViewOwnerChange{RegionID: 7, From: "node-b", To: "node-c", Epoch: 900}
	ok, epoch := e.authorizeRouteViewHeal(ch)
	if !ok {
		t.Fatal("跟随权威对端的改写不应被拒绝")
	}
	if epoch != 1001 {
		t.Fatalf("授权后 epoch = %d, want 1001（全局授权水位 1000 + 1）", epoch)
	}
}

// TestRouteViewHealA2RejectSecondOwnerInTerm failover-takeover-remote 之后的 term 内
// 禁止同 region 判出两个 owner（v2.6.0 A-2 / baseline F5）。
func TestRouteViewHealA2RejectSecondOwnerInTerm(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-self")

	// 记录：term 1000 内该 region 已由 node-c 接管，改判目标是另一个远端 node-b。
	e.recordRegionEpochOwner(9, 1000, 1005, "node-c")

	// 本机看到的授权纪元未超过该 term → 任何改判都拒绝。
	ch := routeViewOwnerChange{RegionID: 9, From: "node-c", To: "node-b", Epoch: 0}
	if ok, _ := e.authorizeRouteViewHeal(ch); ok {
		t.Fatal("同一 term 内出现第二个 owner 必须被拒绝")
	}

	// 拿到更新的授权纪元后，允许改判且 epoch 高于既有水位。
	src.mu.Lock()
	src.known = 2000
	src.mu.Unlock()
	ok, epoch := e.authorizeRouteViewHeal(ch)
	if !ok {
		t.Fatal("新授权纪元下的改判应放行")
	}
	if epoch != 2001 {
		t.Fatalf("授权后 epoch = %d, want 2001", epoch)
	}
}

// TestRouteViewHealA2ZeroRegressionWithoutP1 未装配 P1（epochSrc nil / 开关关闭）时
// 授权闸门必须整体放行，保持既有行为零回归。
func TestRouteViewHealA2ZeroRegressionWithoutP1(t *testing.T) {
	e := NewExecutor(nil)
	e.selfID = "node-b"
	e.router = sharding.NewRouter()
	ch := routeViewOwnerChange{RegionID: 3, From: "", To: "node-b", Epoch: 4}
	if ok, epoch := e.authorizeRouteViewHeal(ch); !ok || epoch != 4 {
		t.Fatalf("未装配 P1 时须原样放行，得到 ok=%v epoch=%d", ok, epoch)
	}

	// 装配了取号源但 epoch 开关关闭 → 同样放行。
	e2 := newP1Executor(&fakeEpochSrc{known: 1000}, &fakeQuorum{}, &fakeCfg{epoch: false}, "node-b")
	if ok, epoch := e2.authorizeRouteViewHeal(ch); !ok || epoch != 4 {
		t.Fatalf("epoch 开关关闭时须原样放行，得到 ok=%v epoch=%d", ok, epoch)
	}
}

// TestRouteViewHealA2TermFreezeIntegration 自愈全链路：本机 node-b 已由快照记录
// 为某 term 的 owner 之外的新主（node-c）时，对端陈旧视图不得把归属改回自己。
func TestRouteViewHealA2TermFreezeIntegration(t *testing.T) {
	addrA, rA := v209RouteViewPeer(t, "node-a")
	addrC, rC := v209RouteViewPeer(t, "node-c")
	eng, ex := v209Env(t, "node-b")

	ids := v209AssignOwners(t, ex, eng, "heal_a2_t", "node-b", "node-b")
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: addrA},
		v209Peer{id: "node-c", addr: addrC},
	)
	target := ids[0]

	// 对端（陈旧）一致认为 target 归 node-a、epoch 5。
	rA.SetRegions(1, v209RouteView(target, "node-a", 5))
	rC.SetRegions(1, v209RouteView(target, "node-a", 5))

	// 装配 P1：全局授权纪元 1000，且本 term 内该 region 已由 node-c 接管。
	src := &fakeEpochSrc{known: 1000}
	ex.epochSrc = src
	ex.quorumArb = &fakeQuorum{}
	ex.haCfg = &fakeCfg{epoch: true}
	ex.recordRegionEpochOwner(target, 1000, 1005, "node-c")

	if healed := ex.healRouteViewsFromPeers("unit-a2"); healed != 0 {
		t.Fatalf("term 内自愈改写条数 = %d, want 0（不得判出第二个 owner）", healed)
	}
	rg, found := ex.router.FindRegion(target)
	if !found {
		t.Fatalf("FindRegion(%d) 未命中", target)
	}
	if rg.Node != "node-b" {
		t.Fatalf("归属被改写为 %q，want node-b（term 冻结）", rg.Node)
	}

	// 松绑：拿到更新的授权纪元后（新的 failover 授权），自愈才可改判。
	src.mu.Lock()
	src.known = 2000
	src.mu.Unlock()
	if healed := ex.healRouteViewsFromPeers("unit-a2-newterm"); healed != 1 {
		t.Fatalf("新授权纪元下自愈条数 = %d, want 1", healed)
	}
	rg, _ = ex.router.FindRegion(target)
	if rg.Node != "node-a" {
		t.Fatalf("新授权纪元下归属 = %q, want node-a", rg.Node)
	}
	if rg.RegionEpoch != 2001 {
		t.Fatalf("新授权纪元下 epoch = %d, want 2001", rg.RegionEpoch)
	}
}
