package sql

// v2.6.0 R7-1：孤儿 region 归属自愈的用例覆盖。
//
//   - TestR7AdoptOrphanOwnedLocally：owner 为空且本机持有数据 → 补记本机并推进纪元；
//     已归属条目、本机不持有条目一律不动（零回归，不凭空判归属）。
//   - TestR7AdoptOrphanHoldsErrorSkips：数据面判定失败时跳过该 region，绝不当成"持有"。
//   - TestR7OrphanAdoptUnblocksRegionFence：补记后 regionOwnerFence 不再判定 stale
//     （真机 t1 不可写的直接回归防线）。

import (
	"errors"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

// newR7Executor 构造带 epoch 源的执行器，并把三个 region 装进 router：
// rid=10 孤儿（本机持有）、rid=11 已有归属（node-c）、rid=12 孤儿（本机不持有）。
func newR7Executor(t *testing.T) *Executor {
	t.Helper()
	e := newR1Executor(t, true, false) // fakeEpochSrc{known:1} → clusterTermForRouteSync()=1
	r10 := regionOf(10, "", 0)
	r10.TableID = 10
	r11 := regionOf(11, "node-c", 3)
	r11.TableID = 11
	r12 := regionOf(12, "", 0)
	r12.TableID = 12
	e.router.SetRegions(1, []sharding.RegionInfo{r10, r11, r12})
	return e
}

// TestR7AdoptOrphanOwnedLocally 只采纳"owner 空 + 本机持有"的孤儿。
func TestR7AdoptOrphanOwnedLocally(t *testing.T) {
	e := newR7Executor(t)
	holds := func(rg sharding.RegionInfo) (bool, error) {
		switch rg.RegionID {
		case 10:
			return true, nil
		case 12:
			return false, nil
		}
		return true, nil // rid=11 本机也持有数据，但已有归属，不得被改写
	}
	if n := e.adoptOrphanRegionOwners("test", holds); n != 1 {
		t.Fatalf("adopted = %d, want 1", n)
	}
	rg10, ok := e.router.FindRegion(10)
	if !ok {
		t.Fatal("region 10 missing")
	}
	if rg10.Node != e.selfID {
		t.Fatalf("rid=10 owner = %q, want %q", rg10.Node, e.selfID)
	}
	if rg10.RegionEpoch == 0 {
		t.Fatalf("rid=10 epoch not advanced: %d", rg10.RegionEpoch)
	}
	if rg10.SourceOwner == orphanAdoptSource {
		t.Fatalf("rid=10 source_owner must not carry adopt marker: %q", rg10.SourceOwner)
	}
	if rg12, _ := e.router.FindRegion(12); rg12.Node != "" {
		t.Fatalf("rid=12 (no local data) owner = %q, want empty", rg12.Node)
	}
	if rg11, _ := e.router.FindRegion(11); rg11.Node != "node-c" || rg11.RegionEpoch != 3 {
		t.Fatalf("rid=11 must stay untouched, got owner=%q epoch=%d", rg11.Node, rg11.RegionEpoch)
	}
	// 幂等：第二轮无可采纳条目。
	if n := e.adoptOrphanRegionOwners("test", holds); n != 0 {
		t.Fatalf("second round adopted = %d, want 0", n)
	}
}

// TestR7AdoptOrphanHoldsErrorSkips 数据面判定失败 → 跳过，不把归属判给本机。
func TestR7AdoptOrphanHoldsErrorSkips(t *testing.T) {
	e := newR7Executor(t)
	holds := func(sharding.RegionInfo) (bool, error) { return false, errors.New("scan failed") }
	if n := e.adoptOrphanRegionOwners("test", holds); n != 0 {
		t.Fatalf("adopted = %d, want 0 on holds error", n)
	}
	if rg10, _ := e.router.FindRegion(10); rg10.Node != "" {
		t.Fatalf("rid=10 owner = %q, want empty", rg10.Node)
	}
}

// TestR7OrphanAdoptUnblocksRegionFence 复现真机口径：p1Epoch 记录该 region 已被
// 更高 ownership epoch 指派给 unknown、本地 router 仍为空归属旧纪元 → fence 拒写；
// 孤儿补记把 router 纪元推进到当前集群纪元后，fence 必须放行。
func TestR7OrphanAdoptUnblocksRegionFence(t *testing.T) {
	e := newR7Executor(t)
	// 真机：region 6449 被 failover 置为 unknown，ownership epoch 远超本地视图纪元。
	e.p1Epoch[10] = p1RegionEpoch{clusterEpoch: 9, regionEpoch: 9}
	if err := e.regionOwnerFence(10); err == nil {
		t.Fatal("stale owner view must be fenced before adopt")
	}
	holds := func(rg sharding.RegionInfo) (bool, error) { return rg.RegionID == 10, nil }
	if n := e.adoptOrphanRegionOwners("test", holds); n != 1 {
		t.Fatalf("adopted = %d, want 1", n)
	}
	if err := e.regionOwnerFence(10); err != nil {
		t.Fatalf("after adopt, regionOwnerFence must pass: %v", err)
	}
}
