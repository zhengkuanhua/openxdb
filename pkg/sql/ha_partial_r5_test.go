package sql

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

// v2.6.0 R5：failover 接管标记指向本机自身时不得永久报 PARTIAL_READ。
//
// 真机 20261213 E 组复现链路：202（node-b）在四端口完整隔离期间被判定少数派，
// 本机 region 的 SourceOwner 被记成 node-b 自己；隔离解除后集群 alive_nodes=3、
// down=- 全部收敛，但该标记既不会由 HandleNodeUp(selfID) 清理（入口对 selfID
// 直接返回），也不会被对端回迁覆盖，于是 202 对该 region 永久返回 PARTIAL_READ。
// 修复口径：SourceOwner == selfID 不是"降级接管"，按普通本地 region 放行，
// 并由路由自愈清除残留标记；SourceOwner 为对端时的严格拒绝语义零回归。

// newR5Executor 构造"本机 node-a 自持 region 1，SourceOwner 由用例指定"的执行器。
func newR5Executor(t *testing.T, sourceOwner string) *Executor {
	t.Helper()
	e := newW182Executor(t)
	rg := regionOf(1, "node-a", 2)
	rg.TableID = 1
	rg.SourceOwner = sourceOwner
	e.router.SetRegions(1, []sharding.RegionInfo{rg})
	return e
}

// TestR5SelfSourceOwnerNotPartialRead 本机自持且 SourceOwner==selfID 时，
// 读闸门必须放行（不得报 PARTIAL_READ）。
func TestR5SelfSourceOwnerNotPartialRead(t *testing.T) {
	e := newR5Executor(t, "node-a")
	if !e.regionLocal(1) {
		t.Fatalf("precondition: region 1 should be local")
	}
	if src, ok := e.localTakeoverSource(1); ok {
		t.Fatalf("localTakeoverSource = (%q, true), want (\"\", false) when source owner is self", src)
	}
	if err := e.partialReadGuard(1, false, "test"); err != nil {
		t.Fatalf("partialReadGuard with self source owner = %v, want nil", err)
	}
}

// TestR5PeerSourceOwnerStillGuarded SourceOwner 为对端时严格拒绝语义零回归。
func TestR5PeerSourceOwnerStillGuarded(t *testing.T) {
	e := newR5Executor(t, "node-b")
	src, ok := e.localTakeoverSource(1)
	if !ok || src != "node-b" {
		t.Fatalf("localTakeoverSource = (%q, %v), want (node-b, true)", src, ok)
	}
	asPartialReadError(t, e.partialReadGuard(1, false, "test"))
}

// TestR5ClearSelfSourceOwner 路由自愈只清自持错记标记，对端接管标记必须保留。
func TestR5ClearSelfSourceOwner(t *testing.T) {
	e := newR5Executor(t, "node-a")
	rg2 := regionOf(2, "node-a", 2)
	rg2.TableID = 2
	rg2.SourceOwner = "node-b"
	rg3 := regionOf(3, "node-a", 2)
	rg3.TableID = 3
	rg1, ok := e.router.FindRegion(1)
	if !ok {
		t.Fatalf("precondition: region 1 missing")
	}
	e.router.SetRegions(1, []sharding.RegionInfo{rg1, rg2, rg3})

	if n := e.clearSelfSourceOwner(); n != 1 {
		t.Fatalf("clearSelfSourceOwner = %d, want 1", n)
	}
	if rg, ok := e.router.FindRegion(1); !ok || rg.SourceOwner != "" {
		t.Fatalf("region 1 source owner = %q, want cleared", rg.SourceOwner)
	}
	if rg, ok := e.router.FindRegion(2); !ok || rg.SourceOwner != "node-b" {
		t.Fatalf("region 2 source owner = %q, want node-b kept", rg.SourceOwner)
	}
	if rg, ok := e.router.FindRegion(3); !ok || rg.SourceOwner != "" {
		t.Fatalf("region 3 source owner = %q, want untouched empty", rg.SourceOwner)
	}
	if n := e.clearSelfSourceOwner(); n != 0 {
		t.Fatalf("clearSelfSourceOwner second call = %d, want 0 (idempotent)", n)
	}
}
