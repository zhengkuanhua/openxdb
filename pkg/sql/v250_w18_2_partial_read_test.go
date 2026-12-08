package sql

import (
	"errors"
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v2.5.0 W18-2：集群模式部分读由"静默近似返回"改为显式报错语义。
//
// 回归目标（对应真机复验 SELECT COUNT(*) 54 → 14 且无报错）：
//   - 路由归属已落到本机、但本机是 failover 降级接管者（SourceOwner 非空）时，
//     读路径不再把本地副本当作完整数据；
//   - 严格模式（allow_partial_read=off，默认）返回 PARTIAL_READ 显式错误；
//   - allow_partial_read=on 保留旧行为（仅 WARN），存量可过渡；
//   - 单机 / 本地自持有 / 远端归属三类场景不得误报。

// newW182Executor 构造"本机 node-a 是 region 1 的 failover 降级接管者"的执行器：
// 路由归属已改写为 node-a，SourceOwner=node-b（原主，已 down）。
func newW182Executor(t *testing.T) *Executor {
	t.Helper()
	e := newP1Executor(&fakeEpochSrc{known: 2},
		&fakeQuorum{err: errors.New("sql: test quorum not met")},
		&fakeCfg{epoch: true, quorum: true}, "node-a")
	e.mgr.RegisterPeer("node-b", "127.0.0.1:1")
	e.mgr.MarkDown("node-b")
	rg := regionOf(1, "node-a", 2)
	rg.TableID = 1
	rg.SourceOwner = "node-b"
	e.router.SetRegions(1, []sharding.RegionInfo{rg})
	return e
}

func asPartialReadError(t *testing.T, err error) *SQLError {
	t.Helper()
	if err == nil {
		t.Fatalf("want PARTIAL_READ error, got nil")
	}
	var se *SQLError
	if !errors.As(err, &se) {
		t.Fatalf("want *SQLError, got %T: %v", err, err)
	}
	if se.Code != ErrCodePartialRead {
		t.Fatalf("code = %q, want %q (msg=%s)", se.Code, ErrCodePartialRead, se.Msg)
	}
	return se
}

// TestW182TakeoverLocalRegionStrictErrors 严格模式：本机降级接管 region 的点查/扫描
// 闸门必须显式报错，文案需可运维定位（region 号 + 接管来源节点 + 开关提示）。
func TestW182TakeoverLocalRegionStrictErrors(t *testing.T) {
	e := newW182Executor(t)
	if !e.regionLocal(1) {
		t.Fatalf("precondition: region 1 should be local after failover")
	}
	src, ok := e.localTakeoverSource(1)
	if !ok || src != "node-b" {
		t.Fatalf("localTakeoverSource = (%q, %v), want (node-b, true)", src, ok)
	}
	se := asPartialReadError(t, e.partialReadGuard(1, false, "test"))
	for _, want := range []string{"region 1", "node-b", "allow_partial_read=on"} {
		if !strings.Contains(se.Msg, want) {
			t.Fatalf("msg %q missing %q", se.Msg, want)
		}
	}
}

// TestW182TakeoverAllowPartialKeepsLegacy allow_partial_read=on 时保留旧行为：
// 不报错、继续服务本地接管副本（可能不完整），仅打 WARN。
func TestW182TakeoverAllowPartialKeepsLegacy(t *testing.T) {
	e := newW182Executor(t)
	if err := e.partialReadGuard(1, true, "test"); err != nil {
		t.Fatalf("allow_partial_read=on should keep legacy behavior, got %v", err)
	}
	// 开关置位后 resolveReadOwner 也不得报错（走 WARN 分支）。
	e.SetAllowPartialRead(true)
	if _, err := e.resolveReadOwner(1); err != nil {
		t.Fatalf("resolveReadOwner with allow_partial_read=on = %v, want nil", err)
	}
}

// TestW182RouteViewHealSourceNotGuarded 路由视图自愈同样写 SourceOwner，但那是
// "归属改写来源"标记而非 failover 降级镜像，不得误判为部分读（回归真实用例：
// auto balance 收敛用例在迁移前读 COUNT(*) 被误拦）。
func TestW182RouteViewHealSourceNotGuarded(t *testing.T) {
	e := newW182Executor(t)
	rg := regionOf(1, "node-a", 2)
	rg.TableID = 1
	rg.SourceOwner = routeViewHealSource
	e.router.SetRegions(1, []sharding.RegionInfo{rg})
	if _, ok := e.localTakeoverSource(1); ok {
		t.Fatalf("route-view-heal source must not be treated as failover takeover")
	}
	if err := e.partialReadGuard(1, false, "test"); err != nil {
		t.Fatalf("route-view-heal source guard = %v, want nil", err)
	}
	if _, err := e.resolveReadOwner(1); err != nil {
		t.Fatalf("resolveReadOwner with route-view-heal source = %v, want nil", err)
	}
}

// TestW182HealthyLocalRegionNoError 本机自持有（SourceOwner 为空）不得误报。
func TestW182HealthyLocalRegionNoError(t *testing.T) {
	e := newW182Executor(t)
	e.router.SetRegions(1, []sharding.RegionInfo{regionOf(1, "node-a", 2)})
	if _, ok := e.localTakeoverSource(1); ok {
		t.Fatalf("healthy local region must not be treated as takeover")
	}
	if err := e.partialReadGuard(1, false, "test"); err != nil {
		t.Fatalf("healthy local region = %v, want nil", err)
	}
	if node, err := e.resolveReadOwner(1); err != nil || node != "node-a" {
		t.Fatalf("resolveReadOwner = (%q, %v), want (node-a, nil)", node, err)
	}
}

// TestW182RemoteOwnedRegionNotGuarded 归属远端的 region 不归本闸门管（由
// resolveOwnerForRead 的远端不可达分支负责），不得双重报错。
func TestW182RemoteOwnedRegionNotGuarded(t *testing.T) {
	e := newW182Executor(t)
	rg := regionOf(1, "node-b", 2)
	rg.SourceOwner = "node-c"
	e.router.SetRegions(1, []sharding.RegionInfo{rg})
	if e.regionLocal(1) {
		t.Fatalf("precondition: region 1 should be remote-owned")
	}
	if _, ok := e.localTakeoverSource(1); ok {
		t.Fatalf("remote-owned region must not hit the local takeover gate")
	}
}

// TestW182StandaloneNoGuard 单机（无集群 manager）不得误报。
func TestW182StandaloneNoGuard(t *testing.T) {
	e := newW182Executor(t)
	e.mgr = nil
	if _, ok := e.localTakeoverSource(1); ok {
		t.Fatalf("standalone must not hit the local takeover gate")
	}
	if e.countFastPathNeedsFallback(&TableMeta{ID: 1}) {
		t.Fatalf("standalone must not fall back the count fast path")
	}
}

// TestW182ResolveReadOwnerTakeoverErrors 核心回归：failover 已落盘为"归属本机"后，
// 旧实现因 origin == selfID 直接放行（静默少算）；现在必须显式报错。
func TestW182ResolveReadOwnerTakeoverErrors(t *testing.T) {
	e := newW182Executor(t)
	node, err := e.resolveReadOwner(1)
	asPartialReadError(t, err)
	if node != "" {
		t.Fatalf("node = %q, want empty on error", node)
	}

	// 对照：同一执行器上把接管来源清空（模拟回迁完成）后恢复可用。
	e.router.SetRegions(1, []sharding.RegionInfo{regionOf(1, "node-a", 3)})
	if node, err := e.resolveReadOwner(1); err != nil || node != "node-a" {
		t.Fatalf("after rejoin = (%q, %v), want (node-a, nil)", node, err)
	}
}

// TestW182ScanMergedClusterErrorsOnTakeover 逐区间扫描路径（COUNT/GROUP BY 慢路径）
// 必须把降级接管 region 报出来，而不是只扫本地副本。
func TestW182ScanMergedClusterErrorsOnTakeover(t *testing.T) {
	e := newW182Executor(t)
	e.SetRemoteRangeAgg(false)
	if !e.clusterEnabled() {
		t.Fatalf("precondition: cluster should be enabled")
	}
	ranges := []storage.KeyRange{{
		Start: sharding.EncodeRegionKey(1, nil),
		End:   sharding.EncodeRegionKey(2, nil),
	}}
	_, err := e.scanMergedCluster(e.NewSession(), &p1TxnT{}, ranges)
	asPartialReadError(t, err)

	// allow_partial_read=on：保留旧行为，本地副本照常返回。
	e.SetAllowPartialRead(true)
	if _, err := e.scanMergedCluster(e.NewSession(), &p1TxnT{}, ranges); err != nil {
		t.Fatalf("allow_partial_read=on scan = %v, want nil", err)
	}
}

// TestW182ScanMergedClusterAggErrorsOnTakeover 远端区间聚合路径（RemoteRangeAgg 开启）
// 同口径，不得因分组策略不同而静默放过。
func TestW182ScanMergedClusterAggErrorsOnTakeover(t *testing.T) {
	e := newW182Executor(t)
	e.SetRemoteRangeAgg(true)
	ranges := []storage.KeyRange{{
		Start: sharding.EncodeRegionKey(1, nil),
		End:   sharding.EncodeRegionKey(2, nil),
	}}
	_, err := e.scanMergedCluster(e.NewSession(), &p1TxnT{}, ranges)
	asPartialReadError(t, err)
}

// TestW182CountFastPathFallsBackOnTakeover COUNT(*) 快速路径准入门槛：本机降级接管
// 时必须回退慢路径（否则 CountRange 只数本地持有部分，就是 54 → 14 的成因）。
func TestW182CountFastPathFallsBackOnTakeover(t *testing.T) {
	e := newW182Executor(t)
	meta := &TableMeta{ID: 1}
	if !e.countFastPathNeedsFallback(meta) {
		t.Fatalf("takeover region must force count fast path fallback")
	}
	// 回迁完成后不再回退，快速路径恢复（性能不回退）。
	rgA := regionOf(1, "node-a", 3)
	rgA.TableID = 1
	e.router.SetRegions(1, []sharding.RegionInfo{rgA})
	if e.countFastPathNeedsFallback(meta) {
		t.Fatalf("healthy local region must not force fallback")
	}
	// 远端归属 region 仍然回退（原有 G1 行为保持不变）。
	rgB := regionOf(1, "node-b", 4)
	rgB.TableID = 1
	e.router.SetRegions(1, []sharding.RegionInfo{rgB})
	if !e.countFastPathNeedsFallback(meta) {
		t.Fatalf("remote-owned region must force fallback")
	}
}
