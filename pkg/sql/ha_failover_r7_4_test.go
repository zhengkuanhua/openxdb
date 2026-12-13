package sql

// v2.6.0 R7-4：failover 慢放大点修复的用例覆盖。
//
//   - TestR7FailoverCandidateFastSkip：候选目标探活不通时 300ms 内返回
//     isNodeUnreachable，不再走 holdsRegion 的协议层 dialTimeout(3s)；
//   - TestR7FailoverSkippedSourceNotScanned：失联节点被判定为不可达对端
//     （数据源扫描据此跳过，避免逐 region 各付一次 3s）；
//   - TestR7FailoverBroadcastDegraded：归属已本地落定时，进度广播遇到失联
//     对端不进错误路径（原实现会把它判成候选失败，触发逐候选 3s 重试）；
//   - TestR7AuthoritativeBroadcastSkipsUnreachable：全量权威广播跳过
//     "已失联但尚未判 DOWN"的对端，只登记待补推。

import (
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

// allowAllReach 让 executor 视所有对端为可达：用于那些要覆盖 holds 校验 /
// 错误传播等既有语义、并不打算测可达性快判的用例。
func allowAllReach(e *Executor) {
	e.SetReachProbe(func(string, time.Duration) error { return nil })
}

// newR74Executor 构造 node-a 执行器；桩中 node-b(127.0.0.1:1) 与
// node-c(127.0.0.1:2) 均无监听，探活必然失败（复现隔离节点尚未判 DOWN 的窗口）。
func newR74Executor(t *testing.T) *Executor {
	t.Helper()
	e := newR1Executor(t, true, false)
	rg := regionOf(20, e.selfID, 5)
	rg.TableID = 20
	e.router.SetRegions(1, []sharding.RegionInfo{rg})
	// 抑制后台补推 goroutine 干扰断言（限频窗口预置为当前时刻）。
	e.viewRepairMu.Lock()
	e.viewRepairAt = time.Now()
	e.viewRepairMu.Unlock()
	return e
}

// TestR7FailoverCandidateFastSkip 候选目标探活不通 → 立即判定不可达。
func TestR7FailoverCandidateFastSkip(t *testing.T) {
	e := newR74Executor(t)
	rg := regionOf(20, "node-x", 5)
	rg.TableID = 20

	start := time.Now()
	err := e.tryFailoverTargetP1(rg, "node-x", "node-c", 100)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("unreachable candidate must not be accepted")
	}
	if !isNodeUnreachable(err) {
		t.Fatalf("error = %v, want node-unreachable class (上层据此跳过候选)", err)
	}
	if elapsed > time.Second {
		t.Fatalf("fast-skip took %v, want <= 1s (不再等 dialTimeout 3s)", elapsed)
	}
}

// TestR7FailoverSkippedSourceNotScanned 失联对端被识别为不可达，数据源扫描
// 循环据此跳过它（原实现在每个 region 上各等一次 3s）。
func TestR7FailoverSkippedSourceNotScanned(t *testing.T) {
	e := newR74Executor(t)
	peers := e.unreachableRemotePeers()
	if len(peers) != 2 {
		t.Fatalf("unreachable peers = %v, want node-b and node-c", peers)
	}
	seen := map[string]bool{}
	for _, p := range peers {
		seen[p] = true
	}
	if !seen["node-b"] || !seen["node-c"] {
		t.Fatalf("unreachable peers = %v, want node-b and node-c", peers)
	}
	// 本机永远可达，不受探活影响。
	if !e.reachableCached(e.selfID) {
		t.Fatal("self must always be reachable")
	}
}

// TestR7FailoverBroadcastDegraded 进度广播遇失联对端降级：返回 nil（不判候选失败），
// 对端登记待补推，且不阻塞在 dial 上。
func TestR7FailoverBroadcastDegraded(t *testing.T) {
	e := newR74Executor(t)
	rg := regionOf(20, e.selfID, 5)
	rg.TableID = 20

	start := time.Now()
	err := e.broadcastRouteViewEpochDegraded([]sharding.RegionInfo{rg}, nil, 100, "test-r74")
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("degraded broadcast must not fail the takeover, got %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("degraded broadcast took %v, want <= 1s (不得等失联对端 dial)", elapsed)
	}
	e.routeViewMu.Lock()
	pending := len(e.routeViewPending)
	_, hasB := e.routeViewPending["node-b"]
	_, hasC := e.routeViewPending["node-c"]
	e.routeViewMu.Unlock()
	if pending < 2 || !hasB || !hasC {
		t.Fatalf("pending route view = %d (node-b=%v node-c=%v), want both peers registered", pending, hasB, hasC)
	}
}

// TestR7AuthoritativeBroadcastSkipsUnreachable 全量权威广播跳过失联对端。
func TestR7AuthoritativeBroadcastSkipsUnreachable(t *testing.T) {
	e := newR74Executor(t)

	start := time.Now()
	pushed, err := e.broadcastAuthoritativeRouteView("test-r74-authoritative")
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("authoritative broadcast errored on unreachable peers: %v", err)
	}
	if pushed != 0 {
		t.Fatalf("pushed = %d, want 0 (both peers unreachable)", pushed)
	}
	if elapsed > time.Second {
		t.Fatalf("authoritative broadcast took %v, want <= 1s", elapsed)
	}
	e.routeViewMu.Lock()
	_, hasB := e.routeViewPending["node-b"]
	_, hasC := e.routeViewPending["node-c"]
	e.routeViewMu.Unlock()
	if !hasB || !hasC {
		t.Fatalf("pending = (node-b=%v node-c=%v), want both registered", hasB, hasC)
	}
}
