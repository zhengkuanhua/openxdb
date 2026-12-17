package sql

import (
	"testing"
	"time"
)

// v2.6.0 A-6（承接 A-5）：归属视图自愈必须**不依赖 balanceMu** 执行。
//
// 现场证据链条（20261217 真机）：
//  1. A-5 之前的缺陷：202 的均衡轮因数据面异常（大量 `region ... has no live copy`、
//     本地 region 计数为 0）在 candidates/local 判据处静默 return，`maybeHealRouteView`
//     排在那些 return 之后 → 自愈一次都没跑（202 现场 `route view heal` 计数为 0），
//     表现为 202 与 201/203 的 20 条 owner 视图分歧 60s 不收敛；
//  2. A-5 的补丁把自愈挪到均衡轮入口，但自愈内部是跨节点 RPC，仍挂在 balanceMu 上；
//     对端 accept 之后不回包时 `readFrame` 无 deadline → 永久阻塞 → balanceMu 被长期
//     独占 → 三机 SQL 全部排队挂死（15:07-15:35，只有重启进程才恢复）；
//  3. A-6 的定论：自愈必须由独立循环（routeViewHealLoop）驱动，任何 SQL/均衡路径都
//     不得为它阻塞。
//
// 本用例断言 A-6 的边界：
//   - 均衡轮（尤其是早退路径）不再顺带做自愈，因此不会因此长期占锁；
//   - 自愈入口本身可以在"不持 balanceMu"的前提下被调用并推进节流戳。
func TestRouteViewHealA6DecoupledFromBalanceLock(t *testing.T) {
	_, ex := v209Env(t, "node-a")
	ex.setAutoBalance(true, time.Second)
	defer ex.setAutoBalance(false, 0)

	if !ex.routeViewHealAt.IsZero() {
		t.Fatalf("precondition: routeViewHealAt should be zero, got %v", ex.routeViewHealAt)
	}
	if _, err := ex.balanceRun(false); err != nil {
		t.Fatalf("balanceRun: %v", err)
	}
	// A-6：均衡轮内不再调用自愈（无对端时它只会白跑一轮 RPC），节流戳不应被推进。
	if !ex.routeViewHealAt.IsZero() {
		t.Fatal("balanceRun must not run route view heal inline (A-6: heal is driven by routeViewHealLoop)")
	}

	// 自愈入口必须能在锁外被调用：先确认 balanceMu 当前可获取（没有遗留持锁），
	// 再调用 maybeHealRouteView 断言节流戳推进。
	locked := make(chan struct{})
	go func() {
		ex.balanceMu.Lock()
		ex.balanceMu.Unlock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-time.After(2 * time.Second):
		t.Fatal("balanceMu is still held; route view heal must not pin it")
	}

	ex.maybeHealRouteView("test-tick")
	if ex.routeViewHealAt.IsZero() {
		t.Fatal("maybeHealRouteView did not advance throttle stamp when called outside balanceMu")
	}
}

// 自动均衡关闭时视图自愈同样不得执行（保持既有开关语义：SET auto_balance=off 后
// 不再跨节点拉取视图）。
func TestRouteViewHealA5SkippedWhenAutoBalanceOff(t *testing.T) {
	_, ex := v209Env(t, "node-a")
	ex.setAutoBalance(false, 0)

	ex.maybeHealRouteView("test-tick")
	if !ex.routeViewHealAt.IsZero() {
		t.Fatal("route view heal should be skipped when auto balance is disabled")
	}
}
