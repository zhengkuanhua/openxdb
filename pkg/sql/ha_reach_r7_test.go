package sql

// v2.6.0 R7-3：owner 可达性前置快判的用例覆盖。
//
//   - TestR7ProbeTCPAddr：探活本身对"监听中/未监听"端口的判定；
//   - TestR7WriteFastFailOnUnreachableOwner：owner 不可达时写路径立即报
//     region owner unreachable（毫秒级，不再逐键等协议层 dial 超时）；
//   - TestR7ReadPartialFallsBackToLocal：allow_partial_read=on 时读路径落到本地副本；
//   - TestR7ReachCacheShortCircuit：探活结果按节点缓存，缓存命中不再探测；
//   - TestR7LocalOwnerSkipsProbe：本机 owner 不参与探活，正常返回自身。

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

// newR73Executor 构造一个 rid=20 归属 node-c 的执行器，并抑制后台重指派
// （kickAsyncFailover 限频表预置当前时间），保证断言不被异步 failover 干扰。
func newR73Executor(t *testing.T, reachable bool) *Executor {
	t.Helper()
	e := newR1Executor(t, true, false)
	rg := regionOf(20, "node-c", 5)
	rg.TableID = 20
	e.router.SetRegions(1, []sharding.RegionInfo{rg})
	e.reachMu.Lock()
	e.reachCache = map[string]reachEntry{"node-c": {ok: reachable, at: time.Now()}}
	e.reachKick = map[string]time.Time{"node-c": time.Now()}
	e.reachMu.Unlock()
	return e
}

// TestR7ProbeTCPAddr 探活对未监听端口判不通、对监听中端口判通。
func TestR7ProbeTCPAddr(t *testing.T) {
	if probeTCPAddr("127.0.0.1:1", 200*time.Millisecond) {
		t.Fatal("closed port must not be reachable")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	if !probeTCPAddr(ln.Addr().String(), 200*time.Millisecond) {
		t.Fatalf("listening port %s must be reachable", ln.Addr().String())
	}
}

// TestR7WriteFastFailOnUnreachableOwner owner 不可达时成功路径立刻失败，
// 且耗时远小于协议层 dialTimeout（3s）累积出的 20s 量级。
func TestR7WriteFastFailOnUnreachableOwner(t *testing.T) {
	e := newR73Executor(t, false)
	start := time.Now()
	node, err := e.resolveOwnerForRead(20, false)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("want error for unreachable owner, got node=%q", node)
	}
	if !strings.Contains(err.Error(), "region owner unreachable") {
		t.Fatalf("error = %v, want region owner unreachable", err)
	}
	if !strings.Contains(err.Error(), "node-c") {
		t.Fatalf("error must name the owner node, got %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("fast-fail took %v, want <= 500ms", elapsed)
	}
}

// TestR7ReadPartialFallsBackToLocal allow_partial_read=on 时读路径不报错，
// 落到本地副本（resolved = selfID）。
func TestR7ReadPartialFallsBackToLocal(t *testing.T) {
	e := newR73Executor(t, false)
	node, err := e.resolveOwnerForRead(20, true)
	if err != nil {
		t.Fatalf("allowPartial read must not error, got %v", err)
	}
	if node != e.selfID {
		t.Fatalf("resolved = %q, want self %q", node, e.selfID)
	}
}

// TestR7ReachCacheShortCircuit 缓存未过期时直接复用结论，不再发起探测。
func TestR7ReachCacheShortCircuit(t *testing.T) {
	e := newR73Executor(t, true)
	if !e.ownerReachableQuick("node-c") {
		t.Fatal("cached reachable must stay reachable")
	}
	start := time.Now()
	for i := 0; i < 200; i++ {
		if !e.ownerReachableQuick("node-c") {
			t.Fatal("cached reachable flipped")
		}
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("200 cached probes took %v, want <= 100ms", elapsed)
	}
	node, err := e.resolveOwnerForRead(20, false)
	if err != nil || node != "node-c" {
		t.Fatalf("resolve = (%q,%v), want node-c,nil", node, err)
	}
}

// TestR7LocalOwnerSkipsProbe 本机 owner 与空 owner 不参与探活。
func TestR7LocalOwnerSkipsProbe(t *testing.T) {
	e := new73ExecutorSelfOwned(t)
	if !e.ownerReachableQuick(e.selfID) {
		t.Fatal("self owner must be treated as reachable")
	}
	if !e.ownerReachableQuick("") {
		t.Fatal("empty owner must be treated as reachable")
	}
	node, err := e.resolveOwnerForRead(21, false)
	if err != nil {
		t.Fatalf("self-owned resolve errored: %v", err)
	}
	if node != e.selfID {
		t.Fatalf("resolved = %q, want self %q", node, e.selfID)
	}
}

// new73ExecutorSelfOwned 构造 rid=21 归属本机的执行器。
func new73ExecutorSelfOwned(t *testing.T) *Executor {
	t.Helper()
	e := newR1Executor(t, true, false)
	rg := regionOf(21, e.selfID, 7)
	rg.TableID = 21
	e.router.SetRegions(1, []sharding.RegionInfo{rg})
	return e
}
