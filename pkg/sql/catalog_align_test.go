package sql

// v2.1.1 D1-R 周期性 catalog 全局对齐验收用例。
//
// 缺陷背景（v2.1.0 D1 修复的残留缺口，已登记 KNOWN_LIMITATIONS）：
// D1 让库目录走 DDL 广播并在 HandleNodeUp 时追赶补齐，但 HandleNodeUp 只在心跳
// 判定 DOWN→UP 首次转换时触发。节点**短重启**（停机时长小于心跳超时）不产生
// DOWN 事件，其余节点不会为它追赶——该节点上历史库目录长期缺失，直到下次真正
// 的 DOWN→UP 或人工介入。
//
// 覆盖点：
//  1. TestD1RAlignIntervalFromEnv：环境变量口径（未设/非法回落默认、0 关闭、
//     非法负数回落默认）；
//  2. TestD1RAlignOnceBackfillsShortRestartPeer：一次对齐即把"短重启后缺失的
//     历史库"补齐（不经过任何 UP 事件），并顺带验证幂等与零 pending 泄漏；
//  3. TestD1RAlignLoopWithoutNodeUpEvent：后台循环在无 UP 事件前提下自动补齐，
//     且 StopCatalogAlign 后循环真的停下（runs 不再增长）；
//  4. TestD1RAlignSingleNodeNoop：单机零触发零 pending；
//  5. TestD1RAlignDisabledByZeroInterval：interval<=0 不启动。

import (
	"testing"
	"time"
)

// d1rWaitFor 轮询等待条件成立，超时返回 false（不 Fatal，便于用例自行给出上下文）。
func d1rWaitFor(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// TestD1RAlignIntervalFromEnv 覆盖间隔来源的环境变量口径。
func TestD1RAlignIntervalFromEnv(t *testing.T) {
	cases := []struct {
		raw  string
		want time.Duration
	}{
		{"", DefaultCatalogAlignInterval},
		{"0", 0},
		{"15", 15 * time.Second},
		{"abc", DefaultCatalogAlignInterval},
		{"-5", DefaultCatalogAlignInterval},
	}
	for _, c := range cases {
		t.Setenv(CatalogAlignIntervalEnv, c.raw)
		if got := CatalogAlignIntervalFromEnv(); got != c.want {
			t.Fatalf("CatalogAlignIntervalFromEnv(%q): want %v, got %v", c.raw, c.want, got)
		}
	}
}

// TestD1RAlignOnceBackfillsShortRestartPeer 短重启语义：对端在库存在时缺席、
// 回来时未产生任何 UP 事件（本用例根本不装配 SetOnUp 回调），仅靠一轮周期对齐
// 就把历史库补齐。
func TestD1RAlignOnceBackfillsShortRestartPeer(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")

	// A 建库时无远端节点：广播零触发，等价于"这些库的创建发生在 B 短重启间隙"。
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r_legacy")
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r_legacy2")
	if n := d1PendingCount(t, a.st); n != 0 {
		t.Fatalf("pending ddl: want 0 without remote peers, got %d", n)
	}

	// B 上线注册到 A（B 侧未注册 A，模拟"B 刚回来、谁也没观察到它离线"）。
	peer := d1Join(t, a, b)
	if d1HasDatabase(t, b.e, "d1r_legacy") {
		t.Fatalf("B 在无 UP 事件时不应自行看到 d1r_legacy（用例前提被破坏）")
	}

	nodes, pushes, err := a.e.AlignCatalogOnce()
	if err != nil {
		t.Fatalf("AlignCatalogOnce: %v", err)
	}
	if nodes != 1 || pushes != 2 {
		t.Fatalf("AlignCatalogOnce: want nodes=1 pushes=2, got nodes=%d pushes=%d", nodes, pushes)
	}
	for _, want := range []string{"d1r_legacy", "d1r_legacy2"} {
		if !d1HasDatabase(t, b.e, want) {
			t.Fatalf("B SHOW DATABASES: want %s after align, got %v", want, d1Databases(t, b.e))
		}
	}
	// 补齐后的库在 B 上可直接使用（不只是目录可见）。
	sessB := b.e.NewSession()
	d1Exec(t, b.e, sessB, "USE d1r_legacy")
	d1Exec(t, b.e, sessB, "CREATE TABLE t1 (id INT, PRIMARY KEY (id))")
	d1Exec(t, b.e, sessB, "INSERT INTO t1 (id) VALUES (1)")

	// 幂等：再对齐一轮不产生重复库、不产生 pending 残留。
	if _, _, err := a.e.AlignCatalogOnce(); err != nil {
		t.Fatalf("AlignCatalogOnce (2nd): %v", err)
	}
	if got := d1Databases(t, b.e); len(got) != 3 { // default + 两个库
		t.Fatalf("B SHOW DATABASES after 2nd align: want 3 entries, got %v", got)
	}
	if n := d1PendingCount(t, a.st); n != 0 {
		t.Fatalf("pending ddl after successful align: want 0, got %d", n)
	}
	if peer != b.id {
		t.Fatalf("join peer: want %q, got %q", b.id, peer)
	}
}

// TestD1RAlignLoopWithoutNodeUpEvent 后台循环自助补齐，并验证 Stop 真停。
func TestD1RAlignLoopWithoutNodeUpEvent(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")

	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r_loop")
	_ = d1Join(t, a, b)
	if d1HasDatabase(t, b.e, "d1r_loop") {
		t.Fatalf("B 在无 UP 事件时不应自行看到 d1r_loop（用例前提被破坏）")
	}

	const iv = 60 * time.Millisecond
	if got := a.e.StartCatalogAlign(iv); got != iv {
		t.Fatalf("StartCatalogAlign: want %v, got %v", iv, got)
	}
	t.Cleanup(func() { a.e.StopCatalogAlign() })
	// 重复调用幂等：保留首个间隔。
	if got := a.e.StartCatalogAlign(5 * time.Second); got != iv {
		t.Fatalf("StartCatalogAlign (2nd): want existing %v, got %v", iv, got)
	}

	// B 补齐与 runs 递增不在同一时刻：补齐可能由入向拉取先完成，而首帧 tick 尚未
	// 把 runs 计上去。两者合并成一个等待条件，避免"补齐已可见但 runs 还是 0"的窗口。
	if !d1rWaitFor(5*time.Second, func() bool {
		return d1HasDatabase(t, b.e, "d1r_loop") && a.e.CatalogAlignRuns() >= 1
	}) {
		t.Fatalf("B 未在周期对齐内补齐 d1r_loop 或 runs 未增长：db=%v runs=%d",
			d1Databases(t, b.e), a.e.CatalogAlignRuns())
	}
	if runs := a.e.CatalogAlignRuns(); runs < 1 {
		t.Fatalf("CatalogAlignRuns: want >=1, got %d", runs)
	}
	if nodes, pushes, err := a.e.CatalogAlignLast(); err != nil || nodes != 1 || pushes < 1 {
		t.Fatalf("CatalogAlignLast: want nodes=1 pushes>=1 err=nil, got nodes=%d pushes=%d err=%v", nodes, pushes, err)
	}

	// Stop 后循环必须真的停下：快照 runs 后等待数个间隔，runs 不得增长。
	a.e.StopCatalogAlign()
	base := a.e.CatalogAlignRuns()
	time.Sleep(4 * iv)
	if got := a.e.CatalogAlignRuns(); got != base {
		t.Fatalf("CatalogAlignRuns after Stop: want %d (frozen), got %d", base, got)
	}
	// Stop 幂等，且停止后可重新启动。
	a.e.StopCatalogAlign()
	if got := a.e.StartCatalogAlign(iv); got != iv {
		t.Fatalf("restart StartCatalogAlign: want %v, got %v", iv, got)
	}
	a.e.StopCatalogAlign()
}

// TestD1RAlignSingleNodeNoop 单机（未装配集群）零触发零 pending。
func TestD1RAlignSingleNodeNoop(t *testing.T) {
	a := newD1Node(t, "node-solo")
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r_solo")

	if nodes, pushes, err := a.e.AlignCatalogOnce(); err != nil || nodes != 0 || pushes != 0 {
		t.Fatalf("AlignCatalogOnce (single node): want 0/0/nil, got %d/%d/%v", nodes, pushes, err)
	}
	if n := d1PendingCount(t, a.st); n != 0 {
		t.Fatalf("pending ddl (single node): want 0, got %d", n)
	}
	a.e.StartCatalogAlign(30 * time.Millisecond)
	time.Sleep(120 * time.Millisecond)
	a.e.StopCatalogAlign()
	if n := d1PendingCount(t, a.st); n != 0 {
		t.Fatalf("pending ddl (single node, loop): want 0, got %d", n)
	}
}

// TestD1RAlignDisabledByZeroInterval interval<=0 不启动后台循环。
func TestD1RAlignDisabledByZeroInterval(t *testing.T) {
	a := newD1Node(t, "node-off")
	b := newD1Node(t, "node-b")
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r_off")
	_ = d1Join(t, a, b)

	if got := a.e.StartCatalogAlign(0); got != 0 {
		t.Fatalf("StartCatalogAlign(0): want 0 (disabled), got %v", got)
	}
	time.Sleep(150 * time.Millisecond)
	if runs := a.e.CatalogAlignRuns(); runs != 0 {
		t.Fatalf("CatalogAlignRuns when disabled: want 0, got %d", runs)
	}
	if d1HasDatabase(t, b.e, "d1r_off") {
		t.Fatalf("关闭周期对齐时 B 不应看到 d1r_off（无 UP 事件，也无 tick）")
	}
	a.e.StopCatalogAlign() // 未启动时为空操作，不得阻塞
}
