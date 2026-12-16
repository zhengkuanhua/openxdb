package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.6.0 R7-5
// notheld 退避与日志收敛的用例覆盖。
//
//   - TestR75NotholdBackoffOffByDefault：开关默认关闭时零回归（恒不跳过、恒打日志）；
//   - TestR75NotholdBackoffSuppressesRepeat：未持有后退避期内跳过重复尝试；
//   - TestR75NotholdBackoffExpires：退避到期后重新允许尝试（不永久压死候选）；
//   - TestR75NotholdLogAggregates：明细日志按 60s 汇总，抑制量可观测；
//   - TestR75NotholdClearRegionAndTarget：region 接管 / 节点回 UP 时清理退出退避；
//   - TestR75NotholdBackoffDelay：退避序列 1s→2s→4s→8s 封顶；
//   - TestR75NotholdConfigSpec：ha_failover_nothold_backoff 可 SET，非法值被拒。

import (
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// withFakeNotholdClock 替换退避计时源，返回"时间推进"函数。
func withFakeNotholdClock(t *testing.T) func(time.Duration) {
	t.Helper()
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	old := notholdNow
	notholdNow = func() time.Time { return now }
	t.Cleanup(func() { notholdNow = old })
	return func(d time.Duration) { now = now.Add(d) }
}

// TestR75NotholdBackoffOffByDefault 默认关闭：不跳过候选、每次都允许打日志，
// 且不保留任何退避状态（零内存、零行为变化）。
func TestR75NotholdBackoffOffByDefault(t *testing.T) {
	advance := withFakeNotholdClock(t)
	e := &Executor{}
	rid := storage.ID(20)
	if e.FailoverNotholdBackoffEnabled() {
		t.Fatal("backoff must default to off")
	}
	for i := 0; i < 3; i++ {
		if e.notholdSkip(rid, "node-c") {
			t.Fatalf("round %d: off switch must never skip candidate", i)
		}
		logNow, sup := e.notholdRecord(rid, "node-c")
		if !logNow || sup != 0 {
			t.Fatalf("round %d: off switch must log every skip (logNow=%v suppressed=%d)", i, logNow, sup)
		}
		advance(time.Millisecond)
	}
	if n := e.NotholdBackoffSize(); n != 0 {
		t.Fatalf("off switch must not keep entries, got %d", n)
	}
}

// TestR75NotholdBackoffSuppressesRepeat 开启后：首次未持有 → 打日志并进入退避；
// 退避期内的重复尝试被跳过、日志被抑制，但计数可观测。
func TestR75NotholdBackoffSuppressesRepeat(t *testing.T) {
	advance := withFakeNotholdClock(t)
	e := &Executor{}
	e.SetFailoverNotholdBackoff(true)
	rid := storage.ID(20)

	if logNow, _ := e.notholdRecord(rid, "node-c"); !logNow {
		t.Fatal("first notheld must log")
	}
	if !e.notholdSkip(rid, "node-c") {
		t.Fatal("candidate must be skipped right after first notheld")
	}
	for i := 0; i < 4; i++ {
		advance(100 * time.Millisecond)
		logNow, _ := e.notholdRecord(rid, "node-c")
		if logNow {
			t.Fatalf("round %d: repeated notheld within backoff window must not log", i)
		}
	}
	if got := e.NotholdSuppressedCount(); got != 4 {
		t.Fatalf("suppressed count = %d, want 4", got)
	}
	// 其他候选不受影响：退避键为 (region, 候选)，不是 region 级全封。
	if e.notholdSkip(rid, "node-a") {
		t.Fatal("untouched candidate must not be skipped")
	}
}

// TestR75NotholdBackoffExpires 退避到期后必须重新允许尝试，避免把"刚恢复的
// 候选"永久压死（RTO 红线）。
func TestR75NotholdBackoffExpires(t *testing.T) {
	advance := withFakeNotholdClock(t)
	e := &Executor{}
	e.SetFailoverNotholdBackoff(true)
	rid := storage.ID(20)

	e.notholdRecord(rid, "node-c") // attempts=1 → 退避 1s
	advance(500 * time.Millisecond)
	if !e.notholdSkip(rid, "node-c") {
		t.Fatal("within 1s backoff must still skip")
	}
	advance(600 * time.Millisecond)
	if e.notholdSkip(rid, "node-c") {
		t.Fatal("after backoff expiry candidate must be retried")
	}
	// 第二次未持有 → 退避翻倍到 2s。
	e.notholdRecord(rid, "node-c")
	advance(1500 * time.Millisecond)
	if !e.notholdSkip(rid, "node-c") {
		t.Fatal("second backoff should be 2s, still skipping at 1.5s")
	}
	advance(600 * time.Millisecond)
	if e.notholdSkip(rid, "node-c") {
		t.Fatal("second backoff expired, candidate must be retried")
	}
}

// TestR75NotholdLogAggregates 明细日志按 notholdLogInterval 汇总：放行时带上
// 期间被抑制的条数，保证 notheld 真实量仍有可观测口径。
func TestR75NotholdLogAggregates(t *testing.T) {
	advance := withFakeNotholdClock(t)
	e := &Executor{}
	e.SetFailoverNotholdBackoff(true)
	rid := storage.ID(7)

	e.notholdRecord(rid, "node-b")
	e.notholdRecord(rid, "node-b") // 退避期内重复未持有：抑制
	advance(notholdLogInterval + time.Second)
	logNow, sup := e.notholdRecord(rid, "node-b")
	if !logNow {
		t.Fatal("log must be allowed after interval")
	}
	if sup != 1 {
		t.Fatalf("suppressed = %d, want 1", sup)
	}
	line := notholdSkipLog("node-b", rid, errRegionNotHeld(rid, "node-b"), sup)
	if !strings.Contains(line, "suppressed 1 similar skips") {
		t.Fatalf("aggregated log line malformed: %s", line)
	}
	if !strings.Contains(line, "not held by candidate") {
		t.Fatalf("aggregated log line must keep the real cause: %s", line)
	}
}

// TestR75NotholdClearRegionAndTarget 接管成功清 region、节点回 UP 清节点，
// 两条清理路径都必须让候选立即恢复常规尝试节奏。
func TestR75NotholdClearRegionAndTarget(t *testing.T) {
	withFakeNotholdClock(t)
	e := &Executor{}
	e.SetFailoverNotholdBackoff(true)

	e.notholdRecord(storage.ID(20), "node-c")
	e.notholdRecord(storage.ID(20), "node-a")
	e.notholdRecord(storage.ID(21), "node-c")
	if e.NotholdBackoffSize() != 3 {
		t.Fatalf("backoff size = %d, want 3", e.NotholdBackoffSize())
	}

	e.notholdClearRegion(storage.ID(20))
	if e.NotholdBackoffSize() != 1 {
		t.Fatalf("after clear region size = %d, want 1", e.NotholdBackoffSize())
	}
	if e.notholdSkip(storage.ID(20), "node-c") {
		t.Fatal("cleared region must be retried")
	}

	e.notholdClearTarget("node-c")
	if e.NotholdBackoffSize() != 0 {
		t.Fatalf("after clear target size = %d, want 0", e.NotholdBackoffSize())
	}

	// 关开关同样要清空退避表（回退到历史行为不留残余）。
	e.notholdRecord(storage.ID(22), "node-c")
	e.SetFailoverNotholdBackoff(false)
	if e.NotholdBackoffSize() != 0 {
		t.Fatal("disabling backoff must drop entries")
	}
	if e.notholdSkip(storage.ID(22), "node-c") {
		t.Fatal("disabled switch must never skip")
	}
}

// TestR75NotholdBackoffDelay 退避序列按 1s/2s/4s/8s 封顶，不允许无界增长。
func TestR75NotholdBackoffDelay(t *testing.T) {
	cases := []struct {
		attempts int
		want     time.Duration
	}{
		{0, time.Second},
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{9, 8 * time.Second},
		{100, 8 * time.Second},
	}
	for _, c := range cases {
		if got := notholdBackoffDelay(c.attempts); got != c.want {
			t.Fatalf("attempts=%d: delay=%s want %s", c.attempts, got, c.want)
		}
	}
}

// TestR75NotholdConfigSpec ha_failover_nothold_backoff 必须可 SET 且非法值被拒。
func TestR75NotholdConfigSpec(t *testing.T) {
	e := &Executor{}
	spec := haFailoverNotholdBackoffSpec()
	if spec.key != "ha_failover_nothold_backoff" {
		t.Fatalf("unexpected key %q", spec.key)
	}
	if spec.def != "off" {
		t.Fatalf("default must be off, got %q", spec.def)
	}
	if err := spec.apply(e, "on"); err != nil {
		t.Fatalf("apply on: %v", err)
	}
	if !e.FailoverNotholdBackoffEnabled() {
		t.Fatal("switch must be on after apply on")
	}
	if got := spec.read(e); got != "on" {
		t.Fatalf("read back = %q, want on", got)
	}
	if err := spec.apply(e, "banana"); err == nil {
		t.Fatal("invalid value must be rejected")
	}
	if err := spec.apply(e, "off"); err != nil {
		t.Fatalf("apply off: %v", err)
	}
	if e.FailoverNotholdBackoffEnabled() {
		t.Fatal("switch must be off after apply off")
	}
}
