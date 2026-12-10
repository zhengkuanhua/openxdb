package cluster

// v2.6.0 P2：多数派提交确认单测（确认表 + 等待判定 + 帧 56-58）。

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

func TestCommitTrackerObserveMonotonic(t *testing.T) {
	tr := NewCommitTracker()
	if !tr.Observe(1, "b", 2, 5) {
		t.Fatal("首次上报应推进")
	}
	if tr.Observe(1, "b", 2, 4) {
		t.Fatal("同 term 下更小的 seq 不应推进")
	}
	if tr.Observe(1, "b", 2, 5) {
		t.Fatal("重复位点不应推进")
	}
	if !tr.Observe(1, "b", 3, 1) {
		t.Fatal("更高 term 即使 seq 更小也应推进（任期优先）")
	}
	if m, ok := tr.Mark(1, "b"); !ok || m.Term != 3 || m.Seq != 1 {
		t.Fatalf("bit = %+v, ok=%v", m, ok)
	}
	// 跨 region 独立。
	if _, ok := tr.Mark(2, "b"); ok {
		t.Fatal("region 2 不应有 b 的位点")
	}
	if tr.Observe(1, "", 9, 9) {
		t.Fatal("空节点 ID 应被忽略")
	}
}

func TestCommitTrackerCountAcked(t *testing.T) {
	tr := NewCommitTracker()
	tr.Observe(7, "b", 4, 10)
	tr.Observe(7, "c", 4, 9)  // seq 不够
	tr.Observe(7, "d", 3, 99) // 旧任期，不计
	tr.Observe(7, "e", 4, 12) // 超过目标位点也算确认

	if n := tr.CountAcked(7, 4, 10, nil); n != 2 {
		t.Fatalf("acked = %d, want 2 (b,e)", n)
	}
	down := func(node string) bool { return node == "e" }
	if n := tr.CountAcked(7, 4, 10, down); n != 1 {
		t.Fatalf("排除 DOWN 后 acked = %d, want 1", n)
	}
	if n := tr.CountAcked(8, 4, 10, nil); n != 0 {
		t.Fatalf("未知 region acked = %d, want 0", n)
	}
}

func TestCommitTrackerForget(t *testing.T) {
	tr := NewCommitTracker()
	tr.Observe(1, "b", 1, 1)
	tr.Observe(2, "b", 1, 1)
	tr.Observe(1, "c", 1, 1)
	tr.Forget("b")
	if _, ok := tr.Mark(1, "b"); ok {
		t.Fatal("Forget 应清除所有 region 的 b")
	}
	if _, ok := tr.Mark(2, "b"); ok {
		t.Fatal("Forget 应清除 region 2 的 b")
	}
	if _, ok := tr.Mark(1, "c"); !ok {
		t.Fatal("Forget 不应影响其它节点")
	}
	tr.ForgetRegion(1)
	if _, ok := tr.Mark(1, "c"); ok {
		t.Fatal("ForgetRegion 应清空 region 1")
	}
}

// 三副本：已有一条上报 → 自身 + 1 = 2 达门槛，立即成功。
func TestWaitCommitImmediateQuorum(t *testing.T) {
	tr := NewCommitTracker()
	tr.Observe(5, "b", 2, 8)

	acked, err := tr.WaitCommit(context.Background(), 5, 2, 8, QuorumWait{
		Total: 3, Nodes: []string{"a", "b", "c"}, Self: "a",
		Timeout: 200 * time.Millisecond, PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitCommit: %v", err)
	}
	if acked != 2 {
		t.Fatalf("acked = %d, want 2", acked)
	}
}

// 单副本 region：自身一票即达标，不等待。
func TestWaitCommitSingleReplica(t *testing.T) {
	tr := NewCommitTracker()
	acked, err := tr.WaitCommit(context.Background(), 1, 1, 1, QuorumWait{
		Total: 1, Nodes: []string{"a"}, Self: "a", Timeout: 50 * time.Millisecond,
	})
	if err != nil || acked != 1 {
		t.Fatalf("acked=%d err=%v", acked, err)
	}
}

// 没有上报时靠主动探测补齐。
func TestWaitCommitViaProbe(t *testing.T) {
	tr := NewCommitTracker()
	probed := 0
	acked, err := tr.WaitCommit(context.Background(), 5, 2, 8, QuorumWait{
		Total: 3, Nodes: []string{"a", "b", "c"}, Self: "a",
		Probe: func(node string) (AppliedMark, bool) {
			probed++
			if node == "b" {
				return AppliedMark{Term: 2, Seq: 8}, true
			}
			return AppliedMark{Term: 2, Seq: 7}, true
		},
		Timeout: 300 * time.Millisecond, PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitCommit: %v", err)
	}
	if acked != 2 {
		t.Fatalf("acked = %d, want 2", acked)
	}
	if probed == 0 {
		t.Fatal("应至少探测过一次")
	}
	if m, ok := tr.Mark(5, "b"); !ok || m.Seq != 8 {
		t.Fatalf("探测结果应写入确认表: %+v ok=%v", m, ok)
	}
}

// 无人确认 → 超时返回 ErrCommitQuorumTimeout，且错误里带 region/term/seq。
func TestWaitCommitTimeout(t *testing.T) {
	tr := NewCommitTracker()
	budget := 150 * time.Millisecond
	start := time.Now()
	acked, err := tr.WaitCommit(context.Background(), 5, 2, 8, QuorumWait{
		Total: 3, Nodes: []string{"a", "b", "c"}, Self: "a",
		Probe:   func(string) (AppliedMark, bool) { return AppliedMark{Term: 2, Seq: 7}, true },
		Timeout: budget, PollInterval: 20 * time.Millisecond,
	})
	if !errors.Is(err, ErrCommitQuorumTimeout) {
		t.Fatalf("err = %v, want ErrCommitQuorumTimeout", err)
	}
	if acked != 1 {
		t.Fatalf("acked = %d, want 1", acked)
	}
	if el := time.Since(start); el < budget {
		t.Fatalf("过早超时: %v < %v", el, budget)
	}
}

// 存活节点数低于门槛 → 立即超时（不空转、不拿 DOWN 节点凑数）。
func TestWaitCommitInsufficientLiveNodes(t *testing.T) {
	tr := NewCommitTracker()
	down := map[string]bool{"c": true, "d": true, "e": true}
	start := time.Now()
	_, err := tr.WaitCommit(context.Background(), 5, 2, 8, QuorumWait{
		Total: 5, Nodes: []string{"a", "b", "c", "d", "e"}, Self: "a",
		IsDown: func(n string) bool { return down[n] },
		// 预算给足，验证是"早退"而不是等超时。
		Timeout: 2 * time.Second, PollInterval: 50 * time.Millisecond,
	})
	if !errors.Is(err, ErrCommitQuorumTimeout) {
		t.Fatalf("err = %v, want ErrCommitQuorumTimeout", err)
	}
	if el := time.Since(start); el > 300*time.Millisecond {
		t.Fatalf("应在存活数不足时立即超时，实际耗时 %v", el)
	}
}

// ctx 取消优先于超时。
func TestWaitCommitCtxCancel(t *testing.T) {
	tr := NewCommitTracker()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	_, err := tr.WaitCommit(ctx, 5, 2, 8, QuorumWait{
		Total: 3, Nodes: []string{"a", "b", "c"}, Self: "a",
		Timeout: 2 * time.Second, PollInterval: 50 * time.Millisecond,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// 参数校验：缺 Self / Total 非法时直接报错，不进入等待。
func TestWaitCommitBadArgs(t *testing.T) {
	tr := NewCommitTracker()
	if _, err := tr.WaitCommit(context.Background(), 1, 1, 1, QuorumWait{Total: 3}); err == nil {
		t.Fatal("缺 Self 应报错")
	}
	if _, err := tr.WaitCommit(context.Background(), 1, 1, 1, QuorumWait{Total: 0, Self: "a"}); err == nil {
		t.Fatal("Total=0 应报错")
	}
}

// 帧 56：上报入确认表；未装配确认表时静默丢弃（不 panic、不写回执）。
func TestAppliedNotifyFrame(t *testing.T) {
	tr := NewCommitTracker()
	s := &Server{}
	s.SetCommitTracker(tr)
	payload, err := marshalJSON(NodeAppliedNotify{Node: "b", Region: 5, Term: 2, Seq: 8})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	cli, srv := net.Pipe()
	defer cli.Close()
	done := make(chan struct{})
	go func() {
		s.handleNodeAppliedNotify(srv, payload)
		srv.Close()
		close(done)
	}()
	<-done
	if m, ok := tr.Mark(5, "b"); !ok || m.Term != 2 || m.Seq != 8 {
		t.Fatalf("上报未入表: %+v ok=%v", m, ok)
	}

	// 未装配：丢弃。
	s2 := &Server{}
	go func() {
		c, sv := net.Pipe()
		defer c.Close()
		defer sv.Close()
		s2.handleNodeAppliedNotify(sv, payload)
	}()
	time.Sleep(20 * time.Millisecond) // 只为确认无副作用；不阻塞
}

// 帧 57/58：装配位点回调后回执 Found=true 与具体位点。
func TestAppliedProbeFrame(t *testing.T) {
	s := &Server{}
	s.SetCommitTracker(NewCommitTracker())
	s.SetAppliedMarkFunc(func(region storage.ID) (AppliedMark, bool) {
		if region == 5 {
			return AppliedMark{Term: 2, Seq: 8}, true
		}
		return AppliedMark{}, false
	})
	payload, err := marshalJSON(NodeAppliedProbeReq{Region: 5})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	cli, srv := net.Pipe()
	defer cli.Close()
	go func() {
		s.handleNodeAppliedProbe(srv, payload)
		srv.Close()
	}()
	typ, raw, err := readFrame(cli)
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if typ != msgNodeAppliedProbeResp {
		t.Fatalf("typ = %d, want %d", typ, msgNodeAppliedProbeResp)
	}
	var resp NodeAppliedProbeResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !resp.Found || resp.Term != 2 || resp.Seq != 8 || resp.Err != "" {
		t.Fatalf("resp = %+v", resp)
	}
}

// 帧 57：未装配确认表 → 回执 Err=commit quorum not enabled（旧节点零回归）。
func TestAppliedProbeWithoutTracker(t *testing.T) {
	s := &Server{}
	payload, _ := marshalJSON(NodeAppliedProbeReq{Region: 5})
	cli, srv := net.Pipe()
	defer cli.Close()
	go func() {
		s.handleNodeAppliedProbe(srv, payload)
		srv.Close()
	}()
	_, raw, err := readFrame(cli)
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	var resp NodeAppliedProbeResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Found {
		t.Fatal("未装配不应返回 Found")
	}
	if resp.Err != ErrCommitNotSupported.Error() {
		t.Fatalf("Err = %q", resp.Err)
	}
}

// 帧号占用检查：56/57/58 不与既有帧冲突（P1 已占用 51-55，60+ 属全量对齐）。
func TestAppliedFrameNumbers(t *testing.T) {
	if msgNodeAppliedNotify != 56 || msgNodeAppliedProbe != 57 || msgNodeAppliedProbeResp != 58 {
		t.Fatalf("帧号漂移: %d/%d/%d", msgNodeAppliedNotify, msgNodeAppliedProbe, msgNodeAppliedProbeResp)
	}
}
