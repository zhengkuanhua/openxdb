package faultinject_test

import (
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster/faultinject"
)

// 本文件是 P0 立项文档 §7「真机故障注入矩阵」的内存版实现：
// I1–I6 每个用例都对应真机上的一次动手时机，断言口径与真机验收保持一致
// （双主窗口=0、RPO=0、已确认事务不可回滚、无幽灵已提交）。
// 真机执行仍需按矩阵在 201/202/203 三机上跑；本骨架负责把「协议是否成立」先钉死。

func newCluster(t *testing.T) *faultinject.Cluster {
	t.Helper()
	c, err := faultinject.New("node-a", "node-b", "node-c")
	if err != nil {
		t.Fatalf("构造三节点内存集群失败: %v", err)
	}
	return c
}

func mustElect(t *testing.T, c *faultinject.Cluster, id string) uint64 {
	t.Helper()
	term, ok, err := c.Elect(id)
	if err != nil {
		t.Fatalf("选举 %s 失败: %v", id, err)
	}
	if !ok {
		t.Fatalf("选举 %s 未当选（term=%d）\n事件:\n%s", id, term, strings.Join(c.Events(), "\n"))
	}
	return term
}

func mustWriteAcked(t *testing.T, c *faultinject.Cluster, payload string) faultinject.WriteOutcome {
	t.Helper()
	out := c.Write(payload)
	if !out.Acked || out.Err != nil {
		t.Fatalf("写入 %q 未获得客户端成功响应: %+v\n事件:\n%s", payload, out, strings.Join(c.Events(), "\n"))
	}
	if !out.Confirmed {
		t.Fatalf("写入 %q 已回包却未被标记为多数派确认: %+v", payload, out)
	}
	return out
}

func assertNoDualPrimary(t *testing.T, c *faultinject.Cluster) {
	t.Helper()
	if n := c.DualTicks(); n != 0 {
		t.Fatalf("双主窗口违约：采样到 %d 次同时可写，累计 %v\n事件:\n%s",
			n, c.DualSpan(), strings.Join(c.Events(), "\n"))
	}
	if span := c.DualSpan(); span != 0 {
		t.Fatalf("双主窗口违约：累计 %v\n事件:\n%s", span, strings.Join(c.Events(), "\n"))
	}
}

// waitLeaseExpiry 推进模拟时钟越过租约，模拟「新主最早在 TTL 后接管」。
func waitLeaseExpiry(c *faultinject.Cluster) {
	c.Advance(c.LeaseTTL() + time.Second)
}

// TestI1OwnerKilledAfterAppendBeforeReplicaAck 对应 I1：
// owner 在 binlog 落盘后、副本 ACK 前被 kill -9。
func TestI1OwnerKilledAfterAppendBeforeReplicaAck(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")

	var killed string
	c.SetOnPhase(func(p faultinject.Phase, id string) {
		if p == faultinject.PhaseLeaderAppend && killed == "" {
			killed = id
			if err := c.Kill(id); err != nil {
				t.Fatalf("注入 kill -9 失败: %v", err)
			}
		}
	})

	out := c.Write("i1-tx")
	if killed != "node-a" {
		t.Fatalf("注入时机错误：应在 node-a 落盘后动手，实际 killed=%q", killed)
	}
	if out.Confirmed {
		t.Fatalf("I1 违约：未达多数派的写入被标记为已确认 %+v", out)
	}
	if out.Acked {
		t.Fatalf("I1 违约：owner 在副本 ACK 前被 kill，客户端不应收到成功 %+v", out)
	}
	if out.Err == nil {
		t.Fatalf("I1 违约：客户端应得到错误或超时，实际为 nil")
	}

	// 死主重启（磁盘保留），新主在 TTL 后接管
	if err := c.Restart("node-a"); err != nil {
		t.Fatalf("重启 node-a 失败: %v", err)
	}
	waitLeaseExpiry(c)
	mustElect(t, c, "node-b")
	if _, err := c.Reconcile("node-b"); err != nil {
		t.Fatalf("新主对账失败: %v", err)
	}

	if vis, err := c.ContainsCommitted("node-b", "i1-tx"); err != nil {
		t.Fatalf("读取新主可见集失败: %v", err)
	} else if vis {
		t.Fatalf("I1 违约（幽灵已提交）：未确认事务在新主上可见\n事件:\n%s", strings.Join(c.Events(), "\n"))
	}

	// 旧主的未确认尾必须被截断，不得被继承
	if removed, err := c.TruncateUncommitted("node-a"); err != nil {
		t.Fatalf("截断未确认尾失败: %v", err)
	} else if removed != 1 {
		t.Fatalf("I1 违约：应截断 1 条未确认尾，实际 %d", removed)
	}
	if vis, _ := c.ContainsCommitted("node-a", "i1-tx"); vis {
		t.Fatalf("I1 违约：旧主截断后仍可见未确认事务")
	}
	assertNoDualPrimary(t, c)
}

// TestI2OwnerKilledAfterQuorumAckBeforeReply 对应 I2：
// owner 在多数派 ACK 后、客户端收到响应前被 kill -9。已确认事务必须在新主可见（RPO=0）。
func TestI2OwnerKilledAfterQuorumAckBeforeReply(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")

	c.SetOnPhase(func(p faultinject.Phase, id string) {
		if p == faultinject.PhaseQuorumAck {
			if err := c.Kill(id); err != nil {
				t.Fatalf("注入 kill -9 失败: %v", err)
			}
		}
	})

	out := c.Write("i2-tx")
	if !out.Confirmed {
		t.Fatalf("I2 违约：多数派 ACK 之后仍被判定为未确认 %+v", out)
	}
	if out.Acked {
		t.Fatalf("I2 违约：响应前 kill -9，客户端不应收到成功 %+v", out)
	}
	if out.Err == nil {
		t.Fatalf("I2 违约：客户端应得到错误或超时，实际为 nil")
	}

	if err := c.Restart("node-a"); err != nil {
		t.Fatalf("重启 node-a 失败: %v", err)
	}
	waitLeaseExpiry(c)
	mustElect(t, c, "node-b")
	quorumSeq, err := c.Reconcile("node-b")
	if err != nil {
		t.Fatalf("新主对账失败: %v", err)
	}
	if quorumSeq != out.Seq {
		t.Fatalf("I2 违约：新主多数派水位=%d，已确认 seq=%d", quorumSeq, out.Seq)
	}
	ok, err := c.ContainsCommitted("node-b", "i2-tx")
	if err != nil {
		t.Fatalf("读取新主可见集失败: %v", err)
	}
	if !ok {
		t.Fatalf("RPO 违约：已回包前被 kill 的已确认事务在新主不可见\n事件:\n%s", strings.Join(c.Events(), "\n"))
	}
	assertNoDualPrimary(t, c)
}

// TestI3Partition2To1OwnerInMinority 对应 I3：
// 网络分区 2:1 且 owner 落在少数侧。少数侧租约过期自动只读，多数侧正常升主，无双向可写。
func TestI3Partition2To1OwnerInMinority(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")
	mustWriteAcked(t, c, "i3-before")

	if err := c.Partition([]string{"node-a"}, []string{"node-b", "node-c"}); err != nil {
		t.Fatalf("设置分区失败: %v", err)
	}

	// 租约未过期前，多数侧不得抢主（lease 防双主的第一道闸）
	if term, ok, err := c.Elect("node-b"); err != nil {
		t.Fatalf("选举调用失败: %v", err)
	} else if ok {
		t.Fatalf("I3 违约：owner 租约未过期时多数侧已升主（term=%d）", term)
	}
	assertNoDualPrimary(t, c)

	waitLeaseExpiry(c)

	// 少数侧 owner 必须已自降级为只读
	if w := c.Writable(); len(w) != 0 {
		t.Fatalf("I3 违约：少数侧仍有可写节点 %v\n事件:\n%s", w, strings.Join(c.Events(), "\n"))
	}
	// 多数侧正常升主
	mustElect(t, c, "node-b")
	if _, err := c.Reconcile("node-b"); err != nil {
		t.Fatalf("新主对账失败: %v", err)
	}
	// 已确认事务不得丢失
	if ok, _ := c.ContainsCommitted("node-b", "i3-before"); !ok {
		t.Fatalf("RPO 违约：分区前已确认事务在多数侧不可见")
	}
	// 分区两侧不得同时可写
	if w := c.Writable(); len(w) != 1 || w[0] != "node-b" {
		t.Fatalf("I3 违约：升主后可写节点应为 [node-b]，实际 %v", w)
	}
	assertNoDualPrimary(t, c)
}

// TestI4PartitionRecoveryTruncatesUnconfirmedTail 对应 I4：
// 分区 1:2 后恢复。旧 owner 以 follower 回迁，未确认尾被截断，且不无谓抢主。
func TestI4PartitionRecoveryTruncatesUnconfirmedTail(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")
	mustWriteAcked(t, c, "i4-c1")

	// 在写入落盘后立刻分区：制造一条「只在旧 owner 磁盘上」的未确认尾
	c.SetOnPhase(func(p faultinject.Phase, _ string) {
		if p == faultinject.PhaseLeaderAppend {
			if err := c.Partition([]string{"node-a"}, []string{"node-b", "node-c"}); err != nil {
				t.Fatalf("设置分区失败: %v", err)
			}
		}
	})
	out := c.Write("i4-c2")
	if out.Confirmed {
		t.Fatalf("I4 前置构造失败：未确认尾被判定为已确认 %+v", out)
	}
	c.SetOnPhase(nil)

	waitLeaseExpiry(c)
	termNew := mustElect(t, c, "node-b")
	if _, err := c.Reconcile("node-b"); err != nil {
		t.Fatalf("新主对账失败: %v", err)
	}

	// 恢复网络 + 心跳对账：旧 owner 必须回迁为 follower
	c.Heal()
	c.Announce()
	obs, err := c.State("node-a")
	if err != nil {
		t.Fatalf("读取 node-a 状态失败: %v", err)
	}
	if obs.Role == "leader" {
		t.Fatalf("I4 违约：分区恢复后旧 owner 仍以 leader 自居（term=%d）", obs.Term)
	}
	if obs.Term != termNew {
		t.Fatalf("I4 违约：旧 owner term=%d，期望随新主 term=%d", obs.Term, termNew)
	}

	// 旧 owner 不得无谓抢主（lease 仍在有效期内，投票会被拒）
	waitLeaseExpiry(c)
	if term, ok, err := c.Elect("node-a"); err != nil {
		t.Fatalf("选举调用失败: %v", err)
	} else if ok {
		t.Fatalf("I4 违约：旧 owner 在 lease 保护期内抢主成功（term=%d）", term)
	}

	// 未确认尾被截断
	removed, err := c.TruncateUncommitted("node-a")
	if err != nil {
		t.Fatalf("截断未确认尾失败: %v", err)
	}
	if removed != 1 {
		t.Fatalf("I4 违约：应截断 1 条未确认尾，实际 %d", removed)
	}
	if vis, _ := c.ContainsCommitted("node-a", "i4-c2"); vis {
		t.Fatalf("I4 违约：截断后旧 owner 仍可见未确认事务")
	}
	if ok, _ := c.ContainsCommitted("node-a", "i4-c1"); !ok {
		t.Fatalf("RPO 违约：回迁后旧 owner 丢失已确认事务")
	}
	assertNoDualPrimary(t, c)
}

// TestI5OwnershipChangeWithStuckTarget 对应 I5（A-2 归属版本化尚未落地，本骨架先占位）。
func TestI5OwnershipChangeWithStuckTarget(t *testing.T) {
	t.Skip("I5 依赖 A-2「归属变更提案 m:route:view + 版本号对账」，当前尚未实现（P3 待落地）；真机按矩阵 §I5 执行")
}

// TestI6ThreeConsecutiveOwnerRotations 对应 I6：
// 连续 3 次 owner 轮换：term 单调递增、日志无缺口、committedSeq 单调不回退。
func TestI6ThreeConsecutiveOwnerRotations(t *testing.T) {
	c := newCluster(t)

	terms := make([]uint64, 0, 4)
	committed := make([]uint64, 0, 4)

	terms = append(terms, mustElect(t, c, "node-a"))
	mustWriteAcked(t, c, "i6-r1")
	if seq, err := c.CommittedSeq("node-a"); err != nil {
		t.Fatalf("读取 committedSeq 失败: %v", err)
	} else {
		committed = append(committed, seq)
	}

	// 第 1 次轮换：A -> B
	if err := c.Kill("node-a"); err != nil {
		t.Fatalf("kill node-a 失败: %v", err)
	}
	waitLeaseExpiry(c)
	terms = append(terms, mustElect(t, c, "node-b"))
	if _, err := c.Reconcile("node-b"); err != nil {
		t.Fatalf("node-b 对账失败: %v", err)
	}
	mustWriteAcked(t, c, "i6-r2")
	if seq, _ := c.CommittedSeq("node-b"); seq > 0 {
		committed = append(committed, seq)
	}

	// 第 2 次轮换：B -> C（A 先恢复，保证多数派可投票）
	if err := c.Restart("node-a"); err != nil {
		t.Fatalf("重启 node-a 失败: %v", err)
	}
	if err := c.Kill("node-b"); err != nil {
		t.Fatalf("kill node-b 失败: %v", err)
	}
	waitLeaseExpiry(c)
	terms = append(terms, mustElect(t, c, "node-c"))
	if _, err := c.Reconcile("node-c"); err != nil {
		t.Fatalf("node-c 对账失败: %v", err)
	}
	mustWriteAcked(t, c, "i6-r3")
	if seq, _ := c.CommittedSeq("node-c"); seq > 0 {
		committed = append(committed, seq)
	}

	// 第 3 次轮换：C -> A（C 被 kill；A 与 C 共同持有最新已确认条目，故 A 日志最新）
	if err := c.Restart("node-b"); err != nil {
		t.Fatalf("重启 node-b 失败: %v", err)
	}
	// 先让各节点得知当前 term（C 为 leader），否则旧 term 节点竞选会白跑一轮
	c.Announce()
	if err := c.Kill("node-c"); err != nil {
		t.Fatalf("kill node-c 失败: %v", err)
	}
	waitLeaseExpiry(c)
	terms = append(terms, mustElect(t, c, "node-a"))
	quorumSeq, err := c.Reconcile("node-a")
	if err != nil {
		t.Fatalf("node-a 对账失败: %v", err)
	}
	if seq, err := c.CommittedSeq("node-a"); err != nil {
		t.Fatalf("读取 committedSeq 失败: %v", err)
	} else {
		committed = append(committed, seq)
	}

	// term 严格单调递增
	for i := 1; i < len(terms); i++ {
		if terms[i] <= terms[i-1] {
			t.Fatalf("I6 违约：term 未单调递增 %v", terms)
		}
	}
	// committedSeq 单调不回退
	for i := 1; i < len(committed); i++ {
		if committed[i] < committed[i-1] {
			t.Fatalf("I6 违约：committedSeq 回退 %v", committed)
		}
	}
	// 日志无缺口：1..N 连续
	const finalOwner = "node-a"
	seqs, err := c.LogSeqs(finalOwner)
	if err != nil {
		t.Fatalf("读取 %s 日志失败: %v", finalOwner, err)
	}
	if len(seqs) != int(quorumSeq) {
		t.Fatalf("I6 违约：新主日志长度=%d，多数派水位=%d（应为 1..%d 连续）", len(seqs), quorumSeq, quorumSeq)
	}
	for i, s := range seqs {
		if s != uint64(i+1) {
			t.Fatalf("I6 违约：新主日志存在缺口 %v", seqs)
		}
	}
	// 三次轮换后所有已确认事务都必须可见（RPO=0）
	for _, payload := range []string{"i6-r1", "i6-r2", "i6-r3"} {
		if ok, _ := c.ContainsCommitted(finalOwner, payload); !ok {
			t.Fatalf("RPO 违约：连续轮换后已确认事务 %q 在新主不可见\n事件:\n%s",
				payload, strings.Join(c.Events(), "\n"))
		}
	}
	assertNoDualPrimary(t, c)
}
