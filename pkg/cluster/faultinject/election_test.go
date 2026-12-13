package faultinject_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// 本文件聚焦「选举核心」的单元用例：term 单调、单票约束、租约防双主、
// 日志落后拒票、term 持久化跨重启、以及高频轮换下的双主窗口=0。
// 这些是 I1–I6 真机矩阵的判定前提，先在内存里钉死。

// mapStore 是最小 TermStore，用于直接驱动 cluster.ConsensusState 的选举用例。
type mapStore struct {
	mu   sync.Mutex
	snap cluster.TermSnapshot
	fail bool
}

func (m *mapStore) Load() (cluster.TermSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap, nil
}

func (m *mapStore) Save(s cluster.TermSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return errStoreFail
	}
	m.snap = s
	return nil
}

var errStoreFail = &storeFailErr{}

type storeFailErr struct{}

func (*storeFailErr) Error() string { return "store: simulated persist failure" }

func newState(t *testing.T, id string, store cluster.TermStore) *cluster.ConsensusState {
	t.Helper()
	cs, err := cluster.NewConsensusState(id, store)
	if err != nil {
		t.Fatalf("构造共识状态失败: %v", err)
	}
	cs.SetLeaseTTL(cluster.DefaultNodeLeaseTTL)
	return cs
}

// TestElectionTermPersistsAcrossRestart 验证 term/votedFor 独立落盘：
// 重启后同一 term 不可再投给别人（避免一 term 双投导致双主）。
func TestElectionTermPersistsAcrossRestart(t *testing.T) {
	store := &mapStore{}
	cs := newState(t, "n1", store)

	req, err := cs.StartElection()
	if err != nil {
		t.Fatalf("发起选举失败: %v", err)
	}
	if req.Term != 1 {
		t.Fatalf("首轮选举 term 应为 1，实际 %d", req.Term)
	}

	// 模拟进程重启：仅磁盘残留
	reborn := newState(t, "n1", store)
	obs := reborn.Observe()
	if obs.Term != req.Term {
		t.Fatalf("重启后 term 丢失：磁盘 %d，内存 %d", req.Term, obs.Term)
	}
	if obs.VotedFor != "n1" {
		t.Fatalf("重启后 votedFor 丢失：期望 n1，实际 %q", obs.VotedFor)
	}

	// 同 term 内另一候选必须被拒
	resp := reborn.HandleVote(cluster.NodeVoteReq{Term: req.Term, Candidate: "n2", LeaseTTLMs: int64(cluster.DefaultNodeLeaseTTL / time.Millisecond)})
	if resp.Granted {
		t.Fatalf("同 term 重复投票：n1 在 term %d 已投给自己，不应再投给 n2", req.Term)
	}
}

// TestElectionStaleTermCannotBecomeLeader 低 term 不得就任 leader。
func TestElectionStaleTermCannotBecomeLeader(t *testing.T) {
	cs := newState(t, "n1", &mapStore{})
	if err := cs.BecomeLeader(3, cluster.DefaultNodeLeaseTTL); err != nil {
		t.Fatalf("term=3 就任失败: %v", err)
	}
	err := cs.BecomeLeader(2, cluster.DefaultNodeLeaseTTL)
	if err == nil {
		t.Fatalf("陈旧 term 就任未被拒绝")
	}
	obs := cs.Observe()
	if obs.Role != cluster.ConsensusLeader.String() || obs.Term != 3 {
		t.Fatalf("陈旧就任失败后状态被破坏：role=%s term=%d", obs.Role, obs.Term)
	}
}

// TestElectionPersistFailureBlocksVote term 落盘失败不得投票（宁可不可用，不可双主）。
func TestElectionPersistFailureBlocksVote(t *testing.T) {
	store := &mapStore{}
	cs := newState(t, "n1", store)
	store.mu.Lock()
	store.fail = true
	store.mu.Unlock()

	resp := cs.HandleVote(cluster.NodeVoteReq{Term: 5, Candidate: "n2", LeaseTTLMs: int64(cluster.DefaultNodeLeaseTTL / time.Millisecond)})
	if resp.Granted {
		t.Fatalf("term 落盘失败仍授予选票，存在双主风险")
	}
	if resp.Err == "" {
		t.Fatalf("term 落盘失败应回显错误原因")
	}
}

// TestElectionLogBehindRejected 日志落后的候选不得当选（I1/I4 的选举侧前提）。
func TestElectionLogBehindRejected(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")
	mustWriteAcked(t, c, "seed")

	// 让 node-c 错过一次已确认写，制造日志落后
	if err := c.Kill("node-c"); err != nil {
		t.Fatalf("kill node-c 失败: %v", err)
	}
	mustWriteAcked(t, c, "ahead")
	if err := c.Restart("node-c"); err != nil {
		t.Fatalf("重启 node-c 失败: %v", err)
	}

	waitLeaseExpiry(c)
	term, ok, err := c.Elect("node-c")
	if err != nil {
		t.Fatalf("选举调用失败: %v", err)
	}
	if ok {
		t.Fatalf("日志落后的 node-c 当选（term=%d），违反 log-up-to-date 约束", term)
	}
	if w := c.Writable(); len(w) != 1 || w[0] != "node-a" {
		t.Fatalf("拒绝落后候选后应仅 node-a 可写，实际 %v", w)
	}
	assertNoDualPrimary(t, c)
}

// TestElectionQuorumRequired 少数侧不得升主，且不得双向可写。
func TestElectionQuorumRequired(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")
	if err := c.Partition([]string{"node-b"}, []string{"node-a", "node-c"}); err != nil {
		t.Fatalf("设置分区失败: %v", err)
	}
	waitLeaseExpiry(c)

	if term, ok, err := c.Elect("node-b"); err != nil {
		t.Fatalf("选举调用失败: %v", err)
	} else if ok {
		t.Fatalf("少数侧 node-b 当选（term=%d），违反多数派约束", term)
	}
	// 少数侧不可写；多数侧原有的 owner 在租约内仍可写（分区不等于停写）
	for _, id := range c.Writable() {
		if id == "node-b" {
			t.Fatalf("少数侧 node-b 仍可写，存在双向可写风险")
		}
	}
	if obs, err := c.State("node-b"); err != nil {
		t.Fatalf("读取 node-b 状态失败: %v", err)
	} else if obs.Role == cluster.ConsensusLeader.String() {
		t.Fatalf("少数侧 node-b 以 leader 自居（term=%d）", obs.Term)
	}
	assertNoDualPrimary(t, c)
}

// TestElectionStepDownOnHigherTermTermNotify 高 term 通告必须让旧 leader 立刻降级。
func TestElectionStepDownOnHigherTermTermNotify(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")
	if w := c.Writable(); len(w) != 1 || w[0] != "node-a" {
		t.Fatalf("初始可写节点应为 [node-a]，实际 %v", w)
	}

	// 模拟 node-b 在更高 term 当选并通过心跳通告
	obs, err := c.State("node-b")
	if err != nil {
		t.Fatalf("读取 node-b 状态失败: %v", err)
	}
	if err := c.Partition([]string{"node-a"}, []string{"node-b", "node-c"}); err != nil {
		t.Fatalf("设置分区失败: %v", err)
	}
	waitLeaseExpiry(c)
	mustElect(t, c, "node-b")
	c.Heal()
	c.Announce()

	after, err := c.State("node-a")
	if err != nil {
		t.Fatalf("读取 node-a 状态失败: %v", err)
	}
	if after.Term <= obs.Term {
		t.Fatalf("旧 leader term 未随通告推进：before=%d after=%d", obs.Term, after.Term)
	}
	if after.Role == cluster.ConsensusLeader.String() {
		t.Fatalf("旧 leader 收到更高 term 通告后未降级")
	}
	if w := c.Writable(); len(w) != 1 || w[0] != "node-b" {
		t.Fatalf("降级后可写节点应为 [node-b]，实际 %v", w)
	}
	assertNoDualPrimary(t, c)
}

// TestElectionChurnNoDualPrimary 高频轮换下双主窗口必须恒为 0，且已确认事务不丢。
func TestElectionChurnNoDualPrimary(t *testing.T) {
	c := newCluster(t)
	mustElect(t, c, "node-a")

	order := []string{"node-a", "node-b", "node-c"}
	confirmed := make([]string, 0, 6)
	for i := 0; i < 6; i++ {
		owner := order[i%len(order)]
		out := c.Write("churn-" + string(rune('a'+i)))
		if out.Acked {
			confirmed = append(confirmed, out.Payload)
		}
		if err := c.Kill(owner); err != nil {
			t.Fatalf("第 %d 轮 kill %s 失败: %v", i, owner, err)
		}
		waitLeaseExpiry(c)
		if err := c.Restart(owner); err != nil {
			t.Fatalf("第 %d 轮重启 %s 失败: %v", i, owner, err)
		}

		next := order[(i+1)%len(order)]
		term, ok, err := c.Elect(next)
		if err != nil {
			t.Fatalf("第 %d 轮选举失败: %v", i, err)
		}
		if !ok {
			t.Fatalf("第 %d 轮 %s 未能当选（term=%d）\n事件:\n%s", i, next, term, strings.Join(c.Events(), "\n"))
		}
		if _, err := c.Reconcile(next); err != nil {
			t.Fatalf("第 %d 轮对账失败: %v", i, err)
		}
		// 每轮结束后必须恰好一个可写 owner
		if w := c.Writable(); len(w) != 1 || w[0] != next {
			t.Fatalf("第 %d 轮可写节点应为 [%s]，实际 %v", i, next, w)
		}
		assertNoDualPrimary(t, c)
	}

	// 所有客户端已成功的事务在轮换结束后仍必须可见（RPO=0）
	leader, _, ok := c.Leader()
	if !ok {
		t.Fatalf("轮换结束后集群无 owner")
	}
	if _, err := c.Reconcile(leader); err != nil {
		t.Fatalf("最终对账失败: %v", err)
	}
	for _, payload := range confirmed {
		if vis, _ := c.ContainsCommitted(leader, payload); !vis {
			t.Fatalf("RPO 违约：已回包事务 %q 在最终 owner %s 上不可见\n事件:\n%s",
				payload, leader, strings.Join(c.Events(), "\n"))
		}
	}
	assertNoDualPrimary(t, c)
}
