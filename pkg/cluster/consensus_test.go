package cluster

// v2.6.0 P1：一致性协议骨架单测。
//
// 覆盖范围（对应立项书 P1 验收项）：
//  1. term/votedFor 跨重启持久化正确（投票前落盘，重启后不得改票）；
//  2. 同 term 只投一票、低 term 拒票、日志落后拒票；
//  3. 更高 term 通告导致 leader 降级且租约失效；
//  4. 租约互斥与到期自降（CanWrite 判定）；
//  5. 多数派统计（三节点/五节点门槛、只联系到自己的误判防护）；
//  6. 落盘失败时拒绝投票（宁可少一票，不可丢票）；
//  7. 状态文件损坏时 fail-safe（返回错误而非静默重置）；
//  8. 服务端帧处理：未装配状态机时回执 Err、装配后正常授予（零回归）。

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// memTermStore 内存版 TermStore（单测用，可注入写失败）。
type memTermStore struct {
	mu    sync.Mutex
	snap  TermSnapshot
	fail  bool
	saves int
}

func (m *memTermStore) Load() (TermSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap, nil
}

func (m *memTermStore) Save(s TermSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return errors.New("injected persist failure")
	}
	m.snap = s
	m.saves++
	return nil
}

func (m *memTermStore) setFail(v bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fail = v
}

func (m *memTermStore) snapshot() TermSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap
}

// fakeClock 可推进时钟（模拟租约到期）。
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newTestState(t *testing.T, id string, store TermStore) *ConsensusState {
	t.Helper()
	cs, err := NewConsensusState(id, store)
	if err != nil {
		t.Fatalf("NewConsensusState(%s) 失败: %v", id, err)
	}
	return cs
}

// TestQuorumSize 多数派门槛计算（1/2/3/5 节点）。
func TestQuorumSize(t *testing.T) {
	cases := []struct{ n, want int }{
		{0, 0}, {1, 1}, {2, 2}, {3, 2}, {4, 3}, {5, 3},
	}
	for _, c := range cases {
		if got := QuorumSize(c.n); got != c.want {
			t.Fatalf("QuorumSize(%d)=%d，期望 %d", c.n, got, c.want)
		}
	}
}

// TestFileTermStoreRoundTrip 文件存储往返 + 不存在/空文件语义。
func TestFileTermStoreRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "consensus.term")
	st := NewFileTermStore(path)

	// 不存在 → 零值且无错误（首次启动语义）。
	snap, err := st.Load()
	if err != nil {
		t.Fatalf("首次 Load 不应报错: %v", err)
	}
	if snap.Term != 0 || snap.VotedFor != "" {
		t.Fatalf("首次 Load 应为零值，实际 %+v", snap)
	}

	want := TermSnapshot{Term: 7, VotedFor: "node-a", LastSeq: 12, LastTerm: 3, CommittedSeq: 10}
	if err := st.Save(want); err != nil {
		t.Fatalf("Save 失败: %v", err)
	}
	got, err := st.Load()
	if err != nil {
		t.Fatalf("Load 失败: %v", err)
	}
	if got != want {
		t.Fatalf("往返不一致：got=%+v want=%+v", got, want)
	}
}

// TestConsensusCorruptStateFailsSafe 状态文件损坏必须返回错误，不得静默重置。
func TestConsensusCorruptStateFailsSafe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "consensus.term")
	st := NewFileTermStore(path)
	if err := st.Save(TermSnapshot{Term: 3, VotedFor: "node-a"}); err != nil {
		t.Fatalf("Save 失败: %v", err)
	}
	// 直接覆盖成非法 JSON，模拟掉电/磁盘损坏。
	if err := os.WriteFile(path, []byte("{not-json"), 0o644); err != nil {
		t.Fatalf("写坏文件失败: %v", err)
	}
	if _, err := NewConsensusState("node-a", st); err == nil {
		t.Fatalf("损坏状态文件应返回错误（fail-safe），实际静默通过")
	}
}

// TestConsensusVoteOncePerTerm 同 term 只投一票；重复请求同一候选可再授予。
func TestConsensusVoteOncePerTerm(t *testing.T) {
	cs := newTestState(t, "node-b", &memTermStore{})

	first := cs.HandleVote(NodeVoteReq{Term: 1, Candidate: "node-a"})
	if !first.Granted {
		t.Fatalf("首个候选应获授予，实际 Err=%q", first.Err)
	}
	// 同 term 另一候选 → 必须拒绝（改票会破坏同 term 单 leader）。
	second := cs.HandleVote(NodeVoteReq{Term: 1, Candidate: "node-c"})
	if second.Granted {
		t.Fatalf("同 term 第二个候选不应获授予")
	}
	if second.Err != "already voted" {
		t.Fatalf("拒绝理由应为 already voted，实际 %q", second.Err)
	}
	// 同一候选重发（网络重试）→ 幂等授予。
	again := cs.HandleVote(NodeVoteReq{Term: 1, Candidate: "node-a"})
	if !again.Granted {
		t.Fatalf("同候选重试应幂等授予，实际 Err=%q", again.Err)
	}
}

// TestConsensusVoteSurvivesRestart 投票记录跨重启生效：重启后同 term 不得改票。
func TestConsensusVoteSurvivesRestart(t *testing.T) {
	store := &memTermStore{}
	cs := newTestState(t, "node-b", store)
	if resp := cs.HandleVote(NodeVoteReq{Term: 4, Candidate: "node-a"}); !resp.Granted {
		t.Fatalf("投票应成功: %q", resp.Err)
	}
	if snap := store.snapshot(); snap.Term != 4 || snap.VotedFor != "node-a" {
		t.Fatalf("落盘内容不符：%+v", snap)
	}

	// 模拟重启：用同一 store 重建状态机。
	restarted := newTestState(t, "node-b", store)
	obs := restarted.Observe()
	if obs.Term != 4 || obs.VotedFor != "node-a" {
		t.Fatalf("重启后未恢复 term/votedFor：%+v", obs)
	}
	resp := restarted.HandleVote(NodeVoteReq{Term: 4, Candidate: "node-c"})
	if resp.Granted {
		t.Fatalf("重启后同 term 改投他人，安全性被破坏")
	}
	if resp.Err != "already voted" {
		t.Fatalf("拒绝理由应为 already voted，实际 %q", resp.Err)
	}
}

// TestConsensusStaleTermRejected 低 term 拉票必须被拒，并回执本机 term。
func TestConsensusStaleTermRejected(t *testing.T) {
	cs := newTestState(t, "node-b", &memTermStore{})
	cs.HandleVote(NodeVoteReq{Term: 5, Candidate: "node-a"})

	resp := cs.HandleVote(NodeVoteReq{Term: 4, Candidate: "node-c"})
	if resp.Granted || resp.Err != "stale term" {
		t.Fatalf("低 term 应被拒为 stale term，实际 granted=%v err=%q", resp.Granted, resp.Err)
	}
	if resp.Term != 5 {
		t.Fatalf("回执应带本机 term=5，实际 %d", resp.Term)
	}
}

// TestConsensusHigherTermResetsVote 更高 term 拉票先推进 term 并清空旧票。
//
// 注意：更高 term 的候选仍要等**上一轮授予的租约窗口过期**才可能拿到票
// （否则租约失去防脑裂意义）。因此这里用可推进时钟先让窗口失效。
func TestConsensusHigherTermResetsVote(t *testing.T) {
	clock := newFakeClock()
	cs := newTestState(t, "node-b", &memTermStore{})
	cs.SetClock(clock.Now)
	cs.HandleVote(NodeVoteReq{Term: 2, Candidate: "node-a", LeaseTTLMs: 1000})

	// 窗口内：更高 term 也被租约挡住（有意为之）。
	blocked := cs.HandleVote(NodeVoteReq{Term: 3, Candidate: "node-c", LeaseTTLMs: 1000})
	if blocked.Granted || blocked.Err != "lease held" {
		t.Fatalf("租约窗口内更高 term 应被租约拒绝，实际 granted=%v err=%q", blocked.Granted, blocked.Err)
	}

	clock.Advance(2 * time.Second)
	resp := cs.HandleVote(NodeVoteReq{Term: 3, Candidate: "node-c", LeaseTTLMs: 1000})
	if !resp.Granted || resp.Term != 3 {
		t.Fatalf("更高 term 应授予并返回 term=3，实际 granted=%v term=%d err=%q", resp.Granted, resp.Term, resp.Err)
	}
	if obs := cs.Observe(); obs.VotedFor != "node-c" || obs.Term != 3 {
		t.Fatalf("更高 term 后 votedFor 应改为 node-c：%+v", obs)
	}
}

// TestConsensusLogBehindRejected 日志落后（更旧的 lastTerm）必须拒绝授予。
func TestConsensusLogBehindRejected(t *testing.T) {
	cs := newTestState(t, "node-b", &memTermStore{})
	cs.SetLastLog(20, 5) // 本机最后一条：seq=20 term=5

	resp := cs.HandleVote(NodeVoteReq{Term: 6, Candidate: "node-a", LastSeq: 30, LastTerm: 4})
	if resp.Granted || resp.Err != "log behind" {
		t.Fatalf("日志更旧的候选应被拒，实际 granted=%v err=%q", resp.Granted, resp.Err)
	}
	// 同 term 但序号更少 → 也落后。
	resp = cs.HandleVote(NodeVoteReq{Term: 6, Candidate: "node-a", LastSeq: 19, LastTerm: 5})
	if resp.Granted {
		t.Fatalf("同 term 但序号更少的候选应被拒")
	}
	// 更长的日志 → 授予。
	resp = cs.HandleVote(NodeVoteReq{Term: 6, Candidate: "node-a", LastSeq: 21, LastTerm: 5})
	if !resp.Granted {
		t.Fatalf("日志不落后者应获授予，实际 Err=%q", resp.Err)
	}
}

// TestConsensusLeaseBlocksCompetingCandidate 租约窗口内不得把票投给别的候选。
func TestConsensusLeaseBlocksCompetingCandidate(t *testing.T) {
	clock := newFakeClock()
	cs := newTestState(t, "node-b", &memTermStore{})
	cs.SetClock(clock.Now)

	resp := cs.HandleVote(NodeVoteReq{Term: 1, Candidate: "node-a", LeaseTTLMs: 5000})
	if !resp.Granted {
		t.Fatalf("首个候选应获授予: %q", resp.Err)
	}
	// 更高 term 的另一候选在租约窗口内 → 拒绝（避免窗口内双主）。
	resp = cs.HandleVote(NodeVoteReq{Term: 2, Candidate: "node-c", LeaseTTLMs: 5000})
	if resp.Granted || resp.Err != "lease held" {
		t.Fatalf("租约窗口内应拒绝其它候选，实际 granted=%v err=%q", resp.Granted, resp.Err)
	}
	// 租约到期后可以授予新候选。
	clock.Advance(6 * time.Second)
	resp = cs.HandleVote(NodeVoteReq{Term: 3, Candidate: "node-c", LeaseTTLMs: 5000})
	if !resp.Granted {
		t.Fatalf("租约到期后应可授予新候选，实际 Err=%q", resp.Err)
	}
}

// TestConsensusLeaderLeaseExpiry 租约到期后 CanWrite 立即为 false 且自动降级。
func TestConsensusLeaderLeaseExpiry(t *testing.T) {
	clock := newFakeClock()
	cs := newTestState(t, "node-a", &memTermStore{})
	cs.SetClock(clock.Now)

	if _, err := cs.StartElection(); err != nil {
		t.Fatalf("发起选举失败: %v", err)
	}
	if err := cs.BecomeLeader(1, 5*time.Second); err != nil {
		t.Fatalf("就任 leader 失败: %v", err)
	}
	if !cs.CanWrite() {
		t.Fatalf("刚就任的 leader 应允许写")
	}
	clock.Advance(4 * time.Second)
	if !cs.CanWrite() {
		t.Fatalf("租约未到期应仍允许写")
	}
	clock.Advance(2 * time.Second)
	if cs.CanWrite() {
		t.Fatalf("租约过期后必须禁止写（陈旧主自降）")
	}
	if obs := cs.Observe(); obs.Role != "follower" {
		t.Fatalf("租约过期后角色应降为 follower，实际 %s", obs.Role)
	}
}

// TestConsensusHigherTermNotifyStepsDown 更高 term 通告让 leader 立即降级。
func TestConsensusHigherTermNotifyStepsDown(t *testing.T) {
	cs := newTestState(t, "node-a", &memTermStore{})
	if _, err := cs.StartElection(); err != nil {
		t.Fatalf("发起选举失败: %v", err)
	}
	if err := cs.BecomeLeader(1, 5*time.Second); err != nil {
		t.Fatalf("就任 leader 失败: %v", err)
	}

	if got := cs.HandleTermNotify(NodeTermNotify{Term: 2, Leader: "node-b"}); got != 2 {
		t.Fatalf("通告后本机 term 应为 2，实际 %d", got)
	}
	obs := cs.Observe()
	if obs.Role != "follower" || obs.CanWrite {
		t.Fatalf("更高 term 后应降级且禁止写：%+v", obs)
	}
	if obs.VotedFor != "" {
		t.Fatalf("推进 term 后应清空 votedFor，实际 %q", obs.VotedFor)
	}
	if obs.Leader != "node-b" {
		t.Fatalf("应记录新 leader=node-b，实际 %q", obs.Leader)
	}
	// 低 term 通告不得回退。
	if got := cs.HandleTermNotify(NodeTermNotify{Term: 1}); got != 2 {
		t.Fatalf("低 term 通告不得让本机 term 回退，实际 %d", got)
	}
}

// TestConsensusLeaseRenewRules 续约只接受本 term 投过票的 leader。
func TestConsensusLeaseRenewRules(t *testing.T) {
	clock := newFakeClock()
	cs := newTestState(t, "node-b", &memTermStore{})
	cs.SetClock(clock.Now)

	cs.HandleVote(NodeVoteReq{Term: 3, Candidate: "node-a", LeaseTTLMs: 2000})

	if resp := cs.HandleLeaseRenew(NodeLeaseRenewReq{Term: 3, Leader: "node-a", LeaseTTLMs: 6000}); !resp.OK {
		t.Fatalf("本 term 已投其票的 leader 应可续约，Err=%q", resp.Err)
	}
	// 未参与过的更高 term → 拒绝（防伪造高 term 抢租约）。
	if resp := cs.HandleLeaseRenew(NodeLeaseRenewReq{Term: 4, Leader: "node-z"}); resp.OK || resp.Err != "unknown term" {
		t.Fatalf("未知 term 的续约应被拒，实际 ok=%v err=%q", resp.OK, resp.Err)
	}
	// 非投票对象的 leader → 拒绝。
	if resp := cs.HandleLeaseRenew(NodeLeaseRenewReq{Term: 3, Leader: "node-y"}); resp.OK {
		t.Fatalf("未投其票的节点不应获得续约")
	}
}

// TestConsensusElectionWithQuorum 三节点选举：拿到多数派才可成为 leader。
func TestConsensusElectionWithQuorum(t *testing.T) {
	const groupSize = 3
	clock := newFakeClock()
	a := newTestState(t, "node-a", &memTermStore{})
	b := newTestState(t, "node-b", &memTermStore{})
	c := newTestState(t, "node-c", &memTermStore{})
	for _, n := range []*ConsensusState{a, b, c} {
		n.SetClock(clock.Now)
	}

	req, err := a.StartElection()
	if err != nil {
		t.Fatalf("发起选举失败: %v", err)
	}
	if req.Term != 1 || req.Candidate != "node-a" {
		t.Fatalf("拉票请求不符：%+v", req)
	}
	respB := b.HandleVote(req)
	respC := c.HandleVote(req)
	tally := TallyVotes(groupSize, req.Term, []NodeVoteResp{respB, respC})
	if !tally.Leader || tally.Granted != 3 || tally.Needed != 2 {
		t.Fatalf("三票应构成多数派：%+v", tally)
	}
	if err := a.BecomeLeader(req.Term, 5*time.Second); err != nil {
		t.Fatalf("多数派就任失败: %v", err)
	}
	if !a.CanWrite() {
		t.Fatalf("多数派 leader 应允许写")
	}

	// 同 term 的竞争者：只拿到自己一票 → 不是多数派（防止"联系到自己就算多数"）。
	challenger := newTestState(t, "node-d", &memTermStore{})
	if _, err := challenger.StartElection(); err != nil {
		t.Fatalf("竞争者发起选举失败: %v", err)
	}
	lost := TallyVotes(groupSize, 1, nil)
	if lost.Leader {
		t.Fatalf("只拿到自投一票不应判定为 leader：%+v", lost)
	}
	if lost.Needed != 2 {
		t.Fatalf("三节点多数派门槛应为 2，实际 %d", lost.Needed)
	}
}

// TestConsensusPersistFailureBlocksVote 落盘失败必须拒绝投票（不可丢票）。
func TestConsensusPersistFailureBlocksVote(t *testing.T) {
	store := &memTermStore{}
	cs := newTestState(t, "node-b", store)
	store.setFail(true)

	resp := cs.HandleVote(NodeVoteReq{Term: 2, Candidate: "node-a"})
	if resp.Granted {
		t.Fatalf("落盘失败时不得授予选票")
	}
	if !strings.Contains(resp.Err, "persist") {
		t.Fatalf("拒绝理由应说明落盘失败，实际 %q", resp.Err)
	}
	if cs.PersistFails() == 0 {
		t.Fatalf("持久化失败计数应增长")
	}
	// 内存态不得残留"已投票"：恢复后仍可正常投票。
	store.setFail(false)
	if resp := cs.HandleVote(NodeVoteReq{Term: 2, Candidate: "node-a"}); !resp.Granted {
		t.Fatalf("落盘恢复后应可授予，实际 Err=%q", resp.Err)
	}
}

// TestConsensusFrameWithoutState 未装配状态机时协议帧回执 Err（旧节点零回归）。
func TestConsensusFrameWithoutState(t *testing.T) {
	cli, srv := net.Pipe()
	defer cli.Close()

	s := &Server{}
	payload, err := marshalJSON(NodeVoteReq{Term: 1, Candidate: "node-a"})
	if err != nil {
		t.Fatalf("序列化失败: %v", err)
	}
	go func() {
		s.handleNodeVote(srv, payload)
		srv.Close()
	}()

	typ, raw, err := readFrame(cli)
	if err != nil {
		t.Fatalf("读取回执失败: %v", err)
	}
	if typ != msgNodeVoteResp {
		t.Fatalf("回执帧类型应为 %d，实际 %d", msgNodeVoteResp, typ)
	}
	var resp NodeVoteResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		t.Fatalf("解析回执失败: %v", err)
	}
	if resp.Granted || resp.Err != errConsensusDisabled.Error() {
		t.Fatalf("未装配时应回执 disabled，实际 %+v", resp)
	}
}

// TestConsensusFrameWithState 装配状态机后帧路径正常授予。
func TestConsensusFrameWithState(t *testing.T) {
	cli, srv := net.Pipe()
	defer cli.Close()

	s := &Server{}
	s.SetConsensus(newTestState(t, "node-b", &memTermStore{}))
	payload, err := marshalJSON(NodeVoteReq{Term: 3, Candidate: "node-a", LeaseTTLMs: 1000})
	if err != nil {
		t.Fatalf("序列化失败: %v", err)
	}
	go func() {
		s.handleNodeVote(srv, payload)
		srv.Close()
	}()

	typ, raw, err := readFrame(cli)
	if err != nil {
		t.Fatalf("读取回执失败: %v", err)
	}
	if typ != msgNodeVoteResp {
		t.Fatalf("回执帧类型应为 %d，实际 %d", msgNodeVoteResp, typ)
	}
	var resp NodeVoteResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		t.Fatalf("解析回执失败: %v", err)
	}
	if !resp.Granted || resp.Voter != "node-b" || resp.Term != 3 {
		t.Fatalf("装配后应正常授予：%+v", resp)
	}
}
