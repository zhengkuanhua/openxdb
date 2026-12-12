package cluster

// v2.6.0 P3 选举强化单元测试：PreVote / 优先级 / owner lease 主动自降级 / fencing 强化。
//
// 覆盖口径与立项书 §6 P3 验收项对应：
//   - 默认全关时状态机与 P1 逐字一致（off 档零行为变化）；
//   - PreVote 只读：不推进 term、不记票、不落盘；
//   - 已知 leader 租约有效时拒绝发起预投票（防分区恢复无谓抢主）；
//   - 优先级只影响是否授予票，不影响多数派门槛；
//   - lease 过期主动自降级（含看门狗路径）；
//   - fencing 强化：令牌随 term 签发，观察到更高 term 即失效。

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// newHardenedState 建一个使用假时钟、已装配 P3 开关的状态机。
func newHardenedState(t *testing.T, id string, opts ElectionOptions) (*ConsensusState, *memTermStore, *fakeClock) {
	t.Helper()
	store := &memTermStore{}
	cs := newTestState(t, id, store)
	fc := newFakeClock()
	cs.SetClock(fc.Now)
	cs.SetElectionOptions(opts)
	return cs, store, fc
}

// promote 让状态机就任 leader（走 StartElection + BecomeLeader 的真实路径）。
func promote(t *testing.T, cs *ConsensusState, ttl time.Duration) uint64 {
	t.Helper()
	req, err := cs.StartElection()
	if err != nil {
		t.Fatalf("StartElection 失败: %v", err)
	}
	if err := cs.BecomeLeader(req.Term, ttl); err != nil {
		t.Fatalf("BecomeLeader 失败: %v", err)
	}
	return req.Term
}

// TestElectionOptionsDefaultOff 默认开关全关，且字符串形态可核对。
func TestElectionOptionsDefaultOff(t *testing.T) {
	o := DefaultElectionOptions()
	if o.Enabled() {
		t.Fatalf("默认 ElectionOptions 应为全关，实际 %s", o.String())
	}
	s := o.String()
	for _, want := range []string{"prevote=false", "priority=false", "lease_self_demote=false", "fence_hardening=false"} {
		if !strings.Contains(s, want) {
			t.Fatalf("String()=%q 缺少 %q", s, want)
		}
	}
	// 未显式设置的新状态机必须等同全关。
	cs := newTestState(t, "n1", &memTermStore{})
	if got := cs.ElectionOptions(); got.Enabled() {
		t.Fatalf("新状态机默认开关应全关，实际 %s", got.String())
	}
	if got := cs.Priority(); got != PriorityDegraded {
		t.Fatalf("默认优先级应为 PriorityDegraded=%d，实际 %d", PriorityDegraded, got)
	}
}

// TestPreVoteDisabledByDefault 开关关闭时 StartPreVote 明确报错，不静默返回可发请求。
func TestPreVoteDisabledByDefault(t *testing.T) {
	cs := newTestState(t, "n1", &memTermStore{})
	if _, err := cs.StartPreVote(); !errors.Is(err, ErrPreVoteDisabled) {
		t.Fatalf("off 档 StartPreVote 应返回 ErrPreVoteDisabled，实际 %v", err)
	}
}

// TestPreVoteSuppressedByLiveLeader 已知 leader 租约有效时拒绝发起竞选，租约过期后放行。
func TestPreVoteSuppressedByLiveLeader(t *testing.T) {
	cs, _, fc := newHardenedState(t, "n1", ElectionOptions{PreVote: true})
	// 通过 term 通告获知 leader 及其租约窗口。
	cs.HandleTermNotify(NodeTermNotify{Term: 2, Leader: "n2", CommittedSeq: 0})

	if _, err := cs.StartPreVote(); !errors.Is(err, ErrLeaderAlive) {
		t.Fatalf("leader 租约有效时预投票应返回 ErrLeaderAlive，实际 %v", err)
	}
	// 租约窗口过去后，允许发起预投票（分区恢复后 leader 已失联的场景）。
	fc.Advance(DefaultNodeLeaseTTL + time.Second)
	req, err := cs.StartPreVote()
	if err != nil {
		t.Fatalf("leader 租约过期后预投票应放行，实际 %v", err)
	}
	if !req.PreVote {
		t.Fatalf("StartPreVote 返回的请求应带 PreVote=true")
	}
	if req.Term != cs.term+1 {
		t.Fatalf("预投票 term 应为本地 term+1=%d，实际 %d", cs.term+1, req.Term)
	}
}

// TestPreVoteReadOnly 预投票处理不推进 term、不记票、不落盘（P3 的核心安全性）。
func TestPreVoteReadOnly(t *testing.T) {
	cs, store, _ := newHardenedState(t, "n1", ElectionOptions{PreVote: true})
	beforeTerm := cs.term
	beforeVoted := cs.votedFor
	beforeSnapshot := store.snapshot()

	resp := cs.HandlePreVote(NodeVoteReq{
		Term:      cs.term + 7,
		Candidate: "n9",
		LastSeq:   0,
		LastTerm:  0,
		PreVote:   true,
		Priority:  PriorityDataComplete,
	})
	if !resp.Granted {
		t.Fatalf("日志不落后的候选预投票应获准，实际 err=%q", resp.Err)
	}
	if !resp.PreVote {
		t.Fatalf("预投票回执应带 PreVote=true")
	}
	if cs.term != beforeTerm {
		t.Fatalf("预投票不得推进 term：before=%d after=%d", beforeTerm, cs.term)
	}
	if cs.votedFor != beforeVoted {
		t.Fatalf("预投票不得记票：before=%q after=%q", beforeVoted, cs.votedFor)
	}
	if got := store.snapshot(); got != beforeSnapshot {
		t.Fatalf("预投票不得落盘：before=%+v after=%+v", beforeSnapshot, got)
	}
}

// TestPreVoteVoterRejectsWhenLeaderAlive 接收侧闸门：本节点知道 leader 存活时不预投。
func TestPreVoteVoterRejectsWhenLeaderAlive(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n1", ElectionOptions{PreVote: true})
	cs.HandleTermNotify(NodeTermNotify{Term: 3, Leader: "n2"})

	resp := cs.HandlePreVote(NodeVoteReq{Term: 4, Candidate: "n3", PreVote: true})
	if resp.Granted {
		t.Fatalf("leader 租约有效时不应预投，实际 Granted=true")
	}
	if resp.Err != "leader alive" {
		t.Fatalf("拒绝原因应为 leader alive，实际 %q", resp.Err)
	}
}

// TestPreVoteRejectsStaleTerm 预投票只接受严格更高 term。
func TestPreVoteRejectsStaleTerm(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n1", ElectionOptions{PreVote: true})
	cs.HandleTermNotify(NodeTermNotify{Term: 5, Leader: "n2"})
	resp := cs.HandlePreVote(NodeVoteReq{Term: 5, Candidate: "n3", PreVote: true})
	if resp.Granted || resp.Err != "stale term" {
		t.Fatalf("同 term 预投票应被判 stale term，实际 granted=%v err=%q", resp.Granted, resp.Err)
	}
}

// TestPriorityGateRejectsLowerCandidate ha_election_priority 开启时，
// data-complete 节点拒绝给低优先级候选投票；关闭时照常授票（off 档零行为）。
func TestPriorityGateRejectsLowerCandidate(t *testing.T) {
	req := NodeVoteReq{Term: 2, Candidate: "n1", LastSeq: 0, LastTerm: 0, Priority: PriorityDegraded}

	on, _, _ := newHardenedState(t, "n2", ElectionOptions{Priority: true})
	on.SetPriority(PriorityDataComplete)
	resp := on.HandleVote(req)
	if resp.Granted {
		t.Fatalf("优先级开启时应拒绝低优先级候选，实际 Granted=true")
	}
	if !strings.Contains(resp.Err, "priority lower") {
		t.Fatalf("拒绝原因应含 priority lower，实际 %q", resp.Err)
	}

	off, _, _ := newHardenedState(t, "n2", ElectionOptions{})
	off.SetPriority(PriorityDataComplete)
	if r := off.HandleVote(req); !r.Granted {
		t.Fatalf("优先级关闭时应照常授票，实际 err=%q", r.Err)
	}
}

// TestPriorityAllowsEqualCandidate 同级候选不被优先级拦下，避免无候选人可当选。
func TestPriorityAllowsEqualCandidate(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n2", ElectionOptions{Priority: true})
	cs.SetPriority(PriorityDataComplete)
	resp := cs.HandleVote(NodeVoteReq{Term: 2, Candidate: "n1", Priority: PriorityDataComplete})
	if !resp.Granted {
		t.Fatalf("同级候选应获票，实际 err=%q", resp.Err)
	}
}

// TestPriorityOffWhenSelfDegraded 本节点自己不是 data-complete 时无权挑人。
func TestPriorityOffWhenSelfDegraded(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n2", ElectionOptions{Priority: true})
	resp := cs.HandleVote(NodeVoteReq{Term: 2, Candidate: "n1", Priority: PriorityDegraded})
	if !resp.Granted {
		t.Fatalf("本节点非 data-complete 时不应否决，实际 err=%q", resp.Err)
	}
}

// TestLeaseSelfDemoteOnExpiry lease 过期主动自降级，并触发降级回调。
func TestLeaseSelfDemoteOnExpiry(t *testing.T) {
	cs, _, fc := newHardenedState(t, "n1", ElectionOptions{LeaseSelfDemote: true, FenceHardening: true})
	var events []LeaseExpiryEvent
	cs.SetDemoteNotify(func(ev LeaseExpiryEvent) { events = append(events, ev) })
	term := promote(t, cs, DefaultNodeLeaseTTL)

	if _, demoted := cs.CheckLeaseExpiry(); demoted {
		t.Fatalf("租约未过期时不应降级")
	}
	fc.Advance(DefaultNodeLeaseTTL + time.Second)
	ev, demoted := cs.CheckLeaseExpiry()
	if !demoted {
		t.Fatalf("租约过期应主动自降级")
	}
	if ev.SelfID != "n1" || ev.Term != term {
		t.Fatalf("降级事件字段不符：%+v（期望 self=n1 term=%d）", ev, term)
	}
	if len(events) != 1 {
		t.Fatalf("降级回调应触发 1 次，实际 %d 次", len(events))
	}
	if obs := cs.Observe(); obs.Role != ConsensusFollower.String() {
		t.Fatalf("降级后角色应为 follower，实际 %v", obs.Role)
	}
	if cs.CanWrite() {
		t.Fatalf("降级后不得再有写权")
	}
	if _, again := cs.CheckLeaseExpiry(); again {
		t.Fatalf("非 leader 再检查不应重复报降级")
	}
}

// TestLeaseSelfDemoteOffKeepsPassive off 档保持 P1 被动降级：CheckLeaseExpiry 零行为。
func TestLeaseSelfDemoteOffKeepsPassive(t *testing.T) {
	cs, _, fc := newHardenedState(t, "n1", ElectionOptions{})
	var called int
	cs.SetDemoteNotify(func(LeaseExpiryEvent) { called++ })
	promote(t, cs, DefaultNodeLeaseTTL)
	fc.Advance(DefaultNodeLeaseTTL + time.Second)

	if _, demoted := cs.CheckLeaseExpiry(); demoted {
		t.Fatalf("开关关闭时 CheckLeaseExpiry 不应降级")
	}
	if called != 0 {
		t.Fatalf("开关关闭时不应触发降级回调，实际 %d 次", called)
	}
	if obs := cs.Observe(); obs.Role != ConsensusLeader.String() {
		t.Fatalf("开关关闭时角色应保持 leader（被动语义），实际 %v", obs.Role)
	}
	// 写请求进来时才惰性降级，与 P1 一致。
	if cs.CanWrite() {
		t.Fatalf("过期租约不得可写")
	}
}

// TestLeaseWatchdogDemotesExpiredLeader 看门狗路径：租约过期后无需外部触发即自降级。
func TestLeaseWatchdogDemotesExpiredLeader(t *testing.T) {
	cs := newTestState(t, "n1", &memTermStore{}) // 真实时钟：看门狗依赖 ticker
	cs.SetLeaseTTL(150 * time.Millisecond)       // 看门狗周期取 ttl/3，受 100ms 下限约束
	cs.SetElectionOptions(ElectionOptions{LeaseSelfDemote: true})
	promote(t, cs, 50*time.Millisecond)

	stop := cs.StartLeaseWatchdog(nil)
	if stop == nil {
		t.Fatalf("开关开启时应返回可用的 stop 函数")
	}
	defer stop()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cs.Observe().Role == ConsensusFollower.String() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("看门狗未在 2s 内把过期 leader 降级，role=%v", cs.Observe().Role)
}

// TestLeaseWatchdogOffNoop 开关关闭时不启动看门狗（返回 nil）。
func TestLeaseWatchdogOffNoop(t *testing.T) {
	cs := newTestState(t, "n1", &memTermStore{})
	if stop := cs.StartLeaseWatchdog(nil); stop != nil {
		t.Fatalf("开关关闭时不应启动看门狗")
	}
}

// TestFenceHardeningTokenOnPromote 就任即签发令牌，令牌与 term 一致。
func TestFenceHardeningTokenOnPromote(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n1", ElectionOptions{FenceHardening: true})
	term := promote(t, cs, DefaultNodeLeaseTTL)

	if got := cs.FenceEpoch(); got != term {
		t.Fatalf("就任后 fenceEpoch 应等于 term=%d，实际 %d", term, got)
	}
	if err := cs.CheckFence(term); err != nil {
		t.Fatalf("持有正确令牌应允许写，实际 %v", err)
	}
	if err := cs.CheckFence(0); !errors.Is(err, ErrFenceStale) {
		t.Fatalf("空令牌应被判 stale，实际 %v", err)
	}
	if err := cs.CheckFence(term + 1); !errors.Is(err, ErrFenceStale) {
		t.Fatalf("伪造更高令牌应被判 stale，实际 %v", err)
	}
}

// TestFenceHardeningStaleOwnerRejected 观察到更高 term 后旧 owner 的令牌立刻失效。
func TestFenceHardeningStaleOwnerRejected(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n1", ElectionOptions{FenceHardening: true})
	term := promote(t, cs, DefaultNodeLeaseTTL)
	var fences []FenceEvent
	cs.SetFenceNotify(func(ev FenceEvent) { fences = append(fences, ev) })

	cs.HandleTermNotify(NodeTermNotify{Term: term + 2, Leader: "n2"})
	if cs.FencedEpoch() != term+2 {
		t.Fatalf("强化档下栅栏水位应抬到 %d，实际 %d", term+2, cs.FencedEpoch())
	}
	if len(fences) != 1 || fences[0].ObservedTerm != term+2 {
		t.Fatalf("应触发一次 fencing 回调且 ObservedTerm=%d，实际 %+v", term+2, fences)
	}
	if err := cs.CheckFence(term); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("已被更高 term 接管后旧 owner 应判 ErrNotOwner，实际 %v", err)
	}
}

// TestFenceHardeningOffKeepsPassive Semantics off 档：不抬水位、不校验令牌。
func TestFenceHardeningOffKeepsPassiveSemantics(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n1", ElectionOptions{})
	term := promote(t, cs, DefaultNodeLeaseTTL)
	cs.HandleTermNotify(NodeTermNotify{Term: term + 2, Leader: "n2"})
	if cs.FencedEpoch() != 0 {
		t.Fatalf("off 档不应推进栅栏水位，实际 %d", cs.FencedEpoch())
	}

	// 重新就任后，off 档下传任意 epoch 都应放行（P1 语义）。
	req, err := cs.StartElection()
	if err != nil {
		t.Fatalf("StartElection 失败: %v", err)
	}
	if err := cs.BecomeLeader(req.Term, DefaultNodeLeaseTTL); err != nil {
		t.Fatalf("BecomeLeader 失败: %v", err)
	}
	if err := cs.CheckFence(12345); err != nil {
		t.Fatalf("off 档不应校验令牌，实际 %v", err)
	}
}

// TestObserveCarriesElectionFlags 观测输出带 P3 字段，便于现场核对开关是否生效。
func TestObserveCarriesElectionFlags(t *testing.T) {
	cs, _, _ := newHardenedState(t, "n1", ElectionOptions{PreVote: true, Priority: true})
	cs.SetPriority(PriorityDataComplete)
	obs := cs.Observe()
	if obs.Priority != PriorityDataComplete {
		t.Fatalf("Observe.Priority 应为 %d，实际 %d", PriorityDataComplete, obs.Priority)
	}
	if !strings.Contains(obs.Election, "prevote=true") || !strings.Contains(obs.Election, "priority=true") {
		t.Fatalf("Observe.Election 应反映开关，实际 %q", obs.Election)
	}

	off := newTestState(t, "n9", &memTermStore{})
	if o := off.Observe(); o.Priority != PriorityDegraded || o.FenceEpoch != 0 || o.FencedEpoch != 0 {
		t.Fatalf("off 档观测值应为零值形态，实际 %+v", o)
	}
}

// TestElectionHardeningWithQuorumIntegration PreVote 通过与真投票串联后仍能选出 leader，
// 且预投票不产生额外 term 抬升（同 term 内完成）。
func TestElectionHardeningWithQuorumIntegration(t *testing.T) {
	opts := ElectionOptions{PreVote: true, Priority: true}
	cs1, _, _ := newHardenedState(t, "n1", opts)
	cs2, _, _ := newHardenedState(t, "n2", opts)
	cs3, _, _ := newHardenedState(t, "n3", opts)
	cs1.SetPriority(PriorityDataComplete)
	cs2.SetPriority(PriorityDataComplete)
	cs3.SetPriority(PriorityDataComplete)

	pre, err := cs1.StartPreVote()
	if err != nil {
		t.Fatalf("预投票发起失败: %v", err)
	}
	pre1 := cs2.HandlePreVote(pre)
	pre2 := cs3.HandlePreVote(pre)
	if !TallyVotes(3, pre.Term, []NodeVoteResp{pre1, pre2}).Leader {
		t.Fatalf("预投票应能在三节点达成多数派：%+v %+v", pre1, pre2)
	}
	if cs2.term != 0 || cs3.term != 0 {
		t.Fatalf("预投票不得推进接收方 term：n2=%d n3=%d", cs2.term, cs3.term)
	}

	req, err := cs1.StartElection()
	if err != nil {
		t.Fatalf("StartElection 失败: %v", err)
	}
	v1 := cs2.HandleVote(req)
	v2 := cs3.HandleVote(req)
	tally := TallyVotes(3, req.Term, []NodeVoteResp{v1, v2})
	if !tally.Leader {
		t.Fatalf("真投票应达成多数派：%+v %+v", v1, v2)
	}
	if err := cs1.BecomeLeader(req.Term, DefaultNodeLeaseTTL); err != nil {
		t.Fatalf("BecomeLeader 失败: %v", err)
	}
	if !cs1.CanWrite() {
		t.Fatalf("当选后应具备写权")
	}
}

// TestSetElectionOptionsPendingUntilConsensus 状态机缺位时下发开关不报错，
// 记为挂起值；SetConsensus 装配后必须补应用，避免"配置层 SET 成功但没生效"。
func TestSetElectionOptionsPendingUntilConsensus(t *testing.T) {
	srv := &Server{}
	if _, ok := srv.PendingElectionOptions(); ok {
		t.Fatalf("从未下发时不应有挂起值")
	}
	off := ElectionOptions{}
	if srv.SetElectionOptions(off) {
		t.Fatalf("状态机缺位时 SetElectionOptions 应返回 false")
	}
	opts := ElectionOptions{PreVote: true, FenceHardening: true, LeaseSelfDemote: true}
	if srv.SetElectionOptions(opts) {
		t.Fatalf("状态机缺位时 SetElectionOptions 应返回 false")
	}
	got, ok := srv.PendingElectionOptions()
	if !ok || !got.PreVote || !got.FenceHardening || !got.LeaseSelfDemote {
		t.Fatalf("挂起值 = %+v ok=%v, want 三个开关打开", got, ok)
	}

	cs := newTestState(t, "n1", &memTermStore{})
	srv.SetConsensus(cs)
	if o := cs.ElectionOptions(); !o.PreVote || !o.FenceHardening || !o.LeaseSelfDemote {
		t.Fatalf("SetConsensus 未补应用挂起开关，实际 %+v", o)
	}

	// 已装配后再下发：直接生效并返回 true。
	close1 := ElectionOptions{}
	if !srv.SetElectionOptions(close1) {
		t.Fatalf("状态机已装配时 SetElectionOptions 应返回 true")
	}
	if o := cs.ElectionOptions(); o.PreVote || o.FenceHardening || o.LeaseSelfDemote {
		t.Fatalf("关闭后状态机应回全关，实际 %+v", o)
	}
}
