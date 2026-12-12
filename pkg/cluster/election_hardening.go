package cluster

// v2.6.0 P3：选举强化（PreVote / 节点优先级 / owner lease 过期主动自降级 / fencing 强化）。
//
// 全部新行为由 ElectionOptions 的四个开关控制，**默认全关**：关闭时状态机
// 与 P1/P2 完全一致（不读优先级、不主动降级、fencing 仍是"收到更高 term
// 才降级"的被动语义），既有套件零回归。
//
// 设计约束（沿用立项书 §5.4 / §5.6）：
//  1. **不新增帧号**：PreVote 复用 51/52 帧，用 NodeVoteReq.PreVote 标记。
//     旧节点反序列化 JSON 会忽略未知字段，其回执按"普通拉票已授予"处理；
//     方向是安全的——预投票处理**只读**，不动 term、不动票、不落盘，
//     因此单边升级不会把有效 leader 顶掉，也不会产生丢票。
//  2. **不触碰写路径**：本文件只提供判定接口（CheckFence / ConditionalWriteTarget），
//     P4 翻默认值时再由 db 层消费。
//  3. **优先级只影响是否授予票**，不改多数派门槛（仍由 QuorumSize 决定），
//     避免出现"少数派即可当选"的新安全洞。
//  4. **自降级是单向的**：降级后必须重新走 StartElection 才能拿回写权，
//     绝不自行续命（与 P1 RenewLease 的口径一致）。

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// 节点优先级：data-complete 节点优先成为 owner（立项书 §5.4）。
const (
	// PriorityDegraded 日志未追平 / 正在追赶的节点。仍需可被选：
	// 否则三节点里挂掉一个 data-complete 节点就永久失去 owner。
	PriorityDegraded uint32 = 1
	// PriorityDataComplete 日志已追平 committedSeq 的节点：优先当选。
	PriorityDataComplete uint32 = 2
)

var (
	// ErrLeaderAlive 预投票被拒：本节点已知 leader 的租约仍在有效期内，
	// 此时发起竞选只会造成无谓轮换（分区恢复场景的核心保护）。
	ErrLeaderAlive = errors.New("cluster: leader lease still alive")
	// ErrPreVoteDisabled 预投票开关（ha_election_prevote）未开启。
	ErrPreVoteDisabled = errors.New("cluster: ha_election_prevote is off")
	// ErrFenceStale 写入方持有的 fencing 令牌已过期（有更高 term 的 owner 上任过）。
	ErrFenceStale = errors.New("cluster: fencing token is stale")
	// ErrNotOwner 本节点已不是当前 owner（角色非 leader）。
	ErrNotOwner = errors.New("cluster: node is not the current owner")
	// ErrLocalLeaseExpired 本节点作为 owner 的租约已过期。
	ErrLocalLeaseExpired = errors.New("cluster: owner lease expired")
)

// ElectionOptions P3 选举强化开关集合（**默认全关**）。
//
// 四个开关相互独立，可单独打开：P4 才把 PreVote / 优先级 / 自降级 /
// fencing 一起翻为生产推荐值；在此之前任意组合都必须能安全运行。
type ElectionOptions struct {
	// PreVote 开启预投票：分区恢复的节点先用"只读拉票"试探多数派，
	// 拿不到多数派就不推进 term，避免把健康 leader 顶掉。
	PreVote bool
	// Priority 开启优先级裁决：低优先级候选拿不到 data-complete 节点的票。
	Priority bool
	// LeaseSelfDemote 开启租约看门狗语义：lease 过期立即主动自降只读，
	// 不等下一次写请求触发惰性降级。
	LeaseSelfDemote bool
	// FenceHardening 开启 fencing 强化：更高 term 一经观察即推进栅栏水位，
	// 陈旧 owner 的写入令牌立刻失效（落盘失败也不阻断水位推进）。
	FenceHardening bool
}

// DefaultElectionOptions 返回全关的默认开关（= P1/P2 语义）。
func DefaultElectionOptions() ElectionOptions { return ElectionOptions{} }

// Enabled 报告是否有任一开关被打开。
func (o ElectionOptions) Enabled() bool {
	return o.PreVote || o.Priority || o.LeaseSelfDemote || o.FenceHardening
}

// String 用于日志与观测输出（便于现场确认"到底开了哪几个"）。
func (o ElectionOptions) String() string {
	return fmt.Sprintf("prevote=%t priority=%t lease_self_demote=%t fence_hardening=%t",
		o.PreVote, o.Priority, o.LeaseSelfDemote, o.FenceHardening)
}

// LeaseExpiryEvent 描述一次"owner lease 过期 → 主动自降级"。
type LeaseExpiryEvent struct {
	SelfID string
	// Term 降级时本节点所处的 term。
	Term uint64
	// FenceEpoch 降级前签发过的 fencing 令牌（0 表示从未就任）。
	FenceEpoch uint64
	At         time.Time
}

// FenceEvent 描述一次 fencing 水位推进（观察到更高 term）。
type FenceEvent struct {
	SelfID string
	// Term 本节点当前 term。
	Term uint64
	// ObservedTerm 触发水位推进的更高 term。
	ObservedTerm uint64
	// Leader 随更高 term 一起通告的 leader（可能为空）。
	Leader string
	At     time.Time
}

// SetElectionOptions 设置 P3 选举强化开关（运行期可切，切回全关即回 P1 语义）。
func (cs *ConsensusState) SetElectionOptions(o ElectionOptions) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.opts = o
}

// ElectionOptions 返回当前开关集合。
func (cs *ConsensusState) ElectionOptions() ElectionOptions {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.opts
}

// SetPriority 设置本节点优先级（默认 PriorityDegraded，与 P1 行为等价）。
//
// 上层用日志游标判定：lastSeq 已追平 committedSeq 的节点设 PriorityDataComplete。
func (cs *ConsensusState) SetPriority(p uint32) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if p == 0 {
		p = PriorityDegraded
	}
	cs.priority = p
}

// Priority 返回本节点优先级。
func (cs *ConsensusState) Priority() uint32 {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.priority
}

// SetDemoteNotify 注册主动降级回调（仅 LeaseSelfDemote 开启时触发）。
//
// 回调在**锁外**调用，实现方不得反向调用 ConsensusState 的阻塞方法占用锁。
func (cs *ConsensusState) SetDemoteNotify(fn func(LeaseExpiryEvent)) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.onDemote = fn
}

// SetFenceNotify 注册 fencing 水位推进回调（仅 FenceHardening 开启时触发）。
//
// 上层可用它把"我看到了更高 term"广播给陈旧 owner（复用 epoch 广播通道）。
// 回调同样在锁外调用。
func (cs *ConsensusState) SetFenceNotify(fn func(FenceEvent)) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.onFence = fn
}

// StartPreVote 发起一轮预投票（PreVote）。
//
// 与 StartElection 的关键差别：**不推进 term、不投票、不落盘**。
// 返回的请求带 Term=本地 term+1，仅用于让多数派回答"是否愿意投给你"。
// 只有拿到多数派预投票后，调用方才允许 StartElection 真投票。
//
// 已知 leader 租约未过期时直接拒绝（ErrLeaderAlive）：这是"分区恢复后
// 无谓抢主"的第一道闸门，第二道在 HandlePreVote 的接收侧。
func (cs *ConsensusState) StartPreVote() (NodeVoteReq, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if !cs.opts.PreVote {
		return NodeVoteReq{}, ErrPreVoteDisabled
	}
	now := cs.now()
	if cs.knownLeaderAliveLocked(now) {
		return NodeVoteReq{}, fmt.Errorf("%w（leader=%s，剩余 %s，本机 term=%d）",
			ErrLeaderAlive, cs.leader, cs.leaderUntil.Sub(now), cs.term)
	}
	return NodeVoteReq{
		Term:       cs.term + 1,
		Candidate:  cs.selfID,
		LastSeq:    cs.lastSeq,
		LastTerm:   cs.lastTerm,
		LeaseTTLMs: cs.leaseTTL.Milliseconds(),
		PreVote:    true,
		Priority:   cs.priority,
	}, nil
}

// HandlePreVote 处理入向预投票请求（多数派侧逻辑，**只读**）。
//
// 严格不修改任何状态：不推进 term、不记录投票、不刷新 grantedUntil。
// 这是 PreVote 的全部价值所在——被拒的候选不会把集群 term 抬高，
// 因此不会触发健康 leader 的被动降级。
func (cs *ConsensusState) HandlePreVote(req NodeVoteReq) NodeVoteResp {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	resp := NodeVoteResp{Term: cs.term, Voter: cs.selfID, PreVote: true}
	if req.Term == 0 || req.Candidate == "" {
		resp.Err = "bad request"
		return resp
	}
	// 预投票不推进 term，因此只接受严格更高的 term；同 term 说明对端
	// 已在本轮投过票（或已就任），无需再预投。
	if req.Term <= cs.term {
		resp.Err = "stale term"
		return resp
	}
	now := cs.now()
	// 闸门一：本节点已知 leader 租约仍有效 → 不预投（防无谓抢主）。
	if cs.knownLeaderAliveLocked(now) && cs.leader != req.Candidate {
		resp.Granted = false
		resp.Err = "leader alive"
		return resp
	}
	// 闸门二：窗口内刚把租约授予别人 → 不预投（与 HandleVote 同口径）。
	if cs.grantedTo != "" && cs.grantedTo != req.Candidate && now.Before(cs.grantedUntil) {
		resp.Err = "lease held"
		return resp
	}
	// 闸门三：日志落后不预投（预投票不能绕过 up-to-date 判定）。
	if !cs.logUpToDateLocked(req.LastTerm, req.LastSeq) {
		resp.Err = "log behind"
		return resp
	}
	// 闸门四：优先级裁决（仅 ha_election_priority 开启时生效）。
	if reason := cs.priorityRejectLocked(req); reason != "" {
		resp.Err = reason
		return resp
	}
	resp.Granted = true
	return resp
}

// CheckLeaseExpiry 检查 owner lease 是否已过期并**主动自降级**（P3）。
//
// 与 P1 的惰性降级（写请求进来才发现过期）不同：这里由看门狗周期调用，
// 保证"租约一过期就不再是 owner"，把双主窗口压到租约时长以内。
// 开关关闭或本节点不是 leader 时返回 false（零行为变化）。
func (cs *ConsensusState) CheckLeaseExpiry() (LeaseExpiryEvent, bool) {
	cs.mu.Lock()
	if !cs.opts.LeaseSelfDemote || cs.role != ConsensusLeader {
		cs.mu.Unlock()
		return LeaseExpiryEvent{}, false
	}
	now := cs.now()
	if !cs.leaseUntil.IsZero() && now.Before(cs.leaseUntil) {
		cs.mu.Unlock()
		return LeaseExpiryEvent{}, false
	}
	ev := cs.demoteLocked(now)
	cb := cs.onDemote
	cs.mu.Unlock()
	if cb != nil {
		cb(ev)
	}
	return ev, true
}

// StartLeaseWatchdog 启动租约看门狗：租约到期即主动自降级（P3）。
//
// 开关关闭时返回 nil 且不启动 goroutine（零行为变化）。stop 可为 nil。
// 返回的函数用于停止看门狗（幂等）。
func (cs *ConsensusState) StartLeaseWatchdog(stop <-chan struct{}) func() {
	cs.mu.Lock()
	if !cs.opts.LeaseSelfDemote {
		cs.mu.Unlock()
		return nil
	}
	interval := cs.leaseTTL / nodeLeaseRenewDiv
	if interval < nodeLeaseRenewFloor {
		interval = nodeLeaseRenewFloor
	}
	cs.mu.Unlock()

	quit := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tk := time.NewTicker(interval)
		defer tk.Stop()
		for {
			select {
			case <-quit:
				return
			case <-stop:
				return
			case <-tk.C:
				cs.CheckLeaseExpiry()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(quit)
			<-done
		})
	}
}

// FenceEpoch 返回本节点当前签发的 fencing 令牌（非 leader 为 0）。
func (cs *ConsensusState) FenceEpoch() uint64 {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.fenceEpoch
}

// FencedEpoch 返回本节点已观察到的最高 fencing 水位。
//
// 水位只会单调上升：即使推进它的是一次落盘失败的通告，也照样推进——
// 栅栏宁严不松，否则陈旧 owner 就能借落盘异常继续写。
func (cs *ConsensusState) FencedEpoch() uint64 {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.fencedEpoch
}

// CheckFence 校验写入方持有的 fencing 令牌是否仍然有效（fencing 强化）。
//
// 返回 nil 才允许提交写。三种拒绝原因可区分：
//   - ErrNotOwner：本节点已不是 owner（角色非 leader）；
//   - ErrLocalLeaseExpired：租约已过期（应立即走 CheckLeaseExpiry 降级）；
//   - ErrFenceStale：令牌与当前 term 不符，或本节点已观察到更高 term。
//
// 开关关闭时退化为 P1 语义（只看角色 + 租约），保证 off 档零行为变化。
func (cs *ConsensusState) CheckFence(epoch uint64) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	if cs.role != ConsensusLeader {
		return ErrNotOwner
	}
	if cs.leaseUntil.IsZero() || !cs.now().Before(cs.leaseUntil) {
		return ErrLocalLeaseExpired
	}
	if !cs.opts.FenceHardening {
		return nil
	}
	if epoch == 0 || epoch != cs.fenceEpoch {
		return ErrFenceStale
	}
	if cs.fencedEpoch > cs.term {
		return ErrFenceStale
	}
	return nil
}

// knownLeaderAliveLocked 报告本节点是否掌握"leader 租约仍有效"的知识。
// 只用于 PreVote 抑制，不参与任何安全性判定。
func (cs *ConsensusState) knownLeaderAliveLocked(now time.Time) bool {
	if cs.leader == "" || cs.leader == cs.selfID {
		return false
	}
	return now.Before(cs.leaderUntil)
}

// priorityRejectLocked 优先级裁决：返回非空字符串表示应拒绝该候选。
//
// 规则刻意保守，只做"单向下压"：
//   - 开关关闭 → 不裁决（P1 语义）；
//   - 候选优先级 >= 本节点 → 通票；
//   - 本节点自己不是 data-complete → 通票（自己都没资格，无权挑人）；
//   - 本节点日志落后于候选 → 通票（避免"高优先级但日志陈旧"永久阻塞选举）；
//   - 否则拒绝：data-complete 节点只给同等或更高优先级的候选投票。
func (cs *ConsensusState) priorityRejectLocked(req NodeVoteReq) string {
	if !cs.opts.Priority {
		return ""
	}
	if req.Priority >= cs.priority {
		return ""
	}
	if cs.priority < PriorityDataComplete {
		return ""
	}
	if !cs.logUpToDateLocked(req.LastTerm, req.LastSeq) {
		return ""
	}
	return fmt.Sprintf("priority lower（candidate=%d self=%d）", req.Priority, cs.priority)
}

// demoteLocked 执行"租约过期 → 自降级 + 栅栏失效"（调用方持锁）。
func (cs *ConsensusState) demoteLocked(now time.Time) LeaseExpiryEvent {
	ev := LeaseExpiryEvent{
		SelfID:     cs.selfID,
		Term:       cs.term,
		FenceEpoch: cs.fenceEpoch,
		At:         now,
	}
	cs.role = ConsensusFollower
	cs.leader = ""
	cs.leaseUntil = time.Time{}
	cs.fenceEpoch = 0
	if cs.opts.FenceHardening && cs.term > cs.fencedEpoch {
		cs.fencedEpoch = cs.term
	}
	return ev
}

// noteFenceLocked 推进 fencing 水位（调用方持锁）；返回是否需要对外通告。
//
// 只在 FenceHardening 开启且观察到**更高** term 时推进。
func (cs *ConsensusState) noteFenceLocked(term uint64, leader string) (FenceEvent, bool) {
	if !cs.opts.FenceHardening || term == 0 || term <= cs.fencedEpoch {
		return FenceEvent{}, false
	}
	cs.fencedEpoch = term
	return FenceEvent{
		SelfID:       cs.selfID,
		Term:         cs.term,
		ObservedTerm: term,
		Leader:       leader,
		At:           cs.now(),
	}, true
}
