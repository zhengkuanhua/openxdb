package cluster

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// v2.6.0 P1：一致性协议骨架（term / 投票 / 租约 状态机 + 持久化）。
//
// 立项依据：docs/ARCH_20261210_v2.6.0_P0一致性协议立项.md（P0 代码证据盘点）。
// P0 盘点的结论是"能力已实现、写路径未接线"：pkg/replication 的
// ModeSemiSync / ModeSync 与 WaitAck 均已存在，但 pkg/db/ha_region_sync.go
// 的 commitHookAppend 落 binlog 后直接返回，等待 ACK 的唯一调用点在
// pkg/db/db.go 的补偿通道；升主路径（pkg/db/ha.go）也不做 term 校验与
// 日志匹配。结果是"提交即成功"，主崩溃时已对外可见的数据可能只落在
// 单机 binlog，尚未落到多数派。
//
// 本文件是 P1 的**骨架**：只提供可独立单测的状态机与持久化，不碰写路径。
//  1. term 单调推进，同 term 每节点最多投一票，且**投票前先落盘**——
//     重启后不得对同 term 二次投票（这是"同 term 至多一个 leader"的唯一保证）；
//  2. 候选必须自投 + 拿到多数派票才可 BecomeLeader，就任同时开启本地租约；
//  3. 多数派在授予租约的有效期内拒绝把票投给其它候选（双主互斥的加速护栏，
//     正确性仍由 1 保证，租约只影响收敛速度与陈旧读窗口）；
//  4. 收到更高 term（投票请求 / 心跳通告 / 显式 StepDown）立即降级并清空租约。
//
// 租约的有效期一律用**本地单调视角的时长**表达（now + TTL），不比较任何
// 跨节点绝对时间戳，因此不依赖时钟同步——与 tso_lease.go 的时钟无关性
// 处理保持一致。
//
// 边界（P1 验收范围）：本文件不读写数据库、不改 binlog 格式（binlog v3 属 P2）、
// 不改 SQL 写路径、不改任何默认开关。只有上层显式装配（Server.SetConsensus）
// 后帧才会被处理；未装配时既有行为逐字不变（零回归）。

// ConsensusRole 节点在本协议中的角色。
type ConsensusRole uint8

const (
	// ConsensusFollower 跟随者（默认角色）。
	ConsensusFollower ConsensusRole = iota
	// ConsensusCandidate 拉票中的候选。
	ConsensusCandidate
	// ConsensusLeader 持有租约的 leader。
	ConsensusLeader
)

// String 角色名（日志与观测输出用）。
func (r ConsensusRole) String() string {
	switch r {
	case ConsensusCandidate:
		return "candidate"
	case ConsensusLeader:
		return "leader"
	default:
		return "follower"
	}
}

// 节点租约默认参数（与 TSO 租约同量级，便于运维体感一致）。
const (
	// DefaultNodeLeaseTTL 默认节点租约有效期：leader 失联后最迟 TTL 可被接管。
	DefaultNodeLeaseTTL = 10 * time.Second
	// DefaultNodeLeaseRenew 默认续约间隔（TTL 的 1/3，容忍两次续约失败）。
	DefaultNodeLeaseRenew = 3 * time.Second
	// nodeLeaseRenewDiv 续约间隔 = TTL / nodeLeaseRenewDiv。
	nodeLeaseRenewDiv = 3
	// nodeLeaseRenewFloor 续约间隔下限，避免小 TTL 打成忙等。
	nodeLeaseRenewFloor = 100 * time.Millisecond
)

// TermSnapshot 需要跨重启保留的协议状态（持久化载荷）。
//
// 只持久化"丢了就会违反安全性"的字段：Term 与 VotedFor。
// 日志游标（LastSeq/LastTerm/CommittedSeq）由 P2 的日志层推进，
// 一并落盘以便重启后仍能做 up-to-date 判定；租约窗口不落盘——
// 重启即视为"没有租约"，是保守方向（少一票，不会多一票）。
type TermSnapshot struct {
	Term         uint64 `json:"term"`
	VotedFor     string `json:"voted_for,omitempty"`
	LastSeq      uint64 `json:"last_seq,omitempty"`
	LastTerm     uint64 `json:"last_term,omitempty"`
	CommittedSeq uint64 `json:"committed_seq,omitempty"`
}

// TermStore 协议状态持久化接口（便于单测注入内存实现）。
type TermStore interface {
	// Load 读取已落盘状态；文件不存在返回零值且 err=nil。
	Load() (TermSnapshot, error)
	// Save 落盘状态；返回错误表示未持久化，调用方必须放弃本次投票。
	Save(snap TermSnapshot) error
}

// FileTermStore 基于文件的协议状态存储（原子替换：临时文件 + fsync + rename）。
type FileTermStore struct {
	path string
}

// NewFileTermStore 创建文件存储；path 通常是 <datadir>/consensus.term。
func NewFileTermStore(path string) *FileTermStore { return &FileTermStore{path: path} }

// Path 返回底层文件路径（日志与测试用）。
func (s *FileTermStore) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

// Load 读取状态。文件不存在或为空视为"从未投票"（零值）。
// 内容损坏时返回错误而非静默重置：静默重置会让本节点在同 term 二次投票，
// 直接破坏"同 term 至多一个 leader"，必须让上层决定人工介入。
func (s *FileTermStore) Load() (TermSnapshot, error) {
	var snap TermSnapshot
	if s == nil || s.path == "" {
		return snap, nil
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return snap, nil
		}
		return snap, fmt.Errorf("cluster: 读取协议状态失败（%s）: %w", s.path, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return snap, nil
	}
	if err := json.Unmarshal(raw, &snap); err != nil {
		return TermSnapshot{}, fmt.Errorf("cluster: 协议状态文件损坏（%s）: %w", s.path, err)
	}
	return snap, nil
}

// Save 原子落盘：写临时文件 → fsync → rename 覆盖。
// 任一步失败都返回错误，投票路径据此拒绝投票：宁可少一票也不能
// 让"已投出的票"在重启后消失。
func (s *FileTermStore) Save(snap TermSnapshot) error {
	if s == nil || s.path == "" {
		return errors.New("cluster: 协议状态路径未设置")
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("cluster: 序列化协议状态失败: %w", err)
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("cluster: 创建协议状态目录失败（%s）: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".consensus-*.tmp")
	if err != nil {
		return fmt.Errorf("cluster: 创建临时协议状态文件失败: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpName)
	}
	if _, err := tmp.Write(raw); err != nil {
		cleanup()
		return fmt.Errorf("cluster: 写入协议状态失败: %w", err)
	}
	// fsync 后再 rename：保证 rename 生效时数据已在盘上，掉电不会留下空文件。
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("cluster: 同步协议状态失败: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("cluster: 关闭临时协议状态文件失败: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("cluster: 替换协议状态文件失败（%s）: %w", s.path, err)
	}
	return nil
}

// ConsensusState 单节点的协议状态机（P1 骨架）。
//
// 并发：所有导出方法自带锁，可被网络帧处理与后台租约任务并发调用。
// 时间：内部持有可注入的时钟（SetClock），单测据此模拟租约过期。
type ConsensusState struct {
	mu     sync.Mutex
	selfID string
	store  TermStore
	now    func() time.Time

	// term 当前任期（单调不减，持久化）。
	term uint64
	// votedFor 本 term 已投票给谁（持久化；空串表示未投）。
	votedFor string
	// role 本节点角色（内存态，重启回 follower）。
	role ConsensusRole
	// leader 本节点认定的当前 leader（内存态，仅用于观测与降级）。
	leader string

	// 日志游标（P2 由日志层推进；P1 仅供 up-to-date 判定与观测）。
	lastSeq      uint64
	lastTerm     uint64
	committedSeq uint64

	// leaseTTL 本节点发起选举时请求的租约时长。
	leaseTTL time.Duration
	// leaseUntil 本节点作为 leader 的租约到期时刻（零值=无租约）。
	leaseUntil time.Time
	// grantedTo/grantedUntil 本节点（作为多数派一员）已授予的租约对象与到期时刻。
	// 只影响"是否能再投给别人"，不参与安全性证明。
	grantedTo    string
	grantedUntil time.Time
	// persistFails 持久化失败累计（观测：落盘异常会让本节点拒绝投票）。
	persistFails atomic.Int64

	// ---- v2.6.0 P3 选举强化（默认全关，关闭时下列字段不参与任何判定）----
	// opts 选举强化开关（PreVote / 优先级 / 主动自降级 / fencing 强化）。
	opts ElectionOptions
	// priority 本节点优先级（PriorityDataComplete / PriorityDegraded）。
	priority uint32
	// leaderUntil 已知 leader 的租约到期时刻（PreVote 抑制用；零值=未知）。
	// 只是"少发起一轮无谓竞选"的优化，不参与安全性判定。
	leaderUntil time.Time
	// fenceEpoch 本节点就任 leader 时签发的 fencing 令牌（等于就任 term）。
	fenceEpoch uint64
	// fencedEpoch 本节点已观察到的最高 fencing 水位（单调不减）。
	fencedEpoch uint64
	// onDemote 主动降级回调（仅在锁外调用，避免反向占锁）。
	onDemote func(LeaseExpiryEvent)
	// onFence fencing 水位推进回调（仅在锁外调用）。
	onFence func(FenceEvent)
}

// NewConsensusState 创建状态机并从 store 恢复已落盘的 term/votedFor。
// store 为 nil 时退化为纯内存模式（仅单测可用：重启会丢失投票记录）。
// Load 失败（文件损坏）直接返回错误，由上层决定人工介入，不静默重置。
func NewConsensusState(selfID string, store TermStore) (*ConsensusState, error) {
	cs := &ConsensusState{
		selfID:   selfID,
		store:    store,
		now:      time.Now,
		leaseTTL: DefaultNodeLeaseTTL,
		// P3：默认全关 + 默认降级优先级（= P1 行为，任何开关都不会被隐式打开）。
		opts:     DefaultElectionOptions(),
		priority: PriorityDegraded,
	}
	if store != nil {
		snap, err := store.Load()
		if err != nil {
			return nil, err
		}
		cs.term = snap.Term
		cs.votedFor = snap.VotedFor
		cs.lastSeq = snap.LastSeq
		cs.lastTerm = snap.LastTerm
		cs.committedSeq = snap.CommittedSeq
	}
	return cs, nil
}

// SetClock 注入时钟（仅测试：模拟租约到期与续约）。
func (cs *ConsensusState) SetClock(fn func() time.Time) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if fn != nil {
		cs.now = fn
	}
}

// SetLeaseTTL 设置本节点发起选举时请求的租约时长（<=0 取默认值）。
// P1 默认不装配（保持默认值），P3 由配置项接线。
func (cs *ConsensusState) SetLeaseTTL(ttl time.Duration) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if ttl <= 0 {
		ttl = DefaultNodeLeaseTTL
	}
	cs.leaseTTL = ttl
}

// LeaseTTL 返回当前租约时长。
func (cs *ConsensusState) LeaseTTL() time.Duration {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.leaseTTL
}

// PersistFails 返回持久化失败累计次数（观测用）。
func (cs *ConsensusState) PersistFails() int64 {
	if cs == nil {
		return 0
	}
	return cs.persistFails.Load()
}

// snapshotLocked 取当前可持久化状态（调用方持锁）。
func (cs *ConsensusState) snapshotLocked() TermSnapshot {
	return TermSnapshot{
		Term:         cs.term,
		VotedFor:     cs.votedFor,
		LastSeq:      cs.lastSeq,
		LastTerm:     cs.lastTerm,
		CommittedSeq: cs.committedSeq,
	}
}

// persistLocked 落盘当前状态（调用方持锁）。
// store 为 nil 表示纯内存模式，直接成功（仅单测）。
func (cs *ConsensusState) persistLocked() error {
	if cs.store == nil {
		return nil
	}
	if err := cs.store.Save(cs.snapshotLocked()); err != nil {
		cs.persistFails.Add(1)
		return err
	}
	return nil
}

// logUpToDateLocked 判定候选日志是否不落后于本机（Raft up-to-date 规则）。
// P1 骨架里日志游标恒为 0（未接日志层），判定恒真；P2 接入 binlog 序号后
// 才能真正拒绝落后者——这一步是"新主必须包含所有已提交条目"的前提。
func (cs *ConsensusState) logUpToDateLocked(candTerm, candSeq uint64) bool {
	if candTerm != cs.lastTerm {
		return candTerm > cs.lastTerm
	}
	return candSeq >= cs.lastSeq
}

// advanceTermLocked 推进到更高 term：清空本 term 投票、降级、清租约，并落盘。
// term 不能后退（调用方保证 term > cs.term）。
// 落盘失败时内存态已经推进（term 单调是硬要求），返回错误让上层放弃应答。
func (cs *ConsensusState) advanceTermLocked(term uint64, leader string) error {
	if term <= cs.term {
		return nil
	}
	cs.term = term
	cs.votedFor = ""
	cs.role = ConsensusFollower
	cs.leaseUntil = time.Time{}
	cs.leader = leader
	// P3：term 通告不携带 leader 剩余租约，这里按本地 TTL 记一个窗口，
	// 仅供 PreVote 抑制（已知 leader 大概率仍健康时不发起无谓抢主）。
	// 该字段不参与任何安全性判定，也不落盘。
	if leader != "" && leader != cs.selfID {
		cs.leaderUntil = cs.now().Add(cs.leaseTTL)
	} else {
		cs.leaderUntil = time.Time{}
	}
	// P3：term 一旦被推进，旧 term 签发的 fencing 令牌立刻作废；
	// 强化档下同时把栅栏水位抬到新 term（陈旧主即使没收到通告也写不进去）。
	cs.fenceEpoch = 0
	if cs.opts.FenceHardening && term > cs.fencedEpoch {
		cs.fencedEpoch = term
	}
	return cs.persistLocked()
}

// StartElection 发起一轮选举：term+1、投自己一票并**落盘**，返回待发送的拉票请求。
//
// 落盘失败返回错误且不返回请求：上层不得在未持久化自票的情况下拉票，
// 否则重启后可能在同 term 改投他人，导致同 term 两个 leader。
func (cs *ConsensusState) StartElection() (NodeVoteReq, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.term++
	cs.role = ConsensusCandidate
	cs.leader = ""
	cs.leaseUntil = time.Time{}
	prevVote := cs.votedFor
	cs.votedFor = cs.selfID
	if err := cs.persistLocked(); err != nil {
		cs.votedFor = prevVote
		return NodeVoteReq{}, fmt.Errorf("cluster: 选举前落盘失败（term=%d）: %w", cs.term, err)
	}
	return NodeVoteReq{
		Term:       cs.term,
		Candidate:  cs.selfID,
		LastSeq:    cs.lastSeq,
		LastTerm:   cs.lastTerm,
		LeaseTTLMs: cs.leaseTTL.Milliseconds(),
		// P3：把优先级随拉票请求带出（开关关闭时接收侧不读，行为不变）。
		Priority: cs.priority,
	}, nil
}

// HandleVote 处理入向拉票请求（多数派侧逻辑）。
//
// 顺序严格：校验 term → 推进 term/清票（先落盘）→ 同 term 重复投票拒绝
// → 租约互斥 → 日志新鲜度 → 记票并落盘 → 应答。
// 任何一步落盘失败都返回 Granted=false：投票记录不可丢。
func (cs *ConsensusState) HandleVote(req NodeVoteReq) NodeVoteResp {
	// P3 PreVote：预投票走只读分支，绝不能落到下面的记票/落盘逻辑。
	// 该分流**不受开关控制**——预投票处理本身不改任何状态，
	// 无论开关是否打开都安全，且这样单边升级也不会丢票。
	if req.PreVote {
		return cs.HandlePreVote(req)
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()

	resp := NodeVoteResp{Term: cs.term, Voter: cs.selfID}
	if req.Term == 0 || req.Candidate == "" {
		resp.Err = "bad request"
		return resp
	}
	if req.Term < cs.term {
		resp.Err = "stale term"
		return resp
	}
	if req.Term > cs.term {
		if err := cs.advanceTermLocked(req.Term, ""); err != nil {
			resp.Term = cs.term
			resp.Err = "persist term: " + err.Error()
			return resp
		}
	}
	resp.Term = cs.term
	// 同 term 已投给他人：绝不改票（安全性核心）。
	if cs.votedFor != "" && cs.votedFor != req.Candidate {
		resp.Err = "already voted"
		return resp
	}
	// 租约互斥：本节点在窗口内已把租约授予别人，窗口内不再授予新候选。
	if cs.grantedTo != "" && cs.grantedTo != req.Candidate && cs.now().Before(cs.grantedUntil) {
		resp.Err = "lease held"
		return resp
	}
	// 日志新鲜度：候选不得落后（P1 恒真，P2 生效）。
	if !cs.logUpToDateLocked(req.LastTerm, req.LastSeq) {
		resp.Err = "log behind"
		return resp
	}
	// P3 优先级裁决：低优先级候选拿不到 data-complete 节点的票。
	if reason := cs.priorityRejectLocked(req); reason != "" {
		resp.Err = reason
		return resp
	}
	prevVote := cs.votedFor
	cs.votedFor = req.Candidate
	if err := cs.persistLocked(); err != nil {
		cs.votedFor = prevVote
		resp.Err = "persist vote: " + err.Error()
		return resp
	}
	ttl := time.Duration(req.LeaseTTLMs) * time.Millisecond
	if ttl <= 0 {
		ttl = cs.leaseTTL
	}
	cs.grantedTo = req.Candidate
	cs.grantedUntil = cs.now().Add(ttl)
	resp.Granted = true
	return resp
}

// HandleLeaseRenew 处理 leader 的续约请求（多数派侧逻辑）。
//
// 只接受"本节点在本 term 投过其票"的 leader 续约：不接受未参与过的更高
// term，否则任意节点伪造高 term 就能延长租约、推翻正常 leader。
//
// P3 fencing 强化：更高 term 的续约被拒时顺手把本地栅栏水位抬到该 term
// 并通告上层——陈旧 owner 即便没收到 TermNotify，也不会再被这套续约放行。
func (cs *ConsensusState) HandleLeaseRenew(req NodeLeaseRenewReq) NodeLeaseResp {
	cs.mu.Lock()

	resp := NodeLeaseResp{Term: cs.term}
	if req.Leader == "" || req.Term == 0 {
		resp.Err = "bad request"
		cs.mu.Unlock()
		return resp
	}
	if req.Term < cs.term {
		resp.Err = "stale term"
		cs.mu.Unlock()
		return resp
	}
	if req.Term > cs.term {
		// 更高 term 需要走选举（重新拉票），续约不能推进 term。
		ev, fire := cs.noteFenceLocked(req.Term, req.Leader)
		cb := cs.onFence
		cs.mu.Unlock()
		if fire && cb != nil {
			cb(ev)
		}
		resp.Err = "unknown term"
		return resp
	}
	if cs.votedFor != req.Leader {
		resp.Err = "not voted for leader"
		cs.mu.Unlock()
		return resp
	}
	now := cs.now()
	if cs.grantedTo != "" && cs.grantedTo != req.Leader && now.Before(cs.grantedUntil) {
		resp.Err = "lease held"
		cs.mu.Unlock()
		return resp
	}
	ttl := time.Duration(req.LeaseTTLMs) * time.Millisecond
	if ttl <= 0 {
		ttl = cs.leaseTTL
	}
	cs.grantedTo = req.Leader
	cs.grantedUntil = now.Add(ttl)
	// 续约成功说明 leader 确实还活着：刷新本地"leader 租约有效"知识，
	// 供 PreVote 抑制使用（本节点就不会在这一窗口内发起无谓竞选）。
	if req.Leader != cs.selfID {
		cs.leader = req.Leader
		cs.leaderUntil = now.Add(ttl)
	}
	resp.OK = true
	cs.mu.Unlock()
	return resp
}

// HandleTermNotify 处理 leader 心跳 / term 通告（单向，无回执）。
// 返回本节点应答的 term：对端 term 落后时据此自降（见 P3 接线）。
//
// P3 两处增强（均不改变 P1 语义）：
//  1. 同 term 通告：记下"leader 租约到期时刻"，供 StartPreVote 抑制无谓竞选；
//  2. 更高 term 通告：fencing 强化档下推进栅栏水位并通告上层，
//     即使落盘失败也照样推进（栅栏宁严不松）。
func (cs *ConsensusState) HandleTermNotify(n NodeTermNotify) uint64 {
	cs.mu.Lock()
	if n.Term == 0 {
		term := cs.term
		cs.mu.Unlock()
		return term
	}
	if n.Term < cs.term {
		term := cs.term
		cs.mu.Unlock()
		return term
	}
	if n.Term == cs.term {
		if n.Leader != "" && n.Leader != cs.selfID && cs.role != ConsensusLeader {
			cs.leader = n.Leader
			// 心跳即续租：在 PreVote 眼里"leader 还活着"。
			cs.leaderUntil = cs.now().Add(cs.leaseTTL)
		}
		term := cs.term
		cs.mu.Unlock()
		return term
	}
	// 更高 term：无条件降级（陈旧主自降）。
	prevFenced := cs.fencedEpoch
	if err := cs.advanceTermLocked(n.Term, n.Leader); err != nil {
		log.Printf("cluster: 收到更高 term(%d) 通告但落盘失败（本机 %s）: %v", n.Term, cs.selfID, err)
	}
	term := cs.term
	fire := cs.opts.FenceHardening && cs.fencedEpoch > prevFenced
	ev := FenceEvent{
		SelfID:       cs.selfID,
		Term:         cs.term,
		ObservedTerm: n.Term,
		Leader:       n.Leader,
		At:           cs.now(),
	}
	cb := cs.onFence
	cs.mu.Unlock()
	if fire && cb != nil {
		cb(ev)
	}
	return term
}

// StepDown 显式降级（供上层在收到更高 term 的 RPC、或运维干预时调用）。
func (cs *ConsensusState) StepDown(term uint64, leader string) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.leaseUntil = time.Time{}
	if term <= cs.term {
		cs.role = ConsensusFollower
		if leader != "" && leader != cs.selfID {
			cs.leader = leader
		}
		return nil
	}
	return cs.advanceTermLocked(term, leader)
}

// BecomeLeader 在拿到多数派票后就任 leader：开启本地租约窗口。
//
// 调用前置：已 StartElection 并 TallyVotes 判定拿到多数派（见 consensus_vote.go）。
// 传入 term 小于本地 term 视为陈旧候选，直接拒绝（已被更高 term 推翻）。
func (cs *ConsensusState) BecomeLeader(term uint64, ttl time.Duration) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if term == 0 {
		return fmt.Errorf("cluster: 非法 term=0")
	}
	if term < cs.term {
		return fmt.Errorf("cluster: 拒绝以陈旧 term 就任 leader（本地 term=%d，候选 term=%d）", cs.term, term)
	}
	if ttl <= 0 {
		ttl = cs.leaseTTL
	}
	if term > cs.term {
		// 候选在拉票期间观察到了更高 term：以更高 term 重新占位并自投。
		cs.term = term
		cs.votedFor = ""
	}
	if cs.votedFor != "" && cs.votedFor != cs.selfID {
		return fmt.Errorf("cluster: 本 term(%d) 已投票给 %s，拒绝就任 leader", term, cs.votedFor)
	}
	cs.votedFor = cs.selfID
	if err := cs.persistLocked(); err != nil {
		return fmt.Errorf("cluster: 就任 leader 前落盘失败（term=%d）: %w", term, err)
	}
	cs.role = ConsensusLeader
	cs.leader = cs.selfID
	cs.leaseUntil = cs.now().Add(ttl)
	// P3：就任即签发 fencing 令牌（= 就任 term），并把栅栏水位对齐到本 term。
	cs.fenceEpoch = cs.term
	cs.leaderUntil = cs.leaseUntil
	if cs.opts.FenceHardening && cs.term > cs.fencedEpoch {
		cs.fencedEpoch = cs.term
	}
	return nil
}

// RenewLease 延长本地租约（leader 周期调用；非 leader 或已过期返回 false）。
// 续约成功只代表"本地窗口延长"，安全性的前提仍是多数派续约成功
// （HandleLeaseRenew 那一侧），P3 接线时才把两者绑在一起。
func (cs *ConsensusState) RenewLease(ttl time.Duration) bool {
	cs.mu.Lock()
	if cs.role != ConsensusLeader {
		cs.mu.Unlock()
		return false
	}
	if ttl <= 0 {
		ttl = cs.leaseTTL
	}
	now := cs.now()
	if !cs.leaseUntil.IsZero() && now.After(cs.leaseUntil) {
		// 租约已过期：不得自行续命，必须先降级再重新竞选。
		ev, cb, fire := cs.demoteForRenewLocked(now)
		cs.mu.Unlock()
		if fire {
			cb(ev)
		}
		return false
	}
	cs.leaseUntil = now.Add(ttl)
	cs.mu.Unlock()
	return true
}

// demoteForRenewLocked 租约过期时的降级（调用方持锁）。
//
// LeaseSelfDemote 开启走 P3 主动降级（清空 fencing 令牌、推进水位并回调），
// 关闭时退化为 P1 的"只清角色与租约"，保证 off 档零行为变化。
func (cs *ConsensusState) demoteForRenewLocked(now time.Time) (LeaseExpiryEvent, func(LeaseExpiryEvent), bool) {
	if !cs.opts.LeaseSelfDemote {
		cs.role = ConsensusFollower
		cs.leaseUntil = time.Time{}
		return LeaseExpiryEvent{}, nil, false
	}
	ev := cs.demoteLocked(now)
	cb := cs.onDemote
	return ev, cb, cb != nil
}

// CanWrite 返回本节点当前是否允许以 leader 身份提交写（租约有效且是 leader）。
// P1 只提供判定接口，**不接入写路径**；P2 的 WaitCommitQuorum 才会消费它。
func (cs *ConsensusState) CanWrite() bool {
	cs.mu.Lock()
	if cs.role != ConsensusLeader {
		cs.mu.Unlock()
		return false
	}
	if cs.leaseUntil.IsZero() || !cs.now().Before(cs.leaseUntil) {
		// 租约过期：立即自降，避免陈旧主继续对外提供服务。
		ev, cb, fire := cs.demoteForRenewLocked(cs.now())
		cs.mu.Unlock()
		if fire {
			cb(ev)
		}
		return false
	}
	// P3 fencing 强化：已观察到更高 term 时让出写权——栅栏优先于本地租约，
	// 保证"陈旧 owner 的租约还没到期也不能写"。
	if cs.opts.FenceHardening && cs.fencedEpoch > cs.term {
		cs.mu.Unlock()
		return false
	}
	cs.mu.Unlock()
	return true
}

// SetLastLog 更新日志游标（P2 日志层推进；P1 仅单测与观测使用）。
func (cs *ConsensusState) SetLastLog(lastSeq, lastTerm uint64) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.lastSeq = lastSeq
	cs.lastTerm = lastTerm
}

// AdvanceCommitted 推进已提交序号（P2 提交确认后调用；不允许回退）。
func (cs *ConsensusState) AdvanceCommitted(seq uint64) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if seq <= cs.committedSeq {
		return
	}
	cs.committedSeq = seq
	_ = cs.persistLocked()
}

// ConsensusObs 协议状态快照（观测 / SHOW 输出用）。
type ConsensusObs struct {
	Self         string
	Term         uint64
	Role         string
	Leader       string
	VotedFor     string
	LastSeq      uint64
	LastTerm     uint64
	CommittedSeq uint64
	LeaseTTL     time.Duration
	LeaseLeft    time.Duration
	CanWrite     bool
	GrantedTo    string
	GrantedLeft  time.Duration
	// ---- v2.6.0 P3 观测字段（开关关闭时保持零值，不影响既有断言）----
	// Priority 本节点优先级（PriorityDataComplete / PriorityDegraded）。
	Priority uint32
	// FenceEpoch 本节点当前签发的 fencing 令牌（非 leader 为 0）。
	FenceEpoch uint64
	// FencedEpoch 本节点已观察到的最高 fencing 水位。
	FencedEpoch uint64
	// Election 当前生效的选举强化开关，便于现场确认"开了哪几个"。
	Election string
}

// Observe 返回当前协议状态快照（只读）。
func (cs *ConsensusState) Observe() ConsensusObs {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	now := cs.now()
	obs := ConsensusObs{
		Self:         cs.selfID,
		Term:         cs.term,
		Role:         cs.role.String(),
		Leader:       cs.leader,
		VotedFor:     cs.votedFor,
		LastSeq:      cs.lastSeq,
		LastTerm:     cs.lastTerm,
		CommittedSeq: cs.committedSeq,
		LeaseTTL:     cs.leaseTTL,
		GrantedTo:    cs.grantedTo,
		Priority:     cs.priority,
		FenceEpoch:   cs.fenceEpoch,
		FencedEpoch:  cs.fencedEpoch,
		Election:     cs.opts.String(),
	}
	if !cs.leaseUntil.IsZero() {
		obs.LeaseLeft = cs.leaseUntil.Sub(now)
	}
	if !cs.grantedUntil.IsZero() {
		obs.GrantedLeft = cs.grantedUntil.Sub(now)
	}
	obs.CanWrite = cs.role == ConsensusLeader && !cs.leaseUntil.IsZero() && now.Before(cs.leaseUntil)
	return obs
}
