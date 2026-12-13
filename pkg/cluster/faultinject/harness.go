// Package faultinject 提供 OpenXDB v2.6.0 P3「选举与故障注入」阶段的内存测试骨架。
//
// 目的：让 P0 立项文档 §7 的 I1–I6 真机矩阵在**没有三台真机**时也能被自动化验证，
// 并为真机脚本提供同一套断言口径（双主窗口=0、RPO=0、已确认事务不可回滚）。
//
// 设计约束：
//  1. 只依赖 pkg/cluster 的公开 API（ConsensusState / TermStore / 帧结构体），
//     不复制协议逻辑，避免骨架与实现各自漂移；
//  2. 时间全部由模拟时钟推进（禁止 time.Sleep），保证用例确定性；
//  3. kill -9 语义 = 进程内存丢失、磁盘（term 快照 + binlog）保留，
//     因此被 kill 的节点仍计入「磁盘持久副本数」，与真机行为一致；
//  4. 本包仅被测试引用，不进入生产二进制。
package faultinject

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

const (
	// DefaultNodes 与真机矩阵一致：三节点最小多数派拓扑。
	DefaultNodes = 3

	// tickStep 是模拟时钟的采样粒度，用于捕获「双主窗口」的持续时长。
	tickStep = 100 * time.Millisecond
)

// Phase 是故障注入观测点，对应真机矩阵里「在哪一刻动手」。
type Phase string

const (
	// PhaseLeaderAppend 对应 I1：owner 本地 binlog 已落盘、副本尚未 ACK。
	PhaseLeaderAppend Phase = "leader_append"
	// PhaseQuorumAck 对应 I2：多数派已持久化、客户端尚未收到响应。
	PhaseQuorumAck Phase = "quorum_ack"
	// PhaseClientReply 对应正常返回前最后一刻。
	PhaseClientReply Phase = "client_reply"
)

var (
	// ErrUnknownNode 节点 id 不在集群内。
	ErrUnknownNode = errors.New("faultinject: unknown node")
	// ErrNodeDead 目标节点进程已消失（kill -9 后未重启）。
	ErrNodeDead = errors.New("faultinject: node process is dead")
	// ErrNotWritable 当前没有可写 owner（无 leader / lease 过期 / 少数侧）。
	ErrNotWritable = errors.New("faultinject: no writable owner")
	// ErrClientTimeout owner 在回包前被 kill，客户端只看到超时或错误。
	ErrClientTimeout = errors.New("faultinject: client got no response (owner killed before reply)")
	// ErrCommitTimeout 未达多数派，客户端等不到确认（对应真机上的等待超时）。
	ErrCommitTimeout = errors.New("faultinject: commit quorum not reached (client timeout)")
)

// Entry 是一条内存 binlog 条目，字段对齐 binlog v3 的 (Term, Seq)。
type Entry struct {
	Term    uint64
	Seq     uint64
	Payload string
}

// WriteOutcome 是一次客户端写的完整结果，用于区分「已确认」与「客户端已收到」。
type WriteOutcome struct {
	Seq       uint64
	Payload   string
	Term      uint64
	Confirmed bool // 多数派已持久化：任何新主都必须保留（RPO=0）
	Acked     bool // 客户端收到了成功响应
	Err       error
}

// memStore 是内存版 cluster.TermStore，模拟 term/votedFor/committedSeq 的独立落盘文件。
type memStore struct {
	mu   sync.Mutex
	snap cluster.TermSnapshot
}

func (m *memStore) Load() (cluster.TermSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap, nil
}

func (m *memStore) Save(s cluster.TermSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = s
	return nil
}

// simClock 是可推进的模拟时钟，被所有节点共享。
type simClock struct {
	mu  sync.Mutex
	now time.Time
}

func newSimClock() *simClock {
	return &simClock{now: time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)}
}

func (c *simClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *simClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// node 是一个模拟节点：进程态（cs）与磁盘态（store/log/committed）分离。
type node struct {
	id        string
	store     *memStore
	cs        *cluster.ConsensusState // nil 表示进程不存在（kill -9）
	log       []Entry                 // 磁盘 binlog，kill 后保留
	committed uint64                  // 磁盘上的 committedSeq 水位
	alive     bool
}

// Cluster 是内存三节点集群，提供分区、kill、重启等故障注入原语。
type Cluster struct {
	mu        sync.Mutex
	clock     *simClock
	nodes     map[string]*node
	order     []string
	lease     time.Duration
	groups    [][]string
	confirmed map[uint64]string
	dualTicks int
	dualSpan  time.Duration
	events    []string
	onPhase   func(Phase, string)
}

// New 构造一个全连通、全存活的集群；不传 id 时使用 node-a/node-b/node-c。
func New(ids ...string) (*Cluster, error) {
	if len(ids) == 0 {
		ids = []string{"node-a", "node-b", "node-c"}
	}
	c := &Cluster{
		clock:     newSimClock(),
		nodes:     make(map[string]*node, len(ids)),
		lease:     cluster.DefaultNodeLeaseTTL,
		confirmed: make(map[uint64]string),
	}
	for _, id := range ids {
		if id == "" {
			return nil, errors.New("faultinject: empty node id")
		}
		if _, dup := c.nodes[id]; dup {
			return nil, fmt.Errorf("faultinject: duplicated node id %q", id)
		}
		c.nodes[id] = &node{id: id, store: &memStore{}, alive: true}
		c.order = append(c.order, id)
	}
	for _, id := range c.order {
		if err := c.rebuildLocked(c.nodes[id]); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// IDs 返回集群节点（按构造顺序）。
func (c *Cluster) IDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.order...)
}

// LeaseTTL 返回当前 owner 租约时长。
func (c *Cluster) LeaseTTL() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lease
}

// SetLeaseTTL 调整租约时长，必须在选举前调用。
func (c *Cluster) SetLeaseTTL(ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ttl > 0 {
		c.lease = ttl
	}
}

// SetOnPhase 注册故障注入钩子；钩子在锁外执行，可直接调用 Kill/Partition 等原语。
func (c *Cluster) SetOnPhase(fn func(Phase, string)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onPhase = fn
}

func (c *Cluster) fire(p Phase, id string) {
	c.mu.Lock()
	hook := c.onPhase
	c.mu.Unlock()
	if hook != nil {
		hook(p, id)
	}
}

// Events 返回故障注入与协议事件轨迹，便于失败时定位。
func (c *Cluster) Events() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.events...)
}

func (c *Cluster) logfLocked(format string, args ...any) {
	c.events = append(c.events, c.clock.Now().Format("15:04:05.000")+" "+fmt.Sprintf(format, args...))
}

// ---------- 磁盘态 helpers ----------

func (n *node) lastEntry() (Entry, bool) {
	if len(n.log) == 0 {
		return Entry{}, false
	}
	return n.log[len(n.log)-1], true
}

func (n *node) maxSeq() uint64 {
	if last, ok := n.lastEntry(); ok {
		return last.Seq
	}
	return 0
}

func (n *node) hasSeq(seq uint64) bool {
	for _, e := range n.log {
		if e.Seq == seq {
			return true
		}
	}
	return false
}

func (n *node) entry(seq uint64) (Entry, bool) {
	for _, e := range n.log {
		if e.Seq == seq {
			return e, true
		}
	}
	return Entry{}, false
}

// appendEntry 按 seq 覆盖写：同 seq 以调用方（owner / 多数派持有者）副本为准。
func (n *node) appendEntry(e Entry) {
	for i := range n.log {
		if n.log[i].Seq == e.Seq {
			n.log[i] = e
			n.syncLogState()
			return
		}
	}
	n.log = append(n.log, e)
	sort.Slice(n.log, func(i, j int) bool { return n.log[i].Seq < n.log[j].Seq })
	n.syncLogState()
}

func (n *node) syncLogState() {
	if n.cs == nil {
		return
	}
	if last, ok := n.lastEntry(); ok {
		n.cs.SetLastLog(last.Seq, last.Term)
	}
}

func (n *node) commitTo(seq uint64) {
	if seq <= n.committed {
		return
	}
	n.committed = seq
	if n.cs != nil {
		n.cs.AdvanceCommitted(seq)
	}
}

// truncateAfter 按 committedSeq 截断未确认尾部（P0 §5.3）。
func (n *node) truncateAfter(seq uint64) int {
	kept := make([]Entry, 0, len(n.log))
	for _, e := range n.log {
		if e.Seq <= seq {
			kept = append(kept, e)
		}
	}
	removed := len(n.log) - len(kept)
	n.log = kept
	n.syncLogState()
	return removed
}

// ---------- 生命周期 ----------

func (c *Cluster) rebuildLocked(n *node) error {
	cs, err := cluster.NewConsensusState(n.id, n.store)
	if err != nil {
		return fmt.Errorf("faultinject: rebuild %s: %w", n.id, err)
	}
	cs.SetClock(c.clock.Now)
	cs.SetLeaseTTL(c.lease)
	if snap, err := n.store.Load(); err == nil && snap.CommittedSeq > n.committed {
		n.committed = snap.CommittedSeq
	}
	if last, ok := n.lastEntry(); ok {
		cs.SetLastLog(last.Seq, last.Term)
	}
	if n.committed > 0 {
		cs.AdvanceCommitted(n.committed)
	}
	n.cs = cs
	return nil
}

// Kill 模拟 kill -9：进程内存（角色/租约）清空，磁盘（term 快照 + binlog）保留。
func (c *Cluster) Kill(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return ErrUnknownNode
	}
	n.alive = false
	n.cs = nil
	c.logfLocked("kill -9 %s (disk kept: log=%d committed=%d)", id, len(n.log), n.committed)
	return nil
}

// Restart 模拟进程重启：从磁盘恢复 term/votedFor/committedSeq 与日志尾部。
func (c *Cluster) Restart(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return ErrUnknownNode
	}
	n.alive = true
	if err := c.rebuildLocked(n); err != nil {
		return err
	}
	c.logfLocked("restart %s (log=%d committed=%d)", id, len(n.log), n.committed)
	return nil
}

// ---------- 网络 ----------

// Partition 设置网络分区；未列出的节点视为与所有其它节点隔离。
func (c *Cluster) Partition(groups ...[]string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[string]bool, len(c.order))
	for _, g := range groups {
		for _, id := range g {
			if _, ok := c.nodes[id]; !ok {
				return fmt.Errorf("%w: %s", ErrUnknownNode, id)
			}
			if seen[id] {
				return fmt.Errorf("faultinject: node %q appears in multiple partitions", id)
			}
			seen[id] = true
		}
	}
	c.groups = make([][]string, 0, len(groups))
	for _, g := range groups {
		c.groups = append(c.groups, append([]string(nil), g...))
	}
	c.logfLocked("partition %v", c.groups)
	return nil
}

// Heal 恢复全连通。
func (c *Cluster) Heal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups = nil
	c.logfLocked("heal network")
}

func (c *Cluster) connectedLocked(a, b string) bool {
	if a == b {
		return true
	}
	if len(c.groups) == 0 {
		return true
	}
	ga, gb := -1, -1
	for i, g := range c.groups {
		for _, id := range g {
			if id == a {
				ga = i
			}
			if id == b {
				gb = i
			}
		}
	}
	return ga == gb && ga >= 0
}

func (c *Cluster) reachQuorumLocked(id string) bool {
	n, ok := c.nodes[id]
	if !ok || !n.alive {
		return false
	}
	reachable := 1
	for _, other := range c.order {
		if other == id {
			continue
		}
		p := c.nodes[other]
		if p != nil && p.alive && c.connectedLocked(id, other) {
			reachable++
		}
	}
	return reachable >= cluster.QuorumSize(len(c.order))
}

// ---------- 时钟推进与双主采样 ----------

// Advance 推进模拟时钟；期间 leader 能联系多数派才自动续租（否则租约到期自降级）。
func (c *Cluster) Advance(d time.Duration) {
	if d <= 0 {
		return
	}
	remaining := d
	for remaining > 0 {
		step := tickStep
		if remaining < step {
			step = remaining
		}
		c.clock.Advance(step)
		c.mu.Lock()
		c.tickLocked(step)
		c.mu.Unlock()
		remaining -= step
	}
}

func (c *Cluster) tickLocked(step time.Duration) {
	ttlMs := int64(c.lease / time.Millisecond)
	for _, id := range c.order {
		n := c.nodes[id]
		if !n.alive || n.cs == nil {
			continue
		}
		obs := n.cs.Observe()
		if obs.Role != cluster.ConsensusLeader.String() || !c.reachQuorumLocked(id) {
			continue
		}
		// leader 续租成功 = 多数派侧仍承认它；副本的「已授租约」随之延长，
		// 这正是 lease 机制能挡住其它候选抢主的原因（缺了这一步会误判成双主漏洞）。
		if !n.cs.RenewLease(c.lease) {
			continue
		}
		req := cluster.NodeLeaseRenewReq{Term: obs.Term, Leader: id, LeaseTTLMs: ttlMs}
		for _, pid := range c.order {
			if pid == id {
				continue
			}
			p := c.nodes[pid]
			if p == nil || !p.alive || p.cs == nil || !c.connectedLocked(id, pid) {
				continue
			}
			p.cs.HandleLeaseRenew(req)
		}
	}
	c.observeLocked(step)
}

// observeLocked 采样「同时可写节点数」，用于判定双主窗口。
func (c *Cluster) observeLocked(step time.Duration) {
	writable := 0
	for _, id := range c.order {
		n := c.nodes[id]
		if !n.alive || n.cs == nil {
			continue
		}
		if n.cs.CanWrite() {
			writable++
		}
	}
	if writable > 1 {
		c.dualTicks++
		c.dualSpan += step
		c.logfLocked("dual-primary observed: %d writable", writable)
	}
}

// DualTicks 返回采样到双主的次数，验收要求为 0。
func (c *Cluster) DualTicks() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dualTicks
}

// DualSpan 返回双主窗口累计时长，验收要求为 0。
func (c *Cluster) DualSpan() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dualSpan
}

// ---------- 选举 ----------

func (c *Cluster) leaderLocked() *node {
	var best *node
	var bestTerm uint64
	for _, id := range c.order {
		n := c.nodes[id]
		if !n.alive || n.cs == nil {
			continue
		}
		obs := n.cs.Observe()
		if obs.Role != cluster.ConsensusLeader.String() {
			continue
		}
		if best == nil || obs.Term >= bestTerm {
			best, bestTerm = n, obs.Term
		}
	}
	return best
}

// Leader 返回当前可写 owner 的描述（term 最高者），无 owner 时 ok=false。
func (c *Cluster) Leader() (id string, term uint64, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.leaderLocked()
	if n == nil {
		return "", 0, false
	}
	return n.id, n.cs.Observe().Term, true
}

// Elect 让指定节点发起一轮选举（StartElection + 拉票 + BecomeLeader + term 通告）。
// 返回该轮 term 与是否当选；未达多数派属于正常结果（ok=false, err=nil）。
func (c *Cluster) Elect(candidate string) (uint64, bool, error) {
	c.mu.Lock()
	cand, ok := c.nodes[candidate]
	if !ok {
		c.mu.Unlock()
		return 0, false, ErrUnknownNode
	}
	if !cand.alive || cand.cs == nil {
		c.mu.Unlock()
		return 0, false, ErrNodeDead
	}
	// PreVote（P3 目标语义，骨架先行建模）：已知 leader 且其租约仍有效时，
	// 候选不得发起竞选，否则同 term 重复投票会把有效 leader 顶掉，产生无谓轮换。
	// 注意：这一预检目前只存在于本骨架，pkg/cluster 的真实 PreVote 属于 P3 待落地项。
	if cur := c.leaderLocked(); cur != nil && cur.id != candidate && cur.cs.CanWrite() && c.reachQuorumLocked(cur.id) {
		term := cur.cs.Observe().Term
		c.logfLocked("prevote %s rejected: leader %s term=%d lease alive", candidate, cur.id, term)
		c.observeLocked(0)
		c.mu.Unlock()
		return term, false, nil
	}
	req, err := cand.cs.StartElection()
	if err != nil {
		c.mu.Unlock()
		return 0, false, err
	}
	term := req.Term
	peers := append([]string(nil), c.order...)
	c.mu.Unlock()

	resps := make([]cluster.NodeVoteResp, 0, len(peers))
	for _, pid := range peers {
		if pid == candidate {
			continue
		}
		c.mu.Lock()
		p := c.nodes[pid]
		reachable := p != nil && p.alive && p.cs != nil && c.connectedLocked(candidate, pid)
		var resp cluster.NodeVoteResp
		if reachable {
			resp = p.cs.HandleVote(req)
		}
		c.mu.Unlock()
		if reachable {
			resps = append(resps, resp)
		}
	}

	tally := cluster.TallyVotes(len(c.order), term, resps)

	c.mu.Lock()
	defer c.mu.Unlock()
	if tally.MaxTerm > term {
		_ = cand.cs.StepDown(tally.MaxTerm, "")
		c.logfLocked("elect %s term=%d rejected (max term %d)", candidate, term, tally.MaxTerm)
		c.observeLocked(0)
		return term, false, nil
	}
	if !tally.Leader {
		c.logfLocked("elect %s term=%d no quorum (granted %d/%d)", candidate, term, tally.Granted, tally.Needed)
		c.observeLocked(0)
		return term, false, nil
	}
	if err := cand.cs.BecomeLeader(term, c.lease); err != nil {
		c.logfLocked("elect %s term=%d become leader failed: %v", candidate, term, err)
		c.observeLocked(0)
		return term, false, err
	}
	c.logfLocked("elect %s term=%d won (granted %d/%d)", candidate, term, tally.Granted, tally.Needed)
	for _, pid := range peers {
		if pid == candidate {
			continue
		}
		p := c.nodes[pid]
		if p == nil || !p.alive || p.cs == nil || !c.connectedLocked(candidate, pid) {
			continue
		}
		p.cs.HandleTermNotify(cluster.NodeTermNotify{Term: term, Leader: candidate, CommittedSeq: cand.committed})
	}
	c.observeLocked(0)
	return term, true, nil
}

// Announce 让所有 leader 向可达节点广播心跳/term（模拟周期心跳对账）。
func (c *Cluster) Announce() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	sent := 0
	for _, id := range c.order {
		n := c.nodes[id]
		if !n.alive || n.cs == nil {
			continue
		}
		if n.cs.Observe().Role != cluster.ConsensusLeader.String() {
			continue
		}
		term := n.cs.Observe().Term
		for _, pid := range c.order {
			if pid == id {
				continue
			}
			p := c.nodes[pid]
			if p == nil || !p.alive || p.cs == nil || !c.connectedLocked(id, pid) {
				continue
			}
			p.cs.HandleTermNotify(cluster.NodeTermNotify{Term: term, Leader: id, CommittedSeq: n.committed})
			sent++
		}
	}
	c.observeLocked(0)
	return sent
}

// ---------- 写入与提交 ----------

// Write 走一次完整的写入提交：owner 落盘 → 复制 → 多数派确认 → 客户端回包。
// 三个 Phase 钩子分别对应 I1 / I2 的动手时机。
func (c *Cluster) Write(payload string) WriteOutcome {
	c.mu.Lock()
	leader := c.leaderLocked()
	if leader == nil {
		c.mu.Unlock()
		return WriteOutcome{Payload: payload, Err: ErrNotWritable}
	}
	if !leader.cs.CanWrite() {
		c.mu.Unlock()
		return WriteOutcome{Payload: payload, Err: ErrNotWritable}
	}
	obs := leader.cs.Observe()
	seq := leader.maxSeq() + 1
	leader.appendEntry(Entry{Term: obs.Term, Seq: seq, Payload: payload})
	c.logfLocked("append %s seq=%d term=%d on %s", payload, seq, obs.Term, leader.id)
	leaderID := leader.id
	c.mu.Unlock()

	c.fire(PhaseLeaderAppend, leaderID)

	c.mu.Lock()
	durable := c.replicateLocked(leaderID, seq)
	quorum := cluster.QuorumSize(len(c.order))
	if durable < quorum {
		c.logfLocked("write %s seq=%d not confirmed (durable %d/%d)", payload, seq, durable, quorum)
		c.mu.Unlock()
		return WriteOutcome{Seq: seq, Payload: payload, Term: obs.Term, Err: ErrCommitTimeout}
	}
	c.confirmed[seq] = payload
	c.nodes[leaderID].commitTo(seq)
	c.logfLocked("write %s seq=%d confirmed (durable %d/%d)", payload, seq, durable, quorum)
	c.mu.Unlock()

	c.fire(PhaseQuorumAck, leaderID)

	c.fire(PhaseClientReply, leaderID)

	c.mu.Lock()
	acked := c.nodes[leaderID].alive
	c.mu.Unlock()
	if !acked {
		return WriteOutcome{Seq: seq, Payload: payload, Term: obs.Term, Confirmed: true, Err: ErrClientTimeout}
	}
	return WriteOutcome{Seq: seq, Payload: payload, Term: obs.Term, Confirmed: true, Acked: true}
}

func (c *Cluster) replicateLocked(leaderID string, seq uint64) int {
	leader := c.nodes[leaderID]
	if leader == nil {
		return 0
	}
	e, ok := leader.entry(seq)
	if !ok {
		return 0
	}
	durable := 0
	if leader.hasSeq(seq) {
		durable++ // leader 本地已落盘：即使此刻进程已死，磁盘仍持有
	}
	if !leader.alive {
		return durable // 进程已消失，无法再向副本发送
	}
	for _, pid := range c.order {
		if pid == leaderID {
			continue
		}
		p := c.nodes[pid]
		if p == nil || !p.alive || p.cs == nil {
			continue
		}
		if !c.connectedLocked(leaderID, pid) {
			continue
		}
		p.appendEntry(e)
		if p.hasSeq(seq) {
			durable++
		}
	}
	return durable
}

// ---------- 新主上任对账 ----------

// Reconcile 模拟新主上任：先追上多数派已持有的条目，再把 committedSeq 推进到多数派水位，
// 并截断自身未确认尾（P0 §5.3「RPO=0 真正成立的地方」）。
func (c *Cluster) Reconcile(leaderID string) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	leader, ok := c.nodes[leaderID]
	if !ok {
		return 0, ErrUnknownNode
	}
	if !leader.alive || leader.cs == nil {
		return 0, ErrNodeDead
	}
	quorum := cluster.QuorumSize(len(c.order))
	var qseq uint64
	for seq := uint64(1); ; seq++ {
		holders := c.holdersLocked(seq)
		if len(holders) < quorum {
			break
		}
		if _, has := leader.entry(seq); !has {
			if e, ok := c.nodes[holders[0]].entry(seq); ok {
				leader.appendEntry(e)
				c.logfLocked("reconcile %s catch up seq=%d from %s", leaderID, seq, holders[0])
			}
		}
		qseq = seq
	}
	if qseq > 0 {
		leader.commitTo(qseq)
	}
	removed := leader.truncateAfter(qseq)
	c.logfLocked("reconcile %s quorum-seq=%d truncate=%d", leaderID, qseq, removed)
	c.observeLocked(0)
	return qseq, nil
}

func (c *Cluster) holdersLocked(seq uint64) []string {
	ids := make([]string, 0, len(c.order))
	for _, id := range c.order {
		if c.nodes[id].hasSeq(seq) {
			ids = append(ids, id)
		}
	}
	return ids
}

// DurableHolders 返回磁盘上持有该 seq 的节点数（含已 kill 的节点，磁盘仍在）。
func (c *Cluster) DurableHolders(seq uint64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.holdersLocked(seq))
}

// QuorumSeq 返回被多数派持久持有的最大连续 seq。
func (c *Cluster) QuorumSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	quorum := cluster.QuorumSize(len(c.order))
	var max uint64
	for seq := uint64(1); ; seq++ {
		if len(c.holdersLocked(seq)) < quorum {
			return max
		}
		max = seq
	}
}

// TruncateUncommitted 让指定节点截断 seq > committedSeq 的尾巴，返回删除条数。
func (c *Cluster) TruncateUncommitted(id string) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return 0, ErrUnknownNode
	}
	if n.cs == nil {
		return 0, ErrNodeDead
	}
	removed := n.truncateAfter(n.committed)
	c.logfLocked("truncate %s keep=%d removed=%d", id, n.committed, removed)
	c.observeLocked(0)
	return removed, nil
}

// ---------- 观测 ----------

// Visible 返回节点 committed 范围内可见的 payload（按 seq 顺序）。
func (c *Cluster) Visible(id string) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return nil, ErrUnknownNode
	}
	out := make([]string, 0, len(n.log))
	for _, e := range n.log {
		if e.Seq <= n.committed {
			out = append(out, e.Payload)
		}
	}
	return out, nil
}

// ContainsCommitted 判断某事务在节点上是否可见（committed 范围内）。
func (c *Cluster) ContainsCommitted(id, payload string) (bool, error) {
	vis, err := c.Visible(id)
	if err != nil {
		return false, err
	}
	for _, p := range vis {
		if p == payload {
			return true, nil
		}
	}
	return false, nil
}

// Confirmed 返回所有已被多数派确认的 seq（升序）。
func (c *Cluster) Confirmed() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]uint64, 0, len(c.confirmed))
	for seq := range c.confirmed {
		out = append(out, seq)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// CommittedSeq 返回节点当前 committedSeq。
func (c *Cluster) CommittedSeq(id string) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return 0, ErrUnknownNode
	}
	return n.committed, nil
}

// LogSeqs 返回节点日志的 seq 序列，用于「无缺口」断言。
func (c *Cluster) LogSeqs(id string) ([]uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return nil, ErrUnknownNode
	}
	out := make([]uint64, 0, len(n.log))
	for _, e := range n.log {
		out = append(out, e.Seq)
	}
	return out, nil
}

// State 返回节点协议观测快照。
func (c *Cluster) State(id string) (cluster.ConsensusObs, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return cluster.ConsensusObs{}, ErrUnknownNode
	}
	if n.cs == nil {
		return cluster.ConsensusObs{}, ErrNodeDead
	}
	return n.cs.Observe(), nil
}

// Writable 返回当前可写节点（CanWrite=true）。
func (c *Cluster) Writable() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.order))
	for _, id := range c.order {
		n := c.nodes[id]
		if n.alive && n.cs != nil && n.cs.CanWrite() {
			out = append(out, id)
		}
	}
	return out
}
