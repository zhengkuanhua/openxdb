package cluster

// v2.6.0 P2：多数派提交确认（帧 56-58 + 确认表 + 等待型判定）。
//
// 帧号占用（P2 新增，接 P1 的 51-55）：
//  56 NODE_APPLIED_NOTIFY     follower → owner，副本已应用位点上报（单向，无回执）
//  57 NODE_APPLIED_PROBE      owner → follower，主动探测请求（一问一答）
//  58 NODE_APPLIED_PROBE_RESP 探测回执
//
// 设计取舍（与方案 §3.4 一致）：
//   - 确认来源是**副本 apply 之后**的位点，不是 binlog 落盘位点。落盘早于 apply，
//     用落盘位点会把"还没真正生效"的写算成已提交，RPO 守卫失效。
//   - 拉模式（follower 周期性上报）+ 探测（owner 主动催）双通道：上报节省 owner
//     的 QPS，探测解决"上报丢了怎么办"——两者共用同一张确认表。
//   - 待确认集合只统计 (term, seq) 完全匹配的副本；owner 轮换后旧任期的回执不顶用。
//   - 不做离线宽容：非 DOWN 节点数少于多数派门槛时立即超时，绝不"少数派凑数"。
//
// 零回归：Server 未装配 tracker（SetCommitTracker 未调用）时，56-58 帧一律回执
// Err=consensus not enabled，既有帧与既有路径逐字不变；P2 不默认开启。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// P2 提交确认帧号。
const (
	// msgNodeAppliedNotify 副本已应用位点上报（follower → owner，单向）。
	msgNodeAppliedNotify byte = 56
	// msgNodeAppliedProbe 探测请求（owner → follower）。
	msgNodeAppliedProbe byte = 57
	// msgNodeAppliedProbeResp 探测回执。
	msgNodeAppliedProbeResp byte = 58
)

// ErrCommitQuorumTimeout 提交未在超时内达到多数派确认。
// 与 T33 ModeSync 的错误语义同构：已提交的部分不丢，未达成的进水位之下，
// 重启后被未提交尾截断；客户端应视为失败并重试。
var ErrCommitQuorumTimeout = errors.New("cluster: commit quorum timeout")

// ErrCommitNotSupported 节点未装配提交确认能力（旧版本 / 未开启 quorum）。
var ErrCommitNotSupported = errors.New("cluster: commit quorum not enabled")

// AppliedMark 副本某 region 的已应用位点。
type AppliedMark struct {
	Term uint64 `json:"term,omitempty"`
	Seq  uint64 `json:"seq,omitempty"`
}

// NodeAppliedNotify 副本已应用位点上报（帧 56）。
type NodeAppliedNotify struct {
	Node string `json:"node,omitempty"`
	// Region 目标 region ID。
	Region storage.ID `json:"region,omitempty"`
	// Term/Seq 该副本已应用到的最新 (term, seq)。
	Term uint64 `json:"term,omitempty"`
	Seq  uint64 `json:"seq,omitempty"`
}

// NodeAppliedProbeReq 探测请求（帧 57）。
type NodeAppliedProbeReq struct {
	Region storage.ID `json:"region,omitempty"`
}

// NodeAppliedProbeResp 探测回执（帧 58）。
type NodeAppliedProbeResp struct {
	Node   string `json:"node,omitempty"`
	Region storage.ID `json:"region,omitempty"`
	Term   uint64 `json:"term,omitempty"`
	Seq    uint64 `json:"seq,omitempty"`
	Found  bool   `json:"found,omitempty"`
	Err    string `json:"err,omitempty"`
}

// CommitTracker 提交确认表：region -> node -> 已应用位点。
//
// 单调性：同一节点同一 region 只接受"更晚"的位点（term 优先，term 相同比 seq），
// 乱序上报不会把位点改小——否则已提交的写会重新变成未确认。
type CommitTracker struct {
	mu    sync.RWMutex
	marks map[storage.ID]map[string]AppliedMark
}

// NewCommitTracker 建空确认表。
func NewCommitTracker() *CommitTracker {
	return &CommitTracker{marks: map[storage.ID]map[string]AppliedMark{}}
}

// Observe 记录一条副本位点，返回是否推进（回退/重复返回 false）。
func (t *CommitTracker) Observe(region storage.ID, node string, term, seq uint64) bool {
	if t == nil || node == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.marks == nil {
		t.marks = map[storage.ID]map[string]AppliedMark{}
	}
	m, ok := t.marks[region]
	if !ok {
		m = map[string]AppliedMark{}
		t.marks[region] = m
	}
	cur, had := m[node]
	if had && !markAfter(term, seq, cur) {
		return false
	}
	m[node] = AppliedMark{Term: term, Seq: seq}
	return true
}

// Mark 读取某节点在某 region 的已应用位点。
func (t *CommitTracker) Mark(region storage.ID, node string) (AppliedMark, bool) {
	if t == nil {
		return AppliedMark{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	m, ok := t.marks[region]
	if !ok {
		return AppliedMark{}, false
	}
	v, ok := m[node]
	return v, ok
}

// Forget 剔除某节点在所有 region 的确认（节点 DOWN / 被移出副本集时调用），
// 避免陈旧位点在节点恢复前被当作"仍有效"的证据。
func (t *CommitTracker) Forget(node string) {
	if t == nil || node == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range t.marks {
		delete(m, node)
	}
}

// ForgetRegion 清空某 region 的确认表（region 迁移 / owner 变更时调用）。
func (t *CommitTracker) ForgetRegion(region storage.ID) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.marks, region)
}

// CountAcked 统计确认了 (term, seq) 的节点数（不含自身；自身由调用方计入）。
// reachable 为 nil 时视为所有节点可达。
func (t *CommitTracker) CountAcked(region storage.ID, term, seq uint64, reachable func(node string) bool) int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	n := 0
	for node, m := range t.marks[region] {
		if reachable != nil && !reachable(node) {
			continue
		}
		if m.Term == term && m.Seq >= seq {
			n++
		}
	}
	return n
}

// markAfter 判断 (term,seq) 是否严格晚于 cur。
func markAfter(term, seq uint64, cur AppliedMark) bool {
	if term != cur.Term {
		return term > cur.Term
	}
	return seq > cur.Seq
}

// QuorumWait 等待提交确认的入参。
type QuorumWait struct {
	// Total region 副本集节点总数（含 owner 自身）。
	Total int
	// Nodes region 副本集全部节点 ID（含自身）。用于判定存活节点数与主动探测；
	// 缺省时退化为"只看确认表里出现过的节点"，此时不做存活数早退。
	Nodes []string
	// Self 本节点 ID（owner）。自身写成功即算一票。
	Self string
	// IsDown 判定节点是否 DOWN（nil = 全部可达）。
	IsDown func(node string) bool
	// Probe 主动探测某节点已应用位点（nil = 不探测，只吃上报）。
	Probe func(node string) (AppliedMark, bool)
	// PollInterval 轮询间隔，<=0 时取 100ms。
	PollInterval time.Duration
	// Timeout 总预算，<=0 时取 3s（与既有 3 秒复制超时同级，不放大）。
	Timeout time.Duration
	// Now 时钟注入（测试用）。
	Now func() time.Time
}

// DefaultQuorumPollInterval 等待确认的轮询间隔。
const DefaultQuorumPollInterval = 100 * time.Millisecond

// DefaultCommitQuorumTimeout 提交确认超时预算（红线 4：不得放大既有 3 秒）。
const DefaultCommitQuorumTimeout = 3 * time.Second

// WaitCommit 等待 (term, seq) 达到多数派确认，返回达成的票数（含自身）。
//
// 语义要点：
//   - 自身一票（owner 本地已 apply 才调用本函数）；
//   - 每轮先看确认表，再对"未达标且非 DOWN"的节点发起一次探测；
//   - 存活节点数（含自身）低于多数派门槛时立即超时，不空转到预算耗尽，
//     也不拿离线节点凑数；
//   - ctx 取消返回 ctx.Err()，超时返回 ErrCommitQuorumTimeout。
func (t *CommitTracker) WaitCommit(ctx context.Context, region storage.ID, term, seq uint64, o QuorumWait) (int, error) {
	if o.Self == "" {
		return 0, errors.New("cluster: WaitCommit requires Self")
	}
	if o.Total < 1 {
		return 0, fmt.Errorf("cluster: WaitCommit requires Total >= 1, got %d", o.Total)
	}
	need := QuorumSize(o.Total)
	poll := o.PollInterval
	if poll <= 0 {
		poll = DefaultQuorumPollInterval
	}
	budget := o.Timeout
	if budget <= 0 {
		budget = DefaultCommitQuorumTimeout
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	deadline := now().Add(budget)
	reachable := func(node string) bool {
		return o.IsDown == nil || !o.IsDown(node)
	}
	// peers 返回"除自身外的候选节点"：优先用显式副本集，缺省用确认表里出现过的节点。
	peers := func() []string {
		if len(o.Nodes) > 0 {
			out := make([]string, 0, len(o.Nodes))
			for _, n := range o.Nodes {
				if n != o.Self {
					out = append(out, n)
				}
			}
			return out
		}
		return t.nodes(region)
	}

	for {
		acked := 1 + t.CountAcked(region, term, seq, reachable)
		if acked >= need {
			return acked, nil
		}
		// 存活数早退：只在显式给了副本集时判定，避免把"还没上报"误判成不可达。
		if len(o.Nodes) > 0 {
			alive := 1
			for _, n := range peers() {
				if reachable(n) {
					alive++
				}
			}
			if alive < need {
				return acked, fmt.Errorf("%w: region=%d term=%d seq=%d acked=%d need=%d alive=%d (insufficient live nodes)",
					ErrCommitQuorumTimeout, region, term, seq, acked, need, alive)
			}
		}
		if !now().Before(deadline) {
			return acked, fmt.Errorf("%w: region=%d term=%d seq=%d acked=%d need=%d",
				ErrCommitQuorumTimeout, region, term, seq, acked, need)
		}
		// 主动探测未达标的节点（含确认表中缺失的）。
		if o.Probe != nil {
			for _, n := range peers() {
				if !reachable(n) {
					continue
				}
				if m, ok := t.Mark(region, n); ok && m.Term == term && m.Seq >= seq {
					continue
				}
				if m, ok := o.Probe(n); ok {
					t.Observe(region, n, m.Term, m.Seq)
				}
			}
		}
		wait := poll
		if d := deadline.Sub(now()); d < wait {
			wait = d
		}
		if wait <= 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return acked, ctx.Err()
		case <-time.After(wait):
		}
	}
}

// nodes 返回确认表里出现过的节点（不保证等于副本集全集）。
func (t *CommitTracker) nodes(region storage.ID) []string {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	m := t.marks[region]
	out := make([]string, 0, len(m))
	for n := range m {
		out = append(out, n)
	}
	return out
}

// ---------------------------------------------------------------------------
// 服务端装配与帧处理
// ---------------------------------------------------------------------------

// SetCommitTracker 装配提交确认表（v2.6.0 P2）。传 nil 恢复旧行为：
// 56-58 帧回执 Err=commit quorum not enabled，既有路径零回归。
func (s *Server) SetCommitTracker(t *CommitTracker) {
	s.muCommit.Lock()
	s.commits = t
	s.muCommit.Unlock()
}

// SetAppliedMarkFunc 装配"本地已应用位点"查询回调（follower 侧）。
// 未装配时探测回执 Found=false，owner 会继续等待，不会误判为已确认。
func (s *Server) SetAppliedMarkFunc(fn func(region storage.ID) (AppliedMark, bool)) {
	s.muCommit.Lock()
	s.appliedMark = fn
	s.muCommit.Unlock()
}

// CommitTracker 返回已装配的确认表（未装配为 nil）。
func (s *Server) CommitTracker() *CommitTracker {
	s.muCommit.Lock()
	defer s.muCommit.Unlock()
	return s.commits
}

// AppliedMark 返回本机某 region 的已应用位点（未装配回调时 found=false）。
func (s *Server) AppliedMark(region storage.ID) (AppliedMark, bool) {
	s.muCommit.Lock()
	fn := s.appliedMark
	s.muCommit.Unlock()
	if fn == nil {
		return AppliedMark{}, false
	}
	return fn(region)
}

// handleNodeAppliedNotify 处理副本位点上报（单向，无回执）。
func (s *Server) handleNodeAppliedNotify(conn net.Conn, payload []byte) {
	var n NodeAppliedNotify
	if err := json.Unmarshal(payload, &n); err != nil {
		return
	}
	t := s.CommitTracker()
	if t == nil {
		return
	}
	t.Observe(storage.ID(n.Region), n.Node, n.Term, n.Seq)
}

// handleNodeAppliedProbe 处理探测请求（一问一答）。
func (s *Server) handleNodeAppliedProbe(conn net.Conn, payload []byte) {
	var req NodeAppliedProbeReq
	resp := NodeAppliedProbeResp{Err: errConsensusDisabled.Error()}
	if err := json.Unmarshal(payload, &req); err == nil {
		t := s.CommitTracker()
		if t == nil {
			resp.Err = ErrCommitNotSupported.Error()
		} else {
			resp.Region = req.Region
			resp.Err = ""
			if m, ok := s.AppliedMark(storage.ID(req.Region)); ok {
				resp.Term, resp.Seq, resp.Found = m.Term, m.Seq, true
			}
			if s.SelfID != "" {
				resp.Node = s.SelfID
			}
		}
	}
	writeJSONFrame(conn, msgNodeAppliedProbeResp, resp)
}

// SendNodeAppliedNotify 上报本机已应用位点（follower → owner，单向）。
// 目标 owner 未装配确认表时对端直接丢弃（无回执，调用方无从感知，符合"尽力而为"）。
func (c *Client) SendNodeAppliedNotify(nodeID string, n NodeAppliedNotify) error {
	addr, err := c.mgr.NodeAddr(nodeID)
	if err != nil {
		return err
	}
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	payload, err := json.Marshal(n)
	if err != nil {
		return err
	}
	writeFrame(conn, msgNodeAppliedNotify, payload)
	return nil
}

// SendNodeAppliedProbe 探测对端某 region 的已应用位点。
func (c *Client) SendNodeAppliedProbe(nodeID string, req NodeAppliedProbeReq) (NodeAppliedProbeResp, error) {
	var resp NodeAppliedProbeResp
	err := c.consensusRoundTrip(nodeID, msgNodeAppliedProbe, req, msgNodeAppliedProbeResp, &resp)
	return resp, err
}

// ---- Manager 转发层（供 db 层直接调用，避免暴露内部 clientFor） ----

// SendAppliedNotify 向指定节点上报已应用位点（帧 56，单向尽力而为）。
// 供 db 层在副本 apply 推进后调用；节点 DOWN 或链路失败返回错误，调用方忽略即可
// （owner 侧仍可通过帧 57 探测补齐）。
func (m *Manager) SendAppliedNotify(nodeID string, n NodeAppliedNotify) error {
	if m == nil {
		return ErrCommitNotSupported
	}
	if m.IsDown(nodeID) {
		return fmt.Errorf("cluster: node %s is down", nodeID)
	}
	return m.clientFor(nodeID).SendNodeAppliedNotify(nodeID, n)
}

// SendAppliedProbe 向指定节点定向探测已应用位点（帧 57 → 58）。
func (m *Manager) SendAppliedProbe(nodeID string, req NodeAppliedProbeReq) (NodeAppliedProbeResp, error) {
	if m == nil {
		return NodeAppliedProbeResp{}, ErrCommitNotSupported
	}
	if m.IsDown(nodeID) {
		return NodeAppliedProbeResp{}, fmt.Errorf("cluster: node %s is down", nodeID)
	}
	return m.clientFor(nodeID).SendNodeAppliedProbe(nodeID, req)
}
