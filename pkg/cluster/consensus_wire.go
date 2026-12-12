package cluster

// v2.6.0 P1：一致性协议的帧定义、多数派统计与链路接入。
//
// 帧号占用（P1 新增，避开既有：M2 复制 1-6 / M4 节点链路 16-21 /
// TSO 28-29 / DDL 30-31 / Registry 32-33 / 备份 40-45 / epoch 通知 50 /
// 全量对齐 60-67 / 选主 70-75）：
//  51 NODE_VOTE_REQ     拉票请求
//  52 NODE_VOTE_RESP    拉票回执
//  53 NODE_LEASE_RENEW  租约续约请求
//  54 NODE_LEASE_RESP   租约续约回执
//  55 NODE_TERM_NOTIFY  term 通告 / leader 心跳（单向）
//
// 56-59 预留（P2 提交确认 NODE_COMMIT_NOTIFY / NODE_APPEND_SEQ）。
//
// 接线策略（P1 零回归）：帧只在 Server.SetConsensus 装配了状态机后才被处理；
// 未装配时回执 Err="consensus not enabled"（旧节点互不影响，也不 panic）。
// 客户端方法同样不会被既有路径调用——P1 不接线写路径。

import (
	"errors"
	"fmt"
	"net"
)

// 一致性协议帧号（P1）。
const (
	// msgNodeVoteReq 拉票请求（候选 → 组内其它节点）。
	msgNodeVoteReq byte = 51
	// msgNodeVoteResp 拉票回执（含是否授予、应答方 term）。
	msgNodeVoteResp byte = 52
	// msgNodeLeaseRenew 租约续约请求（leader → 多数派）。
	msgNodeLeaseRenew byte = 53
	// msgNodeLeaseResp 租约续约回执。
	msgNodeLeaseResp byte = 54
	// msgNodeTermNotify term 通告 / leader 心跳（单向尽力而为，无回执）。
	msgNodeTermNotify byte = 55
)

// errConsensusDisabled 未装配协议状态机时对协议帧的回应。
// 旧节点（v2.5.x）收到未知帧会直接断开连接，因此 P1 要求**双方都升级**
// 才启用协议；单边升级时表现与旧行为一致（连接断开 → 上层报错）。
var errConsensusDisabled = errors.New("cluster: consensus not enabled")

// NodeVoteReq 拉票请求载荷。
//   - Term：候选推进后的任期（必须是组内最高）；
//   - Candidate：候选节点 ID；
//   - LastSeq/LastTerm：候选日志的最后一条序号与任期（up-to-date 判定）；
//   - LeaseTTLMs：候选请求的租约时长（毫秒；纯本地时长，不做跨节点时间比较）。
type NodeVoteReq struct {
	Term       uint64 `json:"term"`
	Candidate  string `json:"candidate,omitempty"`
	LastSeq    uint64 `json:"last_seq,omitempty"`
	LastTerm   uint64 `json:"last_term,omitempty"`
	LeaseTTLMs int64  `json:"lease_ttl_ms,omitempty"`
	// PreVote 标记这是预投票（v2.6.0 P3）：接收侧只读判定，不推进 term、
	// 不记票、不落盘。复用 51/52 帧，不新增帧号；旧节点忽略该字段后
	// 会按普通拉票处理（安全方向：预投票本身不改状态）。
	PreVote bool `json:"prevote,omitempty"`
	// Priority 候选优先级（v2.6.0 P3）：PriorityDataComplete 优先当选。
	// 仅在 ha_election_priority 开启时被接收侧用于裁决。
	Priority uint32 `json:"priority,omitempty"`
}

// NodeVoteResp 拉票回执载荷。
type NodeVoteResp struct {
	Granted bool   `json:"granted,omitempty"`
	Term    uint64 `json:"term,omitempty"`
	Voter   string `json:"voter,omitempty"`
	Err     string `json:"err,omitempty"`
	// PreVote 回执是否为预投票（v2.6.0 P3）：调用方据此区分
	// "可以进入真投票"与"已拿到票"，避免把预投票计入 TallyVotes。
	PreVote bool `json:"prevote,omitempty"`
}

// NodeLeaseRenewReq 租约续约请求载荷。
type NodeLeaseRenewReq struct {
	Term       uint64 `json:"term"`
	Leader     string `json:"leader,omitempty"`
	LeaseTTLMs int64  `json:"lease_ttl_ms,omitempty"`
}

// NodeLeaseResp 租约续约回执载荷。
type NodeLeaseResp struct {
	OK   bool   `json:"ok,omitempty"`
	Term uint64 `json:"term,omitempty"`
	Err  string `json:"err,omitempty"`
}

// NodeTermNotify term 通告 / leader 心跳载荷。
type NodeTermNotify struct {
	Term   uint64 `json:"term"`
	Leader string `json:"leader,omitempty"`
	// CommittedSeq leader 已提交的最大序号（P2 起用于推进 follower 的可见性）。
	CommittedSeq uint64 `json:"committed_seq,omitempty"`
}

// QuorumSize 返回组内多数派门槛（n/2+1，向下取整向上取半）。
func QuorumSize(n int) int {
	if n <= 0 {
		return 0
	}
	return n/2 + 1
}

// VoteTally 拉票统计结果。
type VoteTally struct {
	// Total 组内节点总数（含候选自身）。
	Total int
	// Granted 实际授予的票数（含候选自投）。
	Granted int
	// Needed 多数派门槛。
	Needed int
	// MaxTerm 回执中出现过的最高 term（高于候选 term 说明已被推翻）。
	MaxTerm uint64
	// Leader 是否达到多数派（Granted >= Needed）。
	Leader bool
}

// TallyVotes 统计拉票回执是否达到多数派。
//
// total 必须是**组内节点总数（含候选自身）**，由调用方从副本集元数据传入；
// resps 只包含实际收到的回执（超时/不可达节点不出现）。把总数与回执分开，
// 避免"只联系到自己"就被算成多数派的误判——这是本函数唯一的使用契约。
// 候选自投由本函数计入（Granted 初值为 1）：StartElection 已把票投给自己并落盘。
// 只统计 Granted=true 且 term 不高于候选 term 的回执；高于候选 term 的回执
// 表示本轮已被推翻，经 MaxTerm 暴露给上层（应放弃就任并重新竞选）。
func TallyVotes(total int, term uint64, resps []NodeVoteResp) VoteTally {
	t := VoteTally{Total: total, Granted: 1, MaxTerm: term}
	if t.Total < 1 {
		t.Total = 1
	}
	t.Needed = QuorumSize(t.Total)
	for _, r := range resps {
		if r.Term > t.MaxTerm {
			t.MaxTerm = r.Term
		}
		if r.Granted && r.Term <= term {
			t.Granted++
		}
	}
	if t.Granted > t.Total {
		t.Granted = t.Total
	}
	t.Leader = t.Granted >= t.Needed
	return t
}

// SetConsensus 装配节点一致性状态机（v2.6.0 P1）。
//
// 传 nil 恢复旧行为：协议帧回执 Err，既有路径零回归。
// 由 db.StartCluster 在 P3 接线时装配；P1 只有单测与工具调用它。
// 若装配前已通过 SetElectionOptions 下发过 P3 开关（配置层先 SET、状态机后装配），
// 此处补应用，保证"设置成功即真正生效"，不静默丢弃。
func (s *Server) SetConsensus(cs *ConsensusState) {
	s.muConsensus.Lock()
	s.consensus = cs
	pending := s.electionPending
	s.muConsensus.Unlock()
	if cs != nil && pending != nil {
		cs.SetElectionOptions(*pending)
	}
}

// Consensus 返回已装配的状态机（未装配为 nil）。
func (s *Server) Consensus() *ConsensusState {
	s.muConsensus.Lock()
	defer s.muConsensus.Unlock()
	return s.consensus
}

// SetElectionOptions 把 P3 选举强化开关下发给已装配的状态机（装配便利方法）。
//
// 未装配状态机时返回 false 且不报错：P1/P2 的部署形态本来就可能没有状态机；
// 开关值会作为挂起值记录，待 SetConsensus 装配时补应用（配置层 SET 不应因
// 装配顺序而静默失效）。开关默认全关，可在运行期重复调用切换（切回全关即回
// P1 语义）。
func (s *Server) SetElectionOptions(o ElectionOptions) bool {
	s.muConsensus.Lock()
	opt := o
	s.electionPending = &opt
	cs := s.consensus
	s.muConsensus.Unlock()
	if cs == nil {
		return false
	}
	cs.SetElectionOptions(o)
	return true
}

// PendingElectionOptions 返回最近一次下发的 P3 开关（状态机缺位时即为挂起值）。
// 未下发过返回 false——调用方据此区分"全关"与"从未配置"。
func (s *Server) PendingElectionOptions() (ElectionOptions, bool) {
	s.muConsensus.Lock()
	defer s.muConsensus.Unlock()
	if s.electionPending == nil {
		return DefaultElectionOptions(), false
	}
	return *s.electionPending, true
}

// writeJSONFrame 序列化并写出一个 JSON 载荷帧（失败静默丢弃，调用方随后断开）。
func writeJSONFrame(conn net.Conn, typ byte, v interface{}) {
	payload, err := marshalJSON(v)
	if err != nil {
		return
	}
	writeFrame(conn, typ, payload)
}

// handleNodeVote 处理入向拉票请求。
func (s *Server) handleNodeVote(conn net.Conn, payload []byte) {
	var req NodeVoteReq
	if err := unmarshalJSON(payload, &req); err != nil {
		return
	}
	cs := s.Consensus()
	if cs == nil {
		writeJSONFrame(conn, msgNodeVoteResp, NodeVoteResp{Err: errConsensusDisabled.Error()})
		return
	}
	writeJSONFrame(conn, msgNodeVoteResp, cs.HandleVote(req))
}

// handleNodeLeaseRenew 处理入向租约续约请求。
func (s *Server) handleNodeLeaseRenew(conn net.Conn, payload []byte) {
	var req NodeLeaseRenewReq
	if err := unmarshalJSON(payload, &req); err != nil {
		return
	}
	cs := s.Consensus()
	if cs == nil {
		writeJSONFrame(conn, msgNodeLeaseResp, NodeLeaseResp{Err: errConsensusDisabled.Error()})
		return
	}
	writeJSONFrame(conn, msgNodeLeaseResp, cs.HandleLeaseRenew(req))
}

// handleNodeTermNotify 处理入向 term 通告（单向，无回执）。
func (s *Server) handleNodeTermNotify(conn net.Conn, payload []byte) {
	var n NodeTermNotify
	if err := unmarshalJSON(payload, &n); err != nil {
		return
	}
	if cs := s.Consensus(); cs != nil {
		cs.HandleTermNotify(n)
	}
}

// SendNodeVote 向指定节点发送拉票请求（候选侧；短连接语义与查询转发一致）。
func (c *Client) SendNodeVote(nodeID string, req NodeVoteReq) (NodeVoteResp, error) {
	var resp NodeVoteResp
	err := c.consensusRoundTrip(nodeID, msgNodeVoteReq, req, msgNodeVoteResp, &resp)
	return resp, err
}

// SendNodeLeaseRenew 向指定节点发送租约续约请求（leader 侧）。
func (c *Client) SendNodeLeaseRenew(nodeID string, req NodeLeaseRenewReq) (NodeLeaseResp, error) {
	var resp NodeLeaseResp
	err := c.consensusRoundTrip(nodeID, msgNodeLeaseRenew, req, msgNodeLeaseResp, &resp)
	return resp, err
}

// SendNodeTermNotify 向指定节点发送 term 通告（单向；对端不回执）。
// 发送成功仅代表字节已写出，对端是否接受需由后续心跳周期观察。
func (c *Client) SendNodeTermNotify(nodeID string, n NodeTermNotify) error {
	if c == nil || c.mgr == nil {
		return fmt.Errorf("cluster: 节点管理器未装配，无法发送 term 通告")
	}
	addr, err := c.mgr.NodeAddr(nodeID)
	if err != nil {
		return err
	}
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	payload, err := marshalJSON(n)
	if err != nil {
		return err
	}
	return writeFrame(conn, msgNodeTermNotify, payload)
}

// consensusRoundTrip 发送一帧协议请求并读取期望类型的回执。
func (c *Client) consensusRoundTrip(nodeID string, typ byte, req interface{}, want byte, out interface{}) error {
	if c == nil || c.mgr == nil {
		return fmt.Errorf("cluster: 节点管理器未装配，无法发送协议帧")
	}
	addr, err := c.mgr.NodeAddr(nodeID)
	if err != nil {
		return err
	}
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	payload, err := marshalJSON(req)
	if err != nil {
		return err
	}
	if err := writeFrame(conn, typ, payload); err != nil {
		return err
	}
	gotTyp, raw, err := readFrame(conn)
	if err != nil {
		return err
	}
	if gotTyp != want {
		return fmt.Errorf("cluster: 协议帧回执类型不符（want=%d got=%d node=%s）", want, gotTyp, nodeID)
	}
	return unmarshalJSON(raw, out)
}
