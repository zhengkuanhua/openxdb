package cluster

// v2.0.9 R2 F3+（自愈）：重分配请求协议。
//
// 背景：三机 16/14/13 的现场里，处在中间位置的 node-b 自动均衡"无超额可迁"，
// 最重侧 node-a 因为对端视图陈旧/DOWN 判定不一致而推不动，两端互相等待，
// 布局与视图长期不动。为了让"判定未收敛的一方"能显式请最重节点立刻重分配，
// 这里补一个请求/回执协议（不改任何路由语义，只触发对端跑一轮既有均衡）：
//
//	帧：BALANCE_REQUEST(type 74) -> BALANCE_REQUEST_OK(type 75)
//	载荷：BalanceRequest{Reason}；回执：BalanceResp{NodeID, Err}
//
// 对端异步执行（不在连接读循环里长期阻塞），回执表示"已受理"，实际迁移结果
// 由该节点自己的 balance summary 日志呈现；未装配回调时回执 Err，调用方据此
// 只打 WARN、不影响本轮其它动作（本地视图收敛仍然生效）。

import (
	"errors"
	"net"
)

const (
	// msgBalanceRequest 请求对端立即跑一轮均衡（重分配）。
	msgBalanceRequest byte = 74
	// msgBalanceRequestOK 重分配请求回执。
	msgBalanceRequestOK byte = 75
)

// BalanceRequest 重分配请求：Reason 仅作日志溯源（如 balance-peer-imbalance）。
type BalanceRequest struct {
	Reason string `json:"reason,omitempty"`
}

// BalanceResp 重分配请求回执：NodeID=对端 selfID，Err=未装配/受理失败原因。
type BalanceResp struct {
	NodeID string `json:"node_id,omitempty"`
	Err    string `json:"err,omitempty"`
}

// RequestRebalance 请求 nodeID 立即跑一轮均衡（重分配）。对端不可达或未装配
// 回调时返回错误，调用方据此只记录告警。
func (m *Manager) RequestRebalance(nodeID, reason string) error {
	if nodeID == "" || nodeID == m.SelfID {
		return nil
	}
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return err
	}
	_, err = m.clientFor(n.ID).requestRebalance(reason)
	return err
}

// requestRebalance 短连接发送 BALANCE_REQUEST 并读取回执。
func (c *Client) requestRebalance(reason string) (BalanceResp, error) {
	addr, err := c.mgr.NodeAddr(c.nodeID)
	if err != nil {
		return BalanceResp{}, err
	}
	conn, err := dial(addr)
	if err != nil {
		return BalanceResp{}, err
	}
	defer conn.Close()
	payload, err := marshalJSON(BalanceRequest{Reason: reason})
	if err != nil {
		return BalanceResp{}, err
	}
	if err := writeFrame(conn, msgBalanceRequest, payload); err != nil {
		return BalanceResp{}, err
	}
	typ, raw, err := readFrame(conn)
	if err != nil {
		return BalanceResp{}, err
	}
	if typ != msgBalanceRequestOK {
		return BalanceResp{}, errors.New("cluster: unexpected balance request reply")
	}
	var resp BalanceResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		return BalanceResp{}, err
	}
	if resp.Err != "" {
		return resp, errors.New("cluster: balance request rejected: " + resp.Err)
	}
	return resp, nil
}

// handleBalanceRequest 服务端处理重分配请求：把请求转交节点侧回调并立即回执
// （回调是异步的，避免长时间占用连接读循环）。
func (s *Server) handleBalanceRequest(conn net.Conn, payload []byte) {
	resp := BalanceResp{NodeID: s.SelfID}
	var req BalanceRequest
	if err := unmarshalJSON(payload, &req); err != nil {
		resp.Err = "malformed balance request"
		writeFrame(conn, msgBalanceRequestOK, mustJSON(resp))
		return
	}
	if s.rebalanceFn == nil {
		resp.Err = "rebalance handler not installed"
		writeFrame(conn, msgBalanceRequestOK, mustJSON(resp))
		return
	}
	if err := s.rebalanceFn(req.Reason); err != nil {
		resp.Err = err.Error()
	}
	writeFrame(conn, msgBalanceRequestOK, mustJSON(resp))
}

// SetRebalanceHandler 装配"立即重分配"回调（db.StartCluster 装配
// sql.Executor.HandlePeerRebalanceRequest）；nil = 未装配（回执 Err，旧节点零回归）。
func (s *Server) SetRebalanceHandler(fn func(reason string) error) {
	s.rebalanceFn = fn
}
