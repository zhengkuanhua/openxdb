package cluster

// v2.6.0 A-2 / baseline F4：孤儿副本登记与只读探针协议。
//
// 背景（20261217 baseline 三机真机复跑）：隔离恢复后归属被改判到缺行节点，
// 原本写入成功的两行仍物理留在原主节点上。接收端 applyPush 只在日志里打一句
// "N local rows not covered by push (retained, not deleted)" 就过去了——既没有
// 留下可查询的登记，也没有让归属判定知道"这一侧其实握着别人没有的数据"，
// 于是孤儿副本永久静默存在，读路径看不到，RPO 判据被击穿。
//
// 这里做两件最小的事：
//  1. 登记：applyPush 发现 localExtra>0 时把 (region, 行数, 原因, 首次时间)
//     记入本机孤儿账本，并在对账成功前一直可见（不静默 retained）；
//  2. 探针：新增只读拉取协议（GET_ORPHAN_REPLICAS），让归属收敛侧能知道
//     "哪个节点上还留着我这边没有的孤儿行"，从而不得把 owner 判给缺行的一方。
//
//	帧：GET_ORPHAN_REPLICAS(type 64) -> GET_ORPHAN_REPLICAS_OK(type 65)
//	载荷：OrphanProbeReq{}（空）
//	回包：OrphanProbeResp{NodeID, Orphans, Err}
//
// 协议为纯只读：不改路由、不改数据、不落盘；旧节点不识别该帧时会直接断开连接，
// 调用方按"对端不支持探针"跳过（零回归）。

import (
	"errors"
	"net"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

const (
	// msgOrphanProbe 请求对端孤儿副本清单（只读）。
	msgOrphanProbe byte = 64
	// msgOrphanProbeOK 对端孤儿副本清单回包。
	msgOrphanProbeOK byte = 65
)

// orphanReplica 单条孤儿副本登记：某 region 在本机留有推送未覆盖的行。
type orphanReplica struct {
	rows   int
	since  time.Time
	reason string
}

// orphanLedger 孤儿副本账本（按 region 聚合，重复登记只刷新行数与原因）。
type orphanLedger struct {
	mu   sync.Mutex
	data map[storage.ID]*orphanReplica
}

// OrphanReplicaInfo 孤儿副本登记的外部只读视图。RegionID 用字符串承载，
// 避免 uint64 在 JSON（前端 JS 数字精度）中失真。
type OrphanReplicaInfo struct {
	RegionID string `json:"region_id,omitempty"`
	Rows     int    `json:"rows,omitempty"`
	Since    string `json:"since,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// recordOrphanReplica 登记（或刷新）一条孤儿副本。rows<=0 表示该 region 的孤儿
// 行已被对账消化，此时清除登记。
func (s *Server) recordOrphanReplica(rid storage.ID, rows int, reason string) {
	if rows <= 0 {
		return
	}
	s.orphans.mu.Lock()
	defer s.orphans.mu.Unlock()
	if s.orphans.data == nil {
		s.orphans.data = make(map[storage.ID]*orphanReplica)
	}
	rec := s.orphans.data[rid]
	if rec == nil {
		rec = &orphanReplica{since: time.Now()}
		s.orphans.data[rid] = rec
	}
	rec.rows = rows
	rec.reason = reason
}

// clearOrphanReplica 清除某 region 的孤儿登记（对账完成/归属与数据重新一致后调用）。
func (s *Server) clearOrphanReplica(rid storage.ID) bool {
	s.orphans.mu.Lock()
	defer s.orphans.mu.Unlock()
	if s.orphans.data == nil {
		return false
	}
	if _, ok := s.orphans.data[rid]; !ok {
		return false
	}
	delete(s.orphans.data, rid)
	return true
}

// OrphanReplicaStats 返回本机孤儿副本登记快照（按 region 升序，便于日志与断言）。
func (s *Server) OrphanReplicaStats() []OrphanReplicaInfo {
	s.orphans.mu.Lock()
	defer s.orphans.mu.Unlock()
	if len(s.orphans.data) == 0 {
		return nil
	}
	out := make([]OrphanReplicaInfo, 0, len(s.orphans.data))
	for rid, rec := range s.orphans.data {
		if rec == nil {
			continue
		}
		out = append(out, OrphanReplicaInfo{
			RegionID: storageIDString(rid),
			Rows:     rec.rows,
			Since:    rec.since.UTC().Format(time.RFC3339),
			Reason:   rec.reason,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RegionID < out[j].RegionID })
	return out
}

// storageIDString 把 region id 转成固定宽度的十进制字符串（同值必同串）。
func storageIDString(rid storage.ID) string {
	return strconv.FormatUint(uint64(rid), 10)
}

// OrphanProbeReq 孤儿副本探针请求（无字段，保留结构以便协议扩展）。
type OrphanProbeReq struct{}

// OrphanProbeResp 孤儿副本探针回包：NodeID=对端 selfID，Orphans=对端登记。
type OrphanProbeResp struct {
	NodeID  string              `json:"node_id,omitempty"`
	Orphans []OrphanReplicaInfo `json:"orphans,omitempty"`
	Err     string              `json:"err,omitempty"`
}

// FetchOrphanReplicas 拉取指定节点登记的孤儿副本清单（只读）。
// 纯只读：不修改对端/本端任何状态。对端不可达或不支持该探针时返回错误，
// 调用方据此跳过该节点（不得据缺失伪造"无孤儿"）。
func (m *Manager) FetchOrphanReplicas(nodeID string) ([]OrphanReplicaInfo, error) {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return nil, err
	}
	resp, err := m.clientFor(n.ID).requestOrphanReplicas()
	if err != nil {
		return nil, err
	}
	return resp.Orphans, nil
}

// requestOrphanReplicas 短连接发送 GET_ORPHAN_REPLICAS 并读取回包。
func (c *Client) requestOrphanReplicas() (OrphanProbeResp, error) {
	addr, err := c.mgr.NodeAddr(c.nodeID)
	if err != nil {
		return OrphanProbeResp{}, err
	}
	conn, err := dial(addr)
	if err != nil {
		return OrphanProbeResp{}, err
	}
	defer conn.Close()
	payload, err := marshalJSON(OrphanProbeReq{})
	if err != nil {
		return OrphanProbeResp{}, err
	}
	if err := writeFrame(conn, msgOrphanProbe, payload); err != nil {
		return OrphanProbeResp{}, err
	}
	typ, raw, err := readFrame(conn)
	if err != nil {
		return OrphanProbeResp{}, err
	}
	if typ != msgOrphanProbeOK {
		return OrphanProbeResp{}, errors.New("cluster: unexpected orphan probe reply")
	}
	var resp OrphanProbeResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		return OrphanProbeResp{}, err
	}
	if resp.Err != "" {
		return OrphanProbeResp{}, errors.New("cluster: orphan probe failed: " + resp.Err)
	}
	return resp, nil
}

// handleOrphanProbe 服务端处理孤儿副本探针：只读返回本机登记。
func (s *Server) handleOrphanProbe(conn net.Conn, payload []byte) {
	resp := OrphanProbeResp{NodeID: s.SelfID, Orphans: s.OrphanReplicaStats()}
	writeFrame(conn, msgOrphanProbeOK, mustJSON(resp))
}

// setLocalOrphanSource 注册本机孤儿账本读取入口（Server.SetManager 调用）。
func (m *Manager) setLocalOrphanSource(src func() []OrphanReplicaInfo) {
	if m == nil {
		return
	}
	m.orphanSrcMu.Lock()
	m.orphanSrc = src
	m.orphanSrcMu.Unlock()
}

// LocalOrphanReplicas 返回本机孤儿副本登记快照（只读，无远端拨号）。
// 未装配（单机 / 纯测试 Manager）时返回 nil —— 调用方不得据此伪造"无孤儿"，
// 只能理解为"本机账本不可读，不做拦截"。
func (m *Manager) LocalOrphanReplicas() []OrphanReplicaInfo {
	if m == nil {
		return nil
	}
	m.orphanSrcMu.RLock()
	src := m.orphanSrc
	m.orphanSrcMu.RUnlock()
	if src == nil {
		return nil
	}
	return src()
}

// LocalOrphanRowCounts 返回本机"region → 孤儿行数"映射（仅 rows > 0 的条目）。
// 供均衡止血（F-B1a）与只读展示（F-B1c）使用；未装配时返回 nil。
func (m *Manager) LocalOrphanRowCounts() map[storage.ID]int {
	stats := m.LocalOrphanReplicas()
	if len(stats) == 0 {
		return nil
	}
	out := make(map[storage.ID]int, len(stats))
	for _, o := range stats {
		if o.Rows <= 0 {
			continue
		}
		rid, err := strconv.ParseUint(o.RegionID, 10, 64)
		if err != nil {
			continue
		}
		out[storage.ID(rid)] = o.Rows
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// setLocalOrphanForget 注入本机孤儿登记清除入口（v2.6.0 B1 收敛：region 已归本机所有时，
// 本机行即权威，早期 push 记下的 local-extra 登记属于过期账，必须清掉，
// 否则 F-B1a 会永久拦住该 region 的归属迁移）。provider 为 nil 时清除不生效。
func (m *Manager) setLocalOrphanForget(f func(rid storage.ID)) {
	if m == nil {
		return
	}
	m.orphanSrcMu.Lock()
	m.orphanForget = f
	m.orphanSrcMu.Unlock()
}

// ForgetLocalOrphan 清除指定 region 的本机孤儿登记。仅在调用方已确认本机为当前 owner
// （本机行即权威）时使用；未装配或 rid 不存在时无副作用。
func (m *Manager) ForgetLocalOrphan(rid storage.ID) bool {
	if m == nil {
		return false
	}
	m.orphanSrcMu.RLock()
	f := m.orphanForget
	m.orphanSrcMu.RUnlock()
	if f == nil {
		return false
	}
	f(rid)
	return true
}
