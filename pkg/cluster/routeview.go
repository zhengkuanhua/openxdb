package cluster

// v2.0.9 R2 F3（P10）：权威归属视图只读查询协议。
//
// 背景：SHOW REGION ROUTES CONSISTENCY 需要**对比各端 owner**，而不是只看本机
// 视图。既有路由同步均为"推"（REGION_PUSH / ROUTE_SYNC，发送端 → 接收端），
// 拿不到对端当前视图；这里补一个只读拉取请求（无任何写入副作用）：
//
//	帧：GET_ROUTE_VIEW(type 62) -> GET_ROUTE_VIEW_OK(type 63)
//	载荷：RouteViewGetReq{}（空）
//	回包：RouteViewGetResp{NodeID, Routes, Err}
//
// 该请求不校验 epoch、不改路由、不落盘，仅在 router 未注入时报错。
// 视图中 Node=="" 表示"对端本地持有"，回包前由服务端补记为对端 selfID，
// 使调用方可以按节点 id 直接比较（避免 Node=="" 在各端含义不同）。

import (
	"errors"
	"net"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
)

const (
	// msgRouteViewGet 请求对端 region 归属视图（只读）。
	msgRouteViewGet byte = 62
	// msgRouteViewGetOK 对端归属视图回包。
	msgRouteViewGetOK byte = 63
	// routeViewFetchTimeout 视图拉取的整体读写超时。
	//
	// v2.6.0 A-6：现场（20261217 15:0x）隔离恢复后出现"网络已通、SQL 全部卡死、
	// 重启才恢复"。原因是本函数只有 dial 超时（3s），writeFrame/readFrame 没有
	// deadline：对端 accept 之后若不回包（对端正被 balance/自愈长任务占住），调用
	// 方会**永久阻塞**；而自愈是在 balanceMu 内被调用的，锁一旦永久持有，所有
	// 需要该锁的 SQL 路径全部排队挂死。这里给连接设置绝对超时，让最坏情况退化为
	// "本轮自愈失败并跳过该节点"，而不是把整个实例锁死。
	routeViewFetchTimeout = 3 * time.Second
)

// RouteViewGetReq 归属视图拉取请求（无字段，保留结构以便协议扩展）。
type RouteViewGetReq struct{}

// RouteViewGetResp 归属视图回包：NodeID=对端 selfID，Routes=对端当前视图。
type RouteViewGetResp struct {
	NodeID string                `json:"node_id,omitempty"`
	Routes []sharding.RegionInfo `json:"routes,omitempty"`
	Err    string                `json:"err,omitempty"`
}

// FetchRouteView 拉取指定节点的当前 region 归属视图（F3 一致性核对）。
// 纯只读：不修改对端/本端路由，不触发任何落盘。对端不可达或未装配 router
// 时返回错误，调用方据此跳过该节点（不伪造归属）。
func (m *Manager) FetchRouteView(nodeID string) ([]sharding.RegionInfo, error) {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return nil, err
	}
	resp, err := m.clientFor(n.ID).requestRouteView()
	if err != nil {
		return nil, err
	}
	return resp.Routes, nil
}

// requestRouteView 短连接发送 GET_ROUTE_VIEW 并读取 GET_ROUTE_VIEW_OK。
func (c *Client) requestRouteView() (RouteViewGetResp, error) {
	addr, err := c.mgr.NodeAddr(c.nodeID)
	if err != nil {
		return RouteViewGetResp{}, err
	}
	conn, err := dial(addr)
	if err != nil {
		return RouteViewGetResp{}, err
	}
	defer conn.Close()
	// v2.6.0 A-6：必须设绝对 deadline，否则对端不回包时 readFrame 永久阻塞。
	if err := conn.SetDeadline(time.Now().Add(routeViewFetchTimeout)); err != nil {
		return RouteViewGetResp{}, err
	}
	payload, err := marshalJSON(RouteViewGetReq{})
	if err != nil {
		return RouteViewGetResp{}, err
	}
	if err := writeFrame(conn, msgRouteViewGet, payload); err != nil {
		return RouteViewGetResp{}, err
	}
	typ, raw, err := readFrame(conn)
	if err != nil {
		return RouteViewGetResp{}, err
	}
	if typ != msgRouteViewGetOK {
		return RouteViewGetResp{}, errors.New("cluster: unexpected route view reply")
	}
	var resp RouteViewGetResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		return RouteViewGetResp{}, err
	}
	if resp.Err != "" {
		return RouteViewGetResp{}, errors.New("cluster: route view fetch failed: " + resp.Err)
	}
	return resp, nil
}

// handleRouteViewGet 服务端处理归属视图拉取：只读返回本地视图，
// Node=="" 补记为本节点，使各端 owner 可直接按节点 id 比较。
func (s *Server) handleRouteViewGet(conn net.Conn, payload []byte) {
	resp := RouteViewGetResp{NodeID: s.SelfID}
	if s.router == nil {
		resp.Err = "router not injected"
	} else {
		routes := s.router.AllRegions()
		out := make([]sharding.RegionInfo, 0, len(routes))
		for _, rg := range routes {
			if rg.Node == "" {
				rg.Node = s.SelfID
			}
			rg.Local = false
			out = append(out, rg)
		}
		resp.Routes = out
	}
	writeFrame(conn, msgRouteViewGetOK, mustJSON(resp))
}
