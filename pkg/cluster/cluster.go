package cluster

// M4 节点拓扑：NodeInfo / 节点注册表 / 集群管理器。
//
// 形态决策（文档 docs/T13_m4_multinode.md）：
//   - 节点注册表 = 内存 Registry + 全局键 m:nodes 落盘（与 m:regions 同层）；
//     ADD NODE 时先完成 TCP 握手（NODE_HELLO/NODE_HELLO_OK 双向身份确认），
//     再写入内存与落盘；DB.Open 时从 m:nodes 反序列化恢复；
//   - 本节点身份 node_id 由 db.Init 写入 openxdb.conf（node_id = node-<8hex>），
//     未初始化该字段的旧数据目录以数据目录短哈希兜底，保证多节点部署可区分；
//   - 存活检测复用 M2 PING/PONG 心跳协议（ts 8B UnixMilli），
//     由 Manager.StartHeartbeat 周期探测远端节点，超时标记 DOWN；
//   - 查询转发走 QUERY_REQ/QUERY_RESP（物理键区间直扫，见 client.go）。

import (
	"encoding/json"
	"errors"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// addrChangeWarned 记录已告警过的"同 node id 地址变更"组合（W18-3 诊断留痕）。
// 键为 id+"|"+新地址；REGISTRY_SYNC 周期广播同一错配时只告警一次，避免刷屏。
var addrChangeWarned sync.Map

// NodeRole 节点角色（M4 第一簇仅数据节点；协调/元数据服务下簇引入）。
type NodeRole string

const (
	// RoleData 数据节点：持有 region 数据并提供查询转发服务。
	RoleData NodeRole = "DATA"
)

// NodeState 节点存活状态。
type NodeState string

const (
	// StateUp 节点在线（心跳正常 / 本节点）。
	StateUp NodeState = "UP"
	// StateDown 节点离线（心跳超时）。
	StateDown NodeState = "DOWN"
)

// NodeInfo 集群节点元信息。
type NodeInfo struct {
	ID       string    `json:"id"`
	Addr     string    `json:"addr"`
	Role     NodeRole  `json:"role"`
	State    NodeState `json:"state"`
	LastSeen int64     `json:"last_seen"` // UnixMilli；0 = 未知
	// DataReady 数据面就绪标记（P3 读聚合 READY 前置）：节点重启/新加入后
	// 数据与路由未对齐时为 false，读路径拒绝跨节点转发；全量对齐推送成功后
	// 置回 true。旧数据目录恢复（无该字段）默认 true（零回归）。
	DataReady bool `json:"data_ready,omitempty"`
}

// MetaNodesKey 节点注册表落盘全局键（不带 region 前缀，与 m:regions 同层）。
func MetaNodesKey() []byte { return []byte("m:nodes") }

// MarshalNodes 序列化节点注册表。
func MarshalNodes(nodes []NodeInfo) ([]byte, error) {
	return json.Marshal(nodes)
}

// UnmarshalNodes 反序列化 m:nodes 载荷。
func UnmarshalNodes(raw []byte) ([]NodeInfo, error) {
	var nodes []NodeInfo
	if err := json.Unmarshal(raw, &nodes); err != nil {
		return nil, err
	}
	return nodes, nil
}

// 标准错误。
var (
	// ErrNodeExists 节点已注册。
	ErrNodeExists = errors.New("cluster: node already registered")
	// ErrNodeNotFound 节点未注册。
	ErrNodeNotFound = errors.New("cluster: node not registered")
	// ErrNodeDown 节点已离线（转发目标不可达）。
	ErrNodeDown = errors.New("cluster: node is down")
	// ErrClusterNotEnabled 未启用集群（未注册任何远端节点）。
	ErrClusterNotEnabled = errors.New("cluster: not enabled (no remote nodes)")
)

// DefaultHeartbeatTimeout 心跳离线判定默认超时（与 StartHeartbeat 的 timeout 默认值同源）。
const DefaultHeartbeatTimeout = 6 * time.Second

// Manager 集群管理器：节点注册表 + 心跳 + 查询转发客户端。
type Manager struct {
	// v1.20.0 C5：分区状态快照（心跳采样缓存）。
	// 写授权热路径只读该快照，不再逐语句真实探活（避免 P95 写延迟与远端
	// PING RTT 强绑定、单节点抖动引发批量误拒）。采样由分区 watcher
	// （CheckPartitionRecovery 每秒一次）与 stale-while-refresh 兜底完成。
	snapMu   sync.Mutex
	snap     PartitionStatus
	snapAt   time.Time
	snapBusy bool
	SelfID   string
	SelfAddr string
	// v2.6.0 B1（F-B1a/F-B1c）：本机孤儿副本账本读取入口。
	// 由 Server.SetManager 注入（Server 持有账本，Manager 被 SQL 层持有），
	// nil = 未装配（纯测试 Manager / 单机路径），读取返回 nil 而不是伪造"无孤儿"。
	orphanSrcMu sync.RWMutex
	orphanSrc   func() []OrphanReplicaInfo
	// v2.6.0 B1（收敛）：本机孤儿登记清除入口，由 Server.SetManager 注入；nil 表示未装配。
	orphanForget func(rid storage.ID)

	mu    sync.RWMutex
	nodes map[string]*NodeInfo

	clients    map[string]*Client // nodeID -> 复用客户端（惰性建立）
	heartbeats *heartbeatLoop
	hbMu       sync.Mutex
	// hbTimeout 心跳离线判定超时口径（StartHeartbeat / SetHeartbeatTimeout 写入，
	// 0 表示用 DefaultHeartbeatTimeout）。状态派生与心跳 tick 必须共用同一口径，
	// 否则 SHOW NODES 与真实心跳判定会分叉（v2.0.9 R2 F2-b）。
	hbTimeout time.Duration
	stopped   bool

	// M6 节点离线回调（心跳 UP->DOWN 首次转换时异步触发一次）。
	onDown func(nodeID string)
	// P3 节点上线回调（心跳 DOWN->UP 首次转换时异步触发一次）：
	// 由 SQL 层装配为 join 同步路由 + failover 接管回迁入口（见 sql/ha_p3.go）。
	onUp func(nodeID string)

	// P2 HA：分区检测与视图 version（见 partition.go）。
	prober      func(id string) bool // 注入探活函数（nil = 真实 PING/PONG）
	viewVersion uint64               // 本节点已知最大视图 version（分区恢复收敛）
	wasMinority bool                 // 上次检查是否处于少数派分区（恢复检测基准）
	onRecover   func(version uint64) // 少数派→多数派恢复回调

	// everUp 记录本进程内曾成功收到过 PONG 的远端节点（启动竞态防护：
	// 从未心跳成功的节点不参与离线判定与 failover，避免集群滚动启动时
	// 误判未就绪节点 DOWN 导致 region 路由被自动重指派污染）。
	everUp map[string]bool
}

// NewManager 创建集群管理器（selfID 必须非空）。
func NewManager(selfID string) *Manager {
	if selfID == "" {
		selfID = "node-local"
	}
	return &Manager{
		SelfID:  selfID,
		nodes:   map[string]*NodeInfo{},
		clients: map[string]*Client{},
		everUp:  map[string]bool{},
	}
}

// SelfNode 返回本节点信息。
func (m *Manager) SelfNode() NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if n, ok := m.nodes[m.SelfID]; ok {
		return *n
	}
	return NodeInfo{ID: m.SelfID, Addr: m.SelfAddr, Role: RoleData, State: StateUp}
}

// RegisterSelf 注册本节点（db.Open 初始化时调用，不落盘 m:nodes——本节点无需注册到自身）。
func (m *Manager) RegisterSelf(addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.SelfAddr = addr
	m.nodes[m.SelfID] = &NodeInfo{
		ID: m.SelfID, Addr: addr, Role: RoleData, State: StateUp,
		LastSeen: time.Now().UnixMilli(),
	}
}

// AddNode 注册远端节点：先 TCP 握手（NODE_HELLO）确认对端身份，再写入注册表。
// 返回对端自报 NodeID（注册名 = 对端 NodeID；重复注册报错）。
func (m *Manager) AddNode(addr string) (string, error) {
	hello, err := m.helloRemote(addr)
	if err != nil {
		return "", err
	}
	if hello.NodeID == "" {
		return "", errors.New("cluster: remote node returned empty id")
	}
	if hello.NodeID == m.SelfID {
		return "", errors.New("cluster: cannot add self node")
	}
	m.mu.Lock()
	if n, ok := m.nodes[hello.NodeID]; ok {
		// 幂等重注册：节点重启（换地址）后重新 ADD NODE 时更新地址与状态，
		// 保持同一 NodeID，不重复报错。
		n.Addr = addr
		n.State = StateUp
		n.LastSeen = time.Now().UnixMilli()
		m.mu.Unlock()
		return hello.NodeID, nil
	}
	m.nodes[hello.NodeID] = &NodeInfo{
		ID: hello.NodeID, Addr: addr, Role: RoleData, State: StateUp,
		LastSeen: time.Now().UnixMilli(), DataReady: true,
	}
	m.mu.Unlock()
	return hello.NodeID, nil
}

// BroadcastRegistry 将本节点注册表快照广播给所有已注册远端节点（G2 修复）。
// ADD NODE 仅发起节点单向注册，导致 B/C 互相不可达（跨节点转发报
// node not registered）；每次 AddNode 成功后调用，使全拓扑注册表收敛一致。
// 尽力而为：单节点失败不阻断其余节点同步，返回首个错误（由调用方记录）。
func (m *Manager) BroadcastRegistry() error {
	nodes := m.ListNodes()
	var firstErr error
	for _, n := range nodes {
		if n.ID == m.SelfID {
			continue
		}
		if err := m.clientFor(n.ID).syncRegistry(nodes, m.SelfID); err != nil {
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// RegisterPeers 批量注册节点（接收 REGISTRY_SYNC 时调用）：
// 逐个 RegisterPeer 合并注册表快照（幂等、跳过自身与空 ID）。
func (m *Manager) RegisterPeers(nodes []NodeInfo) {
	for i := range nodes {
		n := nodes[i]
		if n.ID == "" || n.ID == m.SelfID {
			continue
		}
		m.RegisterPeer(n.ID, n.Addr)
	}
}

// SetNodes 整体替换注册表（db.Open 从 m:nodes 恢复时调用；保持本节点条目存在）。
func (m *Manager) SetNodes(nodes []NodeInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes = map[string]*NodeInfo{}
	for i := range nodes {
		n := nodes[i]
		m.nodes[n.ID] = &n
	}
	if _, ok := m.nodes[m.SelfID]; !ok {
		m.nodes[m.SelfID] = &NodeInfo{ID: m.SelfID, Addr: m.SelfAddr, Role: RoleData, State: StateUp, LastSeen: time.Now().UnixMilli()}
	}
}

// ListNodes 返回注册表快照（含本节点，按 ID 排序）。
func (m *Manager) ListNodes() []NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]NodeInfo, 0, len(m.nodes))
	for _, n := range m.nodes {
		out = append(out, *n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// GetNode 返回节点信息。
func (m *Manager) GetNode(id string) (NodeInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.nodes[id]
	if !ok {
		return NodeInfo{}, false
	}
	return *n, true
}

// NodeAddr 返回节点链路地址（未注册报错）。
func (m *Manager) NodeAddr(id string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.nodes[id]
	if !ok {
		return "", ErrNodeNotFound
	}
	return n.Addr, nil
}

// HasRemoteNodes 是否存在已注册的远端节点（用于集群能力判断）。
func (m *Manager) HasRemoteNodes() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for id := range m.nodes {
		if id != m.SelfID {
			return true
		}
	}
	return false
}

// RegisterPeer 注册对端节点（双向握手：收到 NODE_HELLO 时调用）。
// 已存在则刷新地址与状态；本节点自身忽略。握手场景视为数据面就绪。
func (m *Manager) RegisterPeer(id, addr string) {
	m.RegisterPeerData(id, addr, true)
}

// RegisterPeerData 注册/刷新对端节点并携带数据面就绪标记（REGISTRY_SYNC 接收端用）。
// 已存在条目以广播快照的 DataReady 为准（P3：SetDataReady 的未就绪状态随注册表
// 广播传播到全网）；新条目使用传入值。本节点自身忽略。
// P3 修复（D4.5 复测）：节点重启时 SetDataReady(false) 触发 BroadcastRegistry，
// 会把该节点抢先置 UP，导致心跳 tick 的 DOWN->UP 检测永不触发、onUp 回调丢失。
// 因此本机旧状态为 DOWN 而广播快照为 UP（节点恢复广播）时，在锁外触发
// notifyUp，直接驱动 SQL 层 HandleNodeUp（join 同步路由 + failover 接管回迁）。
func (m *Manager) RegisterPeerData(id, addr string, dataReady bool) {
	if id == "" || id == m.SelfID {
		return
	}
	var oldDown bool
	var prevAddr string
	m.mu.Lock()
	if n, ok := m.nodes[id]; ok {
		oldDown = n.State == StateDown
		prevAddr = n.Addr
		n.Addr = addr
		n.State = StateUp
		n.DataReady = dataReady
		if t := time.Now().UnixMilli(); t > n.LastSeen {
			n.LastSeen = t
		}
	} else {
		m.nodes[id] = &NodeInfo{ID: id, Addr: addr, Role: RoleData, State: StateUp, LastSeen: time.Now().UnixMilli(), DataReady: dataReady}
	}
	m.mu.Unlock()
	// W18-3：同一 node id 被不同地址重复上报——注册表按"最后上报"覆盖地址，
	// 若两个地址实际是两台主机（同 node_id 重复注册、ADD NODE 填了别人地址、
	// 镜像数据目录带来的陈旧 m:nodes），failover 候选就会指向错误主机，
	// 表现为 W18-2 复测里的 "candidate node-a ... dial tcp 192.168.100.202:7791"。
	// 覆盖语义保持不变（节点正常换地址依赖它），此处仅按 (id,addr) 首次留痕，
	// 避免 REGISTRY_SYNC 周期广播刷屏。配合 sql 侧 failover 日志的 addr= 字段
	// 即可直接定位错配来源。
	if prevAddr != "" && prevAddr != addr {
		if _, loaded := addrChangeWarned.LoadOrStore(id+"|"+addr, struct{}{}); !loaded {
			log.Printf("cluster: %s: node %s addr changed %s -> %s (prevStateDown=%v dataReady=%v)", m.SelfID, id, prevAddr, addr, oldDown, dataReady)
		}
	}
	if oldDown {
		m.notifyUp(id)
	}
}

// MarkHeartbeat 记录对端心跳响应时间（更新 LastSeen 并置 UP）。
func (m *Manager) MarkHeartbeat(id string, ts int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n, ok := m.nodes[id]; ok {
		n.State = StateUp
		if ts > n.LastSeen {
			n.LastSeen = ts
		}
		m.everUp[id] = true
	}
}

// EverUp 返回本进程内是否曾成功收到过该节点 PONG（启动竞态防护判定）。
func (m *Manager) EverUp(id string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.everUp[id]
}

// MarkDown 标记节点离线。
func (m *Manager) MarkDown(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n, ok := m.nodes[id]; ok {
		n.State = StateDown
	}
}

// IsDown 节点是否已离线（未注册视为在线，兼容"未注册即本地"的单机语义）。
//
// v2.0.9 R2 F2-b：判定口径与 SHOW NODES / 均衡统计统一走 DerivedState
// （心跳 LastSeen 实时派生），不再只读注册表里可能陈旧的 State 字段。
func (m *Manager) IsDown(id string) bool {
	return m.EffectiveState(id) == StateDown
}

// SetHeartbeatTimeout 设置心跳超时口径（不启动心跳循环也可用：状态派生与
// StartHeartbeat 共用同一超时值，避免两处口径分叉）。d<=0 表示回到默认值。
func (m *Manager) SetHeartbeatTimeout(d time.Duration) {
	m.hbMu.Lock()
	m.hbTimeout = d
	m.hbMu.Unlock()
}

// HeartbeatTimeout 返回当前心跳超时口径（未设置时为 DefaultHeartbeatTimeout）。
func (m *Manager) HeartbeatTimeout() time.Duration {
	m.hbMu.Lock()
	defer m.hbMu.Unlock()
	if m.hbTimeout <= 0 {
		return DefaultHeartbeatTimeout
	}
	return m.hbTimeout
}

// DerivedState 按心跳数据源（LastSeen + everUp）在指定时刻现算节点状态。
//
// 派生规则与 heartbeatLoop.tick 的离线判定严格同源：
//  1. 本节点恒为 UP；未注册节点恒为 UP（兼容"未注册即本地"的单机语义）；
//  2. 显式置 DOWN（心跳已判离线 / 运维强制下线）保持 DOWN，直到心跳重新收到
//     PONG（MarkHeartbeat/MarkUp 会置回 UP）——MarkDown 是粘性的；
//  3. 本进程内从未收到过该节点 PONG（everUp=false）时保持 UP，即启动竞态防护
//     （滚动启动期间不得把未就绪节点判为 DOWN）；
//  4. 否则按 now - LastSeen > HeartbeatTimeout() 现算：超时即 DOWN，新鲜即 UP。
//
// 因此 SHOW NODES、IsDown 与心跳 tick 三者对同一节点同一时刻给出同一结论。
func (m *Manager) DerivedState(id string, now time.Time) NodeState {
	timeout := m.HeartbeatTimeout()
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.derivedStateLocked(id, now, timeout)
}

// EffectiveState 以当前时刻派生节点状态（DerivedState 的 now=time.Now() 简写）。
func (m *Manager) EffectiveState(id string) NodeState {
	return m.DerivedState(id, time.Now())
}

// derivedStateLocked 派生状态的加锁实现（调用方需持有 m.mu 的读锁）。
func (m *Manager) derivedStateLocked(id string, now time.Time, timeout time.Duration) NodeState {
	if id == m.SelfID {
		return StateUp
	}
	n, ok := m.nodes[id]
	if !ok {
		return StateUp
	}
	if n.State == StateDown {
		return StateDown
	}
	if !m.everUp[id] {
		// 启动竞态防护：与 heartbeatLoop.tick 的 !EverUp 短路完全一致。
		return StateUp
	}
	if now.UnixMilli()-n.LastSeen > timeout.Milliseconds() {
		return StateDown
	}
	return StateUp
}

// SetOnDown 注册节点离线回调：心跳检测到节点 UP->DOWN 时异步触发一次。
// 回调在独立 goroutine 中执行（不阻塞心跳循环；调用方须自行处理并发与锁）。
func (m *Manager) SetOnDown(fn func(nodeID string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onDown = fn
}

// notifyDown 异步触发离线回调（仅 UP->DOWN 首次转换，由心跳 tick 判定后调用）。
func (m *Manager) notifyDown(id string) {
	m.mu.RLock()
	fn := m.onDown
	m.mu.RUnlock()
	if fn != nil {
		go fn(id)
	}
}

// SetOnUp 注册节点上线回调：心跳检测到节点 DOWN->UP 时异步触发一次。
// 回调在独立 goroutine 中执行（不阻塞心跳循环；调用方须自行处理并发与锁）。
func (m *Manager) SetOnUp(fn func(nodeID string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onUp = fn
}

// notifyUp 异步触发上线回调（仅 DOWN->UP 首次转换，由心跳 tick 判定后调用）。
func (m *Manager) notifyUp(id string) {
	m.mu.RLock()
	fn := m.onUp
	m.mu.RUnlock()
	if fn != nil {
		go fn(id)
	}
}

// SetDataReady 更新节点数据面就绪标记并广播注册表（P3 读聚合 READY 前置）。
// 调用方（SQL 层）在本节点数据/路由对齐完成或未就绪时调用；广播为尽力而为，
// 单节点失败不阻断本地状态更新。
func (m *Manager) SetDataReady(id string, v bool) error {
	m.mu.Lock()
	if n, ok := m.nodes[id]; ok {
		n.DataReady = v
	}
	m.mu.Unlock()
	return m.BroadcastRegistry()
}

// NodeDataReady 查询节点数据面就绪状态：未注册视为就绪（兼容"未注册即本地"
// 与单机语义，零回归）。
func (m *Manager) NodeDataReady(id string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.nodes[id]
	if !ok {
		return true
	}
	return n.DataReady
}

// ensureRemote 校验转发目标存在且在线。
func (m *Manager) ensureRemote(id string) (*NodeInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.nodes[id]
	if !ok {
		return nil, ErrNodeNotFound
	}
	if id == m.SelfID {
		return n, nil
	}
	if n.State == StateDown {
		return nil, ErrNodeDown
	}
	return n, nil
}

// ---- 查询转发（client.go 实现底层会话） ----

// ScanRemote 将物理区间 [start, end) 转发到归属节点执行，返回远端行。
// beginTS>0 时远端按快照版本过滤（M8 分布式快照隔离）。
// txID 为发起方显式事务 ID（M18-A 事务上下文），随 QUERY_REQ 传播；空串不携带。
func (m *Manager) ScanRemote(nodeID string, start, end []byte, limit int, beginTS uint64, txID string) ([]QueryRow, error) {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return nil, err
	}
	return m.clientFor(n.ID).Scan(start, end, limit, beginTS, txID)
}

// ScanSortedRemote 转发带排序窗口的区间扫描（M12-2）：
// 远端本地排序后截取 [spec.Offset, spec.Offset+spec.Limit) 返回，
// 支持 LIMIT 下推 top-N / OFFSET 下推窗口行。
// txID 为发起方显式事务 ID（M18-A 事务上下文），随 QUERY_REQ 传播；空串不携带。
func (m *Manager) ScanSortedRemote(nodeID string, start, end []byte, beginTS uint64, spec *SortSpec, txID string) ([]QueryRow, error) {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return nil, err
	}
	return m.clientFor(n.ID).ScanSorted(start, end, beginTS, spec, txID)
}

// ScanMultiRemote 将同一归属节点的多个物理区间合并为一次往返执行
// （v1.19.0 远端区间聚合），返回按请求顺序分组的行。
// beginTS>0 时远端按快照版本过滤（M8 分布式快照隔离）。
// txID 为发起方显式事务 ID（M18-A 事务上下文），随 QUERY_MULTI_REQ 传播。
func (m *Manager) ScanMultiRemote(nodeID string, ranges []QueryRange, beginTS uint64, txID string) ([][]QueryRow, error) {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return nil, err
	}
	return m.clientFor(n.ID).ScanMulti(ranges, beginTS, txID)
}

// GetRemote 将点查转发到归属节点执行；未命中返回 storage.ErrNotFound。
// beginTS>0 时远端按快照版本过滤（M8 分布式快照隔离）。
// txID 为发起方显式事务 ID（M18-A 事务上下文），随 QUERY_REQ 传播；空串不携带。
func (m *Manager) GetRemote(nodeID string, key []byte, beginTS uint64, txID string) ([]byte, error) {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return nil, err
	}
	return m.clientFor(n.ID).Get(key, beginTS, txID)
}

// helloRemote 与远端完成节点握手（连接 + NODE_HELLO -> NODE_HELLO_OK）。
func (m *Manager) helloRemote(addr string) (*HelloOKPayload, error) {
	conn, err := dial(addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	payload, err := marshalJSON(HelloPayload{NodeID: m.SelfID, Addr: m.SelfAddr, Version: protoVersion})
	if err != nil {
		return nil, err
	}
	if err := writeFrame(conn, msgNodeHello, payload); err != nil {
		return nil, err
	}
	typ, raw, err := readFrame(conn)
	if err != nil {
		return nil, err
	}
	if typ != msgNodeHelloOK {
		return nil, errors.New("cluster: unexpected handshake reply")
	}
	var ok HelloOKPayload
	if err := unmarshalJSON(raw, &ok); err != nil {
		return nil, err
	}
	return &ok, nil
}

// clientFor 惰性获取（复用）到某节点的客户端会话。
func (m *Manager) clientFor(nodeID string) *Client {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.clients[nodeID]; ok {
		return c
	}
	c := &Client{nodeID: nodeID, mgr: m}
	m.clients[nodeID] = c
	return c
}

// ---- 心跳循环（heartbeat.go 实现） ----

// StartHeartbeat 启动心跳循环：周期对每个远端节点 PING，
// 超过 timeout 未收到 PONG 的节点标记 DOWN。interval<=0 时默认 2s，timeout<=0 默认 6s。
// 返回后可调用 Stop 停止。
func (m *Manager) StartHeartbeat(interval, timeout time.Duration) {
	m.hbMu.Lock()
	defer m.hbMu.Unlock()
	if m.heartbeats != nil {
		return
	}
	if interval <= 0 {
		interval = 2 * time.Second
	}
	if timeout <= 0 {
		timeout = DefaultHeartbeatTimeout
	}
	// F2-b：把生效超时记到 Manager 上，使 SHOW NODES / IsDown 的实时派生与
	// 心跳 tick 的离线判定共用同一阈值。
	m.hbTimeout = timeout
	m.heartbeats = newHeartbeatLoop(m, interval, timeout)
	m.heartbeats.start()
}

// Stop 停止心跳循环并关闭全部复用连接。
func (m *Manager) Stop() {
	m.hbMu.Lock()
	if m.heartbeats != nil {
		m.heartbeats.stop()
		m.heartbeats = nil
	}
	m.hbMu.Unlock()
	m.mu.Lock()
	for id, c := range m.clients {
		c.close()
		delete(m.clients, id)
	}
	m.mu.Unlock()
}
