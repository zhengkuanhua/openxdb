package cluster

// 节点链路服务端：监听集群端口，处理节点间协议帧。
//   - NODE_HELLO -> NODE_HELLO_OK：双向身份握手（本节点回执自身 NodeID/Addr）；
//   - QUERY_REQ -> QUERY_RESP：按物理键区间直扫本机存储并原样返回字节行；
//   - PING -> PONG：复用 M2 心跳协议（存活检测）。
//
// 查询执行直接走存储层（storage.Storage 的 Scan/Get），不经过 SQL 执行器：
// 转发只传"物理键区间"，远端无需感知表结构；单行点查/区间扫描均为只读，
// 本簇不做跨节点一致性快照（文档说明留待下簇）。

import (
	"bytes"
	"errors"
	"log"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/tso"
)

// Server 集群节点服务。
type Server struct {
	SelfID   string
	SelfAddr string
	st       storage.Storage
	// router 分片路由（ASSIGN REGION 数据装载时学习 region 归属）。
	// 由 db.StartCluster 注入，与 SQL 执行器共享同一指针。
	router *sharding.Router
	// mgr 集群管理器（双向握手时注册对端节点）。由 db.StartCluster 注入。
	mgr *Manager

	ln net.Listener
	wg sync.WaitGroup
	// idleTimeout 空闲连接保活上限（读超时防御，默认 30s）。
	idleTimeout time.Duration
	closed      chan struct{}
	once        sync.Once

	// 2PC participant state (M5): pending2pc caches prepared ops;
	// durable marker keys live under m:2pc:* (see txn2pc.go).
	mu2pc      sync.Mutex
	pending2pc map[string][]TxnOp
	// orphans 孤儿副本账本（v2.6.0 A-2 / baseline F4）：区域推送时发现"本机已有
	// 但推送未覆盖"的行即登记，保留到对账完成，供只读探针（GET_ORPHAN_REPLICAS）
	// 暴露给归属收敛侧，避免孤儿数据被静默 retained。
	orphans orphanLedger
	// prepareFail 参与者 prepare 阶段故障注入（测试专用；nil = 正常路径）。
	prepareFail func(txID string) error
	// commitFail 参与者 commit 阶段故障注入（测试专用；nil = 正常路径）。
	commitFail func(txID string) error
	// tso 本地/全局时间戳源（M8）：nil = 未装配（旧路径，不做版本过滤）。
	// 中心化部署下本节点即为发号权威，TSO_REQ 由其批量发放。
	tso tso.Source
	// tsoHA TSO 主备状态机（B2）：非 nil 时 TSO_REQ 走"仅已授权主发号"分支，
	// follower 回执 not tso leader 触发客户端选主；nil = 未启用 HA（单点语义）。
	tsoHA *tsoHAState
	// ddlApply 节点侧 DDL 元数据 apply 回调（T34）：由 db.StartCluster 装配
	// sql.Executor.ApplyRemoteDDL；nil = 未装配（不接收目录变更）。
	ddlApply func(req DDLPushReq) error
	// catalogSnapshot 节点侧库目录快照回调（v2.1.2 D1-R-2）：由 db.StartCluster 装配
	// sql.Executor.CatalogSnapshot，供对端 CATALOG_PULL 入向拉取；nil = 未装配。
	catalogSnapshot func() ([]CatalogDBEntry, error)
	// backupPrepare 节点侧 T35 备份候选点回调（db.StartCluster 装配
	// sql.Executor.RemoteBackupPrepare）；nil = 未装配（回执 Err）。
	backupPrepare func(req BackupPrepareReq) (BackupPrepareResp, error)
	// backupDo 节点侧 T35 分布式备份执行回调（db.StartCluster 装配
	// sql.Executor.RemoteBackupDo）；nil = 未装配（回执 Err）。
	backupDo func(req BackupDoReq) (BackupDoResp, error)
	// restoreDo 节点侧 T35 分布式恢复执行回调（db.StartCluster 装配
	// sql.Executor.RemoteRestoreDo）；nil = 未装配（回执 Err）。
	restoreDo func(req RestoreDoReq) (RestoreDoResp, error)
	// epochNotify 节点侧 P0 HA epoch 广播接收回调（db.StartCluster 装配
	// db.DB.NoteEpoch）；nil = 未装配（忽略 EPOCH_NOTIFY，旧节点零回归）。
	epochNotify func(epoch uint64)
	// regionEpochCheck 节点侧 P1 HA 路由消息 epoch 校验回调（db.StartCluster 装配
	// sql.Executor.CheckRegionPushEpoch）；nil = 未装配（跳过校验，旧节点/关闭开关零回归）。
	// 签名：clusterEpoch=消息级全局纪元，regionEpoch=该 region owner 变更纪元，rid=region ID；
	// 返回 err 表示消息陈旧，接收端拒绝更新路由并记日志。
	regionEpochCheck func(clusterEpoch, regionEpoch uint64, rid storage.ID) error
	// fullAlignFn 节点侧 v1.7.0 全量对齐回调（db.StartCluster 装配
	// sql.Executor.PushAllRegionsToNode）；nil = 未装配（FULLALIGN_REQ 回执 Err）。
	// 签名：dest=推送目的地 NodeID（请求方自身，旧主）。
	fullAlignFn func(dest string) error
	// routeSyncFn 节点侧权威路由视图同步回调（db.StartCluster 装配
	// sql.Executor.PushRouteViewToNode）；nil = 未装配（FULLALIGN_REQ{RoutesOnly} 回执 Err）。
	// 签名：dest=路由视图接收方 NodeID（重启节点自身）。
	// D4.4 修复：重启节点主动拉取权威 region 归属视图，不依赖对端 UP 事件检测。
	routeSyncFn func(dest string) error
	// implicitLearnFn 节点侧隐式整表 region 归属学习回调（v2.0.4，db.StartCluster
	// 装配 sql.Executor.LearnImplicitRoutesFromPeers）；nil = 未装配（旧节点零回归，
	// 仅内存登记不落盘）。
	// 签名：routes=权威视图携带的隐式整表 region 条目（RegionID 带 1<<63 高位）。
	implicitLearnFn func(routes []sharding.RegionInfo) error
	// rebalanceFn 节点侧"立即重分配"回调（v2.0.9 R2 F3+ 自愈，db.StartCluster
	// 装配 sql.Executor.HandlePeerRebalanceRequest）；nil = 未装配（回执 Err，
	// 旧节点零回归）。
	// 签名：reason=对端给出的触发原因（日志溯源用），返回错误仅表示未受理。
	rebalanceFn func(reason string) error
	// ownershipNotify 节点侧集群轨归属纪元通知回调（P9，db.StartCluster 装配
	// db.DB.NoteOwnershipView）；nil = 未装配（旧节点零回归）。
	// 签名：term=消息携带的集群纪元（0=源端无纪元信息），selfOwns=本次应用后
	// 本节点是否仍持有 region 归属，authoritative=是否为权威全量视图——只有
	// 权威全量视图下的"本机不再持有任何 region"才可判定归属被更高纪元收回。
	ownershipNotify func(term uint64, selfOwns, authoritative bool)
	// participantCommit 参与者提交落库回调（v1.20.0 C1，db.StartCluster 装配
	// db.DB.ApplyParticipantBatch）；nil = 未装配：commit2pc 直接写存储
	// （旧行为，单机/未启用复制时零回归）。非 nil 时参与者 COMMIT 经事务层
	// 提交链路落库，产生 WAL 与 binlog 条目，使参与者侧数据可被从端复制。
	// 签名：txID=2PC 事务 ID，commitTS=提交时间戳，batch=参与者提交批次
	// （数据键 + 版本记录 + 2PC 元键），与旧路径 st.Write 的批次完全一致。
	participantCommit func(txID string, commitTS uint64, batch *storage.WriteBatch) error
	// participantOwnerCheck 参与者归属校验开关提供者（v1.20.0 C3，db.StartCluster
	// 装配 sql.Executor.TwoPCReplicaQuorum）；nil 或返回 false = 关闭：prepare 不
	// 校验 region 归属，与 v1.19.0 逐字一致（默认 off 零回归）。详见 replicas.go。
	participantOwnerCheck func() bool
	// muOwner 保护 participantOwnerCheck（与 mu2pc 分离，避免校验入口持
	// 2PC 状态锁回调 SQL 层开关造成锁序问题）。仅启动期装配、运行期只读。
	muOwner sync.Mutex
	// ownerConflicts 归属视图冲突累计计数（v1.20.1 P0-1）：本机路由视图中
	// "归属他人却标本地"的自相矛盾条目经 reconcileOwnerView 收敛的次数。
	ownerConflicts atomic.Int64
	// muConsensus 保护 consensus（v2.6.0 P1）：只用于启动期装配与读取，
	// 独立成锁，避免与 mu2pc / muOwner 形成锁序问题。
	muConsensus sync.Mutex
	// consensus 节点一致性状态机（v2.6.0 P1）：nil = 未装配。
	// 未装配时协议帧（51-55）回执 Err=consensus not enabled，
	// 既有帧与既有路径逐字不变（零回归）。P1 不接入写路径。
	consensus *ConsensusState
	// electionPending P3 选举强化开关在状态机缺位时的挂起值：
	// 配置层先 SET、状态机后装配的路径（SET PERSIST 重启恢复、db.StartCluster
	// 先于 SetConsensus）由此补应用，避免"设置成功但实际没生效"。
	// nil = 无挂起值（全关）。受 muConsensus 保护。
	electionPending *ElectionOptions

	// muCommit 保护 v2.6.0 P2 的提交确认表与本地已应用位点回调，独立成锁，
	// 避免与 muConsensus / mu2pc / muOwner 形成锁序问题。
	muCommit sync.Mutex
	// commits 提交确认表（v2.6.0 P2）：nil = 未开启 quorum 提交确认。
	commits *CommitTracker
	// appliedMark 本机 region 已应用位点查询回调（follower 应答 owner 探测用）。
	appliedMark func(region storage.ID) (AppliedMark, bool)
}

// SetTSO 注入时间戳源（M8：db.StartCluster 装配本地发号器）。
// nil 表示不启用快照隔离（单机旧路径零回归）。
func (s *Server) SetTSO(src tso.Source) { s.tso = src }

// SetParticipantCommit 装配参与者提交落库回调（v1.20.0 C1，由 db.StartCluster
// 注入 db.DB.ApplyParticipantBatch）。
// 回调负责把参与者 COMMIT 的整批写入（数据键 + 版本记录 + 2PC 元键）经事务
// 层提交链路落库，从而产生 WAL 与 binlog 条目供从端复制；返回错误时
// commit2pc 原样上抛且不清除 pending2pc（协调者重试可重放）。
// 传 nil 恢复旧行为：commit2pc 直接 st.Write（未装配/未启用复制零回归）。
func (s *Server) SetParticipantCommit(fn func(txID string, commitTS uint64, batch *storage.WriteBatch) error) {
	s.participantCommit = fn
}

// SetPrepareFail 设置参与者 prepare 阶段故障钩子（仅测试使用；传 nil 恢复）。
func (s *Server) SetPrepareFail(fn func(txID string) error) {
	s.mu2pc.Lock()
	defer s.mu2pc.Unlock()
	s.prepareFail = fn
}

// SetCommitFail 注入参与者 commit 阶段故障（测试专用；nil = 正常路径）。
func (s *Server) SetCommitFail(fn func(txID string) error) {
	s.mu2pc.Lock()
	defer s.mu2pc.Unlock()
	s.commitFail = fn
}

// NewServer 创建节点服务（selfID 为对端可见的节点身份）。
func NewServer(st storage.Storage, selfID string) *Server {
	return &Server{
		SelfID:      selfID,
		st:          st,
		idleTimeout: 30 * time.Second,
		closed:      make(chan struct{}),
		pending2pc:  map[string][]TxnOp{},
	}
}

// SetAddr 记录本节点对外地址（供 HELLO_OK 回执）。
func (s *Server) SetAddr(addr string) { s.SelfAddr = addr }

// SetRouter 注入分片路由（供 REGION_PUSH 数据装载更新本地路由视图）。
func (s *Server) SetRouter(r *sharding.Router) { s.router = r }

// SetRegionEpochChecker 注入 P1 路由消息 epoch 校验回调（db.StartCluster 装配
// sql.Executor.CheckRegionPushEpoch）；传 nil 恢复零回归（跳过校验）。
func (s *Server) SetRegionEpochChecker(fn func(clusterEpoch, regionEpoch uint64, rid storage.ID) error) {
	s.regionEpochCheck = fn
}

// checkPushEpoch 校验 P1 路由消息 epoch 新鲜度：
//   - 校验器未装配（旧节点）或消息不带 clusterEpoch（=0：关闭开关/ASSIGN 旧路径）
//     → 放行（版本协商防呆 + 零回归）；
//   - 否则交由装配的回调判定（陈旧 → 返回错误，接收方拒绝更新路由并记日志）。
func (s *Server) checkPushEpoch(clusterEpoch, regionEpoch uint64, rid storage.ID) error {
	if s.regionEpochCheck == nil || clusterEpoch == 0 {
		return nil
	}
	return s.regionEpochCheck(clusterEpoch, regionEpoch, rid)
}

// SetManager 注入集群管理器（供 NODE_HELLO 双向注册对端节点）。
// v2.6.0 B1（F-B1c）：同时把本机孤儿账本读取入口注册进 Manager——SQL 层只持有
// Manager，看不到 Server，`SHOW ORPHAN REPLICAS` 与均衡止血判据都经由该入口
// 读本机登记（纯只读快照，不拨号、不修改任何状态）。
func (s *Server) SetManager(m *Manager) {
	s.mgr = m
	m.setLocalOrphanSource(s.OrphanReplicaStats)
	m.setLocalOrphanForget(func(rid storage.ID) { s.clearOrphanReplica(rid) })
}

// SetFullAlignHandler 注入 v1.7.0 全量对齐回调（db.StartCluster 装配
// sql.Executor.PushAllRegionsToNode）；传 nil 恢复未装配（FULLALIGN_REQ 回执 Err）。
func (s *Server) SetFullAlignHandler(fn func(dest string) error) { s.fullAlignFn = fn }

// SetRouteSyncHandler 注入权威路由视图同步回调（db.StartCluster 装配
// sql.Executor.PushRouteViewToNode）；传 nil 恢复未装配（FULLALIGN_REQ{RoutesOnly} 回执 Err）。
// D4.4 修复：重启节点经此路径主动从集群权威源刷新 region 归属视图。
func (s *Server) SetRouteSyncHandler(fn func(dest string) error) { s.routeSyncFn = fn }

// SetImplicitRouteLearnHandler 注入隐式整表 region 归属学习回调（v2.0.4，
// db.StartCluster 装配 sql.Executor.LearnImplicitRoutesFromPeers）。
// 隐式归属的持久化（m:region:implicit）归 sql 包单一所有：cluster 侧只负责把
// 权威视图里携带的隐式条目转交，避免两处各写一套序列化格式。
func (s *Server) SetImplicitRouteLearnHandler(fn func(routes []sharding.RegionInfo) error) {
	s.implicitLearnFn = fn
}

// SetOwnershipNotify 注入集群轨归属纪元通知回调（P9，db.StartCluster 装配
// db.DB.NoteOwnershipView）；传 nil 恢复未装配（不推进归属纪元，零回归）。
// OwnershipSnapshot 上报本机当前"是否在本地视图里持有 region 归属"与"可作
// 权威源的其它节点数"（P9 NEW-1 重启归属判定用）。
// 重启节点若仍持有归属且存在其它节点，其归属必须由权威视图确认后才能写入；
// 单节点集群（peerCount==0）本地视图即最终视图，不受该约束（零回归）。
func (s *Server) OwnershipSnapshot() (selfOwns bool, peerCount int) {
	if s.mgr != nil {
		for _, n := range s.mgr.ListNodes() {
			if n.ID != s.SelfID {
				peerCount++
			}
		}
	}
	return s.selfOwnsAny(), peerCount
}

func (s *Server) SetOwnershipNotify(fn func(term uint64, selfOwns, authoritative bool)) {
	s.ownershipNotify = fn
}

// notifyOwnership 应用完路由/装载消息后通知上层本机归属状态（P9）：
// selfOwns 取"应用后本机路由视图中是否存在 Node 为空或等于本节点的 region"，
// 与写路径/路由判定同源，避免另行推导出错。
func (s *Server) notifyOwnership(term uint64, authoritative bool) {
	if s.ownershipNotify == nil {
		return
	}
	s.ownershipNotify(term, s.selfOwnsAny(), authoritative)
}

// selfOwnsAny 判断本机路由视图是否仍持有任一 region 归属。
//
// v1.20.1 P0-1（归属视图分裂收敛）：Node=="" 的"未指派即本节点"兼容语义只在
// Local=true（本机确实持有该 region 的数据/装载归属）时成立。此前无条件把
// Node=="" 视为本机归属，于是"本机不持有、来源也未声明归属"的未指派条目
// （applyRouteSync/applyPush 学习远端视图时 Local=false）会让节点凭空自认
// owner，与真实 owner 形成归属视图分裂（真机 192.168.100.201/203 同时报
// self_owns=true），写路径被 P9 误授权 → 双写风险。
// 显式归属（Node==SelfID）仍无条件成立，保持既有接管/迁移语义不变。
func (s *Server) selfOwnsAny() bool {
	if s.router == nil {
		return false
	}
	for _, rg := range s.router.AllRegions() {
		if rg.Node == s.SelfID {
			return true
		}
		if rg.Node == "" && rg.Local {
			return true
		}
	}
	return false
}

// Serve 在已有 listener 上提供服务，返回实际监听地址（127.0.0.1:0 场景获取端口）。
func (s *Server) Serve(ln net.Listener) (string, error) {
	s.ln = ln
	addr := ln.Addr().String()
	if s.SelfAddr == "" {
		s.SelfAddr = addr
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return addr, nil
}

// ListenAndServe 监听 addr 并启动服务，返回实际监听地址。
func (s *Server) ListenAndServe(addr string) (string, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", err
	}
	return s.Serve(ln)
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			select {
			case <-s.closed:
				return
			default:
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer conn.Close()
			s.handleConn(conn)
		}()
	}
}

// Close 关闭服务。
func (s *Server) Close() error {
	s.once.Do(func() { close(s.closed) })
	if s.ln != nil {
		s.ln.Close()
	}
	s.wg.Wait()
	return nil
}

func (s *Server) handleConn(conn net.Conn) {
	// 每帧读超时防御：长时间无数据视为异常连接
	for {
		conn.SetReadDeadline(time.Now().Add(s.idleTimeout))
		typ, payload, err := readFrame(conn)
		if err != nil {
			return
		}
		switch typ {
		case msgNodeHello:
			s.handleHello(conn, payload)
		case msgQueryReq:
			s.handleQuery(conn, payload)
		case msgQueryMultiReq:
			// v1.19.0 远端区间聚合：多区间单次请求 + 区间流式分块回传
			s.handleQueryMulti(conn, payload)
		case msgRegionPush:
			s.handlePut(conn, payload)
		case msgRegistrySync:
			s.handleRegistrySync(conn, payload)
		case msgPing:
			// 复用 M2 心跳：原样回 ts
			writeFrame(conn, msgPong, payload)
		case msg2pcPrepareReq:
			s.handle2pcPrepare(conn, payload)
		case msg2pcCommitReq:
			s.handle2pcCommit(conn, payload)
		case msg2pcAbortReq:
			s.handle2pcAbort(conn, payload)
		case msgTsoReq:
			s.handleTso(conn, payload)
		case msgTsoElect:
			// B2 TSO HA：选主请求（竞逐者拉票，主以 epoch 授予）
			s.handleTsoElect(conn, payload)
		case msgTsoFence:
			// B2 TSO HA：降级广播（新主通告 epoch，陈旧主自降）
			s.handleTsoFence(conn, payload)
		case msgTsoLeaseVote:
			// v2.1.0 H1（NEW-5）：租约拉票（多数派授予候选接任 TSO 主的租约）
			s.handleTsoLeaseVote(conn, payload)
		case msgTsoLeaseRenew:
			// v2.1.0 H1（NEW-5）：租约续约（现主向多数派延长租约）
			s.handleTsoLeaseRenew(conn, payload)
		case msgDDLPush:
			s.handleDDLPush(conn, payload)
		case msgCatalogPull:
			// v2.1.2 D1-R-2：对端入向拉取库目录快照（落后节点自愈通道）
			s.handleCatalogPull(conn, payload)
		case msgBackupPrepare:
			s.handleBackupPrepare(conn, payload)
		case msgBackupDo:
			s.handleBackupDo(conn, payload)
		case msgRestoreDo:
			s.handleRestoreDo(conn, payload)
		case msgEpochNotify:
			// P0 HA：epoch 广播（升主授权通知；无回执，单向尽力而为）
			s.handleEpoch(conn, payload)
		case msgFullAlignReq:
			// v1.7.0：全量对齐请求（回迁降级兜底；目标节点推送全部 region 后回执）
			s.handleFullAlign(conn, payload)
		case msgRouteViewGet:
			// v2.0.9 R2 F3（P10）：归属视图只读拉取（SHOW REGION ROUTES
			// CONSISTENCY 用；不改路由、不落盘）
			s.handleRouteViewGet(conn, payload)
		case msgBalanceRequest:
			// v2.0.9 R2 F3+（自愈）：对端请求立即重分配。判定未收敛但本机无
			// 超额可迁时，由该侧请最重节点跑一轮均衡，避免"双方都不动"。
			s.handleBalanceRequest(conn, payload)
		case msgNodeVoteReq:
			// v2.6.0 P1：拉票请求（未装配状态机时回执 Err，零回归）
			s.handleNodeVote(conn, payload)
		case msgNodeLeaseRenew:
			// v2.6.0 P1：租约续约请求
			s.handleNodeLeaseRenew(conn, payload)
		case msgNodeTermNotify:
			// v2.6.0 P1：term 通告（单向，无回执）
			s.handleNodeTermNotify(conn, payload)
		case msgNodeAppliedNotify:
			// v2.6.0 P2：副本已应用位点上报（单向，无回执；未装配确认表则丢弃）
			s.handleNodeAppliedNotify(conn, payload)
		case msgNodeAppliedProbe:
			// v2.6.0 P2：已应用位点探测（一问一答）
			s.handleNodeAppliedProbe(conn, payload)
		case msgOrphanProbe:
			// v2.6.0 A-2（baseline F4）：孤儿副本只读探针（不改路由、不落盘）
			s.handleOrphanProbe(conn, payload)
		default:
			return // 未知帧：断开
		}
	}
}

// handleHello 处理节点握手：双向注册对端，回执自身 NodeID/Addr。
func (s *Server) handleHello(conn net.Conn, payload []byte) {
	var hello HelloPayload
	if err := unmarshalJSON(payload, &hello); err != nil {
		return
	}
	// 双向注册：发起方加入本机注册表（含 m:nodes 落盘，重启后仍可路由到对方）。
	// 握手是低频操作，落盘失败不阻断回执（内存注册已生效，转发可用）。
	if s.mgr != nil && hello.NodeID != "" && hello.NodeID != s.SelfID {
		s.mgr.RegisterPeer(hello.NodeID, hello.Addr)
		s.persistNodes()
	}
	resp, err := marshalJSON(HelloOKPayload{NodeID: s.SelfID, Addr: s.SelfAddr})
	if err != nil {
		return
	}
	writeFrame(conn, msgNodeHelloOK, resp)
}

// persistNodes 将节点注册表落盘 m:nodes（双向握手触发，与 execAddNode 落盘同一键）。
func (s *Server) persistNodes() {
	if s.st == nil || s.mgr == nil {
		return
	}
	raw, err := MarshalNodes(s.mgr.ListNodes())
	if err != nil {
		return
	}
	batch := &storage.WriteBatch{}
	batch.Puts = append(batch.Puts, storage.KVPair{Key: MetaNodesKey(), Value: raw})
	_ = s.st.Write(batch)
}

// handleQuery 执行转发查询（只读：Scan/Get）。
func (s *Server) handleQuery(conn net.Conn, payload []byte) {
	var req QueryReq
	if err := unmarshalJSON(payload, &req); err != nil {
		writeFrame(conn, msgQueryResp, mustJSON(QueryResp{Err: "bad request"}))
		return
	}
	var resp QueryResp
	switch req.Op {
	case OpGet:
		v, err := s.st.Get(req.Start)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				resp = QueryResp{Err: remoteNotFound}
			} else {
				resp = QueryResp{Err: err.Error()}
			}
		} else {
			resp = QueryResp{Row: &QueryRow{Key: req.Start, Value: v}}
		}
	case OpScan:
		rows, err := s.scanRange(req.Start, req.End, req.Limit, req.BeginTS, req.Sort)
		if err != nil {
			resp = QueryResp{Err: err.Error()}
		} else {
			resp = QueryResp{Rows: rows}
		}
	default:
		resp = QueryResp{Err: "unknown op"}
	}
	writeFrame(conn, msgQueryResp, mustJSON(resp))
}

// handleQueryMulti 处理 QUERY_MULTI_REQ（v1.19.0 远端区间聚合）：
// 逐区间执行扫描（复用 scanRange，快照版本过滤 / 排序窗口语义与 QUERY_REQ 的
// OpScan 完全一致），并按 multiChunkBytes / multiChunkRows 预算分块流式回传
// QUERY_MULTI_RESP，最后以 Done=true 收尾。任一区间出错即以 Done=true 终止，
// 与逐区间请求的"错误前置返回"语义一致。
func (s *Server) handleQueryMulti(conn net.Conn, payload []byte) {
	var req MultiQueryReq
	if err := unmarshalJSON(payload, &req); err != nil {
		writeFrame(conn, msgQueryMultiResp, mustJSON(MultiQueryChunk{Err: "bad request", Done: true}))
		return
	}
	if req.Op != OpScan {
		writeFrame(conn, msgQueryMultiResp, mustJSON(MultiQueryChunk{Err: "unknown op", Done: true}))
		return
	}
	for i, r := range req.Ranges {
		rows, err := s.scanRange(r.Start, r.End, r.Limit, req.BeginTS, r.Sort)
		if err != nil {
			writeFrame(conn, msgQueryMultiResp, mustJSON(MultiQueryChunk{Index: i, Err: err.Error(), Done: true}))
			return
		}
		if err := s.writeMultiChunks(conn, i, rows); err != nil {
			return
		}
	}
	writeFrame(conn, msgQueryMultiResp, mustJSON(MultiQueryChunk{Done: true}))
}

// writeMultiChunks 按载荷预算把单个区间的行分块回传（每块一帧）。
// 返回错误表示连接写失败（调用方直接结束，不再写收尾帧）。
func (s *Server) writeMultiChunks(conn net.Conn, index int, rows []QueryRow) error {
	for start := 0; start < len(rows); {
		end := start
		size := 0
		for end < len(rows) && end-start < multiChunkRows {
			size += len(rows[end].Key) + len(rows[end].Value)
			if size > multiChunkBytes && end > start {
				break
			}
			end++
		}
		frame, err := marshalJSON(MultiQueryChunk{Index: index, Rows: rows[start:end]})
		if err != nil {
			return err
		}
		if err := writeFrame(conn, msgQueryMultiResp, frame); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// handlePut 处理 REGION_PUSH：同一 WriteBatch 内写入全量行 + 学习路由 + 落盘 m:regions。
func (s *Server) handlePut(conn net.Conn, payload []byte) {
	var req RegionPushReq
	if err := unmarshalJSON(payload, &req); err != nil {
		writeFrame(conn, msgRegionPushOK, mustJSON(RegionPushResp{Err: "bad push request"}))
		return
	}
	resp, err := s.applyPush(&req)
	if err != nil {
		writeFrame(conn, msgRegionPushOK, mustJSON(RegionPushResp{Err: err.Error()}))
		return
	}
	writeFrame(conn, msgRegionPushOK, mustJSON(resp))
}

// handleRegistrySync 处理 REGISTRY_SYNC（G2 修复）：合并源节点注册表快照并落盘 m:nodes。
// 幂等：RegisterPeer 对已存在节点刷新地址与状态；本节点自身条目忽略。
func (s *Server) handleRegistrySync(conn net.Conn, payload []byte) {
	var req RegistrySyncReq
	if err := unmarshalJSON(payload, &req); err != nil {
		writeFrame(conn, msgRegistrySyncOK, mustJSON(RegistrySyncResp{Err: "bad registry sync request"}))
		return
	}
	if s.mgr != nil {
		s.mgr.RegisterPeers(req.Nodes)
		// 注册表落盘：重启后仍可路由到全部节点（失败不阻断回执，内存已生效）
		s.persistNodes()
	}
	writeFrame(conn, msgRegistrySyncOK, mustJSON(RegistrySyncResp{}))
}

// applyPush 执行数据装载：目标节点将 region 数据与路由原子写入本机。
// region 元信息以"本节点"视图落盘（Node=""、Local=true），
// 数据写入物理键空间原样保留（含 region 前缀），覆盖式装载幂等。
// SyncOnly=true 时降级为纯路由同步（applyRouteSync），不写数据。
func (s *Server) applyPush(req *RegionPushReq) (RegionPushResp, error) {
	if s.router == nil {
		return RegionPushResp{}, errors.New("cluster: router not injected")
	}
	if req.SyncOnly {
		return s.applyRouteSync(req)
	}
	// P1 epoch 前置校验（写数据/学路由前）：消息带 clusterEpoch 且本机已装配校验器时，
	// 校验本次接收 region 与路由视图条目的 epoch 新鲜度；陈旧消息整批拒绝
	// （不写数据、不学路由），防分区双端各自装载覆盖。
	if err := s.checkPushEpoch(req.ClusterEpoch, req.Region.RegionEpoch, req.Region.RegionID); err != nil {
		return RegionPushResp{}, err
	}
	// W18-3 修复（W18-2 三节点复测暴露的日志错位）：本次接收 region 的 epoch 已
	// 由上面单独校验，其余路由条目陈旧时不再整批拒绝——旧实现直接 return err，
	// 会让一个与本次 failover 无关的陈旧条目把整批数据装载打掉；更严重的是错误
	// 文本里的 rid 属于另一 region，发送端日志读成
	// "candidate node-b failed for region A: ... (rid=B)"，
	// 即 W18-2 报告的"failover 日志 rid 与 region 编号错位"。
	// 与 applyRouteSync 对齐：陈旧条目跳过学习并记日志（不覆盖本地路由），
	// 本次接收 region 自身陈旧时仍整批拒绝（防旧视图覆盖新视图）。
	staleRoutes := make(map[storage.ID]struct{})
	for _, route := range req.Routes {
		if err := s.checkPushEpoch(req.ClusterEpoch, route.RegionEpoch, route.RegionID); err != nil {
			if route.RegionID == req.Region.RegionID {
				return RegionPushResp{}, err
			}
			staleRoutes[route.RegionID] = struct{}{}
			log.Printf("cluster: %s: push route entry skipped rid=%d (pushing region %d) epoch stale: %v", s.SelfID, route.RegionID, req.Region.RegionID, err)
		}
	}
	batch := &storage.WriteBatch{}
	for _, row := range req.Rows {
		batch.Puts = append(batch.Puts, storage.KVPair{Key: row.Key, Value: row.Value})
	}
	// 学习源节点路由视图（第一簇约定：源视图为权威）：
	// 其余 region 按其归属记录：Node 非空直接学习；Node=="" 表示源节点未持有
	// （源侧已用 regionHoldsLocal 仅把本地持有者补记 selfID），目标节点不得无条件
	// 补记 req.SrcID——仅本机真正持有数据的 region 保持本地视图，未持有者保持
	// 未指派，避免 reintroduce region 漂移。
	// 本次接收的 region 单独处理为本地（见下）。
	for _, route := range req.Routes {
		if route.RegionID == req.Region.RegionID {
			continue // 本次接收 region 稍后单独落本地
		}
		if _, stale := staleRoutes[route.RegionID]; stale {
			continue // W18-3：陈旧路由条目已跳过，不学习（防旧视图覆盖新视图）
		}
		if route.Node == "" {
			holds, err := s.regionHoldsLocal(route)
			if err != nil {
				return RegionPushResp{}, err
			}
			if holds {
				// 本机物理持有该 region：保持本地视图（Node=="" 即本节点）
				route.Node = ""
				route.Local = true
			} else if cur, ok := s.router.FindRegion(route.RegionID); ok && cur.Node != "" {
				continue // 本机不持有且已有明确远端归属：保留原归属，不覆盖
			} else {
				// 本机不持有且无明确归属：保持未指派，不补记 SrcID
				route.Node = ""
				route.Local = false
			}
		}
		route = s.normalizeRouteOwner(route)
		if err := s.router.UpsertRegion(route); err != nil {
			return RegionPushResp{}, err
		}
	}
	// 学习本次接收 region 的归属（D4.4 修复：不再无条件落本地）：
	//   - ClaimOwner=true（ASSIGN/迁移/回迁装载）：目标成为 owner，落本地视图；
	//   - Region.Node 为空（旧节点/单机 region 未显式化）：沿用"未指派即本节点"语义；
	//   - Region.Node == 本节点：源视图已确认本节点为 owner，落本地视图；
	//   - 其余（Region.Node 为第三方或源节点）：本机仅持副本，保持远端归属与 local=false，
	//     避免全量对齐/重启刷新把他人 region 误判为本地，形成孤立读写视图（GAP A/C 根因）。
	rg := req.Region
	if req.ClaimOwner {
		rg.Node = s.SelfID // 归属声明：目标节点成为该 region owner
	}
	rg = s.normalizeRouteOwner(rg)
	rg.State = sharding.StateActive
	if err := s.router.UpsertRegion(rg); err != nil {
		return RegionPushResp{}, err
	}
	// 权威视图收敛（D4.4 次要缺陷修复）：全量装载携带源节点完整路由视图时，
	// 清理"权威视图中不存在、且区间已被现役 region 完全接管"的本地历史 region。
	pruned, retained := 0, 0
	if req.Authoritative {
		var cerr error
		pruned, retained, cerr = s.convergeRouteView(req.Routes, req.Region.RegionID)
		if cerr != nil {
			return RegionPushResp{}, cerr
		}
	}
	// NEW-1 可观测性（重启双主分叉）：装载前统计本机该 region 已有行中"被本次
	// 推送同键覆盖"与"推送未覆盖的本机残留行"。物理数据一律不删除（残留行保留，
	// 由后续回迁/权威视图归并对齐），仅计数并告警，避免已写入数据被静默丢弃。
	overwritten, localExtra := s.regionDivergence(req.Region, req.Rows)
	if overwritten > 0 || localExtra > 0 {
		log.Printf("cluster: %s: push region %d overwrites %d local rows, %d local rows not covered by push (retained, not deleted)",
			s.SelfID, req.Region.RegionID, overwritten, localExtra)
	}
	// v2.6.0 A-2（baseline F4）：本机留有推送未覆盖的行 = 孤儿副本，必须显式登记
	// 并保留到对账完成，不能只在日志里"retained"过去。归属收敛侧通过只读探针
	// 看到这条登记，就不会再把 owner 判给缺行的一方。
	if localExtra > 0 {
		s.recordOrphanReplica(req.Region.RegionID, localExtra, "region-push:local-extra")
		log.Printf("cluster: %s: orphan_replica region=%d rows=%d reason=region-push:local-extra pending-reconcile (kept locally, never silently dropped)",
			s.SelfID, req.Region.RegionID, localExtra)
	}
	// 落盘 m:regions（路由表变更随数据同批次原子提交）
	// v1.20.1 P0-1：装载完成先收敛"归属他人却标本地"的自相矛盾标记，
	// 再落盘，避免矛盾视图被持久化并在重启后扩散。
	s.reconcileOwnerView()
	seq, regions := s.router.Dump()
	metaRaw, err := sharding.MarshalMeta(seq, regions)
	if err != nil {
		return RegionPushResp{}, err
	}
	batch.Puts = append(batch.Puts, storage.KVPair{Key: sharding.MetaRegionsKey(), Value: metaRaw})
	if err := s.st.Write(batch); err != nil {
		return RegionPushResp{}, err
	}
	// P9：装载完成即本机归属事实确定（本次接收 region 归本地），推进集群轨
	// 归属纪元——目标节点由此获得"在纪元 term 上持有归属"的授权记录，写路径
	// 的 fencing 门槛（AllowWrite）随之生效。
	s.notifyOwnership(req.ClusterEpoch, req.Authoritative)
	return RegionPushResp{Rows: len(req.Rows), Pruned: pruned, RetainedStale: retained,
		Overwritten: overwritten, LocalExtra: localExtra}, nil
}

// regionDivergence 统计本次装载将产生的数据分歧（只读，不修改任何数据）：
//   - overwritten：本机已有行中，推送同键但值不同的行数（装载后被覆盖）；
//   - localExtra：本机已有但推送未覆盖的行数（物理保留）。
//
// 供 NEW-1 场景"重启节点本地写入与权威推送冲突"的可观测性使用。
func (s *Server) regionDivergence(rg sharding.RegionInfo, rows []QueryRow) (overwritten, localExtra int) {
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	local, err := s.st.Scan(storage.KeyRange{Start: start, End: end}, regionDivergenceScanLimit)
	if err != nil || len(local) == 0 {
		return 0, 0
	}
	incoming := make(map[string][]byte, len(rows))
	for _, row := range rows {
		incoming[string(row.Key)] = row.Value
	}
	for _, kv := range local {
		if v, ok := incoming[string(kv.Key)]; ok {
			if !bytes.Equal(v, kv.Value) {
				overwritten++
			}
			continue
		}
		localExtra++
	}
	return overwritten, localExtra
}

// regionDivergenceScanLimit 分歧统计的单 region 扫描上限（仅告警用，超限截断）。
const regionDivergenceScanLimit = 8192

// applyRouteSync 纯路由同步（SyncOnly=true）：路由变更全网广播的接收端。
//  1. 先删除 DeleteIDs 路由（SPLIT 广播移除旧 region，幂等）；
//  2. 按源权威视图学习 Routes：Node 非空直接学习；Node=="" 沿用持有校验语义
//     （本机持有→保持本地视图；不持有且已有远端归属→保留原归属；否则未指派）；
//  3. 权威全量同步（Authoritative=true，重启刷新路径）时收敛本地 region 集合：
//     清理权威视图不存在、区间已被现役 region 完全取代的历史残留（D4.4 修复）；
//  4. 落盘 m:regions。
//
// 不写数据、不把 req.Region 落本地（本机未持有该 region，不得标记为本地）。
func (s *Server) applyRouteSync(req *RegionPushReq) (RegionPushResp, error) {
	if s.router == nil {
		return RegionPushResp{}, errors.New("cluster: router not injected")
	}
	// v2.0.4：隐式整表 region 归属单独学习（不进 regions 集合）。
	// 归属信息随权威视图下发，使重启后的纯转发节点也能拿到"未切分表归谁"，
	// 不必再靠各节点自行推断（此前各节点都当整表归自己，纯转发节点永久不可写）。
	if len(req.ImplicitRoutes) > 0 {
		if s.implicitLearnFn != nil {
			if err := s.implicitLearnFn(req.ImplicitRoutes); err != nil {
				return RegionPushResp{}, err
			}
		} else {
			// 未装配回调（旧路径/单测直连）：仅内存登记，不落盘。
			for _, rg := range req.ImplicitRoutes {
				if rg.TableID == 0 || rg.Node == "" || rg.Explicit || !sharding.IsImplicitRegionID(rg.RegionID) {
					continue
				}
				if s.router.HasStoredRegions(rg.TableID) {
					continue
				}
				s.router.SetImplicitRegionOwner(rg.TableID, rg.Node)
			}
		}
	}
	for _, rid := range req.DeleteIDs {
		if err := s.router.DeleteRegion(rid); err != nil {
			return RegionPushResp{}, err
		}
	}
	for _, route := range req.Routes {
		// 防御：隐式整表 region 条目绝不能进 regions 集合（会污染显式分片视图）。
		// 正常路径下发送端已把隐式归属放进 ImplicitRoutes 独立字段。
		if sharding.IsImplicitRegionID(route.RegionID) {
			continue
		}
		// P1 epoch 校验：陈旧条目跳过（不覆盖本地路由）并记日志；其余条目继续，
		// 路由广播为尽力而为，单条陈旧不阻断整体同步（防旧分区广播覆盖新视图）。
		if err := s.checkPushEpoch(req.ClusterEpoch, route.RegionEpoch, route.RegionID); err != nil {
			log.Printf("cluster: %s: stale route sync rejected rid=%d clusterEpoch=%d regionEpoch=%d: %v", s.SelfID, route.RegionID, req.ClusterEpoch, route.RegionEpoch, err)
			continue
		}
		if route.Node == "" {
			holds, err := s.regionHoldsLocal(route)
			if err != nil {
				return RegionPushResp{}, err
			}
			if holds {
				// 本机物理持有该 region：保持本地视图（Node=="" 即本节点）
				route.Node = ""
				route.Local = true
			} else if cur, ok := s.router.FindRegion(route.RegionID); ok && cur.Node != "" {
				continue // 本机不持有且已有明确远端归属：保留原归属，不覆盖
			} else {
				// 本机不持有且无明确归属：保持未指派，不补记 SrcID
				route.Node = ""
				route.Local = false
			}
		}
		route = s.normalizeRouteOwner(route)
		if err := s.router.UpsertRegion(route); err != nil {
			return RegionPushResp{}, err
		}
	}
	// 权威视图收敛（D4.4 次要缺陷修复）：重启节点拉取权威视图后，本地集合必须与
	// 权威视图收敛一致——否则历史 region（如与现役 region 区间完全重叠的 rid=3）
	// 会继续以 local=true 出现在 SHOW REGION ROUTES。增量广播（Authoritative=false）
	// 只含本次变更条目，严禁做收敛删除。
	pruned, retained := 0, 0
	if req.Authoritative {
		var cerr error
		pruned, retained, cerr = s.convergeRouteView(req.Routes, 0)
		if cerr != nil {
			return RegionPushResp{}, cerr
		}
	}
	// v1.20.1 P0-1：学习完远端视图后收敛自相矛盾的归属标记（归属他人却标本地），
	// 保证落盘 m:regions 与内存视图一致且不自相矛盾。
	s.reconcileOwnerView()
	seq, regions := s.router.Dump()
	metaRaw, err := sharding.MarshalMeta(seq, regions)
	if err != nil {
		return RegionPushResp{}, err
	}
	batch := &storage.WriteBatch{}
	batch.Puts = append(batch.Puts, storage.KVPair{Key: sharding.MetaRegionsKey(), Value: metaRaw})
	if err := s.st.Write(batch); err != nil {
		return RegionPushResp{}, err
	}
	// P9：路由视图应用完成 → 推进集群轨归属纪元。权威全量视图（重启刷新路径）
	// 若显示本机不再持有任何 region，则本机归属已被更高纪元收回，写路径随即
	// 被 fencing 拒绝（陈旧主/重启旧视图不能再写）；增量广播只用于授予，
	// 不据"本条不含本机 region"判定收回。
	s.notifyOwnership(req.ClusterEpoch, req.Authoritative)
	return RegionPushResp{Pruned: pruned, RetainedStale: retained}, nil
}

// convergeRouteView 以权威写入视图收敛本地 region 集合（D4.4 次要缺陷修复）。
//
// 缺陷：路由视图同步此前只做 upsert 学习 + DeleteIDs 显式删除，从不清理"权威
// 视图中并不存在"的本地记录。节点重启后 m:regions 里 SPLIT/迁移前的历史 region
// （实测 rid=3 与现役 rid=7 区间完全重叠）被重新装载并标 local=true，
// SHOW REGION ROUTES 因此出现权威视图没有的 region，视图与权威不收敛。
//
// 清理判定唯一依据 sharding.Router.PruneSupersededRegions：仅当某本地 region
// 的 RegionID 不在权威视图、且其键区间被权威视图中同表 region 完全覆盖时才移除。
// keepID 非 0 时表示本次数据装载的 region，必须保留：若它不在权威视图内（权威
// 视图残缺/装载与视图不同步）则整批放弃收敛，宁可不清理也不误删现役 region。
//
// 物理数据一律不动：本方法只改路由视图。被移除的 region 若本机仍持有物理键空间，
// 计入 retained 并打告警日志，物理数据保留待人工对账清理，绝不自动删除数据。
func (s *Server) convergeRouteView(authoritative []sharding.RegionInfo, keepID storage.ID) (pruned, retained int, err error) {
	if len(authoritative) == 0 {
		return 0, 0, nil
	}
	if keepID != 0 {
		found := false
		for i := range authoritative {
			if authoritative[i].RegionID == keepID {
				found = true
				break
			}
		}
		if !found {
			log.Printf("cluster: %s: skip route view convergence: authoritative view misses incoming region rid=%d", s.SelfID, keepID)
			return 0, 0, nil
		}
	}
	removed := s.router.PruneSupersededRegions(authoritative)
	for _, rg := range removed {
		holds, herr := s.regionHoldsLocal(rg)
		if herr != nil {
			return len(removed), retained, herr
		}
		if holds {
			retained++
			log.Printf("cluster: %s: route view converged: superseded region rid=%d table=%d [%x,%x) removed from view (local flag cleared); physical keys retained on this node, manual GC required",
				s.SelfID, rg.RegionID, rg.TableID, rg.StartKey, rg.EndKey)
			continue
		}
		log.Printf("cluster: %s: route view converged: superseded region rid=%d table=%d [%x,%x) removed from view (no local data)",
			s.SelfID, rg.RegionID, rg.TableID, rg.StartKey, rg.EndKey)
	}
	return len(removed), retained, nil
}

// normalizeRouteOwner 依据权威归属归一 Local 标记（D4.4 修复）。
//
// 集群内 region 归属只有一个事实源：RegionInfo.Node。Local 必须由 Node 推导，
// 否则会出现"owner 是本节点但 local=false"（写路径按 owner 判定会静默写本地，
// 形成分叉写）或"owner 是远端但 local=true"（孤立读视图，重启节点看不到
// 他人 region）两类矛盾视图，正是 D4.4 GAP A/C 的未闭合根因。
//   - Node 为空或等于本节点 → Node 归一为空（"未指派即本节点"既有语义）+ Local=true；
//   - Node 为远端 → Local=false，保留远端归属。
func (s *Server) normalizeRouteOwner(rg sharding.RegionInfo) sharding.RegionInfo {
	if rg.Node == "" || rg.Node == s.SelfID {
		rg.Node = ""
		rg.Local = true
		return rg
	}
	rg.Local = false
	return rg
}

// regionHoldsLocal 判断本机物理键空间 [EncodeRegionKey(rid,StartKey), EncodeRegionKey(rid,EndKey))
// 是否存在至少一个键（主表或索引行）。用于接收远端路由视图时对 Node=="" 条目做持有校验：
// 与 pkg/sql 的 regionHoldsLocal 同语义（cluster 包不反向依赖 sql 包，故本地等价实现），
// 仅本机真正持有数据的 region 才有资格保持本地视图，未持有者保持未指派。
func (s *Server) regionHoldsLocal(rg sharding.RegionInfo) (bool, error) {
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		// 开放上界：半开区间覆盖全部 r{rid} 物理键（与 execAssignRegion 一致）
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	kvs, err := s.st.Scan(storage.KeyRange{Start: start, End: end}, 1)
	if err != nil {
		return false, err
	}
	return len(kvs) > 0, nil
}

// reconcileOwnerView 收敛本机路由视图中自相矛盾的归属标记（v1.20.1 P0-1）。
//
// 归属事实只有一个来源：RegionInfo.Node。归属他人（Node 非空且非本机）的条目
// 不得同时标 Local=true——否则该 region 在本机既是"他人 region"又是"本地持有"，
// SHOW REGION ROUTES 出现自相矛盾视图，写路径按 local 判定会把它当作可本地服务，
// 与真实 owner 形成双写（归属视图分裂的落地形态）。
//
// 本方法只改内存路由标记，不触碰物理数据；收敛次数累计到 ownerConflicts，
// 由 OwnerViewConflicts 暴露给 SHOW CLUSTER STATUS 做可观测口径。
// 返回本批次收敛的冲突条目数。
func (s *Server) reconcileOwnerView() int {
	if s.router == nil {
		return 0
	}
	conflicts := 0
	for _, rg := range s.router.AllRegions() {
		if rg.Node == "" || rg.Node == s.SelfID || !rg.Local {
			continue
		}
		rg.Local = false
		if err := s.router.UpsertRegion(rg); err != nil {
			log.Printf("cluster: %s: reconcile owner view rid=%d: %v", s.SelfID, rg.RegionID, err)
			continue
		}
		conflicts++
		log.Printf("cluster: %s: owner view conflict converged rid=%d table=%d owner=%s (local flag cleared, physical keys kept)",
			s.SelfID, rg.RegionID, rg.TableID, rg.Node)
	}
	if conflicts > 0 {
		s.ownerConflicts.Add(int64(conflicts))
	}
	return conflicts
}

// OwnerViewConflicts 返回本节点启动以来归属视图冲突收敛的累计次数（可观测）。
func (s *Server) OwnerViewConflicts() int64 {
	return s.ownerConflicts.Load()
}

// scanRange 区间扫描 [start, end)；end 为空表示无上界。
// beginTS>0 时逐行做快照版本过滤（M8 分布式快照隔离）。
// spec 非空时（M12-2）：过滤后按 spec 提取排序键本地排序，再截取
// [Offset, Offset+Limit) 窗口返回；Limit<=0 表示窗口无上界。
func (s *Server) scanRange(start, end []byte, limit int, beginTS uint64, spec *SortSpec) ([]QueryRow, error) {
	rows, err := s.st.Scan(storage.KeyRange{Start: start, End: end}, limit)
	if err != nil {
		return nil, err
	}
	out := make([]QueryRow, 0, len(rows))
	for _, kv := range rows {
		if beginTS > 0 {
			visible, verr := VersionVisible(s.st.Scan, kv.Key, beginTS)
			if verr != nil {
				return nil, verr
			}
			if !visible {
				continue
			}
		}
		out = append(out, QueryRow{Key: kv.Key, Value: kv.Value})
	}
	if spec == nil {
		return out, nil
	}
	// M12-2 本地排序 + 窗口截取：coordinator 只需归并已有序的窗口行。
	// v2.1.4 W6：排序键预解析，任一键解析失败即报错（此前 sortRowLess 吞错，
	// 会把物理键序当已序返回，使 ORDER BY 数值列 + LIMIT 得到错误 top-N）。
	sorted, serr := sortRowsBySpec(out, spec)
	if serr != nil {
		return nil, serr
	}
	out = sorted
	if spec.Offset > 0 {
		if spec.Offset >= len(out) {
			out = out[:0]
		} else {
			out = out[spec.Offset:]
		}
	}
	if spec.Limit > 0 && len(out) > spec.Limit {
		out = out[:spec.Limit]
	}
	return out, nil
}

// sortRowsBySpec 按 SortSpec 稳定排序窗口行（v2.1.4 W6）。
// 排序键一次性预解析：任一行键解析失败立即返回错误，不再像旧版那样在比较
// 函数内吞掉错误（旧行为会把物理键序当作已序窗口下发，造成 ORDER BY 数值列
// 在跨节点分页时返回错误 top-N，且错误完全静默）。
func sortRowsBySpec(rows []QueryRow, spec *SortSpec) ([]QueryRow, error) {
	if spec == nil || len(rows) < 2 {
		return rows, nil
	}
	keys := make([]sortKeyVal, len(rows))
	for i := range rows {
		k, err := sortRowKey(rows[i], spec)
		if err != nil {
			return nil, err
		}
		keys[i] = k
	}
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		return sortKeyLess(keys[idx[a]], keys[idx[b]], spec)
	})
	out := make([]QueryRow, len(rows))
	for i, j := range idx {
		out[i] = rows[j]
	}
	return out, nil
}

// sortKeyLess 按 SortSpec 比较两个已解析排序键：
// INT/DECIMAL 按数值（DECIMAL 按 Scale 位定点整数）；TEXT/DATE/BLOB 按字符串。
// NULL 语义与 MySQL 一致：升序排最前，降序排最后。
func sortKeyLess(ka, kb sortKeyVal, spec *SortSpec) bool {
	if ka.null || kb.null {
		if ka.null && kb.null {
			return false
		}
		if spec.Desc {
			return kb.null
		}
		return ka.null
	}
	var cmp int
	if spec.Kind == "INT" || spec.Kind == "DECIMAL" {
		if ka.i < kb.i {
			cmp = -1
		} else if ka.i > kb.i {
			cmp = 1
		}
	} else {
		cmp = strings.Compare(ka.s, kb.s)
	}
	if spec.Desc {
		return cmp > 0
	}
	return cmp < 0
}

// sortKeyVal 排序键（数值或字符串二选一；null 表示该列值为 SQL NULL）。
type sortKeyVal struct {
	i    int64
	s    string
	null bool
}

// sortRowKey 从行 JSON 数组提取排序键。
// INT：JSON number → int64；DECIMAL：规范化定点串 → scaled int64；
// 其它（TEXT/DATE/BLOB）：字符串原样。
func sortRowKey(row QueryRow, spec *SortSpec) (sortKeyVal, error) {
	var arr []interface{}
	if err := unmarshalJSON(row.Value, &arr); err != nil {
		return sortKeyVal{}, err
	}
	if spec.ColIndex < 0 || spec.ColIndex >= len(arr) {
		return sortKeyVal{}, errors.New("cluster: sort col index out of range")
	}
	// SQL NULL：交由 sortKeyLess 按 MySQL 语义排序（升序最前 / 降序最后）。
	if arr[spec.ColIndex] == nil {
		return sortKeyVal{null: true}, nil
	}
	switch spec.Kind {
	case "INT":
		f, ok := arr[spec.ColIndex].(float64)
		if !ok {
			return sortKeyVal{}, errors.New("cluster: INT sort key not numeric")
		}
		return sortKeyVal{i: int64(f)}, nil
	case "DECIMAL":
		s, ok := arr[spec.ColIndex].(string)
		if !ok {
			return sortKeyVal{}, errors.New("cluster: DECIMAL sort key not string")
		}
		scaled, err := decSortScaled(s, spec.Scale)
		if err != nil {
			return sortKeyVal{}, err
		}
		return sortKeyVal{i: scaled}, nil
	default:
		// TEXT/DATE/BLOB：字符串原样比较；非字符串值视为排序键类型失配
		// （静默转空串会导致该行被错误排到最前）。
		s, ok := arr[spec.ColIndex].(string)
		if !ok {
			return sortKeyVal{}, errors.New("cluster: string sort key not a string")
		}
		return sortKeyVal{s: s}, nil
	}
}

// decSortScaled 解析定点十进制串为缩放整数（scale 位小数，如 4 位 "12.3400" → 123400）。
// 与 sql 包 decCanonical/parseDecimal 的定点语义保持一致，供远端排序精确比较。
func decSortScaled(s string, scale int) (int64, error) {
	neg := false
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		neg = s[i] == '-'
		i++
	}
	intPart := int64(0)
	intDigits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		intPart = intPart*10 + int64(s[i]-'0')
		intDigits++
		i++
	}
	if intDigits == 0 {
		return 0, errors.New("cluster: invalid DECIMAL: " + s)
	}
	frac := int64(0)
	fracDigits := 0
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			frac = frac*10 + int64(s[i]-'0')
			fracDigits++
			i++
		}
	}
	if i != len(s) {
		return 0, errors.New("cluster: invalid DECIMAL: " + s)
	}
	for fracDigits < scale {
		frac *= 10
		fracDigits++
	}
	if fracDigits > scale {
		return 0, errors.New("cluster: DECIMAL too many fractional digits: " + s)
	}
	unit := int64(1)
	for j := 0; j < scale; j++ {
		unit *= 10
	}
	scaled := intPart*unit + frac
	if neg {
		scaled = -scaled
	}
	return scaled, nil
}

// mustJSON 序列化响应（handleQuery 内错误已由上层处理，此处不返回错误）。
func mustJSON(v interface{}) []byte {
	b, _ := marshalJSON(v)
	return b
}
