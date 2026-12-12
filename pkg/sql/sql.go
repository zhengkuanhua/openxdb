package sql

import (
	"strings"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/metrics"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/tso"
	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// Engine SQL 引擎入口：Parse + Execute 一条语句。
// 协议层/CLI 通过 Engine.Execute 处理 `SQL ...` 命令或 SQL 关键字语句。
type Engine struct {
	ex *Executor
}

// New 创建 SQL 引擎。
func New(tm txn.TxnManager) *Engine {
	return &Engine{ex: NewExecutor(tm)}
}

// LoadSharding 加载分片路由表（db.Open 读取落盘 m:regions 后调用）。
// 空路由表时 Router 以隐式单 region 兜底，未分片行为零回归。
func (e *Engine) LoadSharding(seq uint64, regions []sharding.RegionInfo) {
	r := sharding.NewRouter()
	r.SetRegions(seq, regions)
	e.ex.SetRouter(r)
	// v2.0.4：隐式整表 region 归属不落盘、不在加载期注入，统一由权威路由视图同步
	// 通道学习（LearnImplicitRoutesFromPeers），避免重启后残留过期归属。
}

// LearnImplicitRoutesFromPeers 学习权威路由视图携带的隐式整表 region 归属
// （v2.0.4，db.StartCluster 装配到 cluster 服务端回调）。
func (e *Engine) LearnImplicitRoutesFromPeers(routes []sharding.RegionInfo) error {
	return e.ex.LearnImplicitRoutesFromPeers(routes)
}

// SplitTable 按主键边界将表拆分为多个显式 region（M3 分片管理入口）。
func (e *Engine) SplitTable(name string, boundaries [][]byte) error {
	return e.ex.SplitTable(name, boundaries)
}

// ListRegions 查看表当前分片（显式划分或隐式单 region）。
func (e *Engine) ListRegions(name string) ([]sharding.RegionInfo, error) {
	return e.ex.ListRegions(name)
}

// LocateRegion 按主键字节定位所属 region（路由未命中返回 sharding.ErrRegionNotFound）。
func (e *Engine) LocateRegion(name string, pk []byte) (storage.ID, error) {
	return e.ex.LocateRegion(name, pk)
}

// ExecutorRouter 返回执行器共享的路由表指针（供 db.StartCluster 注入节点服务端）。
func (e *Engine) ExecutorRouter() *sharding.Router { return e.ex.Router() }

// TwoPCReplicaQuorum 返回 v1.20.0 C3 的 2PC 参与面扩展开关
// （ha_2pc_replica_quorum，默认 off）。供 db.StartCluster 注入参与者侧
// 归属校验提供者（cluster.Server.SetParticipantOwnershipCheck）。
func (e *Engine) TwoPCReplicaQuorum() bool { return e.ex.TwoPCReplicaQuorum() }

// SetCluster 注入 M4 集群管理器与本节点 ID（供 db.Open 装配，节点注册/转发/路由展开）。
func (e *Engine) SetCluster(mgr *cluster.Manager, selfID string) { e.ex.SetCluster(mgr, selfID) }

// PushAllRegionsToNode 全量对齐推送（v1.7.0 回迁降级兜底）：把本节点全部 region
// 当前行 REGION_PUSH 推送到目标节点，目标节点 applyPush 覆盖本地后学路由落盘。
// 由 db.StartCluster 装配为集群 Server 的 FULLALIGN_REQ 回调（新主执行侧）。
func (e *Engine) PushAllRegionsToNode(targetNodeID string) error {
	return e.ex.pushAllRegionsToNode(targetNodeID)
}

// HandleNodeUp 节点恢复 UP 回调（P3 join 同步路由 + failover 接管回迁）：
// 由 db.StartCluster 装配为心跳 UP 回调，触发节点上线后的路由同步与数据回迁。
func (e *Engine) HandleNodeUp(nodeID string) (int, error) { return e.ex.HandleNodeUp(nodeID) }

// PushRouteViewToNode 权威 region 归属视图同步（D4.4 修复）：把本节点权威路由视图
// （纯路由，不带数据行）单播给目标节点，供重启节点主动刷新陈旧 owner 视图。
// 由 db.StartCluster 装配为集群 Server 的 FULLALIGN_REQ{RoutesOnly} 回调。
func (e *Engine) PushRouteViewToNode(targetNodeID string) error {
	return e.ex.PushRouteViewToNode(targetNodeID)
}

// ApplyRemoteDDL 节点侧应用远端 DDL 目录变更（T34 跨节点 DDL 广播接收端）。
func (e *Engine) ApplyRemoteDDL(req cluster.DDLPushReq) error { return e.ex.ApplyRemoteDDL(req) }

// ReplayPendingDDL 重放待同步的 DDL 广播（启动/运维/测试）。
func (e *Engine) ReplayPendingDDL() (int, error) { return e.ex.ReplayPendingDDL() }

// SyncDatabaseCatalogToNode 把本机库目录中目标节点缺失的库补齐到该节点
// （v2.1.0 D1：节点离线期/加入晚于建库时的库目录追赶；幂等、尽力而为，
// 失败登记 pending 由 HandleNodeUp / ReplayPendingDDL 重放）。
func (e *Engine) SyncDatabaseCatalogToNode(nodeID string) error {
	return e.ex.SyncDatabaseCatalogToNode(nodeID)
}

// StartCatalogAlign 启动周期性 catalog 全局对齐（v2.1.1 D1-R）：每个 tick 重放积压
// DDL 并向各在线远端节点单向补齐库目录，覆盖"节点短重启未触发 DOWN→UP 事件、
// HandleNodeUp 追赶不被触发"的缺口。interval<=0 表示关闭；重复调用幂等。
// 由 db.Open 在心跳启动后调用。
func (e *Engine) StartCatalogAlign(interval time.Duration) time.Duration {
	return e.ex.StartCatalogAlign(interval)
}

// StopCatalogAlign 停止周期对齐并等待后台循环退出（db.Close 调用）。
func (e *Engine) StopCatalogAlign() { e.ex.StopCatalogAlign() }

// AlignCatalogOnce 立即执行一轮全局对齐（返回触及节点数、推送库条目数、首个错误）。
func (e *Engine) AlignCatalogOnce() (int, int, error) { return e.ex.AlignCatalogOnce() }

// RemoteBackupPrepare 节点侧 T35 备份候选点回调（db.StartCluster 装配到 cluster.Server）。
func (e *Engine) RemoteBackupPrepare(req cluster.BackupPrepareReq) (cluster.BackupPrepareResp, error) {
	return e.ex.RemoteBackupPrepare(req)
}

// RemoteBackupDo 节点侧 T35 分布式备份执行回调（对齐 GlobalLSN 写本地备份）。
func (e *Engine) RemoteBackupDo(req cluster.BackupDoReq) (cluster.BackupDoResp, error) {
	return e.ex.RemoteBackupDo(req)
}

// RemoteRestoreDo 节点侧 T35 分布式恢复执行回调（恢复本地备份并 PITR 到 GlobalLSN）。
func (e *Engine) RemoteRestoreDo(req cluster.RestoreDoReq) (cluster.RestoreDoResp, error) {
	return e.ex.RemoteRestoreDo(req)
}

// SetReplicationModeSetter 装配 T33 复制模式控制器（db.Open 调用，转发至 Executor）。
func (e *Engine) SetReplicationModeSetter(c ReplicationModeSetter) { e.ex.SetReplicationModeSetter(c) }

// BinlogWireInfo 返回复制协议（COM_BINLOG_DUMP / SHOW MASTER STATUS 装配）所需信息：
// binlog 文件路径（空 = 未启用）与表目录（tableID → 表名/列定义）。mysqlproto 在
// 处理复制协议命令时调用，表目录用于行事件表名还原。
func (e *Engine) BinlogWireInfo() (binlogPath string, tables []TableMeta, err error) {
	return e.ex.binlogWireInfo()
}

// SetWriteFence 装配 P0 HA 写入 fencing 检查（db.Open 调用，转发至 Executor；
// nil = 不启用，零回归）。
func (e *Engine) SetWriteFence(wf WriteFence) { e.ex.SetWriteFence(wf) }

// HandlePeerRebalanceRequest 对端"立即重分配"请求（v2.0.9 R2 F3+ 自愈）：转交
// Executor 异步跑一轮均衡并立即受理。db.StartCluster 装配为集群 Server 的
// BALANCE_REQUEST 回调；未装配/关闭自动均衡时对端回执 Err 或直接忽略（零回归）。
func (e *Engine) HandlePeerRebalanceRequest(reason string) error {
	return e.ex.HandlePeerRebalanceRequest(reason)
}

// SetReplicaReadOnly 装配 D6 备库只读强制（cmdReplica 调用，转发至 Executor；
// 开启后写语句经 isWriteStmt 白名单拒绝；默认 false 主端零回归）。
func (e *Engine) SetReplicaReadOnly(ro bool) { e.ex.SetReplicaReadOnly(ro) }

// IsReplicaReadOnly 返回 D6 备库只读强制是否开启（状态观测/汇报用）。
func (e *Engine) IsReplicaReadOnly() bool { return e.ex.IsReplicaReadOnly() }

// SetReplicaBarrier 装配 D6 复制应用边界屏障（cmdReplica 调用，转发至
// Executor；读路径快照前等待复制批次边界，保证以 AppliedLSN 为界；
// nil = 不启用，主端 start 零回归）。
func (e *Engine) SetReplicaBarrier(fn func()) { e.ex.SetReplicaBarrier(fn) }

// SetHAConfigSetter 装配 P0 HA 开关节流控制器（db.Open 调用，转发至 Executor）。
func (e *Engine) SetHAConfigSetter(hc HAConfigSetter) { e.ex.SetHAConfigSetter(hc) }

// SetCommitQuorumSetter 装配多数派提交确认开关控制器（v2.6.0 P2，db.Open 调用，转发至 Executor）。
func (e *Engine) SetCommitQuorumSetter(cq CommitQuorumSetter) { e.ex.SetCommitQuorumSetter(cq) }

// SetElectionHardeningSetter 装配 P3 选举强化四开关控制器（v2.6.0 P3，
// db.Open 调用，转发至 Executor；nil = 不启用，SET ha_election_* 返回明确错误）。
func (e *Engine) SetElectionHardeningSetter(s ElectionHardeningSetter) {
	e.ex.SetElectionHardeningSetter(s)
}

// SetCheckpointController 装配 v1.16.0 WAL 自动 checkpoint 控制器
// （db.Open 调用，转发至 Executor；nil = 不启用，SET wal_* 返回明确错误）。
func (e *Engine) SetCheckpointController(cc CheckpointSetter) { e.ex.SetCheckpointController(cc) }

// SetEpochSource 装配 P1 HA clusterEpoch 取号源（db.Open 调用，转发至 Executor；
// nil = 不启用，M6 旧行为零回归）。
func (e *Engine) SetEpochSource(src EpochSource) { e.ex.SetEpochSource(src) }

// SetQuorumArbiter 装配 P1 HA quorum 仲裁器（db.Open 调用，转发至 Executor；
// nil = 不启用，M6 旧行为零回归）。
func (e *Engine) SetQuorumArbiter(qa QuorumArbiter) { e.ex.SetQuorumArbiter(qa) }

// CheckRegionPushEpoch 节点侧 P1 路由消息 epoch 校验（db.StartCluster 装配至
// cluster.Server；由 server.applyPush/applyRouteSync 接收路由消息时调用）。
func (e *Engine) CheckRegionPushEpoch(clusterEpoch, regionEpoch uint64, rid storage.ID) error {
	return e.ex.checkRegionPushEpoch(clusterEpoch, regionEpoch, rid)
}

// MarkRegionOwnershipUnconfirmed 标记本机启动时装载了磁盘持久化的 region 归属
// 视图（db.Open 加载 m:regions 后调用）：与权威源确认之前，集群 + quorum +
// epoch 全开场景禁止本地 region 落盘写（NEW-1 重启双主分叉的写路径熔断）。
func (e *Engine) MarkRegionOwnershipUnconfirmed() { e.ex.MarkRegionOwnershipUnconfirmed() }

// MarkRegionViewConfirmed 标记本机归属视图已由权威源确认（权威路由视图拉取成功
// 后调用），解除上述写栅栏。
func (e *Engine) MarkRegionViewConfirmed() { e.ex.MarkRegionViewConfirmed() }

// EnableAutoFailover 返回自动故障转移开关（P1 quorum 开启后自动重指派需多数派确认）。
func (e *Engine) EnableAutoFailover() bool { return e.ex.autoFailoverEnabled() }

// AuthenticateUser 校验用户名与密码（M11 预留：server 层连接鉴权握手与执行期权限校验用）。
// 用户不存在或密码不匹配返回 (false, nil)；存储层错误原样返回。密码只做哈希比对，不落明文。
func (e *Engine) AuthenticateUser(name, password string) (bool, error) {
	return e.ex.authenticateUser(name, password)
}

// HasPrivilege 查询用户对某表是否拥有指定权限（M11 预留：执行期权限校验用）。
// op 为 "SELECT"/"INSERT"/"UPDATE"/"DELETE"；用户或表无授权记录返回 false。
// 存储层错误原样返回；未知 op 返回错误。
func (e *Engine) HasPrivilege(user, table, op string) (bool, error) {
	return e.ex.hasPrivilege(user, table, op)
}

// SetTSO 注入 M8 全局时间戳源（供 db.Open 装配；nil = 未启用快照隔离，
// 单机旧路径零回归）。
func (e *Engine) SetTSO(src tso.Source) { e.ex.SetTSO(src) }

// FailoverDownNode 触发节点离线后的 region 自动重指派（M6 心跳回调装配）。
func (e *Engine) FailoverDownNode(downID string) (int, error) { return e.ex.FailoverDownNode(downID) }

// OnPartitionRecovered 分区恢复（少数派 → 多数派）后的集群轨收敛入口
// （T3，db.StartCluster 装配到 cluster 的分区恢复回调）：清写 fencing 缓存、
// 按 epoch 大者胜收敛路由视图、异步拉取权威路由视图。
func (e *Engine) OnPartitionRecovered(version uint64) { e.ex.OnPartitionRecovered(version) }

// SetPartitionRouteResync 装配分区恢复后的权威路由拉取钩子（nil = 不拉取）。
func (e *Engine) SetPartitionRouteResync(fn func()) { e.ex.SetPartitionRouteResync(fn) }

// SetClusterOwnershipNotify 透传 Executor.SetClusterOwnershipNotify（P9：
// 集群轨归属纪元通知，db.StartCluster 装配 db.DB.NoteOwnershipView）。
func (e *Engine) SetClusterOwnershipNotify(fn func(term uint64, selfOwns, authoritative bool)) {
	e.ex.SetClusterOwnershipNotify(fn)
}

// FencedWriteCount 返回集群轨写 fencing 拒绝次数（T3 观测项）。
func (e *Engine) FencedWriteCount() uint64 { return e.ex.FencedWriteCount() }

// RegionOwnershipForWrite 透传 Executor.RegionOwnershipForWrite（v1.21.0
// NEW-3：region 粒度归属判定，db.StartCluster 装配到
// db.DB.SetLocalRegionOwner，供归属 fence 下沉 region 粒度使用）。
func (e *Engine) RegionOwnershipForWrite(rid uint64) (owned, known bool) {
	return e.ex.RegionOwnershipForWrite(rid)
}

// EnsureRegionReplicas 为单副本 region 补齐影子副本（B1 数据可恢复，D4.5 §6
// 第 1 项）：返回本次补齐的 region 数。未启用 ha_replica_enabled / 未启动集群
// 时返回 0（零回归）。db 层 ha_replica_maintainer 周期调用，SET 开关开启与
// 节点回 UP 时也会触发。
func (e *Engine) EnsureRegionReplicas() (int, error) { return e.ex.EnsureRegionReplicas() }

// SetReplicaHooks 注入 B1 副本补齐的推送/扫描钩子（nil = 真实网络/键空间实现）。
func (e *Engine) SetReplicaHooks(push func(target string, rg sharding.RegionInfo, rows []cluster.QueryRow, srcID string) error,
	scan func(nodeID string, rg sharding.RegionInfo) ([]cluster.QueryRow, error)) {
	e.ex.SetReplicaHooks(push, scan)
}

// B1PendingRegions 返回因"无存活副本"待重试的 region（区->down 节点，B1 观测项）。
func (e *Engine) B1PendingRegions() map[storage.ID]string { return e.ex.B1PendingRegions() }

// B1LostRegions 返回集群内已无任何副本的 region（B1 观测项）。
func (e *Engine) B1LostRegions() []storage.ID { return e.ex.B1LostRegions() }

// B1EnsureCount 返回累计补齐的副本数（B1 观测项）。
func (e *Engine) B1EnsureCount() uint64 { return e.ex.B1EnsureCount() }

// PartitionRecoveredCount 返回分区恢复收敛次数（T3 观测项）。
func (e *Engine) PartitionRecoveredCount() uint64 { return e.ex.PartitionRecoveredCount() }

// SetAutoSplit 配置 M7 自动分裂：enabled 开启后，写路径累计水位并检查本地 region
// 行数，超过 rowThreshold 自动沿数据中点一分为二（rowThreshold<=0 表示未开启）。
func (e *Engine) SetAutoSplit(enabled bool, rowThreshold int64) {
	e.ex.setAutoSplit(enabled, rowThreshold)
}

// SetAutoBalance 配置 M7 自动均衡：enabled 开启后按 interval 周期执行均衡调度
// （interval<=0 使用默认 3s）；关闭时停止循环。
//
// v2.0.9 B2：本入口属显式配置，会置位"已显式配置"标记，此后生产默认装配
// （EnableDefaultAutoBalance）不再覆盖；显式关闭（enabled=false）后自动均衡与
// 事件触发路径全部短路，行为回到 v2.0.8 的"仅手动 BALANCE"。
func (e *Engine) SetAutoBalance(enabled bool, interval time.Duration) {
	e.ex.configureAutoBalance(enabled, interval, true)
}

// EnableDefaultAutoBalance 生产装配默认开启自动均衡（v2.0.9 B2 P2a）：
// 仅对未被显式配置过、且循环未运行的节点生效（interval<=0 使用默认 3s）。
func (e *Engine) EnableDefaultAutoBalance(interval time.Duration) {
	e.ex.enableDefaultAutoBalance(interval)
}

// AutoBalanceEnabled 返回自动均衡是否开启（含生产默认装配结果）。
func (e *Engine) AutoBalanceEnabled() bool { return e.ex.autoBalanceEnabled() }

// AutoBalanceStatus 返回自动均衡开关状态与生效周期（v2.0.9 B2），供运维自检与回归
// 用例断言默认装配结果、显式开关与周期切换是否生效。
func (e *Engine) AutoBalanceStatus() (bool, time.Duration) {
	return e.ex.AutoBalanceStatus()
}

// AutoBalanceInterval 返回自动均衡当前周期（未开启时返回默认周期 3s）。
func (e *Engine) AutoBalanceInterval() time.Duration { return e.ex.autoBalanceInterval() }

// StopAutoBalance 停止自动均衡循环（db.Close 装配，避免 Close 竞态）。
func (e *Engine) StopAutoBalance() { e.ex.stopAutoBalance() }

// StartCoordReplay 启动 2PC 后台补提交扫描循环（db.StartCluster 在
// RecoverCoordinated2PC 之后装配）：周期幂等重放 committing 状态协调者
// 记录，收尾"不确定窗口"未完成的远端 COMMIT。
func (e *Engine) StartCoordReplay(interval time.Duration) { e.ex.StartCoordReplay(interval) }

// StopCoordReplay 停止后台补提交循环（db.Close 装配，避免关闭竞态）。
func (e *Engine) StopCoordReplay() { e.ex.StopCoordReplay() }

// SetBackupEnv 注入备份/恢复环境（M8(BR)，db.Open 装配）。
// st 为引擎级 Storage 引用（BACKUP 一致快照 / RESTORE 物理写 / PITR 回放）；
// binlogPath 为数据目录 binlog 文件路径（可空字符串表示未启用）。
func (e *Engine) SetBackupEnv(st storage.Storage, binlogPath string) {
	e.ex.SetBackupEnv(st, binlogPath)
}

// SetBackupScheduleConfig 装配备份调度配置（BR 方向②，cmd/main start 装配）。
// 全量覆盖：intervalSec 周期秒（0=关闭）、keep 保留份数（0=不清理）、
// dir 备份输出目录、remoteURL 远程 HTTP PUT 目标（空=不上传）。
func (e *Engine) SetBackupScheduleConfig(cfg BackupScheduleConfig) {
	e.ex.SetBackupScheduleConfig(cfg)
}

// StartBackupScheduler 启动备份调度循环（cmd/main start 装配后调用；
// 与 db 启动流程衔接，确保 BACKUP 环境已注入）。
func (e *Engine) StartBackupScheduler() { e.ex.StartBackupScheduler() }

// StopBackupScheduler 停止备份调度循环（db 关闭流程装配，避免关闭竞态）。
func (e *Engine) StopBackupScheduler() { e.ex.StopBackupScheduler() }

// BackupScheduleStatus 返回备份调度状态快照（SHOW BACKUP STATUS 数据源）。
func (e *Engine) BackupScheduleStatus() BackupScheduleStatus { return e.ex.BackupScheduleStatus() }

// T37 商用档：监控告警（规则与阈值配置）Engine 装配。
// 规则评估引擎以 metrics.Registry.Snapshot 为数据源（与 Prometheus 同源），
// 通知出口复用 logx.DefaultAlerts（内存缓冲 + 文件 + webhook）。cmd/main
// start 在 SetMetrics 后调用 StartAlertRules；db 关闭流程调用 StopAlertRules。

// StartAlertRules 启动告警规则评估循环（cmd/main start 装配后调用；幂等）。
func (e *Engine) StartAlertRules() { e.ex.StartAlertRules() }

// StopAlertRules 停止告警规则评估循环（db 关闭流程装配，避免关闭竞态）。
func (e *Engine) StopAlertRules() { e.ex.StopAlertRules() }

// SetAlertRulesEnabled 设置规则告警总开关（SET alert_rules_enabled 数据源）。
func (e *Engine) SetAlertRulesEnabled(on bool) { e.ex.SetAlertRulesEnabled(on) }

// AlertRulesEnabled 返回规则告警总开关。
func (e *Engine) AlertRulesEnabled() bool { return e.ex.AlertRulesEnabled() }

// SetAlertEvalInterval 设置评估周期秒（SET alert_eval_interval 数据源）。
func (e *Engine) SetAlertEvalInterval(sec int64) { e.ex.SetAlertEvalInterval(sec) }

// AlertEvalInterval 返回评估周期秒。
func (e *Engine) AlertEvalInterval() int64 { return e.ex.AlertEvalInterval() }

// SetAlertRulesJSON 解析并应用规则 JSON（SET alert_rules 数据源；非法返回错误）。
func (e *Engine) SetAlertRulesJSON(s string) error { return e.ex.SetAlertRulesJSON(s) }

// AlertRulesJSON 返回当前规则集 JSON（SHOW CONFIG 数据源）。
func (e *Engine) AlertRulesJSON() string { return e.ex.AlertRulesJSON() }

// AlertRules 返回规则状态快照（SHOW ALERT RULES 数据源）。
func (e *Engine) AlertRules() []RuleStatus { return e.ex.AlertRules() }

// EvaluateAlertRulesNow 立即执行一轮规则评估（测试/运维手动触发）。
func (e *Engine) EvaluateAlertRulesNow() { e.ex.EvaluateAlertRulesNow() }

// BackupNow 手动立即执行一次备份（运维/测试接口），返回备份文件路径。
// 正在执行时返回错误；结果同时记录到 SHOW BACKUP STATUS 最近状态。
func (e *Engine) BackupNow() (string, error) { return e.ex.BackupNow() }

// SplitRegionNow 手动触发 region 分裂（函数式入口，兼容旧手动 SPLIT）。
func (e *Engine) SplitRegionNow(regionID uint64) error { return e.ex.splitRegionByID(regionID) }

// BalanceNow 手动触发一次负载均衡（迁移过载本地 region 到最闲存活节点）。
func (e *Engine) BalanceNow() (*Result, error) {
	return e.ex.execBalance(e.ex.globalSess, &BalanceStmt{})
}

// Execute 解析并执行一条 SQL 语句。
// 以超级用户（root）身份执行，向后兼容未接入鉴权的调用方（CLI/旧驱动）。
func (e *Engine) Execute(stmt string) (*Result, error) {
	return e.ExecuteAs(stmt, SuperUser)
}

// NewSession 创建独立 SQL 会话（服务端每 TCP 连接一个，见 pkg/server）。
// 会话承载独立显式事务状态（BEGIN/COMMIT/ROLLBACK）与语句快照，多连接
// 可并行执行互不干扰；同一 Session 不得被多个 goroutine 并发使用
// （连接内串行语义）。旧 API（Execute/ExecuteAs）仍使用内置全局会话，
// 行为与旧版完全一致。
func (e *Engine) NewSession() *Session { return e.ex.NewSession() }

// ExecuteAsSession 解析并以指定用户身份、在指定独立会话上执行一条 SQL
// 语句：显式事务状态与语句快照属于该会话，跨连接并行安全。会话由
// NewSession 创建；多行/多语句需同一 Session 串行调用。
func (e *Engine) ExecuteAsSession(stmt, user string, sess *Session) (*Result, error) {
	ast, err := Parse(stmt)
	if err != nil {
		return nil, err
	}
	return e.ex.ExecuteTextAsSession(ast, stmt, user, sess)
}

// ExecuteAsSessionBatch 批量执行一组只读 SELECT（v1.16.0 C3：ro_parallel
// 下沉 executor）。返回结果与错误按输入 stmts 原始顺序一一对应，批内
// 语句级并发执行后按序重组；任一条不满足保守并行条件（非只读 SELECT、
// 读取用户变量 @var、Serializable 隔离、ro_parallel 关闭、forcedTx 挂载）
// 时整批回退串行，行为与逐条调用 ExecuteAsSession 完全等价。
//
// 适用场景：E5 直调 / tests/bench/sql_bench 等绕过 server REPL 批的
// 调用方，把显式事务内（或 autocommit 下）连续无依赖只读 SELECT 攒批
// 并行执行；显式事务内批共享事务快照，autocommit 批内每条独立临时
// 事务 + 独立快照。server 层 REPL 批路径（v1.14.0）原样保留，二者
// 并存不冲突。混入写语句的批由本接口保守回退串行，正确性不受影响。
func (e *Engine) ExecuteAsSessionBatch(stmts []string, user string, sess *Session) ([]*Result, []error) {
	return e.ex.ExecuteBatchAsSession(stmts, user, sess)
}

// ExecuteAs 解析并以指定用户身份执行一条 SQL 语句：执行前经权限校验
// （管理语句仅 root；DML 需对应表级授权；SHOW/EXPLAIN/SET/事务控制放行）。
// 空用户（降级 guest）视为无任何授权。校验规则详见 authz.go 与
// docs/T24_m11_auth.md。
func (e *Engine) ExecuteAs(stmt, user string) (*Result, error) {
	ast, err := Parse(stmt)
	if err != nil {
		return nil, err
	}
	return e.ex.ExecuteTextAs(ast, stmt, user)
}

// SetROParallel 设置只读 SELECT 并行开关（v1.14.0 P0），透传至执行器。
// 服务端 REPLSession 批内 autocommit 只读 SELECT 并发执行 + 按序重组；
// 关闭回退 v1.13.0 逐条串行行为。可经 SET ro_parallel = on|off 热切换。
func (e *Engine) SetROParallel(enabled bool) { e.ex.SetROParallel(enabled) }

// ROParallel 返回只读 SELECT 并行开关当前状态。
func (e *Engine) ROParallel() bool { return e.ex.ROParallel() }

// SetRemoteRangeAgg 设置跨 region 远端区间聚合开关（v1.19.0），透传至执行器。
// 开启时同一归属节点的多个远端区间合并为单次 QUERY_MULTI_REQ 往返（区间流式
// 分块回传）；关闭回退逐区间独立 QUERY_REQ。SET remote_range_agg=on|off 热切换。
func (e *Engine) SetRemoteRangeAgg(enabled bool) { e.ex.SetRemoteRangeAgg(enabled) }

// RemoteRangeAgg 返回跨 region 远端区间聚合开关当前状态。
func (e *Engine) RemoteRangeAgg() bool { return e.ex.RemoteRangeAgg() }

// SetAllowPartialRead 设置跨区不可达读的兼容开关（v1.21.0 NEW-6），透传至执行器：
// false（默认）显式报错，true 退回旧的静默部分结果行为。
func (e *Engine) SetAllowPartialRead(enabled bool) { e.ex.SetAllowPartialRead(enabled) }

// AllowPartialRead 返回跨区不可达读的兼容开关当前状态。
func (e *Engine) AllowPartialRead() bool { return e.ex.AllowPartialRead() }

// SetSnapshotShare 设置 autocommit 只读语句共享快照开关（v1.16.0 C6），
// 透传至执行器。开启时连续 autocommit 只读 SELECT 复用同一快照窗口
// （延迟隐藏）；关闭回退逐语句独立快照。可经 SET snapshot_share 热切换。
func (e *Engine) SetSnapshotShare(enabled bool) { e.ex.SetSnapshotShare(enabled) }

// SnapshotShare 返回 autocommit 只读语句共享快照开关当前状态。
func (e *Engine) SnapshotShare() bool { return e.ex.SnapshotShare() }

// SetPipelineFlush 设置连接内 pipeline 条件 flush 开关（v1.16.0 C6），
// 透传至执行器。开启时 REPL 串行路径在通道仍有后续命令时合并响应
// flush（延迟隐藏）；关闭回退逐命令 flush。可经 SET pipeline_flush 热切换。
func (e *Engine) SetPipelineFlush(enabled bool) { e.ex.SetPipelineFlush(enabled) }

// PipelineFlush 返回连接内 pipeline 条件 flush 开关当前状态。
func (e *Engine) PipelineFlush() bool { return e.ex.PipelineFlush() }

// SetSnapshotLockExternal 设置显式事务 UPDATE 快照刷新锁外化开关
// （v1.17.0 D1.1），透传至执行器。开启时显式事务内已持锁行跳过
// refreshWriteSnapshot（仅新锁定行锁内刷新）；关闭回退 v1.16.0 每次
// 写语句锁内刷新。可经 SET snapshot_lock_external 热切换。
func (e *Engine) SetSnapshotLockExternal(enabled bool) { e.ex.SetSnapshotLockExternal(enabled) }

// SnapshotLockExternal 返回显式事务 UPDATE 快照刷新锁外化开关当前状态。
func (e *Engine) SnapshotLockExternal() bool { return e.ex.SnapshotLockExternal() }

// SetWritePipeline 设置 autocommit 写 pipeline 开关（v1.17.0 D1.2），
// 透传至执行器。开启时写批内事务 Commit 跳过 WAL fsync（批尾统一刷盘）
// 且存储禁用自身 WAL（OpenXDB WAL 为唯一持久化通道）；关闭全部还原。
// 可经 SET write_pipeline 热切换。
func (e *Engine) SetWritePipeline(enabled bool) { e.ex.SetWritePipeline(enabled) }

// WritePipeline 返回 autocommit 写 pipeline 开关当前状态。
func (e *Engine) WritePipeline() bool { return e.ex.WritePipeline() }

// FlushWritePipeline 统一刷盘写批内延迟持久化的事务（v1.17.0 D1.2）：
// 对 deferredLSN 水位执行一次 WAL SyncUpTo 覆盖整批；幂等。
func (e *Engine) FlushWritePipeline() error { return e.ex.FlushWritePipeline() }

// SetGroupCommitWindow 设置 WAL 组提交定时刷盘窗口（v1.14.0 P1），透传至执行器。
// d<=0 关闭定时窗口（回退 v1.13.0 被动攒批行为）；经 SET group_commit_window_ms 热切换。
func (e *Engine) SetGroupCommitWindow(d time.Duration) { e.ex.SetGroupCommitWindow(d) }

// SetGroupCommitActiveWindow 设置 WAL 组提交主动定时窗口开关（v1.17.0 D1.3），
// 透传至执行器。开启时 leader 无并发等待者也等待组提交窗口（收集稀疏 Append
// 合并 fsync）；关闭回退 v1.16.0 C1 单等待者免窗口。经 SET group_commit_active_window 热切换。
func (e *Engine) SetGroupCommitActiveWindow(enabled bool) { e.ex.SetGroupCommitActiveWindow(enabled) }

// GroupCommitActiveWindow 返回 WAL 组提交主动定时窗口开关当前状态（v1.17.0 D1.3）。
func (e *Engine) GroupCommitActiveWindow() bool { return e.ex.GroupCommitActiveWindow() }

// IsROSelect 判断语句是否为可安全并行的只读 SELECT：解析后类型为
// *SelectStmt。OpenXDB 的 SELECT 无 INTO/变量副作用，FOR UPDATE 仅语法
// 兼容无行锁语义，因此 SELECT 并发执行安全；显式事务内的 SELECT 由
// v1.17.0 D2.2 起同样允许进入服务端并行批（引擎层 ExecuteAsSessionBatch
// 保守判定并共享事务快照并行，见 ro_batch.go）。解析失败返回 false。
func (e *Engine) IsROSelect(line string) bool {
	ast, err := Parse(line)
	if err != nil {
		return false
	}
	_, ok := ast.(*SelectStmt)
	return ok
}

// IsWriteStmt 判断语句是否为可进 autocommit 写 pipeline 的纯写 DML
// （v1.17.0 D1.2）：INSERT / UPDATE / DELETE（含 REPLACE 语义的
// INSERT...ON DUPLICATE KEY UPDATE / REPLACE INTO）。DDL、事务控制、
// SELECT、IMPORT/GRANT 等一律返回 false——pipeline 仅合并 autocommit
// DML 的 Commit fsync，不含 DDL（DDL 必须逐语句持久化）与显式事务。
// 解析失败返回 false（安全默认：不进批，退回串行路径）。
func (e *Engine) IsWriteStmt(line string) bool {
	ast, err := Parse(line)
	if err != nil {
		return false
	}
	switch ast.(type) {
	case *InsertStmt, *UpdateStmt, *DeleteStmt:
		return true
	}
	return false
}

// SetSlowThreshold 设置慢查询阈值（毫秒，<=0 关闭记录），透传至执行器。
// 运行时调用即时生效；也可经 SET slow_query_threshold = <ms> 配置。
func (e *Engine) SetSlowThreshold(ms int64) { e.ex.SetSlowThreshold(ms) }

// SlowQueryThreshold 返回当前慢查询阈值（毫秒），0 表示已禁用记录。
func (e *Engine) SlowQueryThreshold() int64 { return e.ex.SlowQueryThreshold() }

// SetSlowLog 配置慢查询落盘（M13）：path 为日志文件路径（如 data/slow.log），
// enabled=false 或 path 空串关闭落盘。变更即时生效，无需重启。
func (e *Engine) SetSlowLog(path string, enabled bool) { e.ex.SetSlowLog(path, enabled) }

// SetPersistedConfigPath 装配持久化配置文件路径（M16-1，db.Open 注入
// data/persisted.json；空=未启用持久化，SET PERSIST 报错）。
func (e *Engine) SetPersistedConfigPath(path string) { e.ex.SetPersistedConfigPath(path) }

// LoadPersistedConfig 加载持久化配置并合并到内存（M16-1，db.Open 启动时调用）。
// 优先级：内存（SET / SET PERSIST 立即生效）> 持久化（重启合并）> 默认值；
// 非法键 / 非法值 / 损坏文件返回明确错误，绝不静默忽略。
func (e *Engine) LoadPersistedConfig() error { return e.ex.LoadPersistedConfig() }

// PersistedSlowLogIntent 返回持久化 slow_query_log 的启动意图
// （1=on、0=off、-1=无记录），供服务装配慢日志路径时尊重持久化开关。
func (e *Engine) PersistedSlowLogIntent() int { return e.ex.PersistedSlowLogIntent() }

// PersistedTLSConfig 返回持久化 TLS 启动意图（T36）：证书/私钥路径与
// AllowLegacy 开关（cert/key 均空表示无持久化 TLS），供服务装配监听层。
func (e *Engine) PersistedTLSConfig() (cert, key string, allowLegacy bool) {
	return e.ex.PersistedTLSConfig()
}

// SlowLogEnabled 返回当前慢查询落盘开关状态。
func (e *Engine) SlowLogEnabled() bool { return e.ex.SlowLogEnabled() }

// SlowLogPath 返回当前慢查询落盘路径（关闭时为空串）。
func (e *Engine) SlowLogPath() string { return e.ex.SlowLogPath() }

// SetSlowQueryMax 设置内存慢查询记录保留条数（>=1 生效；默认 64）。
func (e *Engine) SetSlowQueryMax(n int) { e.ex.SetSlowQueryMax(n) }

// ShutdownTimeout 返回优雅停机超时（M16-2，默认 30s；可由
// SET [PERSIST] shutdown_timeout 热更新）。供服务端 SHUTDOWN/SIGINT 触发
// drain 时读取当前生效超时。
func (e *Engine) ShutdownTimeout() time.Duration {
	return time.Duration(e.ex.ShutdownTimeoutSec()) * time.Second
}

// SetStatsSources 注入运维统计源（T20）：连接数来源与 binlog 位点来源，
// 供 SHOW STATS 输出实时指标；不注入时对应指标为 0。
func (e *Engine) SetStatsSources(connSource func() int64, binlogLSN func() (uint64, error)) {
	e.ex.SetStatsSources(connSource, binlogLSN)
}

// SetMetrics 注入指标注册表（M13 metrics 导出；nil 关闭 SQL/事务/节点计数）。
func (e *Engine) SetMetrics(m *metrics.Registry) { e.ex.SetMetrics(m) }

// MetricsRegionStats 聚合当前路由表 region 分片状态（M13 metrics 采集源）。
func (e *Engine) MetricsRegionStats() metrics.RegionStats { return e.ex.MetricsRegionStats() }

// SlowQueries 返回慢查询记录副本（供协议层展示或测试断言）。
func (e *Engine) SlowQueries() []SlowQueryRecord { return e.ex.SlowQueries() }

// ClusterNodes 返回节点注册表快照（存活/角色，按 ID 排序；未装配集群返回空）。
func (e *Engine) ClusterNodes() []cluster.NodeInfo {
	if e.ex.mgr == nil {
		return nil
	}
	return e.ex.mgr.ListNodes()
}

// ClusterSelfNode 返回本节点信息（未装配集群返回 false；STATUS 单机兜底用）。
func (e *Engine) ClusterSelfNode() (cluster.NodeInfo, bool) {
	if e.ex.mgr == nil {
		return cluster.NodeInfo{}, false
	}
	return e.ex.mgr.SelfNode(), true
}

// IsSQL 判断一行命令是否以 SQL 关键字开头（供协议层路由）。
func IsSQL(line string) bool {
	trimmed := strings.TrimLeft(line, " \t\r\n")
	// v1.19.0 D4：补充事务保存点子语句（SAVEPOINT / RELEASE SAVEPOINT），
	// 使其在协议层被识别为 SQL 而不落入其他命令路由。
	for _, kw := range []string{"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "GRANT", "REVOKE", "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "EXPORT", "IMPORT", "SHOW", "EXPLAIN", "SPLIT", "BALANCE", "BACKUP", "RESTORE", "ALTER", "SET", "REFRESH", "USE", "CALL"} {
		if strings.HasPrefix(strings.ToUpper(trimmed), kw+" ") ||
			strings.EqualFold(trimmed, kw) {
			return true
		}
	}
	return false
}
