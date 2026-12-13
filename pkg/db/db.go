// Package db 提供 OpenXDB 数据目录与数据库句柄（M1 T5，开发手册 §3.7）。
// 数据目录布局：
//
//	<data-dir>/
//	  openxdb.conf  配置文件（引擎、版本、创建时间）
//	  data/         RocksDB 数据目录
//	  wal.log       WAL 日志（首次 Open 时创建）
//
// DB.Open 完成 存储 + WAL + 事务层 的装配，并在返回前执行崩溃恢复（WAL 重放）。
package db

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/logx"
	"github.com/zhengkuanhua/openxdb/pkg/replication"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/sql"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/storage/rocksdb"
	"github.com/zhengkuanhua/openxdb/pkg/tso"
	"github.com/zhengkuanhua/openxdb/pkg/txn"
	"github.com/zhengkuanhua/openxdb/pkg/wal"
)

const (
	// ConfigFile 数据目录配置文件。
	ConfigFile = "openxdb.conf"
	// DataSubDir RocksDB 数据子目录。
	DataSubDir = "data"
	// WALFile WAL 日志文件名。
	WALFile = "wal.log"
	// BinlogFile 复制日志（binlog）文件名。
	BinlogFile = "binlog.log"
	// PersistedConfigFile 在线配置热更新持久化文件（M16-1，SET PERSIST 落盘，
	// 重启由 Open 加载合并：内存 > 持久化 > 默认值）。
	PersistedConfigFile = "persisted.json"
	// EpochMetaFile P0 HA epoch 持久化文件（记录已知最大 clusterEpoch，
	// 重启加载作为单调下限，防回退）。
	EpochMetaFile = "epoch.meta"
	// ClusterTermFile P9 集群轨归属纪元持久化文件（记录已知最新集群纪元、
	// 本节点获授权持有的纪元与当前是否仍持有；重启装载后先按"待确认"处理，
	// 待权威路由视图确认归属再放行写入）。
	ClusterTermFile = "cluster_term.meta"
	// DefaultEngine 当前存储引擎。
	DefaultEngine = "rocksdb"
)

// 标准错误。
var (
	// ErrAlreadyInitialized 数据目录已初始化（再次 Init）。
	ErrAlreadyInitialized = errors.New("db: data directory already initialized")
	// ErrNotInitialized 数据目录未初始化（Open 前须 Init）。
	ErrNotInitialized = errors.New("db: data directory not initialized")
	// ErrReplicationStarted 主节点复制已启动。
	ErrReplicationStarted = errors.New("db: replication already started")
	// ErrFollowerStarted 从节点复制已启动。
	ErrFollowerStarted = errors.New("db: follower already started")
)

// DB 已装配的数据库句柄：存储 / WAL / 事务管理器 / SQL 引擎 一致关闭。
type DB struct {
	Dir     string
	Storage storage.Storage
	WAL     wal.WAL
	Txn     txn.TxnManager
	SQL     *sql.Engine

	// M2 复制组件（未启用时为 nil）。
	// Replicator 可在运行期变更：StartReplication 装配、脑裂降级/rejoin 摘除、
	// Close 回收；而写路径（补偿帧 / 状态查询 / region binlog 目标）会并发读，
	// 裸访问该字段构成数据竞争（v2.1.2 全仓 race 已捕获）。包内与测试统一经
	// GetReplicator / SetReplicator / takeReplicator 访问，字段保留以兼容装配。
	Replicator *replication.MasterReplicator // 主节点复制器（StartReplication 后非 nil）
	Follower   *replication.Follower         // 从节点复制器（StartFollower 后非 nil）
	replMu     sync.RWMutex                  // 保护 Replicator 字段

	// 阶段一（v1.6.0 P2 HA）：promote 前追平旧主窗口。
	// >0 时 failover 检测到 offline 后先尝试从旧主续传追平（窗口内尽力），
	// 追平失败/超时带 RPO 提升；0=跳过追平保持旧 promote 行为。默认 2s。
	FailoverCatchupTimeout time.Duration
	promoteMu              sync.Mutex
	lastPromote            promoteInfo

	// M4 集群组件（Open 即创建管理器；StartCluster 后服务端监听节点链路）。
	Cluster    *cluster.Manager // 节点注册表 + 心跳 + 查询转发
	ClusterSrv *cluster.Server  // 节点链路服务（StartCluster 后非 nil）

	// P3 选举强化开关接线状态（db/ha_election.go）：四个 ha_election_*/ha_owner_*/
	// ha_fence_* 键都在这里收口。
	//   - electionPending：启动期（persisted.json 应用阶段）集群尚未装配时挂起的开关，
	//     StartCluster 装配状态机后补应用，避免"持久化 on 的节点重启打不开"；
	//   - electionStop：owner lease 看门狗停止函数（ha_owner_lease_self_demote）；
	//   - electionStartup：启动期配置加载中标志，仅此期间允许挂起而不报错。
	electionMu      sync.Mutex
	electionPending *ElectionFlags
	electionStop    func()
	electionStartup bool
	// electionFenceHardening ha_fence_hardening 的生效值快照（v2.6.0 R2）。
	//
	// 单独存一份原子值而不是每次都回查状态机的挂起/已应用选项：SQL 写入口
	// 每语句都要判定该开关（clusterFenceEnabled / partitionWriteFenceOn），
	// 必须零锁零 IO；同时给 SQL 层提供"配置 on ⇒ 写入口生效"的兜底真值，
	// 不依赖 ElectionFlagSetter 是否已装配。
	electionFenceHardening atomic.Bool

	// M8 全局时间戳源（Open 创建本地发号器并注入 SQL 引擎；StartCluster
	// 注入节点服务，作为中心化发号权威服务 TSO_REQ）。
	TSO tso.Source

	// M6 主从自动故障转移（EnableAutoFailover 后非零；StopAutoFailover 置零）。
	failoverStop chan struct{}
	failoverMu   sync.Mutex

	// P0 HA 脑裂防护（最小防双主）：clusterEpoch 与升主仲裁。
	// epoch 复用 TSO 单调发号 + 本地持久化兜底防回退；ha_epoch_enabled /
	// ha_quorum_enabled 默认关闭，关闭时以上字段全部保持零值/空，零回归。
	epochMu       sync.Mutex
	epoch         uint64 // 本节点已知全局最大 epoch（授权与广播的并集）
	masterEpoch   uint64 // 本节点当前 master 授权 epoch（0 = 未授权主）
	epochEnabled  bool   // ha_epoch_enabled：epoch 授权与写入 fencing（默认 off）
	quorumEnabled bool   // ha_quorum_enabled：升主多数派仲裁（默认 off）

	// compMu 补偿批次串行化（阶段二回迁自动化）：ReceiveCompensation 逐条
	// apply+追加 binlog，与并发写/commit hook 隔离，保证补偿批次原子性。
	// v1.20.0 C4：持续复制 region 化（默认 off，零回归）。
	regionSyncMu       sync.Mutex
	regionSyncEnabled  bool
	regionSyncStop     chan struct{}
	regionSyncDone     chan struct{}
	regionSyncLog      *replication.MasterReplicator
	regionSyncSelfID   string
	regionSyncInterval time.Duration
	regionSyncErrs     map[storage.ID]error
	// regionCommitMu 保护提交水位（v2.6.0 P2）：内存缓存 + region.commit 落盘。
	// 水位是 per-region 单调推进的 (term, seq)，只在 ha_commit_quorum != off 时启用。
	regionCommitMu sync.Mutex
	regionCommit   RegionCommitMarks
	// commitQuorum 多数派提交确认（v2.6.0 P2）运行期状态：开关、组合等待钩子槽位、
	// 待确认位点表与上报节流。默认零值即"关闭"，不分配资源、不装钩子。
	commitQuorum  commitQuorumState
	compMu        sync.Mutex
	epochFilePath string // EpochMetaFile 持久化路径（Open 时装配）

	// P9 集群轨归属纪元（cluster term）：NEW-1 / T3 同源收口。
	// 复制轨靠 masterEpoch 判定陈旧主，纯集群轨（无复制链路）没有升主动作，
	// masterEpoch 恒 0 → AllowWrite 门槛永不成立。此处为集群轨建立同构的
	// 归属纪元：授予（本节点成为 owner）时记 clusterOwnTerm 并把已知纪元推到
	// 该 term；收回（权威全量视图显示本机不再持有任何 region）时置
	// clusterOwned=false；重启装载后 clusterPend=true，归属待权威视图确认前
	// 拒绝写入。以上字段仅在收到归属消息时被写入，无集群/无 failover 场景恒
	// 零值，且 fencing 判定还要求 clusterOwnTerm>0，保证零回归。
	clusterTermFilePath string // ClusterTermFile 持久化路径（Open 时装配）
	clusterTerm         uint64 // 本节点已知最新集群轨归属纪元（0 = 无纪元信息）
	clusterOwnTerm      uint64 // 本节点最近一次获授权持有归属的纪元（0 = 从未授权）
	clusterOwned        bool   // 本节点在 clusterOwnTerm 上是否仍持有归属
	clusterPend         bool   // 重启后归属待权威视图确认（确认前拒绝写入）
	// v2.0.4：纯转发节点判定的无锁镜像。写路径（SQL routeDecision → regionOwnershipFence
	// → AllowWriteRegion）会在 epochMu 已持有的情况下重入 ForwardOnlyNode，直接取锁将自死锁；
	// 因此判定结果按 epochMu 内的最新值镜像到原子变量，锁被占用时读镜像。
	forwardOnlyMirror atomic.Bool
	// v2.0.2：权威全量视图确认"本机不持有任何 region 归属"（纯转发节点）。
	// 只在收到 authoritative 视图且 selfOwns=false 时置位、selfOwns=true 时清除；
	// 不持久化（重启后由首帧权威视图复位），语义上是运行期事实而非授权上限。
	clusterNonOwner bool

	// v1.21.0 NEW-3：归属 fence 下沉 region 粒度。
	// 节点级 clusterOwned 只表示"本节点在集群里是否仍持有任一 region 归属"，
	// 用它拦所有写会把"目标 region 归属其它节点、本机仅转发"的写一并拦死。
	// 该回调由 db.StartCluster 装配（SQL 侧按路由视图裁决），返回本机是否为
	// 写目标 region 的当前 owner 以及归属是否可判定。
	regionOwnerMu    sync.RWMutex
	localRegionOwner func(rid uint64) (owned, known bool)

	// P2 HA：分区恢复合并（复制轨收敛 + 数据冲突标记）。
	// NoteEpoch 检测到本节点为陈旧主（masterEpoch < 广播 epoch）时自动
	// 降级只读并停止复制；写路径被 fencing 拒绝计入冲突标记。开关关闭
	// 时以上字段保持零值/空，零回归。
	readOnly      bool   // 陈旧主降级后的只读标记（分区恢复收敛）
	conflictCount uint64 // 数据冲突标记：陈旧主写尝试被拒 / 恢复合并降级计数
	demoteHook    func() // 降级观察回调（测试/上层通知用，nil 忽略）

	// v1.16.0 WAL 自动 checkpoint：周期检查 WAL 大小，在安全位点截断已
	// 持久化记录，防止 wal.log 随提交单调增长。Open 启动、Close 停止。
	checkpoint *checkpointController

	// T3（D4.5 §6-3）：分区检测循环——quorum 仲裁开启时周期调用
	// Cluster.CheckPartitionRecovery，检测"少数派 → 多数派"转换并触发集群轨
	// 写 fencing 解除 + 路由视图自动收敛（SQL.OnPartitionRecovered）。
	// StartCluster 启动、Close 停止；quorum 关闭时空转（零开销、零回归）。
	partitionMu   sync.Mutex
	partitionStop chan struct{}

	// B1（D4.5 §6-1）：单副本不可恢复修复——副本冗余与无损恢复。
	// ha_replica_enabled 默认关闭；开启后 StartCluster 启动维护循环周期补齐
	// 单副本 region（SQL.EnsureRegionReplicas），使任一单节点损毁后仍有存活
	// 副本可被 failover 接管。关闭时字段保持零值，零回归。
	replicaEnabled  bool
	replicaMu       sync.Mutex
	replicaStop     chan struct{}
	replicaInterval time.Duration
}

// Init 初始化数据目录：创建 data/ 子目录与 openxdb.conf。
// 已初始化时返回 ErrAlreadyInitialized（不重复覆盖配置）。
func Init(dir string) error {
	if dir == "" {
		return fmt.Errorf("db: empty data dir")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("db: create data dir: %w", err)
	}
	confPath := filepath.Join(dir, ConfigFile)
	if _, err := os.Stat(confPath); err == nil {
		return ErrAlreadyInitialized
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("db: stat config: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, DataSubDir), 0o755); err != nil {
		return fmt.Errorf("db: create data subdir: %w", err)
	}
	conf := fmt.Sprintf(`# OpenXDB data directory config
engine = %s
node_id = %s
created_at = %s
`, DefaultEngine, clusterNodeID(dir), time.Now().Format(time.RFC3339))
	if err := os.WriteFile(confPath, []byte(conf), 0o644); err != nil {
		return fmt.Errorf("db: write config: %w", err)
	}
	return nil
}

// Open 打开数据目录：装配 RocksDB + WAL + 事务管理器，并完成崩溃恢复。
// 目录未 Init 时返回 ErrNotInitialized。
func Open(dir string) (*DB, error) {
	if dir == "" {
		return nil, fmt.Errorf("db: empty data dir")
	}
	confPath := filepath.Join(dir, ConfigFile)
	b, err := os.ReadFile(confPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrNotInitialized
		}
		return nil, fmt.Errorf("db: read config: %w", err)
	}
	if !strings.Contains(string(b), "engine = "+DefaultEngine) {
		return nil, fmt.Errorf("db: unsupported engine in %s", confPath)
	}

	// 首次 Open 时 data/ 为空目录，需 createIfMissing=true 初始化引擎文件；
	// 后续 Open 引擎文件已存在，true 亦无害（不会覆盖已有数据）。
	st, err := rocksdb.Open(filepath.Join(dir, DataSubDir), true)
	if err != nil {
		logx.DefaultAlerts.Alert("storage", "storage_open_failed", fmt.Sprintf("open storage in %s: %v", dir, err))
		return nil, fmt.Errorf("db: open storage: %w", err)
	}
	w, err := wal.Open(filepath.Join(dir, WALFile))
	if err != nil {
		logx.DefaultAlerts.Alert("wal", "wal_open_failed", fmt.Sprintf("open wal in %s: %v", dir, err))
		_ = st.Close()
		return nil, fmt.Errorf("db: open wal: %w", err)
	}
	// M2 生产接线：默认启用 WAL 组提交（P0-4）。
	// Append 仅写缓冲并快速分配 LSN，持久化由 txn 提交路径的 SyncUpTo 兜底，
	// 多事务并发提交时合并 fsync；语义与逐条 fsync 等价（崩溃恢复由
	// SyncUpTo/Close 保证），显著降低高并发写入的 fsync 开销。
	w.SetGroupCommit(true)
	tm, err := txn.New(st, w)
	if err != nil {
		logx.DefaultAlerts.Alert("storage", "txn_init_failed", fmt.Sprintf("new txn manager: %v", err))
		_ = w.Close()
		_ = st.Close()
		return nil, fmt.Errorf("db: new txn manager: %w", err)
	}
	if err := tm.Recover(); err != nil {
		logx.DefaultAlerts.Alert("wal", "wal_recover_failed", fmt.Sprintf("recover wal: %v", err))
		_ = tm.Close()
		_ = st.Close()
		return nil, fmt.Errorf("db: recover: %w", err)
	}
	// M3：加载落盘分片元数据到 Router（无分片元数据时为空路由表，Router 隐式单 region 兜底）。
	var seq uint64
	var regions []sharding.RegionInfo
	if raw, err := st.Get([]byte("m:regions")); err != nil {
		if err != storage.ErrNotFound {
			_ = tm.Close()
			_ = st.Close()
			return nil, fmt.Errorf("db: load region catalog: %w", err)
		}
	} else if len(raw) > 0 {
		seq, regions, err = sharding.UnmarshalMeta(raw)
		if err != nil {
			_ = tm.Close()
			_ = st.Close()
			return nil, fmt.Errorf("db: corrupt region catalog: %w", err)
		}
	}
	eng := sql.New(tm)
	// D4.5 Phase8（NEW-2 v2）：进入启动期——存储/事务句柄虽已建，但持久化
	// 配置尚未加载完成，且本函数可能在进程启动的"试开-即关"路径上被调用
	//（cmd/openxdb 读 TLS 持久化意图）。此刻起关闭 B1 副本补齐栅栏：期间
	// 由持久化 ha_quorum_enabled=on 触发的补齐请求只登记不执行，待本函数
	// 返回前 MarkStorageReady 事件补发，避免异步 goroutine 在句柄就绪前或
	// 释放后做快照导致 0xc0000005。
	eng.MarkStorageStarting()
	eng.LoadSharding(seq, regions)
	// P6 HA（NEW-1 修复）：本次启动装载了磁盘持久化的 region 归属视图——该视图
	// 可能落后于多数派（重启前该 region 曾被重指派）。标记归属视图待权威源确认：
	// 集群 + quorum + epoch 全开场景下，确认前禁止本地 region 落盘写，避免重启
	// 节点凭旧视图与多数派新 owner 双写分叉。确认来源为 StartCluster 之后的
	// 权威路由拉取 / 对端 HandleNodeUp 推送（见 refreshRouteViewFromPeers）。
	if len(regions) > 0 {
		eng.MarkRegionOwnershipUnconfirmed()
	}
	// M4：恢复节点注册表（m:nodes）并创建集群管理器；selfAddr 由 StartCluster 填充。
	mgr := cluster.NewManager(clusterNodeID(dir))
	if raw, err := st.Get(cluster.MetaNodesKey()); err != nil {
		if err != storage.ErrNotFound {
			_ = tm.Close()
			_ = st.Close()
			return nil, fmt.Errorf("db: load node catalog: %w", err)
		}
	} else if len(raw) > 0 {
		nodes, err := cluster.UnmarshalNodes(raw)
		if err != nil {
			_ = tm.Close()
			_ = st.Close()
			return nil, fmt.Errorf("db: corrupt node catalog: %w", err)
		}
		mgr.SetNodes(nodes)
	}
	mgr.RegisterSelf("")
	eng.SetCluster(mgr, mgr.SelfID)
	// M8：本地时间戳源（中心化发号权威；单机模式退化为本地自增，零回归）。
	ts := tso.New()
	eng.SetTSO(ts)
	// M8(BR)：注入备份/恢复环境（引擎级 Storage 引用 + 数据目录 binlog 路径）。
	eng.SetBackupEnv(st, filepath.Join(dir, BinlogFile))
	// M16-1：在线配置热更新——装配持久化配置文件（data 目录 persisted.json）
	// 并加载合并（优先级：内存 > 持久化 > 默认值）。文件缺失 = 首次启动空表；
	// 损坏/非法键/非法值明确报错，绝不静默忽略。
	eng.SetPersistedConfigPath(filepath.Join(dir, PersistedConfigFile))
	db := &DB{Dir: dir, Storage: st, WAL: w, Txn: tm, SQL: eng, Cluster: mgr, TSO: ts, FailoverCatchupTimeout: 2 * time.Second}
	// v1.16.0 WAL 自动 checkpoint：启动后台检查协程，并向 SQL 引擎装配
	// 配置入口（SET wal_auto_checkpoint / wal_checkpoint_interval_ms /
	// wal_checkpoint_max_mb 热更新，见 pkg/sql/wal_checkpoint_config.go）。
	// 必须在 LoadPersistedConfig 之前装配：SET PERSIST 的 wal_* 键重启时
	// 依赖控制器非 nil 才能热应用到运行参数。
	cc := newCheckpointController(db)
	db.checkpoint = cc
	cc.Start()
	eng.SetCheckpointController(cc)
	// NEW-2 修复（D4.5 Phase4 复测暴露）：ha_* 持久化配置的应用必须先于
	// LoadPersistedConfig。否则 SET PERSIST ha_epoch_enabled / ha_quorum_enabled
	// 落盘的 persisted.json 在重启时于 HA 装配（SetHAConfigSetter）之前 apply，
	// 被 applyHaEpochEnabled 判为 "requires cluster HA configuration" 直接
	// 拒绝启动，节点无法拉起（配置加载顺序缺陷，与集群是否就绪无关）。
	//
	// P0 HA v1.10.0：epoch 授权与写入 fencing 默认开启（评估结论：对未授权
	// 主/单机零回归——masterEpoch=0 时 AllowWrite 放行、无广播不触发降级；
	// 仅已授权主被更高 epoch 取代时才 fencing）。quorum 升主仲裁保留默认
	// 关闭（需集群注册表，无集群环境直接拒绝升主，见 HA_BRAIN_SPLIT_DESIGN.md）。
	db.epochEnabled = DefaultEpochEnabled
	// H3 定稿（v2.1.0 发版遗留项）：quorum 默认值一并显式化，不再依赖结构体零值——
	// 默认值属对外部署契约，必须可检索、可测试（见 epoch.go 常量注释与
	// quorum_default_test.go）。打开后未注册 peer（N<2）的升主会被直接拒绝，
	// 故生产启用需 >=3 独立节点并显式 SET PERSIST ha_quorum_enabled='on'。
	db.quorumEnabled = DefaultQuorumEnabled
	// P0 HA：加载 epoch.meta（已知最大 clusterEpoch 单调下限，防回退）。
	db.epochFilePath = filepath.Join(dir, EpochMetaFile)
	db.loadEpochMeta()
	// P9：加载集群轨归属纪元。重启前本节点仍持有归属的，装载后先置"待确认"
	// ——拒绝写入直至权威路由视图确认归属（NEW-1：重启装载旧 m:regions 后若
	// 直接放行写入，陈旧 owner 写入会覆盖多数派已确认数据）。
	db.clusterTermFilePath = filepath.Join(dir, ClusterTermFile)
	db.loadClusterTermMeta()
	// T33：装配复制模式控制器（SET replication_* 热切换入口）。
	eng.SetReplicationModeSetter(db)
	// P0 HA：装配写入 fencing 检查（epoch 校验拒陈旧主写路径；开关关闭零开销）。
	eng.SetWriteFence(db)
	// P0 HA：装配 epoch/quorum 开关节流控制器（SET ha_* 热切换入口）。
	// 让 SET ha_* 与 persisted.json 中的 ha_* 键共用同一装配后路径：
	// 集群 HA 配置入口（clusterAddr/EnableTSOHA 等）由 StartCluster 后续补齐，
	// 这里的 setter 只保证"开关可被解析并应用"，不依赖集群已启动。
	eng.SetHAConfigSetter(db)
	// v2.6.0 P2：多数派提交确认开关（ha_commit_quorum）热切换入口。
	eng.SetCommitQuorumSetter(db)
	// v2.6.0 P3：选举强化四开关注入入口（ha_election_prevote /
	// ha_election_priority / ha_owner_lease_self_demote / ha_fence_hardening）。
	// 集群尚未装配（StartCluster 在 db.Open 之后），故持久化值先由 db 层挂起，
	// 启动期结束后运行期 SET 走"未装配即明确报错"路径。
	eng.SetElectionHardeningSetter(db)
	// P1 HA：装配 clusterEpoch 取号源与 quorum 仲裁器（FailoverDownNode 前置
	// 多数派确认 + failoverRegion epoch 授权；开关关闭零回归）。
	eng.SetEpochSource(db)
	eng.SetQuorumArbiter(db)
	// v2.6.0 P3：进入启动期配置加载阶段——此阶段 persisted.json 里的
	// ha_election_*/ha_owner_lease_self_demote/ha_fence_hardening 开关允许挂起
	// （集群由 StartCluster 随后装配，装配后补应用），而不是开机即报错。
	db.beginElectionStartup()
	loadErr := eng.LoadPersistedConfig()
	db.endElectionStartup()
	if loadErr != nil {
		_ = tm.Close()
		_ = st.Close()
		return nil, fmt.Errorf("db: load persisted config: %w", loadErr)
	}
	// D4.5 Phase8（NEW-2 v2）：启动期结束——存储句柄、事务管理器、路由与
	// 持久化 HA 配置均已就绪，打开 B1 栅栏；启动期被挂起的副本补齐请求在此
	// 以事件驱动方式补发一次（保证持久化 ha_quorum_enabled=on 真实生效，
	// 同时确保此前不会发生任何快照/副本扫描）。
	eng.MarkStorageReady()
	return db, nil
}

// SetTSONode 将本节点时间戳源切换为指向 nodeID 节点的远程 TSO 客户端
// （中心化部署：所有非中心节点调用本方法指向同一发号节点，保证全局单调
// 可比；单机 / 未配置时保持本地发号，零回归）。batch<=0 时使用默认批次。
func (d *DB) SetTSONode(nodeID string, batch uint64) error {
	src := cluster.NewTSOClient(d.Cluster, nodeID, batch)
	d.TSO = src
	d.SQL.SetTSO(src)
	// server 侧 TSO 保持本地发号器：ClusterSrv 只负责响应 TSO_REQ，
	// 若随 engine 远程源漂移（尤其 nodeID==selfID 时）会造成
	// fetchBatch 持锁等响应、handleTso 等同一把锁的自指死锁。
	// 本地发号器保证 server 响应权威且无转发放大（M8 设计）。
	if d.ClusterSrv != nil {
		d.ClusterSrv.SetTSO(tso.New())
	}
	return nil
}

// StartCluster 启动 M4 集群节点链路：监听 addr 提供节点握手/查询转发/数据装载，
// 并启动心跳循环检测远端节点存活。addr 支持 ":0" 随机端口，返回实际监听地址。
func (d *DB) StartCluster(addr string) (string, error) {
	if d.ClusterSrv != nil {
		return "", errors.New("db: cluster already started")
	}
	srv := cluster.NewServer(d.Storage, d.Cluster.SelfID)
	srv.SetRouter(d.SQL.ExecutorRouter())
	srv.SetManager(d.Cluster)
	// T34：装配节点侧 DDL 元数据 apply（跨节点 DDL 广播的接收端）。
	srv.SetDDLApply(d.SQL.ApplyRemoteDDL)
	// v2.1.2 D1-R-2：装配库目录快照回调，供对端 CATALOG_PULL 入向拉取。
	srv.SetCatalogSnapshot(d.SQL.CatalogSnapshot)
	// T35：装配节点侧分布式备份/恢复回调（备份候选点、对齐备份、对齐恢复）。
	srv.SetBackupPrepare(d.SQL.RemoteBackupPrepare)
	srv.SetBackupDo(d.SQL.RemoteBackupDo)
	srv.SetRestoreDo(d.SQL.RemoteRestoreDo)
	// M8：注入中心化时间戳源（TSO_REQ 由本节点批量发放）。
	srv.SetTSO(d.TSO)
	// P0 HA：装配 epoch 广播接收回调（升主节点广播新 epoch 时更新本节点
	// 已知最大 epoch，作为陈旧主写入 fencing 依据；开关关闭时无副作用）。
	srv.SetEpochNotify(d.NoteEpoch)
	// P1 HA：装配路由消息 epoch 校验回调（REGION_PUSH/路由广播接收端校验
	// clusterEpoch+regionEpoch 新鲜度，拒绝陈旧消息；开关关闭/旧节点零回归）。
	srv.SetRegionEpochChecker(d.SQL.CheckRegionPushEpoch)
	// v1.7.0：装配全量对齐推送回调（FULLALIGN_REQ 接收端，回迁降级兜底）：
	// 旧主请求本节点（新主）把全部 region 当前行 REGION_PUSH 推送给它。
	srv.SetFullAlignHandler(d.SQL.PushAllRegionsToNode)
	// D4.4 修复：装配权威路由视图同步回调（FULLALIGN_REQ{RoutesOnly} 接收端）：
	// 重启节点主动请求本节点下发权威 region 归属视图，用于修正陈旧 owner。
	srv.SetRouteSyncHandler(d.SQL.PushRouteViewToNode)
	// v2.0.4：装配隐式整表 region 归属学习回调——权威路由视图里携带的隐式条目
	// 由 SQL 侧统一登记并落盘 m:region:implicit（cluster 只转交，不各写一套格式）。
	srv.SetImplicitRouteLearnHandler(d.SQL.LearnImplicitRoutesFromPeers)
	// v2.0.9 R2 F3+（自愈）：装配"立即重分配"回调（BALANCE_REQUEST 接收端）。
	// 判定未收敛但本机无超额可迁的节点，会请最重节点立刻跑一轮均衡；对端异步
	// 执行、立即回执，未装配时回执 Err（旧节点零回归）。
	srv.SetRebalanceHandler(d.SQL.HandlePeerRebalanceRequest)
	// v1.20.0 C1：装配参与者提交落库回调——参与者 2PC COMMIT 经事务提交链路
	// 落库（Txn.Begin/Put/Delete/Commit），产生 WAL 与 binlog，使参与者侧数据
	// 可被从端复制（此前参与者提交绕过 db.Txn 钩子、不产 binlog）。
	srv.SetParticipantCommit(d.ApplyParticipantBatch)
	// v1.20.0 C3：装配参与者归属校验开关提供者（ha_2pc_replica_quorum）。
	// 开关关闭（默认）时参与者 PREPARE 不做归属校验，与 v1.19.0 逐字一致；
	// 开启后参与者侧校验 ops 中 region 归属（owner 或副本），否则返回
	// 2PC_NOT_OWNER 且不落盘 m:2pc:p:<txid>（缺口 B-3 修复）。
	srv.SetParticipantOwnershipCheck(d.SQL.TwoPCReplicaQuorum)
	// P9 修复（NEW-1 与 T3 同源收口）：装配集群轨归属纪元通知——路由/装载
	// 消息应用后由 d.NoteOwnershipView 推进已知 term 并记录本机归属，
	// 使 AllowWrite 的归属 fencing 在集群轨（无复制链路的部署）真正生效。
	srv.SetOwnershipNotify(d.NoteOwnershipView)
	d.SQL.SetClusterOwnershipNotify(d.NoteOwnershipView)
	// v1.21.0 NEW-3（P0）：归属 fence 下沉 region 粒度——装配"本机是否为写
	// 目标 region 当前 owner"判定（SQL 侧按路由视图裁决）。装配后
	// AllowWriteRegion 仅在本机持有目标 region 归属时才做节点级归属/纪元
	// 一致性校验，目标 region 归属其它节点的转发型写不再被本地节点级归属
	// fence 误拦（真机 node-c 永久 fence 的直接成因）。
	d.SetLocalRegionOwner(d.SQL.RegionOwnershipForWrite)
	// P9 修复（NEW-1 重启双主）：重启节点若在本地路由视图里仍持有 region 且
	// 集群存在其它节点，其归属进入"待权威视图确认"——确认前拒绝写入，封住
	// "按旧视图抢先写、覆盖多数派新 owner 已确认数据"的窗口。单节点集群
	// （无对端）本地视图即最终视图，不置 pending（零回归）。
	{
		selfOwns, peerCount := srv.OwnershipSnapshot()
		d.noteRestartOwnershipView(selfOwns, peerCount)
	}
	// M5：2PC 崩溃恢复——清理未决 prepare（未决事务回滚，数据从未写入）
	// 与历史幂等标记（仅运行期有效），保证重启后参与者状态干净可重入。
	if err := srv.Recover2PC(); err != nil {
		return "", fmt.Errorf("db: recover 2pc: %w", err)
	}
	// M8：协调者崩溃恢复——依据持久化 CoordRecord 决策 commit/abort 并
	// 驱动参与者幂等收尾（prepared/committing -> commit；preparing/aborted -> abort）。
	if err := srv.RecoverCoordinated2PC(); err != nil {
		return "", fmt.Errorf("db: recover coordinated 2pc: %w", err)
	}
	realAddr, err := srv.ListenAndServe(addr)
	if err != nil {
		return "", fmt.Errorf("db: serve cluster: %w", err)
	}
	srv.SetAddr(realAddr)
	d.Cluster.RegisterSelf(realAddr)
	d.ClusterSrv = srv
	// v2.6.0 P3：状态机已装配，把启动期挂起的选举强化开关补应用一次
	// （persisted.json 里 ha_election_*=on 的节点重启后由此真实生效；
	// 全关时为空操作，零行为变化）。
	if err := d.applyPendingElectionFlags(); err != nil {
		return "", fmt.Errorf("db: apply persisted election hardening: %w", err)
	}
	// 心跳：周期 PING 远端节点，超时标记 DOWN（复用 M2 帧协议）。
	// M6：节点离线后自动触发 region 重指派（SQL 层读 failover 依赖新路由）。
	d.Cluster.SetOnDown(func(nodeID string) { _, _ = d.SQL.FailoverDownNode(nodeID) })
	// P3：节点恢复 UP 后自动触发 join 同步路由 + failover 接管回迁
	// （见 sql/ha.go HandleNodeUp；回调独立 goroutine，不阻塞心跳）。
	d.Cluster.SetOnUp(func(nodeID string) { _, _ = d.SQL.HandleNodeUp(nodeID) })
	// T3（D4.5 §6-3）集群轨 epoch fencing：
	//  1) 装配"分区恢复"回调——少数派 → 多数派后清写 fencing 缓存、按 epoch
	//     大者胜收敛路由视图，并异步向多数派拉取权威路由视图（旧主收敛为新
	//     owner 的远端路由，其本地写随之被归属强制路由拒绝）；
	//  2) 恢复后主动重拉权威视图，避免本地遗留陈旧 owner 继续接受本地写入。
	d.Cluster.SetOnPartitionRecovered(func(version uint64) { d.SQL.OnPartitionRecovered(version) })
	d.SQL.SetPartitionRouteResync(d.refreshRouteViewFromPeers)
	d.startPartitionWatch()
	// B1（D4.5 §6-1）单副本不可恢复修复：开启 ha_replica_enabled（或
	// ha_quorum_enabled）后启动副本维护循环，周期为准单副本 region 补齐影子
	// 副本，使单节点损毁后仍有存活副本可接管。默认关闭时不启动协程，零回归。
	if d.ReplicaEnabled() || d.QuorumEnabled() {
		d.startReplicaMaintainer()
	}
	d.Cluster.StartHeartbeat(2*time.Second, 6*time.Second)
	// v2.1.1 D1-R 周期性 catalog 全局对齐：与下面 D4.4 的"快速重启未超时标 DOWN"
	// 同源——节点短重启（停机时长小于心跳超时）不产生 DOWN→UP 事件，其余节点也就
	// 不会为它触发 HandleNodeUp 追赶，该节点上历史库目录会长期缺失。此循环由每个
	// 节点各自周期执行、不依赖任何状态变化事件：一个 tick 内健康节点就会把缺失的
	// 库推回短重启节点。间隔由 OPENXDB_CATALOG_ALIGN_INTERVAL（秒）覆盖，置 0
	// 关闭；单机（无远端节点）零触发、零 pending。
	if iv := sql.CatalogAlignIntervalFromEnv(); iv > 0 {
		d.SQL.StartCatalogAlign(iv)
	}
	// P3 读聚合 READY 前置：本节点重启后路由可能落后于全网（down 期间其他节点
	// 可能完成 failover/迁移），先声明数据面未就绪并广播，读路径 READY 前置拒绝
	// 其他节点转发；待其他节点 HandleNodeUp 全量对齐推送成功后置回就绪。
	_ = d.Cluster.SetDataReady(d.Cluster.SelfID, false)
	// D4.4 修复（A 簇）：不等对端 UP 事件检测（快速重启未超时标 DOWN 时对端不会触发
	// HandleNodeUp），由本节点主动向各已注册远端节点拉取权威 region 归属视图，
	// 覆盖本地 m:regions 旧视图，消除"重启节点误判 local=true 形成孤立读视图"
	// 导致 r3 不回迁、跨节点写落本地不报错（GAP A/C 根因）。异步执行不阻塞启动。
	go d.refreshRouteViewFromPeers()
	// v2.0.4：隐式整表 region 归属随权威路由视图下发/学习，不需要启动期自愈协程。
	// 未切分表的隐式 region 此前从不进路由视图，各节点都当整表归自己，纯转发节点
	// 因此永久不可写（region missing from local route view）。启动期主动批量广播
	// （会改写对端表目录）风险面远大于收益，改由视图同步通道携带隐式条目补齐。
	// v1.20.0 C4：集群装配完成后按开关状态挂接 region 增量复制
	// （开关默认 off 时本调用为空操作：不注册日志源、不起协程）。
	d.maybeStartRegionSync()
	// v2.0.9 B2（P2a）自动均衡生产装配：此前生产仅 StopAutoBalance 而无开启点，
	// balanceLoop 在真机上从未启动，导致"重启后重指派收归一侧不自动均衡"。
	// 默认开启（周期 3s）；运维可用 SET auto_balance=off（或 SET PERSIST 落盘）
	// 关闭，关闭后仅剩手动 BALANCE，行为与 v2.0.8 完全一致。已被显式配置过的
	// 节点（persisted.json / SET）尊重其设置，不被默认值覆盖。
	d.SQL.EnableDefaultAutoBalance(sql.DefaultAutoBalanceInterval)
	return realAddr, nil
}

// partitionWatchInterval 分区检测周期（T3）：quorum 仲裁关闭时循环空转
// （不产生任何探活开销）；开启后按该周期做一次多数派判定，与心跳 2s 探活
// 同量级，用于捕获"少数派 → 多数派"状态转换并触发写 fencing 解除与收敛。
const partitionWatchInterval = time.Second

// startPartitionWatch 启动分区检测循环（T3）：仅在 quorum 开启时实际探测，
// 检测到分区恢复后由 cluster 回调触发 SQL.OnPartitionRecovered。
// 重复 StartCluster 不重复启动；Close 时经 stopPartitionWatch 停止。
func (d *DB) startPartitionWatch() {
	if d.Cluster == nil {
		return
	}
	d.partitionMu.Lock()
	if d.partitionStop != nil {
		d.partitionMu.Unlock()
		return
	}
	stop := make(chan struct{})
	d.partitionStop = stop
	d.partitionMu.Unlock()
	go func() {
		t := time.NewTicker(partitionWatchInterval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				// v2.6.0 R2：ha_fence_hardening 开启时同样必须持续采样——写入口
				// 的分区拒写读的就是本循环刷新的快照，不采样就只能靠写路径
				// stale-while-refresh 兜底，隔离初期会短暂沿用"多数派"旧快照而放行。
				if d.Cluster == nil || (!d.QuorumEnabled() && !d.FenceHardeningEnabled()) {
					continue // 集群轨写 fencing 未启用：零开销空转
				}
				d.Cluster.CheckPartitionRecovery()
			}
		}
	}()
}

// stopPartitionWatch 停止分区检测循环（Close 调用；幂等）。
func (d *DB) stopPartitionWatch() {
	d.partitionMu.Lock()
	defer d.partitionMu.Unlock()
	if d.partitionStop == nil {
		return
	}
	close(d.partitionStop)
	d.partitionStop = nil
}

// refreshRouteViewFromPeers 重启后主动向各远端节点拉取权威 region 归属视图
// （D4.4 修复 A 簇）。重启瞬间本节点注册表通常为空（对端尚未握手/广播），
// 因此按短周期轮询等待对端出现后再拉取：任一对端同步成功即认为视图已收敛
// 并置数据面就绪；等待窗口内始终无对端（单机部署）则直接置就绪；
// 有对端但全部不可达时保持未就绪，由对端 HandleNodeUp 全量对齐兜底。
func (d *DB) refreshRouteViewFromPeers() {
	if d.Cluster == nil {
		return
	}
	selfID := d.Cluster.SelfID
	deadline := time.Now().Add(routeViewRefreshWindow)
	for {
		peers := make([]string, 0, 4)
		for _, n := range d.Cluster.ListNodes() {
			if n.ID != selfID {
				peers = append(peers, n.ID)
			}
		}
		if len(peers) == 0 {
			if time.Now().After(deadline) {
				// 单节点集群：无权威源可拉取，直接声明就绪（避免读路径永久 READY 阻塞）。
				_ = d.Cluster.SetDataReady(selfID, true)
				d.SQL.MarkRegionViewConfirmed()
				// P9：单节点集群无权威源可拉取，本地视图即最终视图——确认
				// 重启后的归属（否则"待确认"状态会让节点永久只读）。
				d.ConfirmOwnershipLocal()
				return
			}
			time.Sleep(routeViewRefreshInterval)
			continue
		}
		synced := 0
		for _, peer := range peers {
			if err := d.Cluster.RequestRouteSync(peer, selfID); err != nil {
				continue
			}
			synced++
		}
		if synced > 0 {
			// NEW-1：权威视图已拉取，本机归属视图不再是"重启前的旧快照"，解除
			// 归属视图未确认写栅栏（路由装载过程中 epoch 校验通过亦会解除）。
			d.SQL.MarkRegionViewConfirmed()
			_ = d.Cluster.SetDataReady(selfID, true)
			return
		}
		if time.Now().After(deadline) {
			// 对端暂不可达：保持未就绪，等待对端 UP 事件的 HandleNodeUp 推送兜底。
			return
		}
		time.Sleep(routeViewRefreshInterval)
	}
}

const (
	// routeViewRefreshWindow 重启后等待对端出现并刷新权威路由视图的总窗口。
	routeViewRefreshWindow = 30 * time.Second
	// routeViewRefreshInterval 轮询对端注册与重试间隔。
	routeViewRefreshInterval = 500 * time.Millisecond
)

// clusterNodeID 读取或生成节点 ID：优先 openxdb.conf 的 node_id，
// 未初始化该字段的旧数据目录以数据目录短哈希兜底（保证多节点部署可区分）。
func clusterNodeID(dir string) string {
	confPath := filepath.Join(dir, ConfigFile)
	if b, err := os.ReadFile(confPath); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "node_id = ") {
				if id := strings.TrimPrefix(line, "node_id = "); id != "" {
					return id
				}
			}
		}
	}
	h := crc32.ChecksumIEEE([]byte(filepath.Clean(dir)))
	return fmt.Sprintf("node-%08x", h)
}

// GetReplicator 返回当前主节点复制器（未启用时为 nil）。线程安全。
func (d *DB) GetReplicator() *replication.MasterReplicator {
	d.replMu.RLock()
	defer d.replMu.RUnlock()
	return d.Replicator
}

// SetReplicator 设置主节点复制器（nil 表示未启用）。线程安全。
func (d *DB) SetReplicator(r *replication.MasterReplicator) {
	d.replMu.Lock()
	d.Replicator = r
	d.replMu.Unlock()
}

// takeReplicator 摘除并返回当前复制器（降级 / 关闭路径使用）：调用方负责 Close。
func (d *DB) takeReplicator() *replication.MasterReplicator {
	d.replMu.Lock()
	r := d.Replicator
	d.Replicator = nil
	d.replMu.Unlock()
	return r
}

// StartReplication 启动主节点复制（M2）：创建 binlog 并监听复制端口 addr，
// 事务提交成功后同步落 binlog、按位点异步推送从节点。addr 支持 ":0" 随机端口。
// 复制端口为明文（旧行为）。
func (d *DB) StartReplication(addr string) error {
	return d.StartReplicationTLS(addr, nil)
}

// StartReplicationTLS 与 StartReplication 等价，但复制端口以 TLS 加密监听
// （P0 TLS，可选）：tlsCfg 非 nil 时从节点须以 TLS 连接；nil 保持明文。
func (d *DB) StartReplicationTLS(addr string, tlsCfg *tls.Config) error {
	if d.GetReplicator() != nil {
		return ErrReplicationStarted
	}
	r, err := replication.NewMasterTLS(filepath.Join(d.Dir, BinlogFile), addr, tlsCfg)
	if err != nil {
		return fmt.Errorf("db: new replicator: %w", err)
	}
	if err := r.Serve(); err != nil {
		_ = r.Close()
		return fmt.Errorf("db: serve replicator: %w", err)
	}
	// 阶段二回迁：装配补偿帧回调——陈旧主补偿批次 apply 到本地存储并
	// 追加自身 binlog（ReceiveCompensation 内部 compMu 串行化保证原子）。
	r.SetCompensationHandler(d.ReceiveCompensation)
	// 事务提交成功后按提交顺序同步写 binlog；错误仅记录，不改变单机提交语义。
	// P2 起走 commitHookAppend：quorum 开启时顺带登记待确认 (region, term, seq)。
	d.Txn.SetCommitHook(d.commitHookAppend())
	// T33 提交后置确认钩子（锁外）：按当前复制模式等待副本 ACK。
	// async 模式立即返回（M2 兼容零开销）；sync/semi-sync 由复制器内部处理。
	// P2 起改为"槽位安装"：M2 与多数派确认各占一槽，组合后统一装回事务层，
	// 避免两条链路的 SetCommitWaitHook 互相覆盖（该 API 是覆盖式赋值）。
	d.installCommitWaitSlot(commitWaitSlotM2, func(lsn storage.LSN, seq uint64) error {
		return r.WaitAck(context.Background(), lsn)
	})
	// P0 HA：epoch 授权（仅 ha_epoch_enabled 开启时）。成为 master 即取新
	// clusterEpoch 并广播到集群；此后收到更高 epoch 广播（其它节点升主）
	// 时本节点写路径将被 fencing 拒绝，防双主。
	if d.epochEnabled {
		e := d.acquireEpoch()
		d.setMasterEpoch(e)
		d.broadcastEpoch(e)
	}
	d.SetReplicator(r)
	return nil
}

// ApplyParticipantBatch 把集群 2PC 参与者的提交批次落到本地存储（v1.20.0 C1）。
// 由 cluster.Server.SetParticipantCommit 装配为参与者提交钩子：参与者 COMMIT
// 不再直接 st.Write，而是经本方法走事务层提交链路
// （Txn.Begin → 逐键 Put/Delete → Commit），从而产生 WAL 记录并经 commitHook
// 追加 binlog 条目，使参与者侧提交的数据可被从端复制（M8 复制链路）。
// 未装配本方法（单机部署/未启用复制）时 commit2pc 仍走旧直写路径，零回归。
//
// 键序语义：storage.WriteBatch 的真实应用顺序是"先全部 Puts、后全部 Deletes"
// （btree 与 rocksdb 的 Write 实现均如此），同批次内同键既写又删时删除生效。
// 本方法按完全相同的顺序施加（先 Puts 后 Deletes，分批调用），保证落库结果
// 与原 s.st.Write(batch) 逐键等价；事务层 Commit 内部也是按该顺序拼装批次。
//
// 幂等由调用方保证（commit2pc 的 m:2pc:c:* 标记 + 已提交早退），本方法不做
// 去重：重复调用同一批次会重复产生 binlog 条目（同键同值覆盖，重放结果等价）。
func (d *DB) ApplyParticipantBatch(txID string, commitTS uint64, batch *storage.WriteBatch) error {
	if batch == nil || (len(batch.Puts) == 0 && len(batch.Deletes) == 0) {
		return nil
	}
	tx, err := d.Txn.Begin()
	if err != nil {
		return fmt.Errorf("db: participant batch begin (tx %s, commit_ts %d): %w", txID, commitTS, err)
	}
	// ① 先施加 Puts（与 storage.Write 顺序一致）。
	for _, p := range batch.Puts {
		if err := tx.Put(p.Key, p.Value); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("db: participant batch put key %q (tx %s, commit_ts %d): %w", p.Key, txID, commitTS, err)
		}
	}
	// ② 再施加 Deletes（与 storage.Write 顺序一致：同键删除覆盖写入）。
	for _, k := range batch.Deletes {
		if err := tx.Delete(k); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("db: participant batch delete key %q (tx %s, commit_ts %d): %w", k, txID, commitTS, err)
		}
	}
	// ③ 提交：WAL 先行落盘 → 存储原子应用 → commitHook 追加 binlog。
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("db: participant batch commit (tx %s, commit_ts %d): %w", txID, commitTS, err)
	}
	return nil
}

// ReceiveCompensation 接收并应用一个补偿批次（阶段二回迁自动化）。
// 由 Replicator 补偿连接回调调用：把陈旧主崩溃前未复制的 binlog 段逐条
// apply 到本地存储（幂等 PUT/DELETE，冲突以新写为准——补偿先 apply、
// promote 后新写后 apply 时新写覆盖）并追加进自身 binlog（LSN 续增，
// CommitLSN 保留源值），使其他从端可同步到补偿数据。
// 与并发写/commit hook 顺序安全：compMu 串行化补偿批次（单批次内逐条
// 顺序 apply+append），补偿写入不经过 Txn/commit hook，无竞争窗口。
// 非主节点（Replicator 为 nil）返回 replication.ErrClosed。
func (d *DB) ReceiveCompensation(entries []*replication.BinlogEntry) error {
	r := d.GetReplicator()
	if r == nil {
		return replication.ErrClosed
	}
	d.compMu.Lock()
	defer d.compMu.Unlock()
	for _, e := range entries {
		if e == nil || e.Batch == nil {
			return replication.ErrCorrupt
		}
		// 1) apply 到本地存储（幂等 PUT/DELETE，覆盖语义）。
		if err := d.Storage.Write(e.Batch); err != nil {
			return fmt.Errorf("db: compensation apply: %w", err)
		}
		// 2) 追加进自身 binlog（LSN 由 Append 分配续增，CommitLSN 保留源值，
		//    SchemaVer 原样透传），其他从端经正常复制流同步到补偿数据。
		if err := r.Append(&replication.BinlogEntry{
			CommitLSN: e.CommitLSN,
			SchemaVer: e.SchemaVer,
			Batch:     e.Batch,
		}); err != nil {
			return fmt.Errorf("db: compensation append: %w", err)
		}
	}
	return nil
}

// SetReplicationMode 热切换主端复制模式（T33）。
// mode 取值 replication.ModeAsync / ModeSemiSync / ModeSync；ackN 为半同步
// 最少确认副本数（async 忽略）；timeout 为 ACK 等待超时（<=0 用默认 10s）。
func (d *DB) SetReplicationMode(mode replication.ReplMode, ackN int, timeout time.Duration) error {
	r := d.GetReplicator()
	if r == nil {
		return replication.ErrReplicationNotStarted
	}
	return r.SetReplicationMode(mode, ackN, timeout)
}

// ReplicationSyncStatus 返回主端复制同步状态（T33）。
func (d *DB) ReplicationSyncStatus() replication.SyncStatus {
	r := d.GetReplicator()
	if r == nil {
		return replication.SyncStatus{Mode: replication.ModeAsync}
	}
	return r.SyncStatus()
}

// SetMode 实现 sql.ReplicationModeSetter（T33）：字符串模式 + 毫秒超时转内部调用。
func (d *DB) SetMode(mode string, ackN int, timeoutMs int64) error {
	m, err := replication.ParseReplMode(mode)
	if err != nil {
		return err
	}
	return d.SetReplicationMode(m, ackN, time.Duration(timeoutMs)*time.Millisecond)
}

// ModeStatus 实现 sql.ReplicationModeSetter（T33）。
func (d *DB) ModeStatus() string { return d.ReplicationSyncStatus().Mode.String() }

// AckStatus 实现 sql.ReplicationModeSetter（T33）：半同步最少确认副本数。
func (d *DB) AckStatus() int {
	st := d.ReplicationSyncStatus()
	if st.Mode != replication.ModeSemiSync {
		return 1
	}
	return st.SemiAckN
}

// TimeoutStatus 实现 sql.ReplicationModeSetter（T33）：ACK 等待超时毫秒。
func (d *DB) TimeoutStatus() int64 { return d.ReplicationSyncStatus().Timeout.Milliseconds() }

// StartFollower 以从节点身份连接主节点 masterAddr 并开始异步复制（M2）。
// 起始位点 = 当前已应用位点 + 1（断线重连可续传）；状态用 FollowerStatus 查询。
// 复制连接为明文（旧行为）。
func (d *DB) StartFollower(masterAddr string) error {
	return d.StartFollowerTLS(masterAddr, nil)
}

// StartFollowerTLS 与 StartFollower 等价，但以 TLS 加密连接主节点复制端口
// （P0 TLS，可选）：tlsCfg 非 nil 时使用 TLS（自签名/内网可传
// InsecureSkipVerify）；nil 保持明文。
func (d *DB) StartFollowerTLS(masterAddr string, tlsCfg *tls.Config) error {
	if d.Follower != nil {
		return ErrFollowerStarted
	}
	f := replication.NewFollower(d.Storage)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		defer cancel()
		_ = f.StartTLS(ctx, masterAddr, tlsCfg) // 错误进入 FollowerStatus.LastError
	}()
	d.Follower = f
	return nil
}

// ReplicationStatus 返回主节点复制监听地址与从节点列表（未启用复制时 address 为空）。
func (d *DB) ReplicationStatus() (address string, slaves []replication.SlaveStatus) {
	r := d.GetReplicator()
	if r == nil {
		return "", nil
	}
	return r.Addr(), r.SlaveStatus()
}

// BinlogLSN 返回当前 binlog 最大位点（T20 运维监控，只读不创建）。
// 未启用复制时读取数据目录 binlog 文件（存在即返回位点，不存在返回 0, nil）。
func (d *DB) BinlogLSN() (uint64, error) {
	path := filepath.Join(d.Dir, BinlogFile)
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	lsn, err := replication.PeekLastLSN(path)
	return uint64(lsn), err
}

// Close 关闭事务管理器、存储与 WAL（顺序与 Open 相反）。
func (d *DB) Close() error {
	// v1.20.0 C4：先停 region 跟随协程并注销日志源，避免关闭期间写已关闭存储。
	d.stopRegionSync()
	d.unregisterRegionLogSource()
	d.closeRegionLog()
	var errs []error
	// D4.5 Phase8（NEW-2 v2）：第一时间关闭 B1 副本补齐栅栏——此后任何异步
	// 补齐/维护动作一律拒绝，避免在本函数释放 C 层存储句柄后仍做快照与扫描
	//（Phase7 复测的启动期 0xc0000005 即由此产生）。
	if d.SQL != nil {
		d.SQL.MarkStorageClosed()
	}
	// v1.16.0 WAL 自动 checkpoint：最先停止后台检查协程，避免 Close 过程中
	// 并发访问 WAL/Txn/Storage。
	if d.checkpoint != nil {
		d.checkpoint.Stop()
		d.checkpoint = nil
	}
	// T3：先停止分区检测循环（避免停止后仍调用 CheckPartitionRecovery），幂等。
	d.stopPartitionWatch()
	// v2.6.0 P3：停止 owner lease 看门狗（幂等；未开启时为空操作）。
	d.stopElectionWatchdog()
	// B1：停止副本维护循环（避免关闭后仍推送副本），幂等。
	d.stopReplicaMaintainer()
	// v2.1.1 D1-R：停止周期 catalog 对齐循环并等待其退出，避免关闭后仍向对端
	// 发起 DDL 推送（幂等；未启动时为空操作）。
	if d.SQL != nil {
		d.SQL.StopCatalogAlign()
	}
	if d.Cluster != nil {
		d.Cluster.Stop() // 停止心跳并关闭复用连接
	}
	if d.ClusterSrv != nil {
		if err := d.ClusterSrv.Close(); err != nil {
			errs = append(errs, fmt.Errorf("db: close cluster: %w", err))
		}
		d.ClusterSrv = nil
	}
	// M6：先停止自动故障转移监控，避免 Close 过程中误触发 promote。
	d.StopAutoFailover()
	// M7：停止自动均衡循环，避免 Close 过程中误触发 region 迁移。
	if d.SQL != nil {
		d.SQL.StopAutoBalance()
	}
	// BR 方向②：停止备份调度循环，避免 Close 过程中误触发 BACKUP
	//（备份依赖存储快照，存储关闭前必须停）。
	if d.SQL != nil {
		d.SQL.StopBackupScheduler()
	}
	// T37：停止告警规则评估循环，避免 Close 过程中并发取指标快照/写通知
	//（评估依赖 metrics 注册表与 logx 出口，存储关闭前必须停）。
	if d.SQL != nil {
		d.SQL.StopAlertRules()
	}
	// P0：停止 2PC 后台补提交扫描，避免 Close 过程中并发读写存储/网络。
	if d.SQL != nil {
		d.SQL.StopCoordReplay()
	}
	if d.Follower != nil {
		if err := d.Follower.Stop(); err != nil {
			errs = append(errs, fmt.Errorf("db: close follower: %w", err))
		}
		d.Follower = nil
	}
	if r := d.takeReplicator(); r != nil {
		if err := r.Close(); err != nil {
			errs = append(errs, fmt.Errorf("db: close replicator: %w", err))
		}
	}
	if d.Txn != nil {
		if err := d.Txn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("db: close txn: %w", err))
		}
	}
	if d.WAL != nil {
		if err := d.WAL.Close(); err != nil {
			errs = append(errs, fmt.Errorf("db: close wal: %w", err))
		}
	}
	if d.Storage != nil {
		if err := d.Storage.Close(); err != nil {
			errs = append(errs, fmt.Errorf("db: close storage: %w", err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("db: close errors: %v", errs)
	}
	return nil
}
