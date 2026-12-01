package db

// P0 HA 脑裂防护（最小防双主）：clusterEpoch 与升主仲裁核心。
//
// 设计（docs/HA_BRAIN_SPLIT_DESIGN.md P0）：
//   - epoch 单调来源：复用 TSO 单调发号（Source.Get()，中心化发号权威）。
//     TSO 不可用或号不足时，以本节点已知最大 epoch + 1 兜底（注册表 master
//     兜底精神：本地持久化防回退），保证本节点发号永不小于已见全局最大。
//   - 持久化防回退：epoch.meta 记录已知最大 epoch，Open 时加载作为单调下限；
//     节点重启后不会发出更小 epoch。
//   - 授权：成为 master（StartReplication / PromoteToMaster）时取新 epoch
//     记 masterEpoch，并向集群广播（BroadcastEpoch）。
//   - 仲裁：升主前须满足多数派（N/2+1）节点可达（ha_quorum_enabled 开启时）；
//     不足则拒绝升主（降级为只读/保持 follower）。
//   - fencing：本节点 epoch > masterEpoch 说明已被更高 epoch 的授权取代
//     （陈旧主），AllowWrite 拒绝写路径（SQL 层经 WriteFence 装配调用）。
//
// 开关：ha_epoch_enabled 默认开启（v1.10.0 起；masterEpoch=0 或单机时放行，
// 零回归）、ha_quorum_enabled 默认关闭（H3 定稿，见下方常量与
// KNOWN_LIMITATIONS §3.4）；关闭时所有方法保持旧行为（零回归）。

import (
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
)

// HA 开关默认值（H3 定稿，v2.1.0 发版遗留项）：把此前的"零值即默认"显式化为受测常量，
// 避免后续改动无意漂移部署侧契约。
//
//   - DefaultEpochEnabled = true：epoch fencing 对未授权主/单机恒放行，零回归，
//     是防双主的安全兜底，默认开启。
//   - DefaultQuorumEnabled = false：H3 已在三个独立 IP 真机拓扑复跑 T3 /
//     NEW-1 / NEW-2 并全部 PASS（docs/REPORT_20261130_v2.1.0_H7H3H6_真机复验.md），
//     但默认值仍保留关闭，理由有三：
//     1) quorumGuard 要求集群注册表 N>=2，单节点直接拒绝升主——"1→N 滚动起
//     集群"与两节点主从拓扑会被误伤（见 quorumGuard 注释）；
//     2) 两节点下多数派为 2/2，任一节点抖动即整体拒写，可用性与收益倒挂；
//     3) 集群轨尚无一致性协议（无 raft 式日志复制与选举），写入为归属节点本地
//     提交 + 异步副本补齐，RPO>0 与"单副本可写窗口"与开关无关。
//
// 生产启用条件：>=3 个独立节点、网络稳定、已按报告 §7 摘流规范运维，
// 部署侧显式 SET PERSIST ha_quorum_enabled='on'（并建议同时 ha_replica_enabled='on'
// 以满足 quorum 下的冗余要求，见 pkg/sql/ha_b1.go b1Enabled）。
const (
	DefaultEpochEnabled  = true
	DefaultQuorumEnabled = false
)

// P0 HA 标准错误。
var (
	// ErrQuorumNotMet 升主仲裁不满足多数派（N/2+1），不允许升主；
	// 节点应保持 follower/只读并持续监控，待多数派恢复后重试。
	ErrQuorumNotMet = errors.New("db: quorum not met, refuse to promote")
	// ErrFenced 陈旧主写入被 fencing 拒绝（本节点已被更高 clusterEpoch
	// 的授权取代；需停止写入、等待同步或由新主接管）。
	ErrFenced = errors.New("db: write fenced by newer cluster epoch")
)

// SetEpochEnabled 开/关 epoch 授权与写入 fencing（ha_epoch_enabled）。
// 默认关闭（零回归）。开启仅影响后续升主/成为 master 的授权与写校验。
func (d *DB) SetEpochEnabled(on bool) {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	d.epochEnabled = on
}

// SetQuorumEnabled 开/关升主多数派仲裁（ha_quorum_enabled）。默认关闭。
func (d *DB) SetQuorumEnabled(on bool) {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	d.quorumEnabled = on
}

// SetAllowPartialRead 开/关跨区不可达读的兼容行为（v1.21.0 NEW-6）：
// false（默认）= 归属节点不可达且重指派后无存活持有者时显式报错；
// true = 退回 v1.21.0 旧行为（仅读本地副本 + stderr WARN，结果可能不完整）。
func (d *DB) SetAllowPartialRead(on bool) {
	if d.SQL != nil {
		d.SQL.SetAllowPartialRead(on)
	}
}

// AllowPartialRead 返回跨区不可达读的兼容开关状态（未装配 SQL 时按默认 false）。
func (d *DB) AllowPartialRead() bool {
	if d.SQL == nil {
		return false
	}
	return d.SQL.AllowPartialRead()
}

// EpochEnabled 返回 epoch 开关状态。
func (d *DB) EpochEnabled() bool {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.epochEnabled
}

// QuorumEnabled 返回 quorum 开关状态。
func (d *DB) QuorumEnabled() bool {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.quorumEnabled
}

// Epoch 返回本节点已知全局最大 epoch（0 = 从未授权/广播）。
func (d *DB) Epoch() uint64 {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.epoch
}

// AcquireEpoch P1 路由重指派取号入口（SQL 层 EpochSource 装配调用）：
// 在 quorum 授权后为一次 region 重指派取新 clusterEpoch（单调递增、
// 持久化防回退；TSO 优先、本地兜底），随路由消息携带供接收端校验。
func (d *DB) AcquireEpoch() uint64 {
	return d.acquireEpoch()
}

// QuorumOK P1 FailoverDownNode 前置多数派仲裁入口（SQL 层 QuorumArbiter
// 装配调用）：封装 quorumGuard；返回 nil 表示多数派可达可重指派，
// 返回 ErrQuorumNotMet 表示 quorum 不足（调用方降级只读，不重指派）。
func (d *DB) QuorumOK() error {
	return d.quorumGuard()
}

// WriteQuorumOK 集群轨写入的多数派授权判定（P3 / D4.5 §6-3）。
// 与 quorumGuard（升主/重指派前置仲裁，要求集群规模 >= 2，单节点直接拒绝）
// 语义不同：写路径在单机或尚未注册任何 peer（n<2）时不存在多数派概念，放行；
// 一旦组网（n>=2）则要求多数派可达——分区少数派侧拒绝写，与分区检测循环
// （PartitionStatus）共用同一判定源，保证"检测到少数派"与"拒绝写"同步。
func (d *DB) WriteQuorumOK() error {
	if !d.quorumEnabled {
		return nil
	}
	if d.Cluster == nil {
		return nil
	}
	if n := len(d.Cluster.ListNodes()); n < 2 {
		return nil
	}
	ps := d.Cluster.PartitionStatus()
	if !ps.MajorityOK {
		return fmt.Errorf("%w: reachable %d/%d, need %d", ErrQuorumNotMet, ps.Reachable, ps.Total, ps.Quorum)
	}
	return nil
}

// MasterEpoch 返回本节点当前 master 授权 epoch（0 = 未授权主）。
func (d *DB) MasterEpoch() uint64 {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.masterEpoch
}

// loadEpochMeta 加载 epoch.meta 作为已知最大 epoch 的单调下限（防回退）。
// 文件缺失 = 首次启动（0）；内容损坏按 0 处理（不阻断启动）。
func (d *DB) loadEpochMeta() {
	if d.epochFilePath == "" {
		return
	}
	b, err := os.ReadFile(d.epochFilePath)
	if err != nil {
		return
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return
	}
	d.epochMu.Lock()
	if v > d.epoch {
		d.epoch = v
	}
	d.epochMu.Unlock()
}

// persistEpochLocked 将已知最大 epoch 落盘（尽力而为；失败仅影响重启防回退）。
// 调用方须持有 epochMu。
func (d *DB) persistEpochLocked(e uint64) {
	if d.epochFilePath == "" {
		return
	}
	if e <= d.epoch {
		return
	}
	d.epoch = e
	if err := os.WriteFile(d.epochFilePath, []byte(strconv.FormatUint(e, 10)+"\n"), 0o644); err != nil {
		// 尽力而为：内存单调不受影响，仅重启后下限缺失
	}
}

// acquireEpoch 获取新 clusterEpoch：优先 TSO 单调发号（权威全局单调），
// 失败或号不足时以本节点已知最大 epoch + 1 兜底（持久化防回退）。
// 成功后更新并持久化本节点已知最大 epoch。
func (d *DB) acquireEpoch() uint64 {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	var e uint64
	if d.TSO != nil {
		if v, err := d.TSO.Get(); err == nil {
			e = v
		}
	}
	if e <= d.epoch {
		e = d.epoch + 1 // TSO 不可用/号不足：本地兜底（注册表 master 兜底精神）
	}
	d.persistEpochLocked(e)
	return e
}

// setMasterEpoch 记录本节点 master 授权 epoch（成为 master 时调用），
// 并确保已知最大 epoch 不小于授权值。
func (d *DB) setMasterEpoch(e uint64) {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	d.masterEpoch = e
	if e > d.epoch {
		d.persistEpochLocked(e)
	}
}

// NoteEpoch 接收集群广播的新 epoch（升主节点授权后广播），更新已知最大
// epoch 并持久化；这是陈旧主被 fencing 的依据来源。
// P2 增强（分区恢复合并-复制轨）：本节点已授权为主（masterEpoch>0）且
// 收到更大 epoch 时判定为陈旧主——自动降级只读、停止复制链路并累计
// 数据冲突标记（epoch 大者胜收敛，陈旧侧停止写入转为从/只读）。
func (d *DB) NoteEpoch(e uint64) {
	if e == 0 {
		return
	}
	d.epochMu.Lock()
	oldMaster := d.masterEpoch
	d.persistEpochLocked(e)
	demote := d.epochEnabled && oldMaster > 0 && e > oldMaster && !d.readOnly
	if demote {
		d.readOnly = true
		d.conflictCount++
	}
	d.epochMu.Unlock()
	if demote {
		log.Printf("db: partition reconcile: demote stale master (masterEpoch=%d < notify %d) -> read-only", oldMaster, e)
		if d.Replicator != nil {
			_ = d.Replicator.Close()
			d.Replicator = nil
		}
		if d.demoteHook != nil {
			d.demoteHook()
		}
	}
}

// ReadOnly 返回本节点是否处于分区恢复合并后的只读降级状态（陈旧主）。
// 开关关闭或从未成为陈旧主时恒 false（零回归）。
func (d *DB) ReadOnly() bool {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.readOnly
}

// ConflictCount 返回数据冲突标记计数：陈旧主恢复合并降级次数 + 写路径被
// fencing 拒绝次数（开关关闭恒 0，零回归）。
func (d *DB) ConflictCount() uint64 {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.conflictCount
}

// SetDemoteHook 注册降级观察回调（分区恢复合并降级陈旧主时触发；
// 测试/上层通知用，nil 忽略）。
func (d *DB) SetDemoteHook(fn func()) {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	d.demoteHook = fn
}

// AllowWrite 写入 fencing 检查（SQL 层经 WriteFence 装配调用）：
//   - epoch 开关关闭 → 放行（零回归）；
//   - 本节点从未授权为 master（masterEpoch=0，如普通单机/未授权主）→ 放行；
//   - 本节点已知 epoch 大于自身授权 epoch → 已被更高 epoch 取代（陈旧主），
//     拒绝写入（ErrFenced）并累计数据冲突标记（陈旧侧写尝试被拒）。
func (d *DB) AllowWrite() error {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	if !d.epochEnabled {
		return nil
	}
	// P9 集群轨归属 fencing（先于复制轨判定）：两条轨道的授权来源不同，但都
	// 要求本节点在权威视图中的归属与其已知纪元一致。三种情形生效：
	// 重启后归属待权威视图确认、本机归属已被权威视图收回、以及两者皆无但
	// 曾获授权（clusterOwnTerm>0）。从未接管且无重启待确认记录的节点恒放行
	// （单机/普通集群节点零回归）。
	if err := d.clusterOwnershipFenceLocked(); err != nil {
		return err
	}
	// 本节点在权威视图中持有集群轨归属时，写入合法性由归属视图仲裁，复制轨的
	// 陈旧主/只读降级判定一律不适用（短路收敛于 copyTrackWriteFenceLocked，
	// 三个入口共用同一口径）。归属收回/待确认仍由上方
	// clusterOwnershipFenceLocked 拒写。
	return d.copyTrackWriteFenceLocked()
}

// AllowWriteStatement 语句级写授权（v1.21.0 NEW-3）。
//
// 写路径入口（execInsert/execUpdate/execDelete）在尚未解析出目标 region 时
// 只能做节点级判定，而被拦对象是否为本机 owner 需要 region 维度才能回答。
// 因此入口只做复制轨判定（陈旧主 / 只读降级），集群轨归属 fence 下沉到
// region 粒度（AllowWriteRegion，由 SQL 层在 groupOps 组装本地写批次时调用）：
//   - 非 owner 节点的转发型写不再被节点级归属 fence 误拦（NEW-3 主症状）；
//   - 本机确实持有的 region 被权威视图收回后，AllowWriteRegion 仍返回
//     ErrFenced（陈旧主 fencing 未被削弱）。
//
// 复制轨判定（陈旧主 / 只读降级）在本节点持有集群轨归属时由
// copyTrackWriteFenceLocked 统一短路：真机滚动重启后 owner 节点常处于
// readOnly=true（历史降级未复位），此前语句级入口无 clusterOwned 短路导致其
// 写入恒报 "demoted stale master is read-only"。
func (d *DB) AllowWriteStatement() error {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	if !d.epochEnabled {
		return nil
	}
	return d.copyTrackWriteFenceLocked()
}

// AllowWriteRegion region 级写授权（v1.21.0 NEW-3）：复制轨判定 + region
// 粒度的集群轨归属判定。rid 为写目标的 region ID。
//
// 语义见 clusterOwnershipFenceRegion：目标 region 归属其它节点时本机不做归属
// 一致性拦截（转发型写），目标 region 归属本机时保持 P9 契约（重启待确认
// ErrOwnershipPending / 权威收回 ErrFenced / 授予放行）。
//
// 复制轨判定同样收敛于 copyTrackWriteFenceLocked：本节点持有集群轨归属时
// 只读降级与陈旧主判定一律不适用（口径与 AllowWrite / AllowWriteStatement 一致）。
func (d *DB) AllowWriteRegion(rid uint64) error {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	if !d.epochEnabled {
		return nil
	}
	if err := d.clusterOwnershipFenceRegion(rid); err != nil {
		return err
	}
	return d.copyTrackWriteFenceLocked()
}

// copyTrackWriteFenceLocked 复制轨写 fencing（调用方须持有 epochMu）：
// 只读降级拒写 + 陈旧主（d.epoch > masterEpoch）拒写；masterEpoch==0 放行。
//
// v1.21.0 NEW-3 回归修复：本节点在权威视图中持有集群轨归属（clusterOwned）时，
// 复制轨的两类判定（只读降级 / epoch>masterEpoch）一律不适用，直接放行。两条
// 轨道授权来源不同，集群轨授权不写 masterEpoch（见 TestP9ClusterTermGrantAndRevoke
// 契约），而 owner 节点 session 持续取 TSO 单调号推进 d.epoch；若该 owner 曾被
// 复制轨广播降级（readOnly=true），真机滚动重启后除最后重启节点外其余节点均被
// "demoted stale master is read-only" 永久挡住（语句级入口 AllowWriteStatement
// 只走复制轨判定，故短路必须收敛在本函数内，三个入口共用同一口径）。
// 归属收回 / 重启待确认仍由 clusterOwnershipFenceLocked 与
// clusterOwnershipFenceRegion 拒写，fencing 未被削弱。
func (d *DB) copyTrackWriteFenceLocked() error {
	if d.clusterOwned {
		return nil
	}
	// v2.0.2 回归修复：权威视图已确认本机不持有任何 region（纯转发节点，如真机
	// node-c）。此类节点的写全部经 2PC 转发给 region owner，本机不落盘，复制轨
	// 的"只读降级 / 陈旧主"判定对本机无意义——历史降级（readOnly=true）会把它
	// 永久挡在 "demoted stale master is read-only"，即使目标 region 归属其它
	// 节点、本机只是转发。
	//
	// 豁免成立须同时满足"集群轨曾授予归属后被收回"（clusterOwnTerm>0 且
	// !clusterOwned，即 P9 的陈旧主形态）。仅凭"视图显示本机无 region"不够：
	// 复制轨脑裂演练里的陈旧主（masterMepoch>0、从未参与集群轨授权）同样会收到
	// selfOwns=false 的权威视图，若一并放行，其本地写入会与多数派新主分叉。
	// fencing 未被削弱：本机落盘路径仍由 region 粒度归属 fence
	// （clusterOwnershipFenceRegion）裁决，陈旧主写自己的 region 照旧 ErrFenced；
	// 重启待确认（clusterPend）由 P9 契约在 clusterOwnershipFenceLocked 拒写。
	if d.clusterNonOwner && d.clusterOwnTerm > 0 && !d.clusterOwned {
		return nil
	}
	// 分区恢复合并降级（NoteEpoch 识别到复制轨更高授权）：仅在无集群轨归属时
	// 生效，陈旧复制主不得写入。
	if d.readOnly {
		d.conflictCount++
		return fmt.Errorf("%w: demoted stale master is read-only", ErrFenced)
	}
	if d.masterEpoch == 0 {
		return nil
	}
	if d.epoch > d.masterEpoch {
		d.conflictCount++ // 数据冲突标记：陈旧主写尝试被 fencing 拒绝
		return fmt.Errorf("%w: local epoch %d > master epoch %d", ErrFenced, d.epoch, d.masterEpoch)
	}
	return nil
}

// broadcastEpoch 将新 epoch 广播到集群全部已注册远端（尽力而为，
// 失败不阻断升主；接收端 NoteEpoch 更新 fencing 依据）。
func (d *DB) broadcastEpoch(e uint64) {
	if d.Cluster == nil {
		return
	}
	_ = d.Cluster.BroadcastEpoch(e)
}

// quorumGuard 升主/集群轨写多数派仲裁（ha_quorum_enabled 开启时）：统计本节点与
// 全部已注册远端中可达节点数，要求 >= N/2+1（N=注册表节点总数）；不足时返回
// ErrQuorumNotMet，调用方不得升主、不得接受集群轨写入（保持只读并重试）。
// 复制链路已确认旧主不可达（follower offline 才触发升主），此处再以
// 多数派确认本节点未孤立：分区内少于多数派时禁止升主，防多 follower 双主。
// 开关关闭时直接放行（M6 旧行为，零回归）。
func (d *DB) quorumGuard() error {
	if !d.quorumEnabled {
		return nil
	}
	if d.Cluster == nil {
		return ErrQuorumNotMet
	}
	n := len(d.Cluster.ListNodes())
	if n < 2 {
		return fmt.Errorf("%w: cluster size %d, need >= 2", ErrQuorumNotMet, n)
	}
	// 多数派判定统一走 cluster.Manager.PartitionStatus（与分区检测/恢复回调
	// 同一判定源）：生产环境等价于真实 PING/PONG 探活；演练与测试可通过
	// SetProber 注入分区视图，使"写路径授权"与"分区恢复检测"始终一致。
	ps := d.Cluster.PartitionStatus()
	if !ps.MajorityOK {
		return fmt.Errorf("%w: reachable %d/%d, need %d", ErrQuorumNotMet, ps.Reachable, ps.Total, ps.Quorum)
	}
	return nil
}
