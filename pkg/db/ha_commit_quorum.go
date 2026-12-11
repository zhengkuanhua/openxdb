package db

// v2.6.0 P2：多数派提交确认（ha_commit_quorum）在 db 层的接线。
//
// 设计要点（对应 docs/PLAN_20261210_v2.6.0_P2_真接线方案.md §4）：
//   - 只有 owner 写路径受益：本地 apply 成功后再向副本收齐多数派确认；
//   - 提交串行锁内（commitHook）只做 binlog 追加 + 登记待确认位点，绝不等网络；
//   - 等待放在锁外（commitWaitHook），与 T33 半同步共用同一个组合钩子，
//     两者并存时按"先 M2、后 P2"顺序串行，任一失败即向上返回；
//   - 确认通过后推进 region.commit 水位；超时返回 ErrCommitQuorumTimeout，
//     与 T33 ModeSync 同构（一致性优先，不静默降级）；
//   - follower 侧 apply 推进后主动上报已应用位点（帧 56），owner 收不到时
//     再用帧 57 定向探测，两条通道互补，避免单条丢失就卡满超时预算。
//
// 关闭（默认 off）时：不创建 region.commit、不改 binlog 版本、不装等待钩子，
// 既有路径逐字不变（零回归）。

import (
	"context"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"sync"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/replication"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// 等待钩子槽位：M2（T33 同步/半同步 ACK）与 P2（多数派提交确认）各自占一槽，
// 通过组合钩子同时生效，避免互相覆盖。
const (
	commitWaitSlotM2 = "m2"
	commitWaitSlotP2 = "p2"
)

// regionAppliedNotifyInterval follower 对同一 region 的上报最小间隔。
// 写热路径上 applier 每 200ms 一轮，50ms 阈值足以让"同一轮多条记录"合并成一次上报。
const regionAppliedNotifyInterval = 50 * time.Millisecond

// ErrCommitQuorumDisabled ha_commit_quorum 未开启时调用相关接口。
var ErrCommitQuorumDisabled = errors.New("db: ha_commit_quorum is off")

// pendingCommit 一条已追加 binlog、等待副本确认的提交位点。
type pendingCommit struct {
	region storage.ID
	term   uint64
	seq    uint64
}

// commitQuorumState 提交确认的运行期状态（零值可用，关闭时不分配任何资源）。
type commitQuorumState struct {
	mu sync.Mutex
	on bool
	// waitSlots 组合等待钩子的槽位实现（M2 / P2）。
	waitSlots map[string]func(lsn storage.LSN, seq uint64) error
	// pending commitHook 登记的待确认位点，按 LSN 索引（commitWaitHook 取走即删）。
	pending map[storage.LSN]pendingCommit
	// lastNotify follower 对每个 region 的最后一次上报时间（节流用）。
	lastNotify map[storage.ID]time.Time
	// warnLast "多数派确认被跳过"诊断日志的节流表（region -> 上次打印时间）。
	warnLast map[storage.ID]time.Time
}

// SetCommitQuorum 打开/关闭多数派提交确认（ha_commit_quorum）。
//
// 打开时要求：已启动集群（否则无法组建多数派）且 region binlog 为 v3
// （否则记录不带 term/seq，无从校验确认）。已存在 v1/v2 binlog 时返回
// 明确错误，提示重建——不做静默升级，避免把无位点的旧记录当成已提交。
func (d *DB) SetCommitQuorum(on bool) error {
	if !on {
		d.commitQuorum.mu.Lock()
		d.commitQuorum.on = false
		d.commitQuorum.pending = nil
		d.commitQuorum.mu.Unlock()
		d.installCommitWaitSlot(commitWaitSlotP2, nil)
		return nil
	}
	if d.Cluster == nil || d.ClusterSrv == nil {
		return errors.New("db: ha_commit_quorum requires cluster HA configuration (start cluster first)")
	}
	if ver, err := regionBinlogVersion(d.Dir); err == nil && ver != 0 && ver != replication.BinVersionTerm() {
		return fmt.Errorf("db: ha_commit_quorum requires binlog v%d, existing %s is v%d; rebuild the region log first",
			replication.BinVersionTerm(), RegionBinlogFile, ver)
	}
	// 同类校验覆盖 M2 主端 binlog：提交记录优先落 M2 主端（Replicator），
	// 若该文件仍是 v2，Append 不分配 per-region Seq，记录没有 (term, seq)
	// 坐标，多数派确认会再次被静默跳过。这里同样"明确拒绝优于静默降级"，
	// 提示重建后再开，避免把开关开成装饰品。
	if r := d.GetReplicator(); r != nil {
		if ver := r.BinlogVersion(); ver != 0 && ver != replication.BinVersionTerm() {
			return fmt.Errorf("db: ha_commit_quorum requires binlog v%d, existing master binlog %s is v%d; rebuild the master binlog first",
				replication.BinVersionTerm(), r.BinlogPath(), ver)
		}
	}
	// 未提交尾截断必须在"按 v3 打开 region.binlog"之前完成：截断后若沿用
	// 旧写句柄，其文件偏移仍停在被丢弃的尾部之后，续写会把文件写出空洞。
	// 因此运行期切换时先关掉当前 region 日志句柄，截断后按 v3 重开。
	d.regionSyncMu.Lock()
	cur := d.regionSyncLog
	d.regionSyncLog = nil
	d.regionSyncMu.Unlock()
	if cur != nil {
		_ = cur.Close()
	}

	// 先置开关再建日志：ensureRegionLog 依据本开关选择 v3 文件版本，
	// 顺序颠倒会建出 v2 文件、把带 term/seq 的小尾巴直接写丢。
	d.commitQuorum.mu.Lock()
	d.commitQuorum.on = true
	if d.commitQuorum.pending == nil {
		d.commitQuorum.pending = make(map[storage.LSN]pendingCommit)
	}
	if d.commitQuorum.lastNotify == nil {
		d.commitQuorum.lastNotify = make(map[storage.ID]time.Time)
	}
	d.commitQuorum.mu.Unlock()

	if _, err := d.recoverRegionBinlog(); err != nil {
		d.markCommitQuorumOff()
		return err
	}
	// 无条件建日志：开启 quorum 即意味着"提交必须落 term/seq 记录并可确认"，
	// 没有 region 日志时也要建 v3 文件，否则确认链会被静默跳过。
	if err := d.ensureRegionLog(); err != nil {
		d.markCommitQuorumOff()
		return fmt.Errorf("db: open region binlog: %w", err)
	}
	// 装配 owner 侧探测应答源 + follower 侧上报。
	d.installCommitQuorumWire()
	d.installCommitWaitSlot(commitWaitSlotP2, d.commitQuorumWait)
	return nil
}

// markCommitQuorumOff 启用中途失败的复位：开关回 off、清空 pending，
// 保证失败的 SET 不会留下"看着开着、实际没确认"的中间态。
func (d *DB) markCommitQuorumOff() {
	d.commitQuorum.mu.Lock()
	d.commitQuorum.on = false
	d.commitQuorum.pending = nil
	d.commitQuorum.mu.Unlock()
	d.installCommitWaitSlot(commitWaitSlotP2, nil)
}

// CommitQuorumEnabled 报告多数派提交确认是否开启。
func (d *DB) CommitQuorumEnabled() bool {
	d.commitQuorum.mu.Lock()
	defer d.commitQuorum.mu.Unlock()
	return d.commitQuorum.on
}

// installCommitQuorumWire 把 P2 的两端装配到 cluster 侧：
//   - Server.SetCommitTracker：接收 follower 上报（帧 56）；
//   - Server.SetAppliedMarkFunc：应答 owner 探测（帧 57/58）——本机已应用位点。
func (d *DB) installCommitQuorumWire() {
	if d.ClusterSrv == nil {
		return
	}
	if d.ClusterSrv.CommitTracker() == nil {
		d.ClusterSrv.SetCommitTracker(cluster.NewCommitTracker())
	}
	d.ClusterSrv.SetAppliedMarkFunc(d.RegionAppliedMark)
}

// installCommitWaitSlot 覆盖某个槽位的等待钩子（传 nil 清空该槽），
// 并把组合后的钩子装回事务层。任一槽返回错误即向上返回，不吞错。
func (d *DB) installCommitWaitSlot(slot string, fn func(lsn storage.LSN, seq uint64) error) {
	d.commitQuorum.mu.Lock()
	if d.commitQuorum.waitSlots == nil {
		d.commitQuorum.waitSlots = make(map[string]func(lsn storage.LSN, seq uint64) error)
	}
	if fn == nil {
		delete(d.commitQuorum.waitSlots, slot)
	} else {
		d.commitQuorum.waitSlots[slot] = fn
	}
	m2 := d.commitQuorum.waitSlots[commitWaitSlotM2]
	p2 := d.commitQuorum.waitSlots[commitWaitSlotP2]
	d.commitQuorum.mu.Unlock()

	if m2 == nil && p2 == nil {
		d.Txn.SetCommitWaitHook(nil)
		return
	}
	d.Txn.SetCommitWaitHook(func(lsn storage.LSN, seq uint64) error {
		// 顺序固定：先 M2（既有 ACK 语义不变），再 P2（多数派确认）。
		if m2 != nil {
			if err := m2(lsn, seq); err != nil {
				return err
			}
		}
		if p2 != nil {
			return p2(lsn, seq)
		}
		return nil
	})
}

// notePendingCommit 登记待确认位点（commitHook 锁内调用，只做内存记账）。
func (d *DB) notePendingCommit(lsn storage.LSN, pc pendingCommit) {
	d.commitQuorum.mu.Lock()
	if d.commitQuorum.pending == nil {
		d.commitQuorum.pending = make(map[storage.LSN]pendingCommit)
	}
	// 上限保护：正常路径下端到端只有极少量在途提交，超限说明等待钩子异常缺席，
	// 丢弃最旧的一条，避免无界增长。
	if len(d.commitQuorum.pending) > 4096 {
		for k := range d.commitQuorum.pending {
			delete(d.commitQuorum.pending, k)
			break
		}
	}
	d.commitQuorum.pending[lsn] = pc
	d.commitQuorum.mu.Unlock()
}

// takePendingCommit 取出并删除待确认位点。
func (d *DB) takePendingCommit(lsn storage.LSN) (pendingCommit, bool) {
	d.commitQuorum.mu.Lock()
	defer d.commitQuorum.mu.Unlock()
	pc, ok := d.commitQuorum.pending[lsn]
	if ok {
		delete(d.commitQuorum.pending, lsn)
	}
	return pc, ok
}

// commitQuorumWait P2 等待钩子（锁外调用）：等 (term, seq) 达到多数派确认后
// 推进 region.commit 水位。
func (d *DB) commitQuorumWait(lsn storage.LSN, _ uint64) error {
	if !d.CommitQuorumEnabled() {
		return nil
	}
	pc, ok := d.takePendingCommit(lsn)
	if !ok {
		// 未登记（无 binlog 目标 / 低版本 binlog）视为无需确认，保持旧语义。
		// P2 关键可观测点：登记缺失意味着本次提交根本没拿到 (term, seq) 坐标，
		// 过去这里完全静默，开关看着是 on、实际一条都没确认。
		d.warnQuorumSkip(0, "no pending commit (binlog record carried no term/seq)")
		return nil
	}
	if pc.region == 0 {
		d.warnQuorumSkip(0, "region unresolved for batch (mixed tables or metadata keys)")
		return nil
	}
	if err := d.WaitCommitQuorum(context.Background(), pc.region, pc.term, pc.seq); err != nil {
		return err
	}
	return d.AdvanceRegionCommit(pc.region, pc.term, pc.seq)
}

// warnQuorumSkip 记录一次"多数派确认被跳过"的诊断日志（同 region 1 秒内至多一条）。
// 存在意义：P2 的静默降级有两个入口（记录无坐标、批次归不到 region），
// 二者都会让写入照常成功却不推进提交水位，没有日志就无法与"已确认"区分。
func (d *DB) warnQuorumSkip(region storage.ID, reason string) {
	now := time.Now()
	d.commitQuorum.mu.Lock()
	if d.commitQuorum.warnLast == nil {
		d.commitQuorum.warnLast = make(map[storage.ID]time.Time)
	}
	if last, ok := d.commitQuorum.warnLast[region]; ok && now.Sub(last) < time.Second {
		d.commitQuorum.mu.Unlock()
		return
	}
	d.commitQuorum.warnLast[region] = now
	d.commitQuorum.mu.Unlock()
	log.Printf("db: commit quorum skipped region=%d reason=%s", region, reason)
}

// WaitCommitQuorum 等待某 region 的 (term, seq) 达到多数派确认。
// 节点集合取集群注册表（含自身），DOWN 节点不参与也不计入存活数。
func (d *DB) WaitCommitQuorum(ctx context.Context, region storage.ID, term, seq uint64) error {
	if d.Cluster == nil || d.ClusterSrv == nil {
		return errors.New("db: WaitCommitQuorum requires cluster HA configuration")
	}
	tr := d.ClusterSrv.CommitTracker()
	if tr == nil {
		return cluster.ErrCommitNotSupported
	}
	self := d.Cluster.SelfNode().ID
	nodes := make([]string, 0, 8)
	for _, n := range d.Cluster.ListNodes() {
		nodes = append(nodes, n.ID)
	}
	o := cluster.QuorumWait{
		Total:  len(nodes),
		Nodes:  nodes,
		Self:   self,
		IsDown: d.Cluster.IsDown,
		Probe: func(node string) (cluster.AppliedMark, bool) {
			resp, err := d.Cluster.SendAppliedProbe(node, cluster.NodeAppliedProbeReq{Region: region})
			if err != nil || !resp.Found {
				return cluster.AppliedMark{}, false
			}
			return cluster.AppliedMark{Term: resp.Term, Seq: resp.Seq}, true
		},
		PollInterval: cluster.DefaultQuorumPollInterval,
		Timeout:      cluster.DefaultCommitQuorumTimeout,
	}
	_, err := tr.WaitCommit(ctx, region, term, seq, o)
	return err
}

// RegionAppliedMark 本机对某 region 的已应用位点（水位缺失时 found=false）。
// 作为 cluster.Server 的帧 57 应答源装配。
func (d *DB) RegionAppliedMark(region storage.ID) (cluster.AppliedMark, bool) {
	m, ok, err := d.RegionCommitMark(region)
	if err != nil || !ok {
		return cluster.AppliedMark{}, false
	}
	return cluster.AppliedMark{Term: m.Term, Seq: m.Seq}, true
}

// publishApplied 副本 apply 推进后向 owner 上报已应用位点（帧 56，单向）。
// 同一 region 50ms 内至多一次；发送失败静默（owner 侧仍可用帧 57 探测补齐）。
func (d *DB) publishApplied(owner string, region storage.ID, term, seq uint64) {
	if !d.CommitQuorumEnabled() || owner == "" || region == 0 || seq == 0 {
		return
	}
	if d.Cluster == nil {
		return
	}
	self := d.Cluster.SelfNode().ID
	if self == "" || self == owner {
		return
	}
	d.commitQuorum.mu.Lock()
	if d.commitQuorum.lastNotify == nil {
		d.commitQuorum.lastNotify = make(map[storage.ID]time.Time)
	}
	if last, ok := d.commitQuorum.lastNotify[region]; ok && time.Since(last) < regionAppliedNotifyInterval {
		d.commitQuorum.mu.Unlock()
		return
	}
	d.commitQuorum.lastNotify[region] = time.Now()
	d.commitQuorum.mu.Unlock()

	_ = d.Cluster.SendAppliedNotify(owner, cluster.NodeAppliedNotify{
		Node: self, Region: region, Term: term, Seq: seq,
	})
}

// regionBinlogVersion 读取 region binlog 的文件头版本（0 = 文件不存在/空）。
func regionBinlogVersion(dir string) (uint16, error) {
	return replication.BinlogFileVersion(filepath.Join(dir, RegionBinlogFile))
}
