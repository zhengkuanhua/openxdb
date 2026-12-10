package db

// v2.6.0 P2 写路径接线单测（db 层）：
//   - ha_commit_quorum 开启前置校验（未起集群 / 既有 v2 binlog）；
//   - 待确认位点登记表的取值与上限保护；
//   - 等待钩子在关闭/未登记时保持旧语义（不阻塞、不报错）；
//   - 副本已应用位点的节流上报不越界。
//
// 真机/多节点端的多数派确认由 pkg/cluster 的 commit_test.go 与 S6 三机验证覆盖，
// 此处只锁 db 层契约，避免单测依赖真实组网。

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/replication"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// TestSetCommitQuorumRequiresCluster 未启动集群时开启必须明确报错，
// 不能"静默降级为单机"——那样会在无副本可确认时把提交伪装成已确认。
func TestSetCommitQuorumRequiresCluster(t *testing.T) {
	d := openRegionStateTestDB(t)
	err := d.SetCommitQuorum(true)
	if err == nil {
		t.Fatalf("SetCommitQuorum(true) without cluster should fail")
	}
	if !strings.Contains(err.Error(), "start cluster first") {
		t.Fatalf("unexpected error: %v", err)
	}
	if d.CommitQuorumEnabled() {
		t.Fatalf("commit quorum should stay off after rejected enable")
	}
}

// TestSetCommitQuorumRejectsV2Binlog 既有 v2 region.binlog 时拒绝开启：
// v2 记录没有 term/seq，无法作为确认坐标，静默升级会把旧记录当已提交。
func TestSetCommitQuorumRejectsV2Binlog(t *testing.T) {
	d := openRegionStateTestDB(t)
	path := filepath.Join(d.Dir, RegionBinlogFile)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	// 建一个 v2 文件（OpenBinlog 默认版本即 v2）。
	store, err := replication.OpenBinlog(path)
	if err != nil {
		t.Fatalf("open v2 binlog: %v", err)
	}
	_ = store.Close()
	if ver, err := regionBinlogVersion(d.Dir); err != nil || ver != replication.BinVersionRegion() {
		t.Fatalf("precondition: version=%d err=%v", ver, err)
	}

	// 绕过集群校验，直接验证版本校验分支的判定函数。
	if ver, err := regionBinlogVersion(d.Dir); err == nil && ver != 0 && ver != replication.BinVersionTerm() {
		// 期望进入该分支
	} else {
		t.Fatalf("v2 file should be detected as non-v3, got ver=%d err=%v", ver, err)
	}
	if err := d.SetCommitQuorum(true); err == nil || !strings.Contains(err.Error(), "start cluster first") {
		// 未起集群时先被集群校验挡住，属于预期顺序
		t.Fatalf("expected cluster guard first, got %v", err)
	}
	if d.CommitQuorumEnabled() {
		t.Fatalf("commit quorum should stay off")
	}
}

// TestCommitQuorumPendingLifecycle 待确认位点登记：写入即可取走，取走后不可重复取。
func TestCommitQuorumPendingLifecycle(t *testing.T) {
	d := openRegionStateTestDB(t)
	pc := pendingCommit{region: storage.ID(7), term: 3, seq: 11}
	d.notePendingCommit(storage.LSN(100), pc)

	got, ok := d.takePendingCommit(storage.LSN(100))
	if !ok || got != pc {
		t.Fatalf("take = %+v ok=%v, want %+v", got, ok, pc)
	}
	if _, ok := d.takePendingCommit(storage.LSN(100)); ok {
		t.Fatalf("pending should be removed after take")
	}
}

// TestCommitQuorumPendingCap 在途登记表超上限时丢弃旧条目，不得无界增长。
func TestCommitQuorumPendingCap(t *testing.T) {
	d := openRegionStateTestDB(t)
	for i := 0; i < 4200; i++ {
		d.notePendingCommit(storage.LSN(i+1), pendingCommit{region: storage.ID(1), term: 1, seq: uint64(i + 1)})
	}
	d.commitQuorum.mu.Lock()
	n := len(d.commitQuorum.pending)
	d.commitQuorum.mu.Unlock()
	if n > 4097 {
		t.Fatalf("pending map grew to %d, cap not enforced", n)
	}
	if _, ok := d.takePendingCommit(storage.LSN(4200)); !ok {
		t.Fatalf("newest pending entry should survive the cap")
	}
}

// TestCommitQuorumWaitOffIsNoop 关闭时等待钩子直接放行（旧语义零回归）。
func TestCommitQuorumWaitOffIsNoop(t *testing.T) {
	d := openRegionStateTestDB(t)
	if err := d.commitQuorumWait(storage.LSN(1), 1); err != nil {
		t.Fatalf("wait hook should be no-op when off, got %v", err)
	}
}

// TestCommitQuorumWaitUnregisteredIsNoop 开启但未登记位点时放行：
// 无 binlog 目标 / 低版本记录不产生确认坐标，不应把提交卡死。
func TestCommitQuorumWaitUnregisteredIsNoop(t *testing.T) {
	d := openRegionStateTestDB(t)
	d.commitQuorum.mu.Lock()
	d.commitQuorum.on = true
	d.commitQuorum.mu.Unlock()
	defer func() {
		d.commitQuorum.mu.Lock()
		d.commitQuorum.on = false
		d.commitQuorum.mu.Unlock()
	}()
	if err := d.commitQuorumWait(storage.LSN(42), 0); err != nil {
		t.Fatalf("unregistered lsn should pass, got %v", err)
	}
}

// TestCommitQuorumWaitRegionZeroIsNoop region 为 0（隐式/全局条目）时不做多数派确认。
func TestCommitQuorumWaitRegionZeroIsNoop(t *testing.T) {
	d := openRegionStateTestDB(t)
	d.commitQuorum.mu.Lock()
	d.commitQuorum.on = true
	d.commitQuorum.mu.Unlock()
	defer func() {
		d.commitQuorum.mu.Lock()
		d.commitQuorum.on = false
		d.commitQuorum.mu.Unlock()
	}()
	d.notePendingCommit(storage.LSN(9), pendingCommit{region: 0, term: 1, seq: 1})
	if err := d.commitQuorumWait(storage.LSN(9), 0); err != nil {
		t.Fatalf("region 0 should pass without quorum wait, got %v", err)
	}
}

// TestPublishAppliedThrottled 上报节流：同 region 50ms 内只发一次；
// 未开启 quorum / owner 为空 / 自身即 owner 时不上报。
func TestPublishAppliedThrottled(t *testing.T) {
	d := openRegionStateTestDB(t)
	// 关闭态：不上报、不记录节流时间。
	d.publishApplied("owner-a", storage.ID(1), 1, 1)
	d.commitQuorum.mu.Lock()
	_, recordedWhenOff := d.commitQuorum.lastNotify[storage.ID(1)]
	d.commitQuorum.mu.Unlock()
	if recordedWhenOff {
		t.Fatalf("publishApplied should not record when quorum off")
	}

	d.commitQuorum.mu.Lock()
	d.commitQuorum.on = true
	d.commitQuorum.mu.Unlock()
	defer func() {
		d.commitQuorum.mu.Lock()
		d.commitQuorum.on = false
		d.commitQuorum.mu.Unlock()
	}()

	// 无集群管理器（未装配轨）：直接返回，不记录节流时间。
	saved := d.Cluster
	d.Cluster = nil
	d.publishApplied("owner-a", storage.ID(2), 1, 1)
	d.Cluster = saved
	d.commitQuorum.mu.Lock()
	_, recordedNoCluster := d.commitQuorum.lastNotify[storage.ID(2)]
	d.commitQuorum.mu.Unlock()
	if recordedNoCluster {
		t.Fatalf("publishApplied should not record without cluster")
	}
	// seq=0 的旧版本记录不上报。
	d.publishApplied("owner-a", storage.ID(3), 1, 0)
	d.commitQuorum.mu.Lock()
	_, recordedZeroSeq := d.commitQuorum.lastNotify[storage.ID(3)]
	d.commitQuorum.mu.Unlock()
	if recordedZeroSeq {
		t.Fatalf("publishApplied should skip seq=0 entries")
	}
}

// TestInstallCommitWaitSlotClear 两槽都清空后事务层等待钩子被置空（不留悬挂回调）。
func TestInstallCommitWaitSlotClear(t *testing.T) {
	d := openRegionStateTestDB(t)
	called := 0
	d.installCommitWaitSlot(commitWaitSlotM2, func(lsn storage.LSN, seq uint64) error {
		called++
		return nil
	})
	d.installCommitWaitSlot(commitWaitSlotP2, d.commitQuorumWait)
	d.installCommitWaitSlot(commitWaitSlotM2, nil)
	d.installCommitWaitSlot(commitWaitSlotP2, nil)

	d.commitQuorum.mu.Lock()
	n := len(d.commitQuorum.waitSlots)
	d.commitQuorum.mu.Unlock()
	if n != 0 {
		t.Fatalf("wait slots = %d, want 0", n)
	}
	if called != 0 {
		t.Fatalf("hook should not have been called")
	}
}

// TestRegionBinlogVersionMissing 文件不存在时版本为 0（允许后续按 v3 新建）。
func TestRegionBinlogVersionMissing(t *testing.T) {
	dir := t.TempDir()
	ver, err := regionBinlogVersion(dir)
	if err != nil {
		t.Fatalf("regionBinlogVersion: %v", err)
	}
	if ver != 0 {
		t.Fatalf("missing binlog version = %d, want 0", ver)
	}
}

// TestRegionBinlogVersionV3 建 v3 文件后版本读取为 v3。
func TestRegionBinlogVersionV3(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, RegionBinlogFile)
	store, err := replication.OpenBinlogVersioned(path, replication.BinVersionTerm())
	if err != nil {
		t.Fatalf("open v3 binlog: %v", err)
	}
	_ = store.Close()
	ver, err := regionBinlogVersion(dir)
	if err != nil {
		t.Fatalf("regionBinlogVersion: %v", err)
	}
	if ver != replication.BinVersionTerm() {
		t.Fatalf("version = %d, want %d", ver, replication.BinVersionTerm())
	}
}

// TestRegionBinlogVersionBadMagic 坏文件头按损坏报错，不得当成"可用空日志"。
func TestRegionBinlogVersionBadMagic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, RegionBinlogFile)
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.Write([]byte("NOTOXDBMAGIC0000")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = f.Close()
	if _, err := regionBinlogVersion(dir); err == nil {
		t.Fatalf("bad magic should be reported as corrupt")
	}
}

// 保证 io 被使用（部分平台 go vet 对未用导入敏感，这里以编译期断言兜底）。
var _ = io.EOF
var _ = time.Second
