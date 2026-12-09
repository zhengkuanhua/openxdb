package db

// v2.0.6 回归：纯转发节点写"自己新建表"的隐式整表 region。
//
// 缺陷现场（真机 192.168.100.201，v1.14 套件三轮复测）：该节点被自动平衡迁空
// 全部本地显式 region，成为纯转发节点（集群轨归属被权威视图收回：
// clusterOwnTerm>0 且 clusterOwned=false）。此后运行期 CREATE TABLE 产生的隐式
// 整表 region（rid = tableID|1<<63）按确定性规则归该节点，权威视图也已下发隐式
// 归属，但写路径仍返回
//
//	write to region 9223372036854775865 rejected: db: target region missing from
//	local route view: region ... unknown on this forward-only node
//
// 根因：SQL 侧 RegionOwnershipForWrite 对本机持有的隐式 region 仍报 known=false
// （v2.0.4 补齐隐式下发后未同步），db 层 clusterOwnershipFenceRegion 只剩两条路
// ——"不可判定 + 纯转发"报 ErrRegionViewMissing，或"归属已收回"报 ErrFenced；
// 两条都不允许本机写自己的 region。
//
// 修复后契约：region 归属确认属本机时，只保留重启待确认（clusterPend）拦截，
// 其余交给复制轨判定；节点级 clusterOwned=false（不再持有显式分片）不再否决
// "本机是隐式整表 region 的 owner"。

import (
	"errors"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

const v206GrantTerm uint64 = 11_697_450_438_205_898_752 // 真机 201 量级的归属纪元

// v206ForwardOnlyDB 构造纯转发节点：曾获集群轨归属、随后被权威视图收回。
func v206ForwardOnlyDB(t *testing.T) *DB {
	t.Helper()
	d := openTestDB(t)
	d.SetEpochEnabled(true)
	d.NoteOwnershipView(v206GrantTerm, true, true)  // 曾授予归属
	d.NoteOwnershipView(v206GrantTerm, false, true) // 权威视图收回（迁空本地 region）
	if !d.forwardOnlyLocked() {
		t.Fatalf("test precondition failed: node is not forward-only")
	}
	return d
}

// v206SelfImplicit 装配判定器：本机是 tableID 对应隐式整表 region 的 owner。
func v206SelfImplicit(d *DB, tableID uint64) uint64 {
	rid := uint64(sharding.ImplicitRegionID(storage.ID(tableID)))
	d.SetLocalRegionOwner(func(target uint64) (bool, bool) {
		if target == rid {
			return true, true // 归属确认属本机
		}
		return false, false
	})
	return rid
}

// TestV206ForwardOnlyWritesOwnImplicitRegion 纯转发节点写自己新建表的隐式 region
// 必须放行（缺陷主症状）。
func TestV206ForwardOnlyWritesOwnImplicitRegion(t *testing.T) {
	d := v206ForwardOnlyDB(t)
	rid := v206SelfImplicit(d, 57)

	if err := d.AllowWriteStatement(); err != nil {
		t.Fatalf("forward-only statement write = %v, want nil", err)
	}
	if err := d.AllowWriteRegion(rid); err != nil {
		t.Fatalf("forward-only write to own implicit region = %v, want nil", err)
	}
	if d.ConflictCount() != 0 {
		t.Fatalf("conflict count = %d, want 0 (no false fencing)", d.ConflictCount())
	}
}

// TestV206ForwardOnlyImplicitOwnerPendingStillFenced 重启待确认窗口内即使归属
// 属本机也必须拒写（P9 契约零回归）。
func TestV206ForwardOnlyImplicitOwnerPendingStillFenced(t *testing.T) {
	d := openTestDB(t)
	d.SetEpochEnabled(true)
	// 直接置位待确认窗口：模拟重启装载后尚未收到权威视图。
	d.epochMu.Lock()
	d.clusterOwnTerm = v206GrantTerm
	d.clusterTerm = v206GrantTerm
	d.clusterPend = true
	d.epochMu.Unlock()

	rid := v206SelfImplicit(d, 58)
	if err := d.AllowWriteRegion(rid); !errors.Is(err, ErrOwnershipPending) {
		t.Fatalf("write during pending window = %v, want ErrOwnershipPending", err)
	}
}

// TestV206RevokedExplicitRegionStillFenced 显式 region 被收回后仍拒写：
// 修复未削弱陈旧主 fencing。
func TestV206RevokedExplicitRegionStillFenced(t *testing.T) {
	d := v206ForwardOnlyDB(t)
	const rid uint64 = 4001
	// 判定器口径：显式 region 归属已不可判定（视图无该条目）。
	d.SetLocalRegionOwner(func(target uint64) (bool, bool) { return false, false })

	err := d.AllowWriteRegion(rid)
	if !errors.Is(err, ErrRegionViewMissing) {
		t.Fatalf("unknown explicit region on forward-only node = %v, want ErrRegionViewMissing", err)
	}
}

// TestV206ForwardOnlyOtherOwnerForwards 目标隐式 region 归属其它节点时放行，
// 由 SQL 层转发（既有契约）。
func TestV206ForwardOnlyOtherOwnerForwards(t *testing.T) {
	d := v206ForwardOnlyDB(t)
	const rid uint64 = 9223372036854775865
	d.SetLocalRegionOwner(func(target uint64) (bool, bool) {
		if target == rid {
			return false, true // 归属确认，但对端
		}
		return false, false
	})
	if err := d.AllowWriteRegion(rid); err != nil {
		t.Fatalf("forwarding write to peer-owned region = %v, want nil", err)
	}
}

// TestV206StaleOwnerNodeLevelFenceUnchanged 节点级写入口（AllowWrite）在归属
// 收回后仍拒写：隐式归属只在 region 粒度生效，不改节点级语义（脑裂契约）。
func TestV206StaleOwnerNodeLevelFenceUnchanged(t *testing.T) {
	d := v206ForwardOnlyDB(t)
	_ = v206SelfImplicit(d, 59) // 即便本机持有隐式 region 归属
	if err := d.AllowWrite(); !errors.Is(err, ErrFenced) {
		t.Fatalf("node-level AllowWrite after revoke = %v, want ErrFenced", err)
	}
	if d.ConflictCount() == 0 {
		t.Fatalf("node-level rejected write should mark conflict")
	}
}
