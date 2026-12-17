package sql

// v2.6.0 A-2（baseline F4）：孤儿副本不得被静默 retained —— 判定逻辑单测。
//
// 覆盖：无登记放行 / 目标即持有者放行 / 目标缺行而他人持有则拒绝 /
// 多 region 混合只拦受保护的那条 / 空输入零回归。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

const (
	orphanTestRID   storage.ID = 9223372036854776449
	orphanTestOther storage.ID = 9223372036854776450
)

func orphanTestChanges() []routeViewOwnerChange {
	return []routeViewOwnerChange{
		{RegionID: orphanTestRID, From: "node-b", To: "node-b", Epoch: 1001},
		{RegionID: orphanTestOther, From: "node-b", To: "node-a", Epoch: 1001},
	}
}

// TestOrphanSafeAllowsWithoutLedger 无孤儿登记时一条都不拦（零回归）。
func TestOrphanSafeAllowsWithoutLedger(t *testing.T) {
	changes := orphanTestChanges()
	got := selectOrphanSafeOwnerChanges("test", changes, nil)
	if len(got) != len(changes) {
		t.Fatalf("expected all %d changes kept without ledger, got %d", len(changes), len(got))
	}
}

// TestOrphanSafeAllowsOrphanHolderAsTarget 改判目标本身就是孤儿持有者 → 放行。
func TestOrphanSafeAllowsOrphanHolderAsTarget(t *testing.T) {
	changes := []routeViewOwnerChange{
		{RegionID: orphanTestRID, From: "node-b", To: "node-c", Epoch: 1001},
	}
	holders := map[storage.ID][]orphanHold{
		orphanTestRID: {{node: "node-c", rows: 2}},
	}
	got := selectOrphanSafeOwnerChanges("test", changes, holders)
	if len(got) != 1 || got[0].To != "node-c" {
		t.Fatalf("expected owner switch to orphan holder node-c to pass, got %+v", got)
	}
}

// TestOrphanSafeRejectsMissingRowTarget 目标缺行、他人持有孤儿行 → 必须拦截，
// 否则那批已成功的写入会立刻读不到（RPO≠0 现场）。
func TestOrphanSafeRejectsMissingRowTarget(t *testing.T) {
	changes := []routeViewOwnerChange{
		{RegionID: orphanTestRID, From: "node-c", To: "node-b", Epoch: 1001},
	}
	holders := map[storage.ID][]orphanHold{
		orphanTestRID: {{node: "node-c", rows: 2}},
	}
	got := selectOrphanSafeOwnerChanges("test", changes, holders)
	if len(got) != 0 {
		t.Fatalf("expected owner switch to row-missing node-b to be rejected, got %+v", got)
	}
}

// TestOrphanSafeMixedRegions 只拦受保护 region，其余照常改判。
func TestOrphanSafeMixedRegions(t *testing.T) {
	changes := orphanTestChanges()
	holders := map[storage.ID][]orphanHold{
		orphanTestRID: {{node: "node-c", rows: 2}},
	}
	got := selectOrphanSafeOwnerChanges("test", changes, holders)
	if len(got) != 1 {
		t.Fatalf("expected exactly 1 change to survive, got %d (%+v)", len(got), got)
	}
	if got[0].RegionID != orphanTestOther {
		t.Fatalf("expected unrelated region to survive, got rid=%d", got[0].RegionID)
	}
}
