package sql

// 本文件为 OpenXDB v2.6.0 B1 收敛补丁的单测（AIGC 合规声明：本文件由 AI 辅助生成，
// 内容经人工复核；保留声明，请勿删除）。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// 已归本机所有的 region：过期孤儿登记必须被清掉，不再拦迁移。
func TestClearStaleOrphanOwnedSelf(t *testing.T) {
	rid := storage.ID(9223372036854776449)
	ex := &Executor{selfID: "node-a"}
	ex.router = sharding.NewRouter()
	if err := ex.router.UpsertRegion(sharding.RegionInfo{RegionID: rid, TableID: 641, Node: "node-a"}); err != nil {
		t.Fatalf("upsert region: %v", err)
	}
	got := ex.clearStaleOrphanOwnedSelf(map[storage.ID]int{rid: 17})
	if len(got) != 0 {
		t.Fatalf("owned-self orphan should be cleared, got %v", got)
	}
}

// 归属他机的 region：登记必须保留，F-B1a 继续拦迁移。
func TestClearStaleOrphanKeepsRemoteOwner(t *testing.T) {
	rid := storage.ID(9223372036854776449)
	ex := &Executor{selfID: "node-a"}
	ex.router = sharding.NewRouter()
	if err := ex.router.UpsertRegion(sharding.RegionInfo{RegionID: rid, TableID: 641, Node: "node-b"}); err != nil {
		t.Fatalf("upsert region: %v", err)
	}
	got := ex.clearStaleOrphanOwnedSelf(map[storage.ID]int{rid: 17})
	if got[rid] != 17 {
		t.Fatalf("remote-owner orphan must be kept, got %v", got)
	}
}

// 归属未知（router 里没有该 region）：保守保留。
func TestClearStaleOrphanKeepsUnknownOwner(t *testing.T) {
	rid := storage.ID(9223372036854776449)
	ex := &Executor{selfID: "node-a"}
	ex.router = sharding.NewRouter()
	got := ex.clearStaleOrphanOwnedSelf(map[storage.ID]int{rid: 17})
	if got[rid] != 17 {
		t.Fatalf("unknown-owner orphan must be kept, got %v", got)
	}
}

// 空登记与 0 行登记：不产生 panic，也不产生假条目。
func TestClearStaleOrphanEmpty(t *testing.T) {
	ex := &Executor{selfID: "node-a"}
	ex.router = sharding.NewRouter()
	if got := ex.clearStaleOrphanOwnedSelf(nil); got != nil {
		t.Fatalf("nil held should stay nil, got %v", got)
	}
	if got := ex.clearStaleOrphanOwnedSelf(map[storage.ID]int{1: 0}); len(got) != 0 {
		t.Fatalf("zero-row orphan should be dropped, got %v", got)
	}
}
