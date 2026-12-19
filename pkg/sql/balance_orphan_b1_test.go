package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.6.0 B1 孤儿副本止血过滤（F-B1a）单测。

// 覆盖 filterOrphanHeldRegions：无账本/空候选零改动放行、命中孤儿即剔除、
// 只剔命中 region、未命中 region 全保留、rows<=0 不拦、blocked 计数准确。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

const (
	b1OrphanRID storage.ID = 9223372036854776449
	b1PlainRID  storage.ID = 1001
	b1OtherRID  storage.ID = 1002
)

func b1Loads() []regionLoad {
	return []regionLoad{
		{rg: sharding.RegionInfo{RegionID: b1OrphanRID}},
		{rg: sharding.RegionInfo{RegionID: b1PlainRID}},
		{rg: sharding.RegionInfo{RegionID: b1OtherRID}},
	}
}

// TestFilterOrphanNoLedger 账本未装配（nil）：原样放行，零拦截。
func TestFilterOrphanNoLedger(t *testing.T) {
	in := b1Loads()
	kept, blocked := filterOrphanHeldRegions(in, nil)
	if blocked != 0 {
		t.Fatalf("expected 0 blocked without ledger, got %d", blocked)
	}
	if len(kept) != len(in) {
		t.Fatalf("expected all %d candidates kept, got %d", len(in), len(kept))
	}
}

// TestFilterOrphanEmptyCandidates 无候选时不 panic、不产生拦截。
func TestFilterOrphanEmptyCandidates(t *testing.T) {
	kept, blocked := filterOrphanHeldRegions(nil, map[storage.ID]int{b1OrphanRID: 5})
	if blocked != 0 || len(kept) != 0 {
		t.Fatalf("expected empty pass-through, got kept=%d blocked=%d", len(kept), blocked)
	}
}

// TestFilterOrphanBlocksHeldRegion 命中孤儿登记 → 该 region 不得被迁走。
func TestFilterOrphanBlocksHeldRegion(t *testing.T) {
	kept, blocked := filterOrphanHeldRegions(b1Loads(), map[storage.ID]int{b1OrphanRID: 5})
	if blocked != 1 {
		t.Fatalf("expected 1 blocked, got %d", blocked)
	}
	if len(kept) != 2 {
		t.Fatalf("expected 2 candidates kept, got %d (%+v)", len(kept), kept)
	}
	for _, it := range kept {
		if it.rg.RegionID == b1OrphanRID {
			t.Fatalf("held region must be filtered out, got %+v", kept)
		}
	}
}

// TestFilterOrphanAllHeld 全部命中 → 候选清空（上层据此打 orphan-local-rows）。
func TestFilterOrphanAllHeld(t *testing.T) {
	held := map[storage.ID]int{
		b1OrphanRID: 5,
		b1PlainRID:  1,
		b1OtherRID:  2,
	}
	kept, blocked := filterOrphanHeldRegions(b1Loads(), held)
	if blocked != 3 || len(kept) != 0 {
		t.Fatalf("expected all 3 blocked, got blocked=%d kept=%d", blocked, len(kept))
	}
}

// TestFilterOrphanIgnoresZeroRows rows<=0 的登记不应拦截（账本层已拦，这里再兜一层，
// 避免未来调用方直接构造 map 时误拦）。
func TestFilterOrphanIgnoresZeroRows(t *testing.T) {
	kept, blocked := filterOrphanHeldRegions(b1Loads(), map[storage.ID]int{b1OrphanRID: 0})
	if blocked != 0 || len(kept) != 3 {
		t.Fatalf("expected zero-rows entry to be ignored, got blocked=%d kept=%d", blocked, len(kept))
	}
}

// TestFilterOrphanPreservesOrder 过滤后保持原有 rows 降序次序（上层取 local[0] 迁移）。
func TestFilterOrphanPreservesOrder(t *testing.T) {
	kept, _ := filterOrphanHeldRegions(b1Loads(), map[storage.ID]int{b1PlainRID: 3})
	if len(kept) != 2 {
		t.Fatalf("expected 2 kept, got %d", len(kept))
	}
	if kept[0].rg.RegionID != b1OrphanRID || kept[1].rg.RegionID != b1OtherRID {
		t.Fatalf("expected original order preserved (orphan region first), got %+v", kept)
	}
}
