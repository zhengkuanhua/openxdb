package db

// v2.6.0 P2 修复单测：普通表（隐式 region）写入的 region 归属与副本侧裁剪口径。
//
// 缺陷复现链：
//  1. 普通表行键 't'+tableID+... 无 region 前缀 → RegionOfBatch 返回 0；
//  2. commitQuorumWait 见 region==0 直接放行 → 多数派确认被静默跳过；
//  3. 副本侧 keyInRegion 只认 'r' 前缀 → 隐式 region 增量被整批裁掉，
//     位点照常推进但数据一条不落。
// 本文件锁住修复后的三条口径：写入归属隐式 region、显式 region 不受影响、
// 副本侧按表号折算归属。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/replication"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

func p2RowKey(tableID storage.ID, pk string) []byte {
	return storage.EncodeRowKey(tableID, []byte(pk), 11)
}

// TestRegionOfWriteBatchImplicitTable 普通表批次必须归到该表的隐式 region，
// 否则多数派确认与 region commit 水位都不会推进。
func TestRegionOfWriteBatchImplicitTable(t *testing.T) {
	const tid storage.ID = 7
	batch := &storage.WriteBatch{}
	batch.Puts = append(batch.Puts, storage.KVPair{Key: p2RowKey(tid, "k1"), Value: []byte("v")})
	batch.Deletes = append(batch.Deletes, p2RowKey(tid, "k2"))

	got := regionOfWriteBatch(batch)
	if got != sharding.ImplicitRegionID(tid) {
		t.Fatalf("regionOfWriteBatch(普通表) = %d, 期望 %d", got, sharding.ImplicitRegionID(tid))
	}
	if got == 0 {
		t.Fatal("普通表批次不应再落到 region 0（会导致 commitQuorumWait 静默放行）")
	}
}

// TestRegionOfWriteBatchKeepsExplicitRegion 切分表（显式 region 前缀）口径不变。
func TestRegionOfWriteBatchKeepsExplicitRegion(t *testing.T) {
	const rid storage.ID = 3
	batch := &storage.WriteBatch{}
	batch.Puts = append(batch.Puts, storage.KVPair{
		Key:   sharding.EncodeRegionKey(rid, p2RowKey(7, "k1")),
		Value: []byte("v"),
	})
	if got := regionOfWriteBatch(batch); got != rid {
		t.Fatalf("regionOfWriteBatch(切分表) = %d, 期望 %d", got, rid)
	}
}

// TestRegionOfWriteBatchMixedStaysZero 跨表整批写入仍保持 0（整批语义）。
func TestRegionOfWriteBatchMixedStaysZero(t *testing.T) {
	batch := &storage.WriteBatch{}
	batch.Puts = append(batch.Puts, storage.KVPair{Key: p2RowKey(1, "a")})
	batch.Puts = append(batch.Puts, storage.KVPair{Key: p2RowKey(2, "a")})
	batch.Puts = append(batch.Puts, storage.KVPair{Key: []byte("m:regions")})
	if got := regionOfWriteBatch(batch); got != 0 {
		t.Fatalf("regionOfWriteBatch(跨表整批) = %d, 期望 0", got)
	}
}

// TestKeyInRegionImplicit 副本侧必须能按表号把 't' 键归到隐式 region，
// 否则隐式 region 的增量只会推进位点而不落数据。
func TestKeyInRegionImplicit(t *testing.T) {
	const tid storage.ID = 21
	rid := sharding.ImplicitRegionID(tid)
	if !keyInRegion(p2RowKey(tid, "k"), rid) {
		t.Fatal("本表行键应属于该表的隐式 region")
	}
	if keyInRegion(p2RowKey(tid+1, "k"), rid) {
		t.Fatal("他表行键不应属于该隐式 region")
	}
	if keyInRegion([]byte("m:repl:region:21:lsn"), rid) {
		t.Fatal("元数据键不应属于任何 region")
	}
	// 显式 region 口径不受影响。
	const explicit storage.ID = 5
	if !keyInRegion(sharding.EncodeRegionKey(explicit, p2RowKey(tid, "k")), explicit) {
		t.Fatal("显式 region 键应命中其 region")
	}
	if keyInRegion(sharding.EncodeRegionKey(explicit, p2RowKey(tid, "k")), rid) {
		t.Fatal("显式 region 键不应命中隐式 region")
	}
}

// TestImplicitRegionBatchRoundTrip 写侧归属 → 副本侧裁剪必须闭合：
// 写入推导出的 region 与裁剪判定对同一批键给出同一结论。
func TestImplicitRegionBatchRoundTrip(t *testing.T) {
	const tid storage.ID = 33
	batch := &storage.WriteBatch{}
	batch.Puts = append(batch.Puts, storage.KVPair{Key: p2RowKey(tid, "a")})
	batch.Puts = append(batch.Puts, storage.KVPair{Key: p2RowKey(tid, "b")})

	rid := regionOfWriteBatch(batch)
	if rid == 0 {
		t.Fatal("普通表批次未推导出隐式 region")
	}
	if got := replication.ImplicitRegionOfBatch(batch); got != rid {
		t.Fatalf("写侧与副本侧口径不一致: %d vs %d", rid, got)
	}
	for _, p := range batch.Puts {
		if !keyInRegion(p.Key, rid) {
			t.Fatalf("副本侧裁掉了本 region 的键: %q", p.Key)
		}
	}
}
