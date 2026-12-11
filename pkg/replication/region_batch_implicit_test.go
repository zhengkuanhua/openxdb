package replication

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v2.6.0 P2 修复：普通表（隐式 region）批次的归属推导。
//
// 普通表行键为 't' + tableID + ...，RegionOfBatch 只能返回 0，
// 导致多数派提交确认在普通表写路径上被静默跳过。ImplicitRegionOfBatch
// 按表目录口径把它归到 implicitRegionID(tableID)。

func rowKey(tableID storage.ID, pk string) []byte {
	return storage.EncodeRowKey(tableID, []byte(pk), 7)
}

func TestImplicitRegionOfBatch_SingleTable(t *testing.T) {
	const tid storage.ID = 42
	b := &storage.WriteBatch{}
	b.Puts = append(b.Puts, storage.KVPair{Key: rowKey(tid, "a"), Value: []byte("1")})
	b.Puts = append(b.Puts, storage.KVPair{Key: rowKey(tid, "b"), Value: []byte("2")})
	b.Deletes = append(b.Deletes, rowKey(tid, "c"))

	// 前提：显式判别不出 region（这正是缺陷所在）。
	if rid := RegionOfBatch(b); rid != 0 {
		t.Fatalf("RegionOfBatch(普通表批次) = %d, 期望 0", rid)
	}

	got := ImplicitRegionOfBatch(b)
	want := sharding.ImplicitRegionID(tid)
	if got != want {
		t.Fatalf("ImplicitRegionOfBatch = %d, 期望 %d", got, want)
	}
	if !sharding.IsImplicitRegionID(got) {
		t.Fatalf("隐式 region 标识位缺失: %d", got)
	}
}

func TestImplicitRegionOfBatch_IndexKeyBelongsToTable(t *testing.T) {
	const tid storage.ID = 9
	b := &storage.WriteBatch{}
	b.Puts = append(b.Puts, storage.KVPair{
		Key:   storage.EncodeIndexKey(tid, 3, []byte("v"), []byte("pk"), 7),
		Value: []byte("x"),
	})
	if got, want := ImplicitRegionOfBatch(b), sharding.ImplicitRegionID(tid); got != want {
		t.Fatalf("ImplicitRegionOfBatch(索引键) = %d, 期望 %d", got, want)
	}
}

func TestImplicitRegionOfBatch_RejectsMixedAndMeta(t *testing.T) {
	cases := []struct {
		name  string
		batch *storage.WriteBatch
	}{
		{"nil", nil},
		{"空批次", &storage.WriteBatch{}},
		{
			name: "多表混合",
			batch: &storage.WriteBatch{Puts: []storage.KVPair{
				{Key: rowKey(1, "a")},
				{Key: rowKey(2, "a")},
			}},
		},
		{
			name: "含显式 region 键的混批",
			batch: &storage.WriteBatch{Puts: []storage.KVPair{
				{Key: rowKey(1, "a")},
				{Key: sharding.EncodeRegionKey(5, rowKey(1, "a"))},
			}},
		},
		{
			name:  "短键",
			batch: &storage.WriteBatch{Deletes: [][]byte{{'t', 1, 2}}},
		},
	}
	for _, c := range cases {
		if got := ImplicitRegionOfBatch(c.batch); got != 0 {
			t.Fatalf("%s: ImplicitRegionOfBatch = %d, 期望 0（保持整批语义）", c.name, got)
		}
	}
}

// TestImplicitRegionOfBatch_IgnoresMetaKeys 保护真机实测修正：
// 提交批次里行键与元数据键同批落盘是常态，元数据键不属任何 region，
// 必须忽略而不是把整批判成"混合批次"（否则普通表写入永远走不进确认链）。
func TestImplicitRegionOfBatch_IgnoresMetaKeys(t *testing.T) {
	const tid storage.ID = 77
	b := &storage.WriteBatch{}
	b.Puts = append(b.Puts, storage.KVPair{Key: rowKey(tid, "a"), Value: []byte("1")})
	b.Puts = append(b.Puts, storage.KVPair{Key: []byte("m:stat:inserts"), Value: []byte("1")})
	b.Deletes = append(b.Deletes, []byte("m:repl:lsn"))

	got := ImplicitRegionOfBatch(b)
	if want := sharding.ImplicitRegionID(tid); got != want {
		t.Fatalf("行键+元数据键混批: ImplicitRegionOfBatch = %d, 期望 %d", got, want)
	}
}

func TestTableIDOfRowKey(t *testing.T) {
	const tid storage.ID = 0x0102030405060708
	if got, ok := TableIDOfRowKey(rowKey(tid, "k")); !ok || got != tid {
		t.Fatalf("TableIDOfRowKey = (%d,%v), 期望 (%d,true)", got, ok, tid)
	}
	if _, ok := TableIDOfRowKey([]byte("m:2pc:1")); ok {
		t.Fatal("元数据键不应解析出表号")
	}
	if _, ok := TableIDOfRowKey(sharding.EncodeRegionKey(1, rowKey(tid, "k"))); ok {
		t.Fatal("显式 region 键不应解析出表号")
	}
}
