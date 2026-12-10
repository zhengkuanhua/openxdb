// v2.5.0 W18-5 用例：DROP TABLE 必须删净该表全部行键/索引键，且远端节点
// 应用删表 DDL 时同样删数据（历史实现只改目录）。
//
// 缺口背景（真机 192.168.100.203 v1.14 复测）：DROP TABLE 后同名重建的表读到
// 旧行，报 corrupted row / duplicate primary key，只有清数据目录才消失。
package sql

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v250TableID 取当前目录里指定表名的 ID。
func v250TableID(t *testing.T, e *Executor, name string) uint64 {
	t.Helper()
	tx, err := e.tm.Begin()
	if err != nil {
		t.Fatalf("table id tx: %v", err)
	}
	defer tx.Rollback()
	tabs, err := loadTables(tx.Get)
	if err != nil {
		t.Fatalf("table id load: %v", err)
	}
	for _, tb := range tabs {
		if tb.Name == name {
			return tb.ID
		}
	}
	t.Fatalf("table %q not found in catalog", name)
	return 0
}

// v250PutRaw 直接写入一个物理键（模拟"落在元数据区间之外"的历史残留键）。
func v250PutRaw(t *testing.T, e *Executor, key, val []byte) {
	t.Helper()
	tx, err := e.tm.Begin()
	if err != nil {
		t.Fatalf("raw put tx: %v", err)
	}
	defer tx.Rollback()
	if err := tx.Put(key, val); err != nil {
		t.Fatalf("raw put: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("raw put commit: %v", err)
	}
}

// v250KeyGone 断言物理键已不存在。
func v250KeyGone(t *testing.T, st storage.Storage, key []byte) {
	t.Helper()
	if _, err := st.Get(key); err == nil {
		t.Fatalf("residue key %x still present after DROP TABLE", key)
	}
}

// TestV250DropTablePurgesOutOfRangeResidue 残留键落在 region 元数据区间之外时，
// DROP TABLE 仍须删净。历史实现按 rowRanges 展开的 [StartKey,EndKey) 扫，
// region 边界与真实落键不一致时（迁 region 后）该键被漏删。
func TestV250DropTablePurgesOutOfRangeResidue(t *testing.T) {
	e, st := newWriteRouteEnv(t, "node-a")
	sess := e.NewSession()
	d1Exec(t, e, sess, "CREATE TABLE dr_res (id INT PRIMARY KEY, v INT)")
	tid := v250TableID(t, e, "dr_res")

	// 显式 region：只覆盖 [s{tid}80, 表结束)，故意让行键 s{tid}01 落在区间之外。
	const rid = storage.ID(5555)
	if err := e.router.UpsertRegion(sharding.RegionInfo{
		RegionID: rid,
		TableID:  storage.ID(tid),
		StartKey: EncodeTableKey(tid, []byte{0x80}),
		State:    sharding.StateActive,
		Local:    true,
		Explicit: true,
	}); err != nil {
		t.Fatalf("upsert region: %v", err)
	}
	stale := sharding.EncodeRegionKey(rid, EncodeTableKey(tid, []byte{0x01}))
	v250PutRaw(t, e, stale, []byte("stale-row"))

	d1Exec(t, e, sess, "DROP TABLE dr_res")

	v250KeyGone(t, st, stale)
}

// TestV250DropDatabasePurgesResidue DROP DATABASE 级联删表同样要删净数据键。
func TestV250DropDatabasePurgesResidue(t *testing.T) {
	e, st := newWriteRouteEnv(t, "node-a")
	sess := e.NewSession()
	d1Exec(t, e, sess, "CREATE DATABASE dr_res_db")
	d1Exec(t, e, sess, "USE dr_res_db")
	d1Exec(t, e, sess, "CREATE TABLE dr_res_db_t (id INT PRIMARY KEY, v INT)")
	tid := v250TableID(t, e, "dr_res_db_t")

	key := sharding.EncodeRegionKey(sharding.ImplicitRegionID(storage.ID(tid)), EncodeTableKey(tid, []byte{0x02}))
	v250PutRaw(t, e, key, []byte("stale-row"))
	// 索引键同样要清（i{tid}{idxID}...）。
	idxKey := sharding.EncodeRegionKey(sharding.ImplicitRegionID(storage.ID(tid)), EncodeIndexKeyHead(tid, 1))
	v250PutRaw(t, e, idxKey, []byte("stale-index"))

	d1Exec(t, e, sess, "DROP DATABASE dr_res_db")

	v250KeyGone(t, st, key)
	v250KeyGone(t, st, idxKey)
}

// v250PutSeq 直接改写持久表 ID 水位（用于构造历史 ID 复用场景）。
func v250PutSeq(t *testing.T, e *Executor, seq uint64) {
	t.Helper()
	tx, err := e.tm.Begin()
	if err != nil {
		t.Fatalf("seq tx: %v", err)
	}
	defer tx.Rollback()
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, seq)
	if err := tx.Put(tableSeqKey, buf); err != nil {
		t.Fatalf("seq put: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("seq commit: %v", err)
	}
}

// TestV250CreateTablePurgesResidue 建表分到的 tableID 若存在历史残留键，
// 必须在建表事务内先清扫：历史版本 DROP 不删数据留下的孤儿行，否则同名重建
// 立即读到旧行（corrupted row / duplicate primary key）。
func TestV250CreateTablePurgesResidue(t *testing.T) {
	e, st := newWriteRouteEnv(t, "node-a")
	sess := e.NewSession()
	d1Exec(t, e, sess, "CREATE TABLE cr_base (id INT PRIMARY KEY, v INT)")
	baseID := v250TableID(t, e, "cr_base")
	next := baseID + 1

	// 把持久水位压回 next-1，使下一张表必定分到 next（模拟历史 ID 复用年代）。
	v250PutSeq(t, e, next-1)
	// 该 ID 在隐式整表 region 前缀下留有历史行键与索引键。
	rid := sharding.ImplicitRegionID(storage.ID(next))
	residue := sharding.EncodeRegionKey(rid, EncodeTableKey(next, []byte{0x01}))
	v250PutRaw(t, e, residue, []byte("stale-row"))
	idxResidue := sharding.EncodeRegionKey(rid, EncodeIndexKeyHead(next, 1))
	v250PutRaw(t, e, idxResidue, []byte("stale-index"))

	d1Exec(t, e, sess, "CREATE TABLE cr_new (id INT PRIMARY KEY, v INT)")
	if got := v250TableID(t, e, "cr_new"); got != next {
		t.Fatalf("expected new table id %d, got %d", next, got)
	}
	v250KeyGone(t, st, residue)
	v250KeyGone(t, st, idxResidue)

	// 新表必须能正常写入读出（历史残留不得影响新表）。
	d1Exec(t, e, sess, "INSERT INTO cr_new VALUES (1, 10)")
	d1Exec(t, e, sess, "INSERT INTO cr_new VALUES (2, 20)")
	res := d1Exec(t, e, sess, "SELECT COUNT(*) FROM cr_new")
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 || fmt.Sprint(res.Rows[0][0]) != "2" {
		t.Fatalf("unexpected count result: %+v", res.Rows)
	}
}

// TestV250RemoteDDLDropPurgesData 远端节点应用删表 DDL 时必须删本节点数据：
// 历史实现只清目录与路由，region owner 上的行键永久残留。
func TestV250RemoteDDLDropPurgesData(t *testing.T) {
	e := v204Env(t, "node-b", false)
	v204SeedTable(t, e, 93, "dr_remote")
	rid := sharding.ImplicitRegionID(storage.ID(93))
	key := sharding.EncodeRegionKey(rid, EncodeTableKey(93, []byte{0x03}))
	v250PutRaw(t, e, key, []byte("stale-row"))

	if err := e.ApplyRemoteDDL(cluster.DDLPushReq{
		DDLID:   "ddl-test-1",
		Op:      cluster.DDLOpDrop,
		TableID: 93,
		Name:    "dr_remote",
	}); err != nil {
		t.Fatalf("apply remote drop: %v", err)
	}

	tx, err := e.tm.Begin()
	if err != nil {
		t.Fatalf("verify tx: %v", err)
	}
	defer tx.Rollback()
	if _, err := tx.Get(key); err == nil {
		t.Fatalf("remote drop kept data key %x", key)
	}
	tabs, err := loadTables(tx.Get)
	if err != nil {
		t.Fatalf("verify load tables: %v", err)
	}
	for _, tb := range tabs {
		if tb.ID == 93 {
			t.Fatalf("remote drop kept catalog entry id=93")
		}
	}
}
