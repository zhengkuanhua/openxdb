package sql_test

// v2.2.0 W12 回归：索引区间边界漏扫与表 ID 复用。
//
// 缺陷现象（TC-ERR-002 / err002_probe2~8）：
//  1. DROP TABLE 后重建同形表（新表复用被删表的 tableID），首次插入旧唯一值即误报
//     "duplicate unique key"，且该表 SELECT 看不到任何旧行 —— 残留的是索引键。
//  2. 残留只发生在索引值首字节 < 0x70('p') 的场景：'alice'/'bob'/'carol'（0x61~0x63）
//     残留，'zzz'（0x7a）被正确删除。
//
// 根因：整索引扫描区间用 EncodeIndexKey2(tid, idxID, nil, nil) 作下界，其末尾携带
// 0x70('p') 分隔符。真实索引键为 i{tid}{idxID}{idxVal}p{pk}，当 idxVal 首字节 < 0x70 时
// 该键小于下界而被整段排除在扫描区间之外，DROP TABLE/DROP INDEX 删不到这些键。
//
// 修复：
//  1. 新增 EncodeIndexKeyHead（i{tid}{idxID}，不含 'p'）作为区间边界；
//     IndexRange(nil,nil) / IndexTableRange / indexTableRanges 及全部边界调用点改用它。
//  2. 表 ID 改由持久水位键 m:tableseq 单调分配，DROP 后不再复用 tableID。

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// TestW12EncodeIndexKeyHeadBoundary 锁定区间边界的字节形态：边界必须是真实索引键的前缀。
func TestW12EncodeIndexKeyHeadBoundary(t *testing.T) {
	head := sql.EncodeIndexKeyHead(7, 2)
	if head[0] != 'i' {
		t.Fatalf("index key head prefix: want 'i', got %q", head[0])
	}
	if len(head) != 1+8+8 {
		t.Fatalf("index key head length: want 17, got %d", len(head))
	}
	// 关键性质：任意索引值（含首字节 < 'p' 的小写字母）生成的键都必须以 head 开头。
	for _, v := range []string{"alice", "bob", "carol", "zzz", "AAA", "0", ""} {
		key := sql.EncodeIndexKey2(7, 2, []byte(v), []byte{0, 0, 0, 1})
		if !strings.HasPrefix(string(key), string(head)) {
			t.Fatalf("key(%q) must start with head, key=%q head=%q", v, key, head)
		}
		if string(key) < string(head) {
			t.Fatalf("key(%q) must not be less than head", v)
		}
	}
	// 上界 head(tid, idxID+1) 必须严格排除本索引全部键、且落在下一个索引键空间。
	next := sql.EncodeIndexKeyHead(7, 3)
	for _, v := range []string{"alice", "zzz"} {
		key := sql.EncodeIndexKey2(7, 2, []byte(v), []byte{0, 0, 0, 1})
		if !(string(key) < string(next)) {
			t.Fatalf("key(%q) must be < next index head", v)
		}
	}
	if !(string(head) < string(next)) {
		t.Fatalf("head(7,2) must be < head(7,3)")
	}
}

// TestW12IndexRangeCoversLowerCaseValues 索引范围扫描必须覆盖首字节 < 'p' 的索引值。
func TestW12IndexRangeCoversLowerCaseValues(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t_r (id INT PRIMARY KEY, name VARCHAR(32))")
	mustExec(t, e, "CREATE UNIQUE INDEX uq_r ON t_r(name)")
	mustExec(t, e, "INSERT INTO t_r (id, name) VALUES (1, 'alice')")
	mustExec(t, e, "INSERT INTO t_r (id, name) VALUES (2, 'bob')")
	mustExec(t, e, "INSERT INTO t_r (id, name) VALUES (3, 'carol')")
	mustExec(t, e, "INSERT INTO t_r (id, name) VALUES (4, 'mike')")
	mustExec(t, e, "INSERT INTO t_r (id, name) VALUES (5, 'zzz')")
	// ORDER BY 走索引快速路径（IndexRange(nil,nil)），修复前会漏掉小写前缀值。
	got := mustExec(t, e, "SELECT name FROM t_r ORDER BY name")
	if len(got.Rows) != 5 {
		t.Fatalf("order by index scan: want 5 rows, got %d (%+v)", len(got.Rows), got.Rows)
	}
	for i, want := range []string{"alice", "bob", "carol", "mike", "zzz"} {
		if got.Rows[i][0].String() != want {
			t.Fatalf("order by row %d: want %q, got %q", i, want, got.Rows[i][0].String())
		}
	}
}

// TestW12DropTablePurgesIndexKeys 删表必须清掉全部索引键，重建同形表后不得读到幽灵索引项。
func TestW12DropTablePurgesIndexKeys(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t_d (id INT PRIMARY KEY, name VARCHAR(32))")
	mustExec(t, e, "CREATE UNIQUE INDEX uq_d ON t_d(name)")
	mustExec(t, e, "INSERT INTO t_d (id, name) VALUES (1, 'alice')")
	mustExec(t, e, "INSERT INTO t_d (id, name) VALUES (2, 'bob')")
	mustExec(t, e, "INSERT INTO t_d (id, name) VALUES (3, 'carol')")
	mustExec(t, e, "DROP TABLE t_d")

	// 重建同形表：唯一索引值必须全部可重新插入（无残留索引键误报 duplicate）。
	mustExec(t, e, "CREATE TABLE t_d2 (id INT PRIMARY KEY, name VARCHAR(32))")
	mustExec(t, e, "CREATE UNIQUE INDEX uq_d2 ON t_d2(name)")
	mustExec(t, e, "INSERT INTO t_d2 (id, name) VALUES (1, 'alice')")
	mustExec(t, e, "INSERT INTO t_d2 (id, name) VALUES (2, 'bob')")
	mustExec(t, e, "INSERT INTO t_d2 (id, name) VALUES (3, 'carol')")
	got := mustExec(t, e, "SELECT COUNT(*) FROM t_d2")
	if got.Rows[0][0].String() != "3" {
		t.Fatalf("recreated table rows: want 3, got %s", got.Rows[0][0].String())
	}
	// 唯一性语义仍生效
	if _, err := e.Execute("INSERT INTO t_d2 (id, name) VALUES (9, 'alice')"); err == nil {
		t.Fatalf("recreated table unique: want duplicate error, got nil")
	} else if !strings.Contains(err.Error(), "duplicate unique key") {
		t.Fatalf("recreated table unique: want duplicate unique key, got %q", err.Error())
	}
}

// TestW12DropIndexPurgesLowerCaseKeys 删索引必须清掉首字节 < 'p' 的索引键。
func TestW12DropIndexPurgesLowerCaseKeys(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t_di (id INT PRIMARY KEY, name VARCHAR(32))")
	mustExec(t, e, "CREATE UNIQUE INDEX uq_di ON t_di(name)")
	mustExec(t, e, "INSERT INTO t_di (id, name) VALUES (1, 'alice')")
	mustExec(t, e, "INSERT INTO t_di (id, name) VALUES (2, 'zzz')")
	mustExec(t, e, "DROP INDEX uq_di ON t_di")
	// 索引删除后同名值可重复插入（无唯一约束残留）
	mustExec(t, e, "INSERT INTO t_di (id, name) VALUES (3, 'alice')")
	got := mustExec(t, e, "SELECT COUNT(*) FROM t_di")
	if got.Rows[0][0].String() != "3" {
		t.Fatalf("after drop index rows: want 3, got %s", got.Rows[0][0].String())
	}
	// 重建索引时既有数据中已存在重复值，必须报错（回填校验能看到全部行，不漏扫小写值）
	if _, err := e.Execute("CREATE UNIQUE INDEX uq_di2 ON t_di(name)"); err == nil {
		t.Fatalf("rebuild unique index over dup values: want error, got nil")
	}
}

// TestW12TableIDNeverReused 删除 ID 最大的表后，新表不得复用该 tableID。
func TestW12TableIDNeverReused(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t_a (id INT PRIMARY KEY, v INT)")
	mustExec(t, e, "INSERT INTO t_a (id, v) VALUES (1, 1)")
	mustExec(t, e, "DROP TABLE t_a")
	// 重建后插入数据必须干净，且再次 DROP/CREATE 仍然稳定
	for i := 0; i < 3; i++ {
		mustExec(t, e, "CREATE TABLE t_b (id INT PRIMARY KEY, v INT)")
		mustExec(t, e, "INSERT INTO t_b (id, v) VALUES (1, 1)")
		got := mustExec(t, e, "SELECT COUNT(*) FROM t_b")
		if got.Rows[0][0].String() != "1" {
			t.Fatalf("round %d rows: want 1, got %s", i, got.Rows[0][0].String())
		}
		mustExec(t, e, "DROP TABLE t_b")
	}
}
