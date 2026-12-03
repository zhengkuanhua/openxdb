package db_test

// v2.1.4 W6：跨节点 DECIMAL 排序键 + LIMIT/OFFSET 端到端回归。
//
// 背景：远端测试套件 TC-DML-022（`ORDER BY sal DESC LIMIT 1 OFFSET 1`）在
// v2.1.2 二进制上返回第二物理行而非第二名，根因是 coordinator 构造
// cluster.SortSpec 时未传 DECIMAL 列 Scale，远端排序键解析失败后静默退化为
// 物理键序。本用例在进程内双节点集群复现该形状，并覆盖 DESC / OFFSET 组合。

import (
	"fmt"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/db"
)

// wantCol 断言单列结果（字符串化比较），便于 TEXT / DECIMAL 列断言。
func wantCol(t *testing.T, d *db.DB, stmt string, col int, want ...string) {
	t.Helper()
	res := mustSQL(t, d, stmt)
	if len(res.Rows) != len(want) {
		t.Fatalf("%q: want %d rows, got %d (%+v)", stmt, len(want), len(res.Rows), res.Rows)
	}
	for i, w := range want {
		got := res.Rows[i][col].String()
		if got != w {
			t.Fatalf("%q row %d: want %q, got %q", stmt, i, w, got)
		}
	}
}

// TestV214W6CrossNodeDecimalOrderLimit 三 region（中间 region 在 B 节点）上
// 按 DECIMAL 列排序分页，验证远端窗口排序键按 Scale 正确解析。
func TestV214W6CrossNodeDecimalOrderLimit(t *testing.T) {
	dA, _ := openNode(t, "node-a")
	defer dA.Close()
	dB, addrB := openNode(t, "node-b")
	defer dB.Close()

	const ddl = "CREATE TABLE emp (id INT, name TEXT, sal DECIMAL(10,2), PRIMARY KEY (id))"
	mustSQL(t, dA, ddl)
	mustSQL(t, dB, ddl)

	// 物理序与 sal 序刻意不一致：物理 alice/bob/carol/zoe，sal 序 carol/alice/bob/zoe。
	mustSQL(t, dA, "INSERT INTO emp (id, name, sal) VALUES (1,'alice',9000.00)")
	mustSQL(t, dA, "INSERT INTO emp (id, name, sal) VALUES (2,'bob',6000.00)")
	mustSQL(t, dA, "INSERT INTO emp (id, name, sal) VALUES (3,'carol',12000.00)")
	mustSQL(t, dA, "INSERT INTO emp (id, name, sal) VALUES (4,'zoe',0.00)")

	// 拆 3 region：id<2 / 2<=id<4 / id>=4，中间 region 指派给 B。
	if err := dA.SQL.SplitTable("emp", [][]byte{splitBoundary(2), splitBoundary(4)}); err != nil {
		t.Fatalf("SplitTable emp: %v", err)
	}
	regions, err := dA.SQL.ListRegions("emp")
	if err != nil || len(regions) != 3 {
		t.Fatalf("ListRegions emp: want 3, got %v err=%v", regions, err)
	}
	mustSQL(t, dA, fmt.Sprintf("ADD NODE '%s'", addrB))
	mustSQL(t, dA, fmt.Sprintf("ASSIGN REGION %d TO NODE '%s'", regions[1].RegionID, dB.Cluster.SelfID))

	// 全量排序不受分页影响。
	wantCol(t, dA, "SELECT name FROM emp ORDER BY sal DESC", 0, "carol", "alice", "bob", "zoe")

	// 修复前：远端分片窗口按物理序下发，LIMIT 1/OFFSET 组合会取到错误行。
	wantCol(t, dA, "SELECT name FROM emp ORDER BY sal DESC LIMIT 3", 0, "carol", "alice", "bob")
	wantCol(t, dA, "SELECT name FROM emp ORDER BY sal DESC LIMIT 1", 0, "carol")
	wantCol(t, dA, "SELECT name FROM emp ORDER BY sal DESC LIMIT 1 OFFSET 1", 0, "alice")
	wantCol(t, dA, "SELECT name FROM emp ORDER BY sal DESC LIMIT 2 OFFSET 1", 0, "alice", "bob")
	wantCol(t, dA, "SELECT name FROM emp ORDER BY sal DESC LIMIT 2 OFFSET 2", 0, "bob", "zoe")
	wantCol(t, dA, "SELECT name FROM emp ORDER BY sal ASC LIMIT 2", 0, "zoe", "bob")

	// 跨节点一致性：从 B 侧发起同一查询。
	wantCol(t, dB, "SELECT name FROM emp ORDER BY sal DESC LIMIT 1 OFFSET 1", 0, "alice")
}
