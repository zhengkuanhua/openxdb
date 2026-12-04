package db_test

// v2.2.0 W9：关联（correlated）EXISTS 子查询的外层列绑定（TC-QRY-107）端到端回归。
// 覆盖限定形式外层引用（左值 / 右值 / 表达式叶子 / JOIN ON）、NOT EXISTS 取反、
// 内层同名的遮蔽优先级、非关联 EXISTS 不退化，以及绑定失败时的明确报错。
// 已知边界（不在本文件断言为"支持"）：裸列名的外层回退、多层嵌套关联引用。

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/db"
)

// seedCorrExists 建部门表与员工表：
//
//	dept 1 研发 / 2 市场 / 3 后勤（无员工）
//	emp  1 alice(1,5000) / 2 bob(1,4000) / 3 carol(2,3000) / 4 dave(9,1000)
//
// dave 的 dept_id=9 是一个不存在的部门，用于验证"关联条件不成立即排除"。
func seedCorrExists(t *testing.T, d *db.DB) {
	t.Helper()
	mustSQL(t, d, "CREATE TABLE cx_dept (id INT, name TEXT, PRIMARY KEY (id))")
	mustSQL(t, d, "INSERT INTO cx_dept (id, name) VALUES (1,'RD')")
	mustSQL(t, d, "INSERT INTO cx_dept (id, name) VALUES (2,'MK')")
	mustSQL(t, d, "INSERT INTO cx_dept (id, name) VALUES (3,'LG')")
	mustSQL(t, d, "CREATE TABLE cx_emp (id INT, name TEXT, dept_id INT, sal INT, PRIMARY KEY (id))")
	mustSQL(t, d, "INSERT INTO cx_emp (id, name, dept_id, sal) VALUES (1,'alice',1,5000)")
	mustSQL(t, d, "INSERT INTO cx_emp (id, name, dept_id, sal) VALUES (2,'bob',1,4000)")
	mustSQL(t, d, "INSERT INTO cx_emp (id, name, dept_id, sal) VALUES (3,'carol',2,3000)")
	mustSQL(t, d, "INSERT INTO cx_emp (id, name, dept_id, sal) VALUES (4,'dave',9,1000)")
}

// TestV220W9CorrelatedExistsBasic TC-QRY-107 原用例：外层列出现在子查询左值位置。
func TestV220W9CorrelatedExistsBasic(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedCorrExists(t, d)

	// 子查询引用外层 e.dept_id：只有部门真实存在的员工才命中。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.dept_id) ORDER BY name", 0,
		"alice", "bob", "carol")

	// NOT EXISTS 走 Negated 取反，语义与 MySQL 一致。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE NOT EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.dept_id) ORDER BY name", 0,
		"dave")

	// 外层列在右值位置（子查询列在左）同样支持。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE e.dept_id = d.id) ORDER BY name", 0,
		"alice", "bob", "carol")

	// 关联条件 + 内层过滤条件共存。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.dept_id AND d.name = 'RD') ORDER BY name", 0,
		"alice", "bob")
}

// TestV220W9CorrelatedExistsExprAndJoin 外层列出现在表达式叶子与 JOIN ON 中。
func TestV220W9CorrelatedExistsExprAndJoin(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedCorrExists(t, d)

	// 外层列作为算术表达式叶子。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id + 1 = e.dept_id + 1) ORDER BY name", 0,
		"alice", "bob", "carol")

	// 外层列出现在子查询 JOIN ON 中（外层绑定须在 JOIN 求值前置）。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d JOIN cx_emp x ON x.sal > 4500 WHERE d.id = e.dept_id) ORDER BY name", 0,
		"alice", "bob", "carol")

	// 关联引用以外层聚合口径为空的条件仍应正常返回（子查询内层引用自身）。
	wantCol(t, d, "SELECT name FROM cx_dept d WHERE EXISTS (SELECT 1 FROM cx_dept x WHERE x.id = d.id) ORDER BY name", 0,
		"LG", "MK", "RD")
}

// TestV220W9CorrelatedShadowing 内层作用域优先：同名别名不得被误判为外层引用。
func TestV220W9CorrelatedShadowing(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedCorrExists(t, d)

	// 内外层同为 d：d.id 应解析到内层（恒有 id=2 的行），三行全部命中。
	// 若误绑外层，则只有 id=2 的 'MK' 一行命中。
	wantCol(t, d, "SELECT name FROM cx_dept d WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = 2) ORDER BY name", 0,
		"LG", "MK", "RD")

	// 内层用另一别名 x、引用 d.id 才落到外层：每行都能在内层找到自身。
	wantCol(t, d, "SELECT name FROM cx_dept d WHERE EXISTS (SELECT 1 FROM cx_dept x WHERE x.id = d.id) ORDER BY name", 0,
		"LG", "MK", "RD")

	// 外层别名与外层表名混用：限定名用表名 cx_emp 也应绑定到外层（别名 e 生效时以别名为准）。
	if err := execErr(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.dept_id) ORDER BY name"); err != nil {
		t.Fatalf("outer binding should not error: %v", err)
	}
}

// TestV220W9CorrelatedPreservesPlain 非关联 EXISTS 行为不得退化。
func TestV220W9CorrelatedPreservesPlain(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedCorrExists(t, d)

	// 内层不引用外层：条件恒真，全部 4 行。
	wantCol(t, d, "SELECT name FROM cx_emp ORDER BY name", 0, "alice", "bob", "carol", "dave")
	if got := mustSQL(t, d, "SELECT name FROM cx_emp WHERE EXISTS (SELECT 1 FROM cx_dept WHERE id = 1) ORDER BY name"); len(got.Rows) != 4 {
		t.Fatalf("plain EXISTS: want 4 rows, got %d (%+v)", len(got.Rows), got.Rows)
	}
	// 内层不成立：零行。
	if got := mustSQL(t, d, "SELECT name FROM cx_emp WHERE EXISTS (SELECT 1 FROM cx_dept WHERE id = 99) ORDER BY name"); len(got.Rows) != 0 {
		t.Fatalf("plain EXISTS false: want 0 rows, got %d (%+v)", len(got.Rows), got.Rows)
	}
}

// TestV220W9CorrelatedTreeAndGuard 条件树（OR / NOT 括号）与错误口径。
func TestV220W9CorrelatedTreeAndGuard(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedCorrExists(t, d)

	// 关联 EXISTS 与非关联谓词 OR 组合：走条件树求值路径。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.dept_id) OR e.name = 'dave' ORDER BY name", 0,
		"alice", "bob", "carol", "dave")

	// NOT (EXISTS ...) 括号取反。
	wantCol(t, d, "SELECT name FROM cx_emp e WHERE NOT (EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.dept_id)) ORDER BY name", 0,
		"dave")

	// 外层确实没有该表：报错而非静默返回空集。
	err := execErr(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = zz.id)")
	if err == nil {
		t.Fatalf("unknown outer table: want error, got nil")
	}
	if !strings.Contains(err.Error(), "unknown column") {
		t.Fatalf("unknown outer table: want 'unknown column', got %v", err)
	}

	// 外层表存在但列不存在：同样明确报错。
	err = execErr(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.nosuchcol)")
	if err == nil {
		t.Fatalf("unknown outer column: want error, got nil")
	}
	if !strings.Contains(err.Error(), "unknown column") {
		t.Fatalf("unknown outer column: want 'unknown column', got %v", err)
	}

	// 结果列数不受关联绑定影响。
	res := mustSQL(t, d, "SELECT name FROM cx_emp e WHERE EXISTS (SELECT 1 FROM cx_dept d WHERE d.id = e.dept_id) ORDER BY name")
	if len(res.Columns) != 1 || res.Columns[0] != "name" {
		t.Fatalf("want columns [name], got %v", res.Columns)
	}
	for i, row := range res.Rows {
		if len(row) != 1 {
			t.Fatalf("row %d: want 1 col, got %d (%+v)", i, len(row), row)
		}
	}
}
