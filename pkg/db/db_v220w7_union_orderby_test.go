package db_test

// v2.2.0 W7：UNION / UNION ALL（TC-QRY-105）与 ORDER BY 表达式（TC-QRY-106）
// 端到端回归。走完整解析 + 执行链路，覆盖常量段、表段、整体排序分页、
// 算术 / 多键 / 函数表达式，以及表达式排序不得命中索引序快路径。

import (
	"strings"
	"testing"
)

// TestV220W7UnionConstant 常量段的 UNION / UNION ALL 去重语义。
func TestV220W7UnionConstant(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()

	res := mustSQL(t, d, "SELECT 1 AS a UNION SELECT 1")
	if len(res.Rows) != 1 {
		t.Fatalf("UNION dedup: want 1 row, got %d (%+v)", len(res.Rows), res.Rows)
	}
	if len(res.Columns) != 1 || res.Columns[0] != "a" {
		t.Fatalf("UNION columns: want [a], got %v", res.Columns)
	}

	res = mustSQL(t, d, "SELECT 1 AS a UNION ALL SELECT 1")
	if len(res.Rows) != 2 {
		t.Fatalf("UNION ALL: want 2 rows, got %d (%+v)", len(res.Rows), res.Rows)
	}

	// 三段链：UNION ALL 保留重复，末段 UNION 对整体去重。
	res = mustSQL(t, d, "SELECT 1 AS a UNION ALL SELECT 1 UNION SELECT 2")
	if len(res.Rows) != 2 {
		t.Fatalf("UNION chain: want 2 rows, got %d (%+v)", len(res.Rows), res.Rows)
	}
	wantCol(t, d, "SELECT 1 AS a UNION SELECT 2 UNION ALL SELECT 1", 0, "1", "2", "1")
}

// TestV220W7UnionTable 表段集合运算 + 整体 ORDER BY / LIMIT 语义。
func TestV220W7UnionTable(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	mustSQL(t, d, "CREATE TABLE u1 (id INT, name TEXT, PRIMARY KEY (id))")
	mustSQL(t, d, "CREATE TABLE u2 (id INT, name TEXT, PRIMARY KEY (id))")
	mustSQL(t, d, "INSERT INTO u1 (id, name) VALUES (1,'a')")
	mustSQL(t, d, "INSERT INTO u1 (id, name) VALUES (2,'b')")
	mustSQL(t, d, "INSERT INTO u2 (id, name) VALUES (2,'b')")
	mustSQL(t, d, "INSERT INTO u2 (id, name) VALUES (3,'c')")

	// UNION 去重：重叠 id=2 只出现一次，ORDER BY 作用于整体。
	wantCol(t, d, "SELECT id FROM u1 UNION SELECT id FROM u2 ORDER BY id", 0, "1", "2", "3")
	wantCol(t, d, "SELECT id FROM u1 UNION SELECT id FROM u2 ORDER BY id DESC", 0, "3", "2", "1")

	// UNION ALL 保留重复；LIMIT/OFFSET 作用于整体结果。
	wantCol(t, d, "SELECT id FROM u1 UNION ALL SELECT id FROM u2 ORDER BY id", 0, "1", "2", "2", "3")
	wantCol(t, d, "SELECT id FROM u1 UNION ALL SELECT id FROM u2 ORDER BY id DESC LIMIT 3", 0, "3", "2", "2")
	wantCol(t, d, "SELECT id FROM u1 UNION ALL SELECT id FROM u2 ORDER BY id LIMIT 2 OFFSET 1", 0, "2", "2")

	// 列数不一致须显式报错，不得静默截断。
	err := execErr(t, d, "SELECT id FROM u1 UNION SELECT id, name FROM u1")
	if err == nil || !strings.Contains(err.Error(), "different number of columns") {
		t.Fatalf("column count mismatch: want explicit error, got %v", err)
	}

	// 三段表段链 + 表达式整体排序。
	wantCol(t, d, "SELECT id FROM u1 UNION ALL SELECT id FROM u2 UNION SELECT 9 ORDER BY id * -1", 0, "9", "3", "2", "1")
}

// TestV220W7OrderByExpr ORDER BY 表达式（算术 / 多键 / 函数 / 索引列）。
func TestV220W7OrderByExpr(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	mustSQL(t, d, "CREATE TABLE ex (id INT, name TEXT, sal INT, PRIMARY KEY (id))")
	mustSQL(t, d, "INSERT INTO ex (id, name, sal) VALUES (1,'delta',30)")
	mustSQL(t, d, "INSERT INTO ex (id, name, sal) VALUES (2,'alpha',10)")
	mustSQL(t, d, "INSERT INTO ex (id, name, sal) VALUES (3,'charlie',20)")
	mustSQL(t, d, "INSERT INTO ex (id, name, sal) VALUES (4,'bravo',40)")
	mustSQL(t, d, "INSERT INTO ex (id, name, sal) VALUES (5,'echo',10)")

	// 算术表达式 DESC。
	wantCol(t, d, "SELECT id FROM ex ORDER BY sal * 2 DESC", 0, "4", "1", "3", "2", "5")
	// 多键：表达式 + 列 DESC（id%2 升序，偶数 id 在前，组内 id DESC）。
	wantCol(t, d, "SELECT id FROM ex ORDER BY id % 2, id DESC", 0, "4", "2", "5", "3", "1")
	// 函数表达式。
	wantCol(t, d, "SELECT id FROM ex ORDER BY UPPER(name)", 0, "2", "4", "3", "1", "5")
	// 主键列上的表达式不得误用索引升序快路径。
	wantCol(t, d, "SELECT id FROM ex ORDER BY id * 1 DESC", 0, "5", "4", "3", "2", "1")
	// 表达式 + LIMIT 分页。
	wantCol(t, d, "SELECT id FROM ex ORDER BY sal + id DESC LIMIT 2", 0, "4", "1")
	// 裸列排序保持既有语义。
	wantCol(t, d, "SELECT id FROM ex ORDER BY sal DESC", 0, "4", "1", "3", "2", "5")
}

// TestV220W7OrderByExprAgg 聚合结果集上的表达式排序。
func TestV220W7OrderByExprAgg(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	mustSQL(t, d, "CREATE TABLE ex2 (id INT, dept TEXT, sal INT, PRIMARY KEY (id))")
	mustSQL(t, d, "INSERT INTO ex2 (id, dept, sal) VALUES (1,'a',10)")
	mustSQL(t, d, "INSERT INTO ex2 (id, dept, sal) VALUES (2,'a',20)")
	mustSQL(t, d, "INSERT INTO ex2 (id, dept, sal) VALUES (3,'b',50)")
	mustSQL(t, d, "INSERT INTO ex2 (id, dept, sal) VALUES (4,'b',5)")
	mustSQL(t, d, "INSERT INTO ex2 (id, dept, sal) VALUES (5,'c',30)")

	// 聚合别名参与表达式排序：b=55 > a=30 = c=30（同值保持稳定序）。
	wantCol(t, d, "SELECT dept, SUM(sal) AS s FROM ex2 GROUP BY dept ORDER BY s * 1 DESC", 0, "b", "a", "c")
	wantCol(t, d, "SELECT dept, SUM(sal) AS s FROM ex2 GROUP BY dept ORDER BY s * 1 DESC, dept", 0, "b", "a", "c")
	// 聚合结果上的裸列排序保持既有语义。
	wantCol(t, d, "SELECT dept, SUM(sal) AS s FROM ex2 GROUP BY dept ORDER BY s DESC", 0, "b", "a", "c")
	// 分组键列参与表达式排序。
	wantCol(t, d, "SELECT dept FROM ex2 GROUP BY dept ORDER BY LENGTH(dept) DESC, dept", 0, "a", "b", "c")
}

// TestV220W7OrderByExprAggPerm 回归：聚合 + 表达式排序的键序与行内容错位。
// 缺陷成因是排序键按原始行下标预计算、比较器拿到的却是切片位置下标，
// 首次交换后即错位。此处刻意让"分组首见顺序"与"目标顺序"明显不一致、
// 且组数 >= 4，任何错位都会立刻表现为顺序错误。
func TestV220W7OrderByExprAggPerm(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	mustSQL(t, d, "CREATE TABLE ex3 (id INT, dept TEXT, sal DECIMAL(12,2), PRIMARY KEY (id))")
	mustSQL(t, d, "INSERT INTO ex3 (id, dept, sal) VALUES (1,'p1',10000)")
	mustSQL(t, d, "INSERT INTO ex3 (id, dept, sal) VALUES (2,'p2',9000)")
	mustSQL(t, d, "INSERT INTO ex3 (id, dept, sal) VALUES (3,'p3',50)")
	mustSQL(t, d, "INSERT INTO ex3 (id, dept, sal) VALUES (4,'p4',12000)")
	mustSQL(t, d, "INSERT INTO ex3 (id, dept, sal) VALUES (5,'p1',1000)")

	// 求和后 p1=11000, p2=9000, p3=50, p4=12000；降序 p4,p1,p2,p3。
	wantCol(t, d, "SELECT dept, SUM(sal) AS s FROM ex3 GROUP BY dept ORDER BY s * 1 DESC", 0, "p4", "p1", "p2", "p3")
	// 升序 p3,p2,p1,p4（DECIMAL 乘法键不得退化为字符串序）。
	wantCol(t, d, "SELECT dept, SUM(sal) AS s FROM ex3 GROUP BY dept ORDER BY s * 1 ASC", 0, "p3", "p2", "p1", "p4")
	// 表达式键 + 分组键多键混合，表达式为主键。
	wantCol(t, d, "SELECT dept, SUM(sal) AS s FROM ex3 GROUP BY dept ORDER BY s * 1 DESC, dept DESC", 0, "p4", "p1", "p2", "p3")
	// 排序后接 LIMIT，验证重排后行切片仍与原行配对。
	wantCol(t, d, "SELECT dept, SUM(sal) AS s FROM ex3 GROUP BY dept ORDER BY s * 1 DESC LIMIT 2", 0, "p4", "p1")
}
