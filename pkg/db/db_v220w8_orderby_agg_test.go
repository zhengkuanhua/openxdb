package db_test

// v2.2.0 W8：ORDER BY 直接书写聚合函数（TC-QRY-114）端到端回归。
// 覆盖"聚合不在 SELECT 列表"的主场景、聚合与表达式组合、多键混合、
// SELECT 聚合与 ORDER BY 聚合一致、结果列数不泄漏隐藏列，以及
// WHERE 位置仍拒绝聚合函数的守卫回归。

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/db"
)

// seedOrderByAgg 建表并灌入三组数据：
//
//	alice: 3000,5000       -> SUM 8000 COUNT 2
//	bob:   2000,4000       -> SUM 6000 COUNT 2
//	carol: 1000,6000,2000  -> SUM 9000 COUNT 3
func seedOrderByAgg(t *testing.T, d *db.DB) {
	t.Helper()
	mustSQL(t, d, "CREATE TABLE ob_emp (id INT, name TEXT, sal INT, PRIMARY KEY (id))")
	mustSQL(t, d, "INSERT INTO ob_emp (id, name, sal) VALUES (1,'alice',3000)")
	mustSQL(t, d, "INSERT INTO ob_emp (id, name, sal) VALUES (2,'bob',2000)")
	mustSQL(t, d, "INSERT INTO ob_emp (id, name, sal) VALUES (3,'alice',5000)")
	mustSQL(t, d, "INSERT INTO ob_emp (id, name, sal) VALUES (4,'carol',1000)")
	mustSQL(t, d, "INSERT INTO ob_emp (id, name, sal) VALUES (5,'bob',4000)")
	mustSQL(t, d, "INSERT INTO ob_emp (id, name, sal) VALUES (6,'carol',6000)")
	mustSQL(t, d, "INSERT INTO ob_emp (id, name, sal) VALUES (7,'carol',2000)")
}

// TestV220W8OrderByAggHidden 聚合不在 SELECT 列表时仍可作排序键（TC-QRY-114 主场景）。
func TestV220W8OrderByAggHidden(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedOrderByAgg(t, d)

	// 主场景：SELECT 只有 name，ORDER BY SUM(sal) DESC。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) DESC", 0,
		"carol", "alice", "bob")
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) ASC", 0,
		"bob", "alice", "carol")
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) DESC LIMIT 2", 0,
		"carol", "alice")

	// 隐藏列不得泄漏到结果列。
	res := mustSQL(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) DESC")
	if len(res.Columns) != 1 || res.Columns[0] != "name" {
		t.Fatalf("hidden agg column leaked: want columns [name], got %v", res.Columns)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("want 3 groups, got %d", len(res.Rows))
	}
	for i, row := range res.Rows {
		if len(row) != 1 {
			t.Fatalf("row %d: want 1 col, got %d (%+v)", i, len(row), row)
		}
	}

	// COUNT(*) 作排序键。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY COUNT(*) DESC, name ASC", 0,
		"carol", "alice", "bob")

	// MAX / MIN / AVG 作排序键。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY MAX(sal) DESC", 0,
		"carol", "alice", "bob")
	// MIN：alice 3000 / bob 2000 / carol 1000，升序即 carol < bob < alice。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY MIN(sal) ASC", 0,
		"carol", "bob", "alice")
	// AVG：alice 4000 / bob 3000 / carol 3000（bob 与 carol 并列，靠第二键定序）。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY AVG(sal) DESC, name ASC", 0,
		"alice", "bob", "carol")
}

// TestV220W8OrderByAggExpr 聚合与算术表达式组合、多键混合。
func TestV220W8OrderByAggExpr(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedOrderByAgg(t, d)

	// 聚合参与表达式：SUM(sal)*1，与裸聚合排序等价。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) * 1 DESC", 0,
		"carol", "alice", "bob")
	// 聚合与其它聚合组合：SUM/COUNT 比例作键（降序 -> alice 4000 最高）。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) - COUNT(*) * 100 DESC", 0,
		"carol", "alice", "bob")
	// 多键：先聚合 DESC，再普通列 ASC。
	wantCol(t, d, "SELECT name, COUNT(*) AS c FROM ob_emp GROUP BY name ORDER BY SUM(sal) DESC, name ASC", 0,
		"carol", "alice", "bob")
	// 聚合键 + LIMIT/OFFSET。
	wantCol(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) ASC LIMIT 2 OFFSET 1", 0,
		"alice", "carol")
}

// TestV220W8OrderByAggConsistent SELECT 聚合与 ORDER BY 聚合并存时结果一致。
func TestV220W8OrderByAggConsistent(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedOrderByAgg(t, d)

	// 同一聚合既在 SELECT 又在 ORDER BY：按别名位置确认取值一致。
	res := mustSQL(t, d, "SELECT name, SUM(sal) AS s FROM ob_emp GROUP BY name ORDER BY SUM(sal) DESC")
	if len(res.Columns) != 2 {
		t.Fatalf("want 2 columns, got %v", res.Columns)
	}
	parts := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		parts = append(parts, row[1].String())
	}
	if got := strings.Join(parts, "|"); got != "9000|8000|6000" {
		t.Fatalf("SUM column: want 9000|8000|6000, got %s", got)
	}
	// 别名排序与聚合排序应一致。
	wantCol(t, d, "SELECT name AS n, SUM(sal) AS s FROM ob_emp GROUP BY name ORDER BY s DESC", 0,
		"carol", "alice", "bob")
	// ORDER BY 聚合与 EXISTS/无需分组混排时列数仍为 SELECT 列数。
	res = mustSQL(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(sal) DESC, name DESC")
	if len(res.Rows) != 3 || len(res.Rows[0]) != 1 {
		t.Fatalf("multi-key agg order: want 3x1, got %+v", res.Rows)
	}
}

// TestV220W8OrderByAggGuard 非 ORDER BY 位置的聚合函数仍被拒绝。
func TestV220W8OrderByAggGuard(t *testing.T) {
	d, _ := openNode(t, "node-a")
	defer d.Close()
	seedOrderByAgg(t, d)

	// WHERE 位置：保持 M3 现有报错口径，不得因 W8 放开而通过。
	err := execErr(t, d, "SELECT name FROM ob_emp WHERE SUM(sal) > 100 GROUP BY name")
	if err == nil {
		t.Fatalf("aggregate in WHERE: want explicit error, got nil")
	}
	if !strings.Contains(err.Error(), "only allowed in SELECT list") {
		t.Fatalf("aggregate in WHERE: want 'only allowed in SELECT list', got %v", err)
	}

	// ORDER BY 中的窗口排名函数仍须 OVER 子句，不能当作聚合排序键。
	if err := execErr(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY ROW_NUMBER()"); err == nil {
		t.Fatalf("ROW_NUMBER() without OVER: want error, got nil")
	}

	// 聚合排序键引用不存在的列须报错，不得静默返回空结果。
	if err := execErr(t, d, "SELECT name FROM ob_emp GROUP BY name ORDER BY SUM(nosuchcol)"); err == nil {
		t.Fatalf("SUM(nosuchcol): want error, got nil")
	}

	// 无 GROUP BY 且 SELECT 不含聚合：ORDER BY 聚合必须明确拒绝，
	// 不得落到标量函数求值分支报出 "unsupported JSON function"。
	err = execErr(t, d, "SELECT name FROM ob_emp ORDER BY SUM(sal) DESC")
	if err == nil {
		t.Fatalf("ORDER BY aggregate without GROUP BY: want error, got nil")
	}
	if !strings.Contains(err.Error(), "requires GROUP BY") {
		t.Fatalf("ORDER BY aggregate without GROUP BY: want 'requires GROUP BY', got %v", err)
	}

	// 无 GROUP BY 但 SELECT 含聚合属隐式单组，结果恒为一行，
	// 聚合排序键对定序无意义，应正常返回而不报错。
	wantCol(t, d, "SELECT SUM(sal) AS s FROM ob_emp ORDER BY COUNT(*)", 0, "23000")
}
