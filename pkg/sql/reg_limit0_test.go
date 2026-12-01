package sql_test

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.1.2 REG-001 回归：LIMIT 0 是合法分页值，必须返回 0 行，
// 不得再因 “Limit<=0 表示不限” 的旧语义退化为返回全部行。

func setupRegLimit0(t *testing.T, e *sql.Engine) {
	t.Helper()
	mustExec(t, e, "CREATE TABLE r0 (id INT PRIMARY KEY, grp TEXT, val INT)")
	mustExec(t, e, "INSERT INTO r0 (id, grp, val) VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'b', 40)")
}

func TestReg001LimitZeroBasic(t *testing.T) {
	e := newEngine(t)
	setupRegLimit0(t, e)

	queries := []string{
		"SELECT * FROM r0 LIMIT 0",
		"SELECT id FROM r0 WHERE id >= 1 LIMIT 0",
		"SELECT * FROM r0 ORDER BY id LIMIT 0",
		"SELECT * FROM r0 ORDER BY id DESC LIMIT 0",
		"SELECT * FROM r0 ORDER BY val DESC LIMIT 0",
		"SELECT DISTINCT grp FROM r0 LIMIT 0",
		"SELECT * FROM r0 LIMIT 0 OFFSET 1",
		"SELECT * FROM r0 ORDER BY id LIMIT 0 OFFSET 2",
	}
	for _, q := range queries {
		rows := mustRows(t, e, q)
		if len(rows) != 0 {
			t.Fatalf("%s: want 0 rows, got %d (%+v)", q, len(rows), rows)
		}
	}

	// LIMIT 非 0 的既有语义不得回退
	rows := mustRows(t, e, "SELECT * FROM r0 ORDER BY id LIMIT 2")
	if len(rows) != 2 || rows[0][0].I != 1 || rows[1][0].I != 2 {
		t.Fatalf("LIMIT 2: want id 1,2, got %+v", rows)
	}
	rows = mustRows(t, e, "SELECT * FROM r0 ORDER BY id LIMIT 100 OFFSET 1")
	if len(rows) != 3 || rows[0][0].I != 2 {
		t.Fatalf("LIMIT 100 OFFSET 1: want 3 rows from id 2, got %+v", rows)
	}
}

func TestReg001LimitZeroAggregateAndGroup(t *testing.T) {
	e := newEngine(t)
	setupRegLimit0(t, e)

	// 全局聚合 + LIMIT 0：MySQL 语义返回 0 行
	if rows := mustRows(t, e, "SELECT COUNT(*) FROM r0 LIMIT 0"); len(rows) != 0 {
		t.Fatalf("global agg + LIMIT 0: want 0 rows, got %d", len(rows))
	}
	// 分组聚合 + LIMIT 0
	if rows := mustRows(t, e, "SELECT grp, COUNT(*) FROM r0 GROUP BY grp ORDER BY grp LIMIT 0"); len(rows) != 0 {
		t.Fatalf("group by + LIMIT 0: want 0 rows, got %d", len(rows))
	}
	// 聚合 + OFFSET 仍生效（分页作用于结果集，不得在明细行上提前分页）
	rows := mustRows(t, e, "SELECT COUNT(*) FROM r0 LIMIT 100 OFFSET 1")
	if len(rows) != 0 {
		t.Fatalf("global agg + OFFSET 1: want 0 rows, got %d (%+v)", len(rows), rows)
	}
	// 聚合 + LIMIT 不限（分页不得截断聚合输入行）
	rows = mustRows(t, e, "SELECT COUNT(*) FROM r0 LIMIT 100")
	if len(rows) != 1 || rows[0][0].I != 4 {
		t.Fatalf("COUNT(*) LIMIT 100: want 1 row value 4, got %+v", rows)
	}
	rows = mustRows(t, e, "SELECT MAX(val) FROM r0 LIMIT 1 OFFSET 1")
	if len(rows) != 0 {
		t.Fatalf("MAX + LIMIT 1 OFFSET 1: want 0 rows, got %d (%+v)", len(rows), rows)
	}
}

func TestReg001LimitZeroSubqueryAndView(t *testing.T) {
	e := newEngine(t)
	setupRegLimit0(t, e)

	// FROM 子查询含 LIMIT 0
	if rows := mustRows(t, e, "SELECT x.id FROM (SELECT id FROM r0 LIMIT 0) x"); len(rows) != 0 {
		t.Fatalf("subquery LIMIT 0: want 0 rows, got %d", len(rows))
	}
	// 子查询 LIMIT 非 0 不受影响
	if rows := mustRows(t, e, "SELECT x.id FROM (SELECT id FROM r0 ORDER BY id LIMIT 2) x"); len(rows) != 2 {
		t.Fatalf("subquery LIMIT 2: want 2 rows, got %d", len(rows))
	}

	// 视图定义含 LIMIT 0：查询视图返回 0 行
	mustExec(t, e, "CREATE VIEW r0v AS SELECT id, grp FROM r0 LIMIT 0")
	if rows := mustRows(t, e, "SELECT * FROM r0v"); len(rows) != 0 {
		t.Fatalf("view with LIMIT 0: want 0 rows, got %d", len(rows))
	}
	mustExec(t, e, "CREATE VIEW r0v2 AS SELECT id, grp FROM r0 ORDER BY id LIMIT 2")
	if rows := mustRows(t, e, "SELECT * FROM r0v2"); len(rows) != 2 {
		t.Fatalf("view with LIMIT 2: want 2 rows, got %d", len(rows))
	}
}

func TestReg001LimitZeroExplain(t *testing.T) {
	e := newEngine(t)
	setupRegLimit0(t, e)

	// EXPLAIN 遇 LIMIT 0 不应报错，且仍输出计划行
	if rows := mustRows(t, e, "EXPLAIN SELECT * FROM r0 ORDER BY id LIMIT 0"); len(rows) == 0 {
		t.Fatalf("EXPLAIN ... LIMIT 0: want plan rows, got 0")
	}
}
