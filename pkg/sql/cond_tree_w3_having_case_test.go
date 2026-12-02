package sql_test

// v2.1.3 W3 后续：HAVING 与 CASE WHEN 分支条件由 AND 平面升级为条件表达式树。
// 覆盖：HAVING 的 OR / NOT / 括号 / 与聚合混合；CASE WHEN 的 OR / NOT / 括号；
// 以及两侧纯 AND 场景的零回归与无聚合 HAVING 的聚合报错保持。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// setupSales 分组聚合样本：a(count2,sum30) b(2,35) c(2,55) d(1,1)。
func setupSales(t *testing.T, e *sql.Engine) {
	t.Helper()
	mustExec(t, e, "CREATE TABLE sales (id INT, grp TEXT, amt INT, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO sales (id, grp, amt) VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'b', 5), (5, 'c', 5), (6, 'c', 50), (7, 'd', 1)")
}

func w3Want(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("want %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("want %v, got %v", want, got)
		}
	}
}

// TestW3HavingFlatRegression 纯 AND 的 HAVING 保持历史平面语义。
func TestW3HavingFlatRegression(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT grp FROM sales GROUP BY grp HAVING COUNT(*) >= 2 AND SUM(amt) > 20")
	w3Want(t, w3Col(t, rows, 0), "a", "b", "c")
}

// TestW3HavingOr HAVING 中的 OR 并集（聚合条件与非聚合分组列条件混用）。
func TestW3HavingOr(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT grp FROM sales GROUP BY grp HAVING SUM(amt) > 50 OR COUNT(*) = 1")
	w3Want(t, w3Col(t, rows, 0), "c", "d")
}

// TestW3HavingParenGroup 括号条件组 + AND 结合。
func TestW3HavingParenGroup(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT grp FROM sales GROUP BY grp HAVING (SUM(amt) > 50 OR COUNT(*) = 1) AND grp != 'd'")
	w3Want(t, w3Col(t, rows, 0), "c")
}

// TestW3HavingNot HAVING 中的 NOT（含 NOT + AND 组合）。
func TestW3HavingNot(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT grp FROM sales GROUP BY grp HAVING NOT (SUM(amt) > 30)")
	w3Want(t, w3Col(t, rows, 0), "a", "d")
	rows = mustRows(t, e, "SELECT grp FROM sales GROUP BY grp HAVING NOT grp = 'a' AND SUM(amt) >= 35")
	w3Want(t, w3Col(t, rows, 0), "b", "c")
}

// TestW3HavingGlobalAgg 无 GROUP BY 的全局聚合 HAVING 同样支持条件树。
func TestW3HavingGlobalAgg(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT COUNT(*) FROM sales HAVING COUNT(*) > 0 OR SUM(amt) > 999")
	if len(rows) != 1 || rows[0][0].I != 7 {
		t.Fatalf("global agg OR: want 1 row count=7, got %+v", rows)
	}
	rows = mustRows(t, e, "SELECT COUNT(*) FROM sales HAVING COUNT(*) > 100 AND SUM(amt) > 0")
	if len(rows) != 0 {
		t.Fatalf("global agg AND: want 0 rows, got %+v", rows)
	}
}

// TestW3HavingNoAggRowFilter 无聚合 HAVING 等价行过滤：树化后语义保持，聚合调用仍报错。
func TestW3HavingNoAggRowFilter(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT id FROM sales HAVING amt > 40 OR id = 1")
	if !w3SameInts(w3Int(t, rows, 0), 1, 6) {
		t.Fatalf("row filter OR: want {1,6}, got %v", w3Int(t, rows, 0))
	}
	mustErr(t, e, "SELECT id FROM sales HAVING COUNT(*) > 0", "aggregate in HAVING requires")
}

// TestW3CaseWhenFlatRegression CASE WHEN 纯 AND 分支条件零回归。
func TestW3CaseWhenFlatRegression(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT CASE WHEN id > 1 AND id < 4 THEN 'in' ELSE 'out' END FROM sales")
	w3Want(t, w3Col(t, rows, 0), "out", "in", "in", "out", "out", "out", "out")
}

// TestW3CaseWhenOrNot CASE WHEN 分支条件支持 OR / NOT / 括号。
func TestW3CaseWhenOrNot(t *testing.T) {
	e := newEngine(t)
	setupSales(t, e)
	rows := mustRows(t, e, "SELECT CASE WHEN amt > 40 OR id = 1 THEN 'hi' WHEN NOT amt >= 20 THEN 'lo' ELSE 'mid' END FROM sales")
	w3Want(t, w3Col(t, rows, 0), "hi", "mid", "mid", "lo", "lo", "hi", "lo")
	rows = mustRows(t, e, "SELECT CASE WHEN (amt = 50 OR amt = 1) AND grp = 'c' THEN 'x' ELSE 'y' END FROM sales")
	w3Want(t, w3Col(t, rows, 0), "y", "y", "y", "y", "y", "x", "y")
}
