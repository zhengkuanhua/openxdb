package sql_test

// v2.1.3 W3 条件表达式树：OR / NOT / 括号条件组 / IS NULL / EXISTS 关联子查询的
// 端到端语义用例。对应 KNOWN_LIMITATIONS 第 7 章：TC-QRY-101(OR)、TC-QRY-102(IS NULL)、
// TC-QRY-103(NOT)、TC-QRY-104(括号条件组)、TC-QRY-107(EXISTS 关联子查询)。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

func w3Col(t *testing.T, rows [][]sql.Value, idx int) []string {
	t.Helper()
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r[idx].S)
	}
	return out
}

func w3Int(t *testing.T, rows [][]sql.Value, idx int) []int64 {
	t.Helper()
	out := make([]int64, 0, len(rows))
	for _, r := range rows {
		out = append(out, r[idx].I)
	}
	return out
}

func w3SameInts(got []int64, want ...int64) bool {
	if len(got) != len(want) {
		return false
	}
	seen := map[int64]int{}
	for _, v := range got {
		seen[v]++
	}
	for _, v := range want {
		seen[v]--
	}
	for _, c := range seen {
		if c != 0 {
			return false
		}
	}
	return true
}

// TestW3OrBasic OR 两侧并集（主键列出现于 OR 分支时不得退化为点查）。
func TestW3OrBasic(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)
	rows := mustRows(t, e, "SELECT id FROM users WHERE id = 1 OR name = 'bob'")
	if !w3SameInts(w3Int(t, rows, 0), 1, 2) {
		t.Fatalf("OR: want {1,2}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3AndOrPrecedence AND 优先级高于 OR：a OR b AND c == a OR (b AND c)。
func TestW3AndOrPrecedence(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)
	// age = 30 OR age = 25 AND name = 'zzz' → 仅 alice(30)；若 OR 优先则 alice+bob。
	rows := mustRows(t, e, "SELECT id FROM users WHERE age = 30 OR age = 25 AND name = 'zzz'")
	if !w3SameInts(w3Int(t, rows, 0), 1) {
		t.Fatalf("AND/OR precedence: want {1}, got %v", w3Int(t, rows, 0))
	}
	// 加括号改变结合： (age = 30 OR age = 25) AND name = 'bob' → 仅 bob。
	rows = mustRows(t, e, "SELECT id FROM users WHERE (age = 30 OR age = 25) AND name = 'bob'")
	if !w3SameInts(w3Int(t, rows, 0), 2) {
		t.Fatalf("paren group: want {2}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3NestedGroup 多层括号与 AND/OR 混合。
func TestW3NestedGroup(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)
	rows := mustRows(t, e, "SELECT id FROM users WHERE (age >= 25 AND (name = 'alice' OR name = 'carol')) OR id = 2")
	if !w3SameInts(w3Int(t, rows, 0), 1, 2, 3) {
		t.Fatalf("nested: want {1,2,3}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3NotPredicate NOT 条件（含 NOT 括号组与否定谓词）。
func TestW3NotPredicate(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)
	rows := mustRows(t, e, "SELECT id FROM users WHERE NOT id = 1")
	if !w3SameInts(w3Int(t, rows, 0), 2, 3) {
		t.Fatalf("NOT cond: want {2,3}, got %v", w3Int(t, rows, 0))
	}
	rows = mustRows(t, e, "SELECT id FROM users WHERE NOT (id = 1 OR id = 2)")
	if !w3SameInts(w3Int(t, rows, 0), 3) {
		t.Fatalf("NOT group: want {3}, got %v", w3Int(t, rows, 0))
	}
	rows = mustRows(t, e, "SELECT id FROM users WHERE id NOT IN (1, 2)")
	if !w3SameInts(w3Int(t, rows, 0), 3) {
		t.Fatalf("NOT IN: want {3}, got %v", w3Int(t, rows, 0))
	}
	rows = mustRows(t, e, "SELECT id FROM users WHERE name NOT LIKE 'a%'")
	if !w3SameInts(w3Int(t, rows, 0), 2, 3) {
		t.Fatalf("NOT LIKE: want {2,3}, got %v", w3Int(t, rows, 0))
	}
	rows = mustRows(t, e, "SELECT id FROM users WHERE age NOT BETWEEN 26 AND 40")
	if !w3SameInts(w3Int(t, rows, 0), 2) {
		t.Fatalf("NOT BETWEEN: want {2}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3BetweenAndInternal BETWEEN 内的 AND 不得被条件组解析吞掉。
func TestW3BetweenAndInternal(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)
	rows := mustRows(t, e, "SELECT id FROM users WHERE age BETWEEN 25 AND 30 AND name = 'alice'")
	if !w3SameInts(w3Int(t, rows, 0), 1) {
		t.Fatalf("BETWEEN+AND: want {1}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3IsNull IS NULL / IS NOT NULL（TC-QRY-102）。
func TestW3IsNull(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE tn (id INT, tag TEXT, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO tn (id, tag) VALUES (1, 'x'), (2, 'y'), (3, 'z')")
	mustExec(t, e, "UPDATE tn SET tag = NULL WHERE id = 2")

	rows := mustRows(t, e, "SELECT id FROM tn WHERE tag IS NULL")
	if !w3SameInts(w3Int(t, rows, 0), 2) {
		t.Fatalf("IS NULL: want {2}, got %v", w3Int(t, rows, 0))
	}
	rows = mustRows(t, e, "SELECT id FROM tn WHERE tag IS NOT NULL")
	if !w3SameInts(w3Int(t, rows, 0), 1, 3) {
		t.Fatalf("IS NOT NULL: want {1,3}, got %v", w3Int(t, rows, 0))
	}
	// IS NULL 与 OR 组合。
	rows = mustRows(t, e, "SELECT id FROM tn WHERE tag IS NULL OR id = 1")
	if !w3SameInts(w3Int(t, rows, 0), 1, 2) {
		t.Fatalf("IS NULL OR: want {1,2}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3OrWithIndex 有索引（主键）时 OR 不得退化为单条件点查。
func TestW3OrWithIndex(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE ti (id INT, v INT, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO ti (id, v) VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
	mustExec(t, e, "CREATE INDEX idx_ti_v ON ti (v)")

	rows := mustRows(t, e, "SELECT id FROM ti WHERE v = 10 OR v = 40")
	if !w3SameInts(w3Int(t, rows, 0), 1, 4) {
		t.Fatalf("OR over index: want {1,4}, got %v", w3Int(t, rows, 0))
	}
	// OR 与索引条件混合：id = 2 OR v = 30。
	rows = mustRows(t, e, "SELECT id FROM ti WHERE id = 2 OR v = 30")
	if !w3SameInts(w3Int(t, rows, 0), 2, 3) {
		t.Fatalf("OR pk+idx: want {2,3}, got %v", w3Int(t, rows, 0))
	}
	// NOT + 索引列。
	rows = mustRows(t, e, "SELECT id FROM ti WHERE NOT v = 20")
	if !w3SameInts(w3Int(t, rows, 0), 1, 3, 4) {
		t.Fatalf("NOT over index: want {1,3,4}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3OrInUpdateDelete 非 SELECT 的 DML 也走条件树（UPDATE/DELETE 的 WHERE）。
func TestW3OrInUpdateDelete(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)
	mustExec(t, e, "UPDATE users SET age = 99 WHERE id = 1 OR name = 'bob'")
	rows := mustRows(t, e, "SELECT id FROM users WHERE age = 99")
	if !w3SameInts(w3Int(t, rows, 0), 1, 2) {
		t.Fatalf("UPDATE OR: want {1,2}, got %v", w3Int(t, rows, 0))
	}
	mustExec(t, e, "DELETE FROM users WHERE id = 1 OR id = 2")
	rows = mustRows(t, e, "SELECT id FROM users")
	if !w3SameInts(w3Int(t, rows, 0), 3) {
		t.Fatalf("DELETE OR: want {3}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3FlatWhereUnchanged 纯 AND 条件仍保持历史平面表示（Root 为空，零回归保障）。
func TestW3FlatWhereUnchanged(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)
	rows := mustRows(t, e, "SELECT id FROM users WHERE age >= 25 AND age <= 30 AND name = 'alice'")
	if !w3SameInts(w3Int(t, rows, 0), 1) {
		t.Fatalf("flat AND: want {1}, got %v", w3Int(t, rows, 0))
	}
}

// TestW3ViewOrCheckOption 视图定义含 OR 时，CHECK OPTION 必须按完整条件树校验：
// 两个分支都不满足的写入要被拒绝（条件树未随 Conds 规范化时会漏判放行）。
func TestW3ViewOrCheckOption(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t (id INT PRIMARY KEY, score INT)")
	mustExec(t, e, "INSERT INTO t (id, score) VALUES (1, 10), (2, 50)")
	mustExec(t, e, "CREATE VIEW v AS SELECT id, score FROM t WHERE score < 20 OR score > 40 WITH CHECK OPTION")
	mustExec(t, e, "INSERT INTO v (id, score) VALUES (3, 15)")
	mustExec(t, e, "INSERT INTO v (id, score) VALUES (4, 45)")
	mustErr(t, e, "INSERT INTO v (id, score) VALUES (5, 30)", "CHECK OPTION failed 'v'")
	got := w3Int(t, mustRows(t, e, "SELECT id FROM v"), 0)
	if !w3SameInts(got, 1, 2, 3, 4) {
		t.Fatalf("view with OR: got %v, want [1 2 3 4]", got)
	}
}

// TestW3OrWithSubquery OR 分支内含 IN 子查询（验证子查询预计算缓存键仍指向树叶子）。
func TestW3OrWithSubquery(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE a (id INT PRIMARY KEY, v INT)")
	mustExec(t, e, "CREATE TABLE b (id INT PRIMARY KEY)")
	mustExec(t, e, "INSERT INTO a (id, v) VALUES (1, 10), (2, 20), (3, 30)")
	mustExec(t, e, "INSERT INTO b (id) VALUES (1), (3)")
	got := w3Int(t, mustRows(t, e, "SELECT id FROM a WHERE id IN (SELECT id FROM b) OR v = 20"), 0)
	if !w3SameInts(got, 1, 2, 3) {
		t.Fatalf("OR + IN subquery: got %v, want [1 2 3]", got)
	}
}

// TestW3InfoSchemaOrRejected 信息目录只支持 AND 平面，OR 必须显式报错而非静默按 AND 返回错集。
func TestW3InfoSchemaOrRejected(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t (id INT PRIMARY KEY)")
	mustErr(t, e, "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_NAME = 't' OR TABLE_NAME = 'x'",
		"information_schema: OR/NOT conditions are not supported yet")
	if rows := mustRows(t, e, "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_NAME = 't'"); len(rows) != 1 {
		t.Fatalf("flat info schema where: got %d row(s), want 1", len(rows))
	}
}
