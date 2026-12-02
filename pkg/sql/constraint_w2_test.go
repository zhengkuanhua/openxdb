package sql_test

// v2.1.3 W2：DDL 列级约束补齐（AUTO_INCREMENT / UNIQUE / DEFAULT）。
// 覆盖：列级 UNIQUE 物化为唯一索引并生效、列级 DEFAULT 缺省填充、
// CURRENT_TIMESTAMP 默认值、自增分配与显式写入后的计数器推进、
// SHOW CREATE TABLE / SHOW INDEX / information_schema.columns 元数据出口。

import (
	"strconv"
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// w2Text 把单元格值渲染成文本，便于跨 INT/DECIMAL/TEXT 统一断言。
func w2Text(v sql.Value) string {
	switch v.Kind {
	case "INT":
		return strconv.FormatInt(v.I, 10)
	case "DECIMAL":
		if v.S != "" {
			return v.S
		}
		return strconv.FormatInt(v.I, 10)
	}
	return v.S
}

func w2Val(t *testing.T, e *sql.Engine, stmt string) string {
	t.Helper()
	rows := mustRows(t, e, stmt)
	if len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("want single cell, got %v", rows)
	}
	return w2Text(rows[0][0])
}

// TestW2ColumnUnique 列级 UNIQUE 建表即生效：重复值报唯一键冲突，唯一索引可查。
func TestW2ColumnUnique(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE users (id INT, email TEXT UNIQUE, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO users (id, email) VALUES (1, 'a@x.com')")
	// 同值不同主键 → 唯一键冲突。
	mustErr(t, e, "INSERT INTO users (id, email) VALUES (2, 'a@x.com')", "duplicate")
	// 不同值正常写入。
	mustExec(t, e, "INSERT INTO users (id, email) VALUES (3, 'b@x.com')")
	if got := w2Val(t, e, "SELECT COUNT(*) FROM users"); got != "2" {
		t.Fatalf("want 2 rows, got %s", got)
	}
	// 唯一索引已物化：SHOW INDEX 中 Unique=YES。
	rows := mustRows(t, e, "SHOW INDEX FROM users")
	found := false
	for _, r := range rows {
		if r[1].S == "uniq_email" {
			found = true
			if r[4].S != "YES" {
				t.Fatalf("uniq_email should be unique, got %v", r)
			}
		}
	}
	if !found {
		t.Fatalf("column-level UNIQUE not materialized as index: %v", rows)
	}
	// UNIQUE KEY 写法等价。
	mustExec(t, e, "CREATE TABLE u2 (id INT, code TEXT UNIQUE KEY, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO u2 (id, code) VALUES (1, 'k1')")
	mustErr(t, e, "INSERT INTO u2 (id, code) VALUES (2, 'k1')", "duplicate")
}

// TestW2ColumnDefault 列级 DEFAULT 字面量在缺省插入时生效（TEXT / INT / DECIMAL）。
func TestW2ColumnDefault(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE cfg (id INT, name TEXT DEFAULT 'anon', qty INT DEFAULT 7, price DECIMAL(10,2) DEFAULT 1.50, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO cfg (id) VALUES (1)")
	if got := w2Val(t, e, "SELECT name FROM cfg WHERE id = 1"); got != "anon" {
		t.Fatalf("want anon, got %s", got)
	}
	if got := w2Val(t, e, "SELECT qty FROM cfg WHERE id = 1"); got != "7" {
		t.Fatalf("want 7, got %s", got)
	}
	if got := w2Val(t, e, "SELECT price FROM cfg WHERE id = 1"); got != "1.50" {
		t.Fatalf("want 1.50, got %s", got)
	}
	// 显式给值优先于 DEFAULT。
	mustExec(t, e, "INSERT INTO cfg (id, name, qty) VALUES (2, 'self', 9)")
	if got := w2Val(t, e, "SELECT name FROM cfg WHERE id = 2"); got != "self" {
		t.Fatalf("want self, got %s", got)
	}
	if got := w2Val(t, e, "SELECT qty FROM cfg WHERE id = 2"); got != "9" {
		t.Fatalf("want 9, got %s", got)
	}
	// 未声明 DEFAULT 的列仍回退类型零值。
	mustExec(t, e, "CREATE TABLE z (id INT, note TEXT, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO z (id) VALUES (1)")
	if got := w2Val(t, e, "SELECT note FROM z WHERE id = 1"); got != "" {
		t.Fatalf("want empty note, got %q", got)
	}
}

// TestW2DefaultCurrentTimestamp DATE 列 DEFAULT CURRENT_TIMESTAMP 在插入时刻求值。
func TestW2DefaultCurrentTimestamp(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE logs (id INT, created DATE DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO logs (id) VALUES (1)")
	got := w2Val(t, e, "SELECT created FROM logs WHERE id = 1")
	if len(got) < 10 || !strings.HasPrefix(got, "20") {
		t.Fatalf("want timestamp-like default, got %q", got)
	}
}

// TestW2AutoIncrement 自增列缺省分配；显式写入更大值后计数器推进不回落。
func TestW2AutoIncrement(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE seq (id INT AUTO_INCREMENT PRIMARY KEY, v TEXT)")
	mustExec(t, e, "INSERT INTO seq (v) VALUES ('a')")
	mustExec(t, e, "INSERT INTO seq (v) VALUES ('b')")
	if got := w2Val(t, e, "SELECT id FROM seq WHERE v = 'a'"); got != "1" {
		t.Fatalf("want id 1, got %s", got)
	}
	if got := w2Val(t, e, "SELECT id FROM seq WHERE v = 'b'"); got != "2" {
		t.Fatalf("want id 2, got %s", got)
	}
	// 显式插入 100 后，缺省插入应从 101 继续（不回落产生主键冲突）。
	mustExec(t, e, "INSERT INTO seq (id, v) VALUES (100, 'big')")
	mustExec(t, e, "INSERT INTO seq (v) VALUES ('c')")
	if got := w2Val(t, e, "SELECT id FROM seq WHERE v = 'c'"); got != "101" {
		t.Fatalf("want id 101 after explicit 100, got %s", got)
	}
}

// TestW2ShowCreateAndInfoSchema 元数据出口：SHOW CREATE TABLE 回放 DEFAULT/AUTO_INCREMENT，
// information_schema.columns 暴露 COLUMN_DEFAULT / EXTRA / COLUMN_KEY。
func TestW2ShowCreateAndInfoSchema(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE meta (id INT AUTO_INCREMENT PRIMARY KEY, code TEXT UNIQUE DEFAULT 'x', created DATE DEFAULT CURRENT_TIMESTAMP)")
	ddlRows := mustRows(t, e, "SHOW CREATE TABLE meta")
	if len(ddlRows) != 1 || len(ddlRows[0]) != 2 {
		t.Fatalf("SHOW CREATE TABLE: want single row of 2 cols, got %v", ddlRows)
	}
	ddl := w2Text(ddlRows[0][1])
	for _, want := range []string{"AUTO_INCREMENT", "DEFAULT 'x'", "DEFAULT CURRENT_TIMESTAMP", "UNIQUE KEY `uniq_code`"} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("SHOW CREATE TABLE missing %q:\n%s", want, ddl)
		}
	}
	if got := w2Val(t, e, "SELECT COLUMN_DEFAULT FROM information_schema.columns WHERE TABLE_NAME = 'meta' AND COLUMN_NAME = 'code'"); got != "x" {
		t.Fatalf("want column default x, got %q", got)
	}
	if got := w2Val(t, e, "SELECT EXTRA FROM information_schema.columns WHERE TABLE_NAME = 'meta' AND COLUMN_NAME = 'id'"); got != "auto_increment" {
		t.Fatalf("want auto_increment extra, got %q", got)
	}
	if got := w2Val(t, e, "SELECT COLUMN_KEY FROM information_schema.columns WHERE TABLE_NAME = 'meta' AND COLUMN_NAME = 'code'"); got != "UNI" {
		t.Fatalf("want UNI key, got %q", got)
	}
	if got := w2Val(t, e, "SELECT COLUMN_DEFAULT FROM information_schema.columns WHERE TABLE_NAME = 'meta' AND COLUMN_NAME = 'created'"); got != "CURRENT_TIMESTAMP" {
		t.Fatalf("want CURRENT_TIMESTAMP default, got %q", got)
	}
}
