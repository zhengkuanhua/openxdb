package sql_test

// v2.1.4 W6：SHOW STATUS 与 SHOW PROCEDURE STATUS 集成测试（对应 TC-SES-102 / TC-PROC-105）。
// 覆盖：结果集列序与真实数据源取值、LIKE 过滤、GLOBAL/SESSION 作用域等价、
// 过程清单标准 11 列、Created/Modified 时间戳，以及 SHOW PROCEDURE 缺 STATUS 的语法报错。

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// procStatusCols SHOW PROCEDURE STATUS 期望列序（MySQL 8.0 口径）。
var procStatusCols = []string{
	"Db", "Name", "Type", "Definer", "Modified", "Created",
	"Security_type", "Comment", "character_set_client",
	"collation_connection", "Database Collation",
}

// colNames 取结果集首列值序列（用于跨语句比对变量清单）。
func colNames(rows [][]sql.Value) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r[0].String())
	}
	return out
}

// TestShowStatusResultSet SHOW STATUS 返回 Variable_name/Value 两列，行按变量名字典序稳定输出。
func TestShowStatusResultSet(t *testing.T) {
	e := newEngine(t)
	res := mustExec(t, e, "SHOW STATUS")
	if len(res.Columns) != 2 || res.Columns[0] != "Variable_name" || res.Columns[1] != "Value" {
		t.Fatalf("SHOW STATUS columns = %v", res.Columns)
	}
	got := map[string]string{}
	for _, r := range res.Rows {
		got[r[0].String()] = r[1].String()
	}
	for _, k := range []string{
		"Version", "Threads_connected", "Queries", "Slow_queries", "Open_tables",
		"Com_commit", "Com_rollback", "OpenXDB_region_count", "OpenXDB_binlog_lsn",
		"OpenXDB_query_cache_enabled", "Qcache_hits", "Qcache_misses",
		"OpenXDB_storage_bytes", "OpenXDB_connection_id",
	} {
		if _, ok := got[k]; !ok {
			t.Fatalf("SHOW STATUS missing variable %q: %v", k, got)
		}
	}
	if !strings.Contains(got["Version"], "OpenXDB") {
		t.Fatalf("Version should carry server version string, got %q", got["Version"])
	}
	if v := got["OpenXDB_query_cache_enabled"]; v != "on" && v != "off" {
		t.Fatalf("query cache flag = %q", v)
	}
	names := colNames(res.Rows)
	for i := 1; i < len(names); i++ {
		if names[i] < names[i-1] {
			t.Fatalf("SHOW STATUS rows not sorted: %q after %q", names[i], names[i-1])
		}
	}
}

// TestShowStatusLikeFilter SHOW STATUS LIKE 仅返回匹配变量（% 通配、纯字面量、无匹配）。
func TestShowStatusLikeFilter(t *testing.T) {
	e := newEngine(t)
	rows := mustRows(t, e, "SHOW STATUS LIKE 'Qcache%'")
	if len(rows) != 2 {
		t.Fatalf("SHOW STATUS LIKE 'Qcache%%': want 2 rows (hits/misses), got %d", len(rows))
	}
	for _, r := range rows {
		if !strings.HasPrefix(r[0].String(), "Qcache") {
			t.Fatalf("unexpected variable %q for LIKE 'Qcache%%'", r[0].String())
		}
	}
	rows = mustRows(t, e, "SHOW STATUS LIKE 'Version'")
	if len(rows) != 1 || rows[0][0].String() != "Version" {
		t.Fatalf("SHOW STATUS LIKE 'Version' = %v", colNames(rows))
	}
	if rows := mustRows(t, e, "SHOW STATUS LIKE 'NoSuchVariable%'"); len(rows) != 0 {
		t.Fatalf("SHOW STATUS LIKE unmatched: want 0 rows, got %d", len(rows))
	}
}

// TestShowStatusScopeEquivalence SHOW GLOBAL/SESSION STATUS 与 SHOW STATUS 变量清单一致。
func TestShowStatusScopeEquivalence(t *testing.T) {
	e := newEngine(t)
	base := colNames(mustRows(t, e, "SHOW STATUS"))
	global := colNames(mustRows(t, e, "SHOW GLOBAL STATUS"))
	session := colNames(mustRows(t, e, "SHOW SESSION STATUS"))
	if len(base) != len(global) || len(base) != len(session) {
		t.Fatalf("scope row count mismatch: SHOW STATUS=%d GLOBAL=%d SESSION=%d", len(base), len(global), len(session))
	}
	if strings.Join(base, ",") != strings.Join(global, ",") || strings.Join(base, ",") != strings.Join(session, ",") {
		t.Fatalf("scope variable lists differ: base=%v global=%v session=%v", base, global, session)
	}
	// 作用域 + LIKE 组合可用。
	if rows := mustRows(t, e, "SHOW GLOBAL STATUS LIKE 'Version%'"); len(rows) != 2 {
		t.Fatalf("SHOW GLOBAL STATUS LIKE 'Version%%': want 2 rows (Version/Version_comment), got %d", len(rows))
	}
}

// TestShowProcedureStatusEmpty 空过程目录：标准 11 列 + 零行。
func TestShowProcedureStatusEmpty(t *testing.T) {
	e := newEngine(t)
	res := mustExec(t, e, "SHOW PROCEDURE STATUS")
	if len(res.Columns) != len(procStatusCols) {
		t.Fatalf("columns = %v, want %d columns", res.Columns, len(procStatusCols))
	}
	for i, want := range procStatusCols {
		if res.Columns[i] != want {
			t.Fatalf("column[%d] = %q, want %q (full: %v)", i, res.Columns[i], want, res.Columns)
		}
	}
	if len(res.Rows) != 0 {
		t.Fatalf("empty catalog: want 0 rows, got %d", len(res.Rows))
	}
}

// TestShowProcedureStatusRows CREATE PROCEDURE 后清单可见，元数据列取值正确。
func TestShowProcedureStatusRows(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE users (id INT, name TEXT, age INT, PRIMARY KEY (id))")
	mustExec(t, e, "CREATE PROCEDURE p_ins BEGIN INSERT INTO users (id, name, age) VALUES (4, 'dave', 40); END")

	res := mustExec(t, e, "SHOW PROCEDURE STATUS")
	if len(res.Rows) != 1 {
		t.Fatalf("want 1 procedure row, got %d", len(res.Rows))
	}
	row := res.Rows[0]
	idx := map[string]int{}
	for i, c := range res.Columns {
		idx[c] = i
	}
	if got := row[idx["Name"]].String(); got != "p_ins" {
		t.Fatalf("Name = %q", got)
	}
	if got := row[idx["Type"]].String(); got != "PROCEDURE" {
		t.Fatalf("Type = %q", got)
	}
	if got := row[idx["Db"]].String(); got == "" {
		t.Fatalf("Db should fall back to default database, got empty")
	}
	if got := row[idx["Definer"]].String(); !strings.Contains(got, "@") {
		t.Fatalf("Definer = %q, want user@host", got)
	}
	if got := row[idx["Security_type"]].String(); got != "DEFINER" {
		t.Fatalf("Security_type = %q", got)
	}
	created := row[idx["Created"]]
	modified := row[idx["Modified"]]
	if created.Kind == "NULL" || modified.Kind == "NULL" {
		t.Fatalf("Created/Modified should be timestamps, got %v / %v", created, modified)
	}
	if len(created.String()) != len("2006-01-02 15:04:05") {
		t.Fatalf("Created = %q, want 'YYYY-MM-DD HH:MM:SS'", created.String())
	}
	if created.String() != modified.String() {
		t.Fatalf("new procedure Created/Modified should match: %q vs %q", created.String(), modified.String())
	}
	// 与 M15-3 SHOW PROCEDURES 共存，互不影响。
	if rows := mustRows(t, e, "SHOW PROCEDURES"); len(rows) != 1 {
		t.Fatalf("SHOW PROCEDURES after W6: want 1 row, got %d", len(rows))
	}
}

// TestShowProcedureStatusLikeFilter LIKE 按过程名过滤，多过程按名排序。
func TestShowProcedureStatusLikeFilter(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE users (id INT, name TEXT, age INT, PRIMARY KEY (id))")
	mustExec(t, e, "CREATE PROCEDURE p_ins BEGIN INSERT INTO users (id, name, age) VALUES (4, 'dave', 40); END")
	mustExec(t, e, "CREATE PROCEDURE q_upd BEGIN UPDATE users SET age = 41 WHERE id = 4; END")

	all := mustRows(t, e, "SHOW PROCEDURE STATUS")
	if len(all) != 2 {
		t.Fatalf("want 2 procedures, got %d", len(all))
	}
	if all[0][1].String() != "p_ins" || all[1][1].String() != "q_upd" {
		t.Fatalf("procedures should be name-sorted, got %q, %q", all[0][1].String(), all[1][1].String())
	}
	pref := mustRows(t, e, "SHOW PROCEDURE STATUS LIKE 'p%'")
	if len(pref) != 1 || pref[0][1].String() != "p_ins" {
		t.Fatalf("LIKE 'p%%' = %v", colNames(pref))
	}
	if rows := mustRows(t, e, "SHOW PROCEDURE STATUS LIKE 'nope%'"); len(rows) != 0 {
		t.Fatalf("LIKE unmatched: want 0 rows, got %d", len(rows))
	}
}

// TestShowProcedureRequiresStatus SHOW PROCEDURE 缺 STATUS 时语法报错。
func TestShowProcedureRequiresStatus(t *testing.T) {
	e := newEngine(t)
	if _, err := e.Execute("SHOW PROCEDURE"); err == nil {
		t.Fatalf("SHOW PROCEDURE without STATUS: want error")
	} else if !strings.Contains(strings.ToUpper(err.Error()), "STATUS") {
		t.Fatalf("error should mention STATUS, got %v", err)
	}
}
