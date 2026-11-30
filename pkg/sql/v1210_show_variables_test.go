package sql_test

// v2.1.0 D3：SHOW [SESSION|GLOBAL] VARIABLES [LIKE '<pattern>'] 回归测试。
// 背景：真机 H3 复验时发现 D3——SHOW VARIABLES 未实现，客户端/ORM 建连后
// 探测该语句直接报语法错误；同时 D2 根因定位为 COM_INIT_DB 被忽略导致
// 会话 CurrentDB 恒为 default（本文件覆盖 SQL 层建表归属与 SHOW TABLES 过滤，
// COM_INIT_DB 生效性由 pkg/mysqlproto 端到端测试覆盖）。

import (
	"strings"
	"testing"
)

// TestShowVariablesBasics 基本形态：无条件、GLOBAL/SESSION 前缀、列名固定两列。
func TestShowVariablesBasics(t *testing.T) {
	e := newEngine(t)
	for _, stmt := range []string{
		"SHOW VARIABLES",
		"show variables",
		"SHOW GLOBAL VARIABLES",
		"SHOW SESSION VARIABLES",
	} {
		res := mustExec(t, e, stmt)
		if len(res.Columns) != 2 || res.Columns[0] != "Variable_name" || res.Columns[1] != "Value" {
			t.Fatalf("Execute(%q): columns want [Variable_name Value], got %+v", stmt, res.Columns)
		}
		if len(res.Rows) < 20 {
			t.Fatalf("Execute(%q): want >=20 rows, got %d", stmt, len(res.Rows))
		}
	}
}

// TestShowVariablesValues version/protocol_version 等关键项取值正确，
// 供客户端判定服务端兼容版本。
func TestShowVariablesValues(t *testing.T) {
	e := newEngine(t)
	rows := mustRows(t, e, "SHOW VARIABLES LIKE 'version'")
	if len(rows) != 1 {
		t.Fatalf("SHOW VARIABLES LIKE 'version': want 1 row, got %d", len(rows))
	}
	if rows[0][0].S != "version" || rows[0][1].S == "" {
		t.Fatalf("version row: got %q=%q", rows[0][0].S, rows[0][1].S)
	}
	res := mustExec(t, e, "SHOW VARIABLES LIKE 'protocol_version'")
	if len(res.Rows) != 1 || res.Rows[0][1].S != "10" {
		t.Fatalf("protocol_version: got %+v", res.Rows)
	}
}

// TestShowVariablesLikePattern LIKE 通配符语义：% 任意串、_ 单字符、大小写不敏感。
func TestShowVariablesLikePattern(t *testing.T) {
	e := newEngine(t)
	// character% 命中 character_set_* 与 character_set 系列；collation_* 不得命中。
	res := mustExec(t, e, "SHOW VARIABLES LIKE 'character%'")
	if len(res.Rows) == 0 {
		t.Fatalf("character%%: want matches, got 0")
	}
	for _, r := range res.Rows {
		if len(r[0].S) < 9 || r[0].S[:9] != "character" {
			t.Fatalf("character%%: unexpected row %q", r[0].S)
		}
	}
	if n := len(mustExec(t, e, "SHOW VARIABLES LIKE 'collation%'").Rows); n == 0 {
		t.Fatalf("collation%%: want matches, got 0")
	}
	// 单字符通配：sql_mod? 命中 sql_mode。
	if n := len(mustExec(t, e, "SHOW VARIABLES LIKE 'sql_mod_'").Rows); n != 1 {
		t.Fatalf("sql_mod_: want 1 row, got %d", n)
	}
	// 大小写不敏感：大写模式同样命中。
	if n := len(mustExec(t, e, "SHOW VARIABLES LIKE 'VERSION'").Rows); n != 1 {
		t.Fatalf("VERSION: want 1 row, got %d", n)
	}
	// 无匹配：返回 0 行且不报错。
	if n := len(mustExec(t, e, "SHOW VARIABLES LIKE 'no_such_variable_xyz'").Rows); n != 0 {
		t.Fatalf("no match: want 0 rows, got %d", n)
	}
}

// TestShowTablesPerDatabase D2 核心回归：表按建表时所处库归属，
// SHOW TABLES 只列当前库的表（跨库同名互不可见）。
func TestShowTablesPerDatabase(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE DATABASE d2a")
	mustExec(t, e, "CREATE DATABASE d2b")
	mustExec(t, e, "USE d2a")
	mustExec(t, e, "CREATE TABLE ta (id INT PRIMARY KEY)")
	mustExec(t, e, "USE d2b")
	mustExec(t, e, "CREATE TABLE tb (id INT PRIMARY KEY)")

	names := func(stmt string) map[string]bool {
		t.Helper()
		res := mustExec(t, e, stmt)
		out := map[string]bool{}
		for _, r := range res.Rows {
			out[r[0].S] = true
		}
		return out
	}
	inB := names("SHOW TABLES")
	if !inB["tb"] || inB["ta"] {
		t.Fatalf("in d2b: want only tb, got %+v", inB)
	}
	mustExec(t, e, "USE d2a")
	inA := names("SHOW TABLES")
	if !inA["ta"] || inA["tb"] {
		t.Fatalf("in d2a: want only ta, got %+v", inA)
	}
	// 跨库限定名前缀仍可访问非当前库的表（db.tbl 解析不受 CurrentDB 影响）。
	rows := mustRows(t, e, "SELECT COUNT(*) FROM d2b.tb")
	if len(rows) != 1 || rows[0][0].I != 0 {
		t.Fatalf("d2b.tb count: got %+v", rows)
	}
}

// TestUseUnknownDatabase USE 不存在的库必须报错（COM_INIT_DB 复用该语义）。
func TestUseUnknownDatabase(t *testing.T) {
	e := newEngine(t)
	if _, err := e.Execute("USE no_such_db_xyz"); err == nil {
		t.Fatalf("USE no_such_db_xyz: want error, got nil")
	}
}

// TestShowVariablesSessionGlobalEquivalent D3 等价性：SHOW VARIABLES、
// SHOW SESSION VARIABLES、SHOW GLOBAL VARIABLES 三者必须逐行完全一致。
// OpenXDB 不做 SET GLOBAL 持久化，两侧同源快照；同时校验变量名全小写且
// 不重复——ORM 以变量名建哈希表，重复项会静默覆盖导致取值错乱。
func TestShowVariablesSessionGlobalEquivalent(t *testing.T) {
	e := newEngine(t)
	snapshot := func(stmt string) [][2]string {
		t.Helper()
		res := mustExec(t, e, stmt)
		out := make([][2]string, 0, len(res.Rows))
		seen := map[string]bool{}
		for _, r := range res.Rows {
			name := r[0].S
			if name == "" {
				t.Fatalf("%s: empty variable name", stmt)
			}
			if seen[name] {
				t.Fatalf("%s: duplicated variable %q", stmt, name)
			}
			seen[name] = true
			if name != strings.ToLower(name) {
				t.Fatalf("%s: variable %q is not lower-case", stmt, name)
			}
			out = append(out, [2]string{name, r[1].S})
		}
		return out
	}
	base := snapshot("SHOW VARIABLES")
	if len(base) == 0 {
		t.Fatalf("SHOW VARIABLES: want non-empty snapshot")
	}
	compare := func(label string, got [][2]string) {
		t.Helper()
		if len(got) != len(base) {
			t.Fatalf("%s: row count %d, want %d (must equal SHOW VARIABLES)", label, len(got), len(base))
		}
		for i := range base {
			if got[i] != base[i] {
				t.Fatalf("%s: row %d = %v, want %v", label, i, got[i], base[i])
			}
		}
	}
	compare("SHOW SESSION VARIABLES", snapshot("SHOW SESSION VARIABLES"))
	compare("SHOW GLOBAL VARIABLES", snapshot("SHOW GLOBAL VARIABLES"))
}

// TestShowVariablesEmptyLikePattern 空模式（LIKE 后跟空串）必须返回 0 行：变量名均为非空串，
// 空模式不匹配任何变量；不得退化成「未写 LIKE」而返回全量（旧实现即如此）。
// 同时 LIKE '%%' 等价全量，作为通配边界对照。
func TestShowVariablesEmptyLikePattern(t *testing.T) {
	e := newEngine(t)
	all := len(mustExec(t, e, "SHOW VARIABLES").Rows)
	if n := len(mustExec(t, e, "SHOW VARIABLES LIKE ''").Rows); n != 0 {
		t.Fatalf("SHOW VARIABLES LIKE '': want 0 rows, got %d", n)
	}
	if n := len(mustExec(t, e, "SHOW GLOBAL VARIABLES LIKE ''").Rows); n != 0 {
		t.Fatalf("SHOW GLOBAL VARIABLES LIKE '': want 0 rows, got %d", n)
	}
	if n := len(mustExec(t, e, "SHOW VARIABLES LIKE '%%'").Rows); n != all {
		t.Fatalf("SHOW VARIABLES LIKE '%%%%': want %d rows, got %d", all, n)
	}
}

// TestShowVariablesSyntaxVariants 客户端实际下发的写法变体都必须被接受：
// 双引号 LIKE、混合大小写关键字、GLOBAL/SESSION 与 LIKE 组合、多余空白。
func TestShowVariablesSyntaxVariants(t *testing.T) {
	e := newEngine(t)
	// 不带 LIKE：全量返回，只校验两列形态与基本行数。
	for _, stmt := range []string{`Show Variables`, "show   variables"} {
		res := mustExec(t, e, stmt)
		if len(res.Columns) != 2 || res.Columns[0] != "Variable_name" || res.Columns[1] != "Value" {
			t.Fatalf("Execute(%q): columns want [Variable_name Value], got %+v", stmt, res.Columns)
		}
		if len(res.Rows) < 20 {
			t.Fatalf("Execute(%q): want >=20 rows, got %d", stmt, len(res.Rows))
		}
	}
	// 带 LIKE：必须收敛到单行 version（version_comment 等更长变量名不得误命中）。
	for _, stmt := range []string{
		`SHOW VARIABLES LIKE "version"`,
		`show global variables like 'version'`,
		`SHOW SESSION VARIABLES LIKE "version"`,
		"SHOW   SESSION   VARIABLES   LIKE   'version'",
	} {
		res := mustExec(t, e, stmt)
		if len(res.Columns) != 2 || res.Columns[0] != "Variable_name" || res.Columns[1] != "Value" {
			t.Fatalf("Execute(%q): columns want [Variable_name Value], got %+v", stmt, res.Columns)
		}
		if len(res.Rows) != 1 || res.Rows[0][0].S != "version" {
			t.Fatalf("Execute(%q): want single version row, got %+v", stmt, res.Rows)
		}
	}
}

// TestShowVariablesORMProbeCompat 模拟 ORM / JDBC / CLI 建连后的探测语句：
// 每条都必须命中且命中指定变量，否则连接初始化会中途失败（真机 D3 现象）。
// 关键值（版本、隔离级别、字符集、包大小）也做非空/取值断言，避免只给空串
// 让驱动误判为不支持。
func TestShowVariablesORMProbeCompat(t *testing.T) {
	e := newEngine(t)
	cases := map[string]string{
		"SHOW VARIABLES LIKE 'sql_mode'":               "sql_mode",
		"SHOW VARIABLES LIKE 'lower_case_table_names'": "lower_case_table_names",
		"SHOW VARIABLES LIKE 'character_set_client'":   "character_set_client",
		"SHOW VARIABLES LIKE 'character_set_results'":  "character_set_results",
		"SHOW VARIABLES LIKE 'transaction_isolation'":  "transaction_isolation",
		"SHOW VARIABLES LIKE 'tx_isolation'":           "tx_isolation",
		"SHOW VARIABLES LIKE 'max_allowed_packet'":     "max_allowed_packet",
		"SHOW VARIABLES LIKE 'wait_timeout'":           "wait_timeout",
		"SHOW VARIABLES LIKE 'autocommit'":             "autocommit",
		"SHOW VARIABLES LIKE 'version_comment'":        "version_comment",
		"SHOW VARIABLES LIKE 'default_storage_engine'": "default_storage_engine",
	}
	for stmt, want := range cases {
		res := mustExec(t, e, stmt)
		if len(res.Rows) != 1 {
			t.Fatalf("Execute(%q): want exactly 1 row, got %d", stmt, len(res.Rows))
		}
		if res.Rows[0][0].S != want {
			t.Fatalf("Execute(%q): variable name %q, want %q", stmt, res.Rows[0][0].S, want)
		}
		if res.Rows[0][1].S == "" && want != "sql_mode" && want != "init_connect" {
			t.Fatalf("Execute(%q): empty value for %q", stmt, want)
		}
	}
	// 字符集族与超时族的多行探测：命中数必须够，且都以对应前缀开头。
	cs := mustExec(t, e, "SHOW VARIABLES LIKE 'character_set_%'")
	if len(cs.Rows) < 5 {
		t.Fatalf("character_set_%%: want >=5 rows, got %d", len(cs.Rows))
	}
	for _, r := range cs.Rows {
		if !strings.HasPrefix(r[0].S, "character_set_") {
			t.Fatalf("character_set_%%: unexpected row %q", r[0].S)
		}
	}
	if n := len(mustExec(t, e, "SHOW VARIABLES LIKE '%timeout%'").Rows); n < 3 {
		t.Fatalf("%%timeout%%: want >=3 rows, got %d", n)
	}
}
