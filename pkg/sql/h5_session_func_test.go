package sql_test

// v2.1.0 H5：MySQL 会话信息函数（DATABASE/SCHEMA/USER/CURRENT_USER/
// SESSION_USER/SYSTEM_USER）求值与边界测试。约定与同目录既有测试一致
// （package sql_test + newEngine/mustExec/mustRows 辅助函数）。

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// sessionVal 执行 SQL 并取首行首列的 TEXT 值。
func sessionVal(t *testing.T, e *sql.Engine, stmt string) string {
	t.Helper()
	rows := mustRows(t, e, stmt)
	if len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("Execute(%q): want 1x1 result, got %d rows", stmt, len(rows))
	}
	return rows[0][0].S
}

// TestH5SessionFuncNoFrom 无 FROM 常量投影下六个会话信息函数的取值与
// 大小写不敏感、AS 别名。
func TestH5SessionFuncNoFrom(t *testing.T) {
	e := newEngine(t)
	cases := []struct{ stmt, want string }{
		{"SELECT DATABASE()", "default"},
		{"SELECT SCHEMA()", "default"},
		{"SELECT USER()", "root@%"},
		{"SELECT CURRENT_USER()", "root@%"},
		{"SELECT SESSION_USER()", "root@%"},
		{"SELECT SYSTEM_USER()", "root@%"},
		{"select database()", "default"},
		{"SELECT DataBase()", "default"},
		{"SELECT UsEr()", "root@%"},
	}
	for _, c := range cases {
		if got := sessionVal(t, e, c.stmt); got != c.want {
			t.Fatalf("Execute(%q): want %q, got %q", c.stmt, c.want, got)
		}
	}
	// 别名：结果列名取别名，值不变。
	res := mustExec(t, e, "SELECT DATABASE() AS db, USER() AS who")
	if len(res.Columns) != 2 || res.Columns[0] != "db" || res.Columns[1] != "who" {
		t.Fatalf("alias columns: %+v", res.Columns)
	}
	if res.Rows[0][0].S != "default" || res.Rows[0][1].S != "root@%" {
		t.Fatalf("alias values: %+v", res.Rows[0])
	}
}

// TestH5SessionFuncWithFrom 带 FROM 的投影路径（finishSelect）：会话信息
// 函数不依赖行上下文，与列、排序、限行混用时逐行同值。
func TestH5SessionFuncWithFrom(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)

	rows := mustRows(t, e, "SELECT id, DATABASE(), USER() FROM users ORDER BY id LIMIT 2")
	if len(rows) != 2 {
		t.Fatalf("want 2 rows, got %d", len(rows))
	}
	for i, r := range rows {
		if got, want := r[1].S, "default"; got != want {
			t.Fatalf("row %d DATABASE(): want %q, got %q", i, want, got)
		}
		if got, want := r[2].S, "root@%"; got != want {
			t.Fatalf("row %d USER(): want %q, got %q", i, want, got)
		}
	}
	// WHERE 过滤 + 全表行数 = 1 时仍返回单值（不因行数变为 NULL）。
	rows = mustRows(t, e, "SELECT SCHEMA() FROM users WHERE id = 2")
	if len(rows) != 1 || rows[0][0].S != "default" {
		t.Fatalf("WHERE result: %+v", rows)
	}
	// 空结果集：投影仍为 0 行（与普通列一致，不额外产出一行）。
	if rows := mustRows(t, e, "SELECT USER() FROM users WHERE id = 999"); len(rows) != 0 {
		t.Fatalf("empty result: want 0 rows, got %d", len(rows))
	}
}

// TestH5SessionFuncDatabaseFollowsUse DATABASE()/SCHEMA() 跟随 USE 切换，
// 与 SHOW TABLES 的当前库口径一致。
func TestH5SessionFuncDatabaseFollowsUse(t *testing.T) {
	e := newEngine(t)
	if got := sessionVal(t, e, "SELECT DATABASE()"); got != "default" {
		t.Fatalf("initial DATABASE(): want default, got %q", got)
	}
	mustExec(t, e, "CREATE DATABASE appdb")
	mustExec(t, e, "USE appdb")
	if got := sessionVal(t, e, "SELECT DATABASE()"); got != "appdb" {
		t.Fatalf("after USE appdb: want appdb, got %q", got)
	}
	if got := sessionVal(t, e, "SELECT SCHEMA()"); got != "appdb" {
		t.Fatalf("after USE appdb SCHEMA(): want appdb, got %q", got)
	}
	mustExec(t, e, "USE default")
	if got := sessionVal(t, e, "SELECT DATABASE()"); got != "default" {
		t.Fatalf("after USE default: want default, got %q", got)
	}
}

// TestH5SessionFuncPerUser USER()/CURRENT_USER() 反映当前语句执行身份：
// 会话用户由执行入口写入，多会话互不串号；未鉴权降级（空用户）显式
// 展示为 guest。
func TestH5SessionFuncPerUser(t *testing.T) {
	e := newEngine(t)
	type dur struct{ user, want string }
	cases := []dur{
		{"root", "root@%"},
		{"alice", "alice@%"},
		{"bob", "bob@%"},
		{"", "guest@%"},
	}
	for _, c := range cases {
		sess := e.NewSession()
		res, err := e.ExecuteAsSession("SELECT USER(), CURRENT_USER(), SESSION_USER()", c.user, sess)
		if err != nil {
			t.Fatalf("user %q: %v", c.user, err)
		}
		for i, got := range res.Rows[0] {
			if got.S != c.want {
				t.Fatalf("user %q col %d: want %q, got %q", c.user, i, c.want, got.S)
			}
		}
	}
	// 同一会话内切换身份：后一条语句立即反映新身份（会话不缓存旧值）。
	sess := e.NewSession()
	if _, err := e.ExecuteAsSession("SELECT USER()", "alice", sess); err != nil {
		t.Fatalf("alice: %v", err)
	}
	res, err := e.ExecuteAsSession("SELECT USER()", "bob", sess)
	if err != nil {
		t.Fatalf("bob: %v", err)
	}
	if got := res.Rows[0][0].S; got != "bob@%" {
		t.Fatalf("session reuse: want bob@%%, got %q", got)
	}
}

// TestH5SessionFuncNotCached 含会话信息函数的 SELECT 不参与 M9 查询缓存：
// 不产生命中/回填，跨会话不串号（缓存键只有规范化 SQL 文本）。
func TestH5SessionFuncNotCached(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "SET query_cache = on")

	baseHits := intStats(t, e, "query_cache_hits")
	baseMiss := intStats(t, e, "query_cache_misses")

	sess1 := e.NewSession()
	r1, err := e.ExecuteAsSession("SELECT USER()", "alice", sess1)
	if err != nil {
		t.Fatalf("alice: %v", err)
	}
	// 独立会话执行同一 SQL 文本：若进缓存会命中 alice 的结果。
	sess2 := e.NewSession()
	r2, err := e.ExecuteAsSession("SELECT USER()", "bob", sess2)
	if err != nil {
		t.Fatalf("bob: %v", err)
	}
	if r1.Rows[0][0].S != "alice@%" || r2.Rows[0][0].S != "bob@%" {
		t.Fatalf("cached session func: %q / %q", r1.Rows[0][0].S, r2.Rows[0][0].S)
	}
	if got := intStats(t, e, "query_cache_hits"); got != baseHits {
		t.Fatalf("query_cache_hits: want %d (no hit), got %d", baseHits, got)
	}
	if got := intStats(t, e, "query_cache_misses"); got != baseMiss {
		t.Fatalf("query_cache_misses: want %d (bypass cache), got %d", baseMiss, got)
	}

	// 对照组：普通无 FROM 常量查询在同一开关下仍正常进缓存（证明开关生效，
	// 上面的零命中是会话函数豁免导致，而非缓存整体关闭）。
	if _, err := e.Execute("SELECT 1"); err != nil {
		t.Fatalf("SELECT 1: %v", err)
	}
	if got := intStats(t, e, "query_cache_misses"); got != baseMiss+1 {
		t.Fatalf("query_cache_misses after SELECT 1: want %d, got %d", baseMiss+1, got)
	}
	mustExec(t, e, "SET query_cache = off")
}

// TestH5SessionFuncParseBoundary 解析边界：带参报错、未登记函数保持原有
// 报错、同名标识符仍按列引用处理（不被误当函数）。
func TestH5SessionFuncParseBoundary(t *testing.T) {
	e := newEngine(t)
	_, err := e.Execute("SELECT DATABASE(1)")
	if err == nil || !strings.Contains(err.Error(), "expected") {
		t.Fatalf("DATABASE(1): want parse error, got %v", err)
	}
	mustErr(t, e, "SELECT NOSUCHFUNC()", "not supported")
	// 无括号时不放宽为列标识符：USER / DATABASE 是词法关键字，保持原有
	// "expected select column" 报错；SCHEMA 等未登记关键字的名称仍按列
	// 引用处理（无 FROM 时报 column reference without FROM）。
	mustErr(t, e, "SELECT database", "expected select column")
	mustErr(t, e, "SELECT user FROM users", "expected select column")
	mustErr(t, e, "SELECT schema", "column reference without FROM")
}

// TestH5SessionFuncAggregateBoundary 聚合投影混入标量函数列（单表 doAgg /
// JOIN 聚合 aggRel / GROUP BY 三条路径）：会话信息函数按会话求值，且不再
// 因空列引用崩溃（本次一并修掉 VERSION() 同源的崩溃路径）。
func TestH5SessionFuncAggregateBoundary(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)

	rows := mustRows(t, e, "SELECT COUNT(*), DATABASE(), USER() FROM users")
	if len(rows) != 1 || len(rows[0]) != 3 {
		t.Fatalf("COUNT(*) + session func: %+v", rows)
	}
	if rows[0][0].I != 3 || rows[0][1].S != "default" || rows[0][2].S != "root@%" {
		t.Fatalf("COUNT(*) + session func values: %+v", rows[0])
	}

	// GROUP BY 路径：分组键 + 标量函数列。
	grows := mustRows(t, e, "SELECT age, COUNT(*), SCHEMA() FROM users GROUP BY age ORDER BY age")
	if len(grows) != 3 {
		t.Fatalf("GROUP BY: want 3 groups, got %d", len(grows))
	}
	for _, r := range grows {
		if r[1].I != 1 || r[2].S != "default" {
			t.Fatalf("GROUP BY row: %+v", r)
		}
	}

	// 同源回归：VERSION() 混入聚合投影同样不再崩溃（修复前为 nil 解引用）。
	vrows := mustRows(t, e, "SELECT COUNT(*), VERSION() FROM users")
	if len(vrows) != 1 || vrows[0][0].I != 3 || vrows[0][1].S == "" {
		t.Fatalf("COUNT(*) + VERSION(): %+v", vrows)
	}

	// JOIN 聚合路径（aggRel）：多表连接后聚合 + 标量函数列。
	jrows := mustRows(t, e, "SELECT COUNT(*), DATABASE() FROM users a JOIN users b ON a.id = b.id")
	if len(jrows) != 1 || jrows[0][0].I != 3 || jrows[0][1].S != "default" {
		t.Fatalf("JOIN aggregate: %+v", jrows)
	}
}
