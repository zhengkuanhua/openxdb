// v2.3.0 W14-2 回归：派生查询路径统一按库寻址 + 跨库外键解绑。
//
// 覆盖点：
//  1. 派生路径（axsql 增强 SELECT / ORDER BY / JOIN / 投影下推）在跨库同名表
//     场景下按会话当前库寻址，不再串到其它库的同名表。
//  2. 外键：未限定库名时父表按子表所在库解析，不跨库回退同名表。
//  3. 外键：REFERENCES db.tbl 显式跨库引用可建表、可校验、可级联。
//  4. DROP 父表/父库时按 (父库, 父表名) 精确解绑，不误伤其它库同名表的外键。
package sql_test

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// w142Exec 在指定会话执行 DDL/DML（沿用 reg_mdb_test.go 的口径）。
func w142Exec(t *testing.T, e *sql.Engine, sess *sql.Session, stmt string) {
	t.Helper()
	mdbExec(t, e, sess, stmt)
}

// w142Err 在指定会话执行语句并断言报错包含子串。
func w142Err(t *testing.T, e *sql.Engine, sess *sql.Session, stmt, wantSub string) {
	t.Helper()
	if _, err := e.ExecuteAsSession(stmt, "root", sess); err == nil {
		t.Fatalf("%q: expected error containing %q, got nil", stmt, wantSub)
	} else if !strings.Contains(err.Error(), wantSub) {
		t.Fatalf("%q: error %q does not contain %q", stmt, err.Error(), wantSub)
	}
}

// w142Rows 在指定会话执行查询并返回行。
func w142Rows(t *testing.T, e *sql.Engine, sess *sql.Session, stmt string) [][]sql.Value {
	t.Helper()
	return mdbRows(t, e, sess, stmt)
}

// TestW142_RelPathResolvesByCurrentDB 跨库同名表：派生路径必须命中当前库。
func TestW142_RelPathResolvesByCurrentDB(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	w142Exec(t, e, sess, "CREATE DATABASE w142a")
	w142Exec(t, e, sess, "CREATE DATABASE w142b")
	for _, db := range []string{"w142a", "w142b"} {
		w142Exec(t, e, sess, "USE "+db)
		w142Exec(t, e, sess, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	}
	w142Exec(t, e, sess, "INSERT INTO w142a.t VALUES (1, 100), (2, 101)")
	w142Exec(t, e, sess, "INSERT INTO w142b.t VALUES (1, 900), (2, 901)")

	// 派生路径：带 ORDER BY + 表达式投影，走 execSelectRel。
	w142Exec(t, e, sess, "USE w142b")
	rows := w142Rows(t, e, sess, "SELECT id, v + 1 FROM t ORDER BY v")
	if len(rows) != 2 {
		t.Fatalf("w142b got %d rows, want 2", len(rows))
	}
	if got := rows[0][1].I; got != 901 {
		t.Fatalf("w142b first row v+1 = %v, want 901 (串库命中 w142a?)", got)
	}

	w142Exec(t, e, sess, "USE w142a")
	rows = w142Rows(t, e, sess, "SELECT id, v + 1 FROM t ORDER BY v")
	if got := rows[0][1].I; got != 101 {
		t.Fatalf("w142a first row v+1 = %v, want 101", got)
	}

	// 限定名与当前库指向不同库时，以限定名为准。
	rows = w142Rows(t, e, sess, "SELECT id, v + 1 FROM w142b.t ORDER BY v")
	if got := rows[0][1].I; got != 901 {
		t.Fatalf("qualified from: v+1 = %v, want 901", got)
	}
}

// TestW142_FKParentSameDBOnly 未限定库名的外键只在子表所在库解析父表。
func TestW142_FKParentSameDBOnly(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	w142Exec(t, e, sess, "CREATE DATABASE w142p")
	w142Exec(t, e, sess, "CREATE DATABASE w142c")
	w142Exec(t, e, sess, "USE w142p")
	w142Exec(t, e, sess, "CREATE TABLE p (id INT PRIMARY KEY, v INT)")
	// 子表库内没有 p，不得跨库回退命中 w142p.p。
	w142Exec(t, e, sess, "USE w142c")
	w142Err(t, e, sess, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id))",
		"foreign key referenced table not exists")
}

// TestW142_CrossDBForeignKey 显式跨库外键：建表校验、插入校验、级联删除。
func TestW142_CrossDBForeignKey(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	w142Exec(t, e, sess, "CREATE DATABASE w142x")
	w142Exec(t, e, sess, "CREATE DATABASE w142y")
	w142Exec(t, e, sess, "USE w142x")
	w142Exec(t, e, sess, "CREATE TABLE p (id INT PRIMARY KEY, v INT)")
	w142Exec(t, e, sess, "USE w142y")
	w142Exec(t, e, sess, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES w142x.p (id) ON DELETE CASCADE)")
	// 回显带库前缀。
	rows := w142Rows(t, e, sess, "SHOW CREATE TABLE c")
	if len(rows) == 0 || !strings.Contains(rows[0][1].S, "REFERENCES `w142x`.`p`") {
		t.Fatalf("SHOW CREATE TABLE 未回显跨库父表: %+v", rows)
	}
	// 父行不存在 → 拒绝插入。
	w142Err(t, e, sess, "INSERT INTO c VALUES (1, 7)", "foreign key constraint violated")
	w142Exec(t, e, sess, "INSERT INTO w142x.p VALUES (7, 70)")
	w142Exec(t, e, sess, "INSERT INTO c VALUES (1, 7)")
	// 父行删除级联到跨库子表。
	w142Exec(t, e, sess, "DELETE FROM w142x.p WHERE id = 7")
	if rows := w142Rows(t, e, sess, "SELECT id FROM c"); len(rows) != 0 {
		t.Fatalf("跨库 ON DELETE CASCADE 未生效, c 仍有 %d 行", len(rows))
	}
}

// TestW142_DropTableUnbindsCrossDB 同名表并存时，DROP 只解绑真正指向它的外键。
func TestW142_DropTableUnbindsCrossDB(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	w142Exec(t, e, sess, "CREATE DATABASE w142d")
	w142Exec(t, e, sess, "CREATE DATABASE w142e")
	// 两个库各建同名父表 p。
	for _, db := range []string{"w142d", "w142e"} {
		w142Exec(t, e, sess, "USE "+db)
		w142Exec(t, e, sess, "CREATE TABLE p (id INT PRIMARY KEY)")
		w142Exec(t, e, sess, "INSERT INTO p VALUES (1)")
	}
	// w142e 的子表显式跨库指向 w142d.p。
	w142Exec(t, e, sess, "USE w142e")
	w142Exec(t, e, sess, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES w142d.p (id))")
	w142Exec(t, e, sess, "INSERT INTO c VALUES (1, 1)")
	// 同库子表指向 w142e.p（同库解析）。
	w142Exec(t, e, sess, "CREATE TABLE c2 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id))")

	// DROP w142d.p：只应解绑 c 上指向 w142d.p 的外键，c2 指向 w142e.p 的保持不变。
	w142Exec(t, e, sess, "DROP TABLE w142d.p")
	if rows := w142Rows(t, e, sess, "SHOW CREATE TABLE c"); len(rows) == 0 || strings.Contains(rows[0][1].S, "FOREIGN KEY") {
		t.Fatalf("c 上指向 w142d.p 的外键未解绑: %+v", rows)
	}
	if rows := w142Rows(t, e, sess, "SHOW CREATE TABLE c2"); len(rows) == 0 || !strings.Contains(rows[0][1].S, "FOREIGN KEY") {
		t.Fatalf("c2 指向同库 p 的外键被误删: %+v", rows)
	}
	// c2 的外键仍受约束。
	w142Err(t, e, sess, "INSERT INTO c2 VALUES (2, 99)", "foreign key constraint violated")

	// c2 的外键仍受约束后再清理，避免 DROP 触发 RESTRICT。
	w142Exec(t, e, sess, "DELETE FROM c2")
}

// TestW142_DropDatabaseUnbindsCrossDB DROP 父库时，其它库显式跨库引用它的外键自动解绑。
func TestW142_DropDatabaseUnbindsCrossDB(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	w142Exec(t, e, sess, "CREATE DATABASE w142f")
	w142Exec(t, e, sess, "CREATE DATABASE w142g")
	w142Exec(t, e, sess, "USE w142f")
	w142Exec(t, e, sess, "CREATE TABLE p (id INT PRIMARY KEY)")
	w142Exec(t, e, sess, "INSERT INTO p VALUES (1)")
	w142Exec(t, e, sess, "USE w142g")
	w142Exec(t, e, sess, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES w142f.p (id))")
	w142Exec(t, e, sess, "INSERT INTO c VALUES (1, 1)")

	w142Exec(t, e, sess, "DROP DATABASE w142f")
	if rows := w142Rows(t, e, sess, "SHOW CREATE TABLE c"); len(rows) == 0 || strings.Contains(rows[0][1].S, "FOREIGN KEY") {
		t.Fatalf("DROP DATABASE 后 c 上跨库外键未解绑: %+v", rows)
	}
	w142Exec(t, e, sess, "INSERT INTO c VALUES (2, 999)")
}

// TestW142_ShowScopedByDB SHOW INDEX / SHOW CREATE 按会话当前库寻址，不串同名表。
func TestW142_ShowScopedByDB(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	w142Exec(t, e, sess, "CREATE DATABASE w142s")
	w142Exec(t, e, sess, "CREATE DATABASE w142t")
	w142Exec(t, e, sess, "USE w142s")
	w142Exec(t, e, sess, "CREATE TABLE t (id INT PRIMARY KEY, onlys INT)")
	w142Exec(t, e, sess, "CREATE INDEX ix_dbs ON t (onlys)")
	w142Exec(t, e, sess, "USE w142t")
	w142Exec(t, e, sess, "CREATE TABLE t (id INT PRIMARY KEY, onlyt INT)")

	w142Exec(t, e, sess, "USE w142s")
	rows := w142Rows(t, e, sess, "SHOW CREATE TABLE t")
	if len(rows) == 0 || !strings.Contains(rows[0][1].S, "onlys") || strings.Contains(rows[0][1].S, "onlyt") {
		t.Fatalf("SHOW CREATE 串库: %+v", rows)
	}
	rows = w142Rows(t, e, sess, "SHOW INDEX FROM t")
	joined := ""
	for _, r := range rows {
		for _, v := range r {
			joined += v.S + " "
		}
	}
	if !strings.Contains(joined, "ix_dbs") {
		t.Fatalf("SHOW INDEX 未命中当前库索引: %s", joined)
	}

	w142Exec(t, e, sess, "USE w142t")
	rows = w142Rows(t, e, sess, "SHOW CREATE TABLE t")
	if len(rows) == 0 || !strings.Contains(rows[0][1].S, "onlyt") {
		t.Fatalf("SHOW CREATE 未按当前库解析: %+v", rows)
	}
}
