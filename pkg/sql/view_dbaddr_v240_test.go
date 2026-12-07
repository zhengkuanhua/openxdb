package sql_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.4.0 W16-1 回归：视图 / 物化视图按 (库, 视图名) 寻址。
//
// 背景：W14-2 修完派生查询路径后，视图与物化视图目录仍以裸名定位
// （ViewMeta 无库字段、findView 只比对 Name），跨库或多库同名时会串库：
// 命名空间被合并、SHOW VIEWS 互相遮蔽、DROP 误删、视图依赖解析回落到会话
// 当前库。本用例锁定改造后的可观测语义。

// w16Exec 在指定会话上执行语句，失败即终止用例。
func w16Exec(t *testing.T, e *sql.Engine, sess *sql.Session, stmt string) *sql.Result {
	t.Helper()
	res, err := e.ExecuteAsSession(stmt, "root", sess)
	if err != nil {
		t.Fatalf("Execute(%q): %v", stmt, err)
	}
	return res
}

// w16Err 断言语句在指定会话上失败且错误信息包含 wantSub。
func w16Err(t *testing.T, e *sql.Engine, sess *sql.Session, stmt, wantSub string) {
	t.Helper()
	if _, err := e.ExecuteAsSession(stmt, "root", sess); err == nil {
		t.Fatalf("Execute(%q): want error containing %q, got nil", stmt, wantSub)
	} else if !strings.Contains(err.Error(), wantSub) {
		t.Fatalf("Execute(%q): want error containing %q, got %v", stmt, wantSub, err)
	}
}
// w16SetupDB 建库并返回绑定该库的会话。
func w16SetupDB(t *testing.T, e *sql.Engine, db string) *sql.Session {
	t.Helper()
	s := e.NewSession()
	w16Exec(t, e, s, "CREATE DATABASE "+db)
	w16Exec(t, e, s, "USE "+db)
	return s
}

// TestW16ViewNamespaceIsolatedByDB 同名视图可在不同库共存，且各自解析本库基表。
func TestW16ViewNamespaceIsolatedByDB(t *testing.T) {
	e := newEngine(t)
	sa := w16SetupDB(t, e, "w16a")
	sb := w16SetupDB(t, e, "w16b")

	// 两库同名基表，行数不同，用于区分视图实际读到哪张表。
	for s, rows := range map[*sql.Session]int{sa: 1, sb: 2} {
		w16Exec(t, e, s, "CREATE TABLE t (id INT PRIMARY KEY, tag VARCHAR(16))")
		for i := 1; i <= rows; i++ {
			w16Exec(t, e, s, "INSERT INTO t VALUES ("+strconv.Itoa(i)+", 'x')")
		}
	}
	w16Exec(t, e, sa, "CREATE VIEW v AS SELECT id FROM t")
	w16Exec(t, e, sb, "CREATE VIEW v AS SELECT id FROM t")

	// 同名视图共存后，各自读到本库的 t。
	if n := len(w16Exec(t, e, sa, "SELECT id FROM v").Rows); n != 1 {
		t.Fatalf("db a view rows: want 1, got %d", n)
	}
	if n := len(w16Exec(t, e, sb, "SELECT id FROM v").Rows); n != 2 {
		t.Fatalf("db b view rows: want 2, got %d", n)
	}

	// SHOW VIEWS 只列当前库视图。
	if n := len(w16Exec(t, e, sa, "SHOW VIEWS").Rows); n != 1 {
		t.Fatalf("show views in db a: want 1, got %d", n)
	}

	// 限定名访问：跨库读视图定义。
	if n := len(w16Exec(t, e, sa, "SELECT id FROM w16b.v").Rows); n != 2 {
		t.Fatalf("qualified view b from db a: want 2, got %d", n)
	}
}

// TestW16ViewDropAndReplaceByDB 重名判定与 DROP 均按 (库, 视图名)，不跨库生效。
func TestW16ViewDropAndReplaceByDB(t *testing.T) {
	e := newEngine(t)
	sa := w16SetupDB(t, e, "w16c")
	sb := w16SetupDB(t, e, "w16d")

	w16Exec(t, e, sa, "CREATE TABLE t (id INT PRIMARY KEY)")
	w16Exec(t, e, sa, "INSERT INTO t VALUES (1)")
	w16Exec(t, e, sb, "CREATE TABLE t (id INT PRIMARY KEY)")
	w16Exec(t, e, sb, "INSERT INTO t VALUES (1),(2)")

	w16Exec(t, e, sa, "CREATE VIEW v AS SELECT id FROM t")
	w16Exec(t, e, sb, "CREATE VIEW v AS SELECT id FROM t")

	// 在会话 a 中只能替换 a 的视图，b 的视图定义与数据不受影响。
	w16Exec(t, e, sa, "CREATE OR REPLACE VIEW v AS SELECT id FROM t WHERE id = 1")
	if n := len(w16Exec(t, e, sb, "SELECT id FROM v").Rows); n != 2 {
		t.Fatalf("replace leaked to other db: want 2 rows, got %d", n)
	}

	// DROP 限定名只删指定库视图。
	w16Exec(t, e, sa, "DROP VIEW w16d.v")
	if n := len(w16Exec(t, e, sa, "SELECT id FROM v").Rows); n != 1 {
		t.Fatalf("drop removed wrong view: want 1 row, got %d", n)
	}
	w16Err(t, e, sa, "SELECT id FROM w16d.v", "not exists")
}

// TestW16ViewDependsOnQualifiedTable 跨库限定数据库依赖解析，且表名冲突判定按库。
func TestW16ViewDependsOnQualifiedTable(t *testing.T) {
	e := newEngine(t)
	sa := w16SetupDB(t, e, "w16e")
	sb := w16SetupDB(t, e, "w16f")

	w16Exec(t, e, sb, "CREATE TABLE t (id INT PRIMARY KEY)")
	w16Exec(t, e, sb, "INSERT INTO t VALUES (7)")

	// a 库无 t，但限定 b 库的 t 建视图应允许。
	w16Exec(t, e, sa, "CREATE VIEW v AS SELECT id FROM w16f.t")
	if n := len(w16Exec(t, e, sa, "SELECT id FROM v").Rows); n != 1 {
		t.Fatalf("qualified base table view: want 1 row, got %d", n)
	}

	// 引用不存在的库/表仍报错，不静默回落到当前库。
	w16Err(t, e, sa, "CREATE VIEW v2 AS SELECT id FROM nosuchdb.t", "not exist")
	w16Err(t, e, sa, "CREATE VIEW v3 AS SELECT id FROM nosucht", "not exist")
}

// TestW16UpdatableViewWriteToOwnDB 可更新视图的写入落到视图所属库的基表。
func TestW16UpdatableViewWriteToOwnDB(t *testing.T) {
	e := newEngine(t)
	sa := w16SetupDB(t, e, "w16g")
	sb := w16SetupDB(t, e, "w16h")

	w16Exec(t, e, sa, "CREATE TABLE t (id INT PRIMARY KEY, tag VARCHAR(8))")
	w16Exec(t, e, sa, "INSERT INTO t VALUES (1, 'a')")
	w16Exec(t, e, sb, "CREATE TABLE t (id INT PRIMARY KEY, tag VARCHAR(8))")
	w16Exec(t, e, sa, "CREATE VIEW v AS SELECT id, tag FROM t")

	// 在 b 库会话里通过限定名写 a 库视图，必须落 a 库 t，不能串到 b 库 t。
	w16Exec(t, e, sb, "INSERT INTO w16g.v (id, tag) VALUES (2, 'z')")
	if n := len(w16Exec(t, e, sa, "SELECT id FROM t").Rows); n != 2 {
		t.Fatalf("write via db-qualified view: db a rows want 2, got %d", n)
	}
	if n := len(w16Exec(t, e, sb, "SELECT id FROM t").Rows); n != 0 {
		t.Fatalf("write via db-qualified view leaked to session db: want 0 rows, got %d", n)
	}
}
