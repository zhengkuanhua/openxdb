package sql_test

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.1.2 MDB-003/MDB-004 回归：表元数据按 (db, name) 做库级命名空间隔离。
// 修复前表存在性检查按 Name 全局唯一，跨库建同名表报 table already exists，
// 新库 SHOW TABLES 因建表失败恒为空。

func mdbExec(t *testing.T, e *sql.Engine, sess *sql.Session, stmt string) *sql.Result {
	t.Helper()
	res, err := e.ExecuteAsSession(stmt, "root", sess)
	if err != nil {
		t.Fatalf("ExecuteAsSession(%q): %v", stmt, err)
	}
	return res
}

func mdbRows(t *testing.T, e *sql.Engine, sess *sql.Session, stmt string) [][]sql.Value {
	t.Helper()
	res := mdbExec(t, e, sess, stmt)
	if len(res.Columns) == 0 {
		t.Fatalf("ExecuteAsSession(%q): expected result set, got DML result", stmt)
	}
	return res.Rows
}

func TestMdb003SameTableNameAcrossDatabases(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()

	mdbExec(t, e, sess, "CREATE DATABASE mdb2")
	mdbExec(t, e, sess, "CREATE TABLE mdb_same (id INT PRIMARY KEY, v INT)")
	mdbExec(t, e, sess, "INSERT INTO mdb_same (id, v) VALUES (1, 10)")

	// MDB-003：不同库允许同名表
	mdbExec(t, e, sess, "USE mdb2")
	mdbExec(t, e, sess, "CREATE TABLE mdb_same (id INT PRIMARY KEY, v INT)")
	mdbExec(t, e, sess, "INSERT INTO mdb_same (id, v) VALUES (1, 20)")

	rows := mdbRows(t, e, sess, "SELECT v FROM mdb_same WHERE id = 1")
	if len(rows) != 1 || rows[0][0].I != 20 {
		t.Fatalf("mdb2 内同名表应读到 20, got %+v", rows)
	}

	// 数据隔离：default 库同名表不受影响
	mdbExec(t, e, sess, "USE default")
	rows = mdbRows(t, e, sess, "SELECT v FROM mdb_same WHERE id = 1")
	if len(rows) != 1 || rows[0][0].I != 10 {
		t.Fatalf("default 库同名表应读到 10, got %+v", rows)
	}

	// 跨库限定名访问
	rows = mdbRows(t, e, sess, "SELECT v FROM mdb2.mdb_same WHERE id = 1")
	if len(rows) != 1 || rows[0][0].I != 20 {
		t.Fatalf("mdb2.mdb_same 应读到 20, got %+v", rows)
	}

	// UPDATE 只作用于限定库的表
	mdbExec(t, e, sess, "UPDATE mdb2.mdb_same SET v = 99 WHERE id = 1")
	rows = mdbRows(t, e, sess, "SELECT v FROM mdb_same WHERE id = 1")
	if len(rows) != 1 || rows[0][0].I != 10 {
		t.Fatalf("UPDATE mdb2.mdb_same 不应影响 default 库, got %+v", rows)
	}
	rows = mdbRows(t, e, sess, "SELECT v FROM mdb2.mdb_same WHERE id = 1")
	if len(rows) != 1 || rows[0][0].I != 99 {
		t.Fatalf("mdb2.mdb_same 应更新为 99, got %+v", rows)
	}
}

func TestMdb004ShowTablesScopedByDatabase(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()

	mdbExec(t, e, sess, "CREATE DATABASE mdb3")
	mdbExec(t, e, sess, "CREATE TABLE mdb_only_default (id INT PRIMARY KEY)")
	mdbExec(t, e, sess, "USE mdb3")
	mdbExec(t, e, sess, "CREATE TABLE mdb_only_mdb3 (id INT PRIMARY KEY)")

	rows := mdbRows(t, e, sess, "SHOW TABLES")
	if len(rows) != 1 || rows[0][0].S != "mdb_only_mdb3" {
		t.Fatalf("mdb3 内 SHOW TABLES 应只返回 mdb_only_mdb3, got %+v", rows)
	}

	mdbExec(t, e, sess, "USE default")
	rows = mdbRows(t, e, sess, "SHOW TABLES")
	found := map[string]bool{}
	for _, r := range rows {
		found[r[0].S] = true
	}
	if !found["mdb_only_default"] || found["mdb_only_mdb3"] {
		t.Fatalf("default 库 SHOW TABLES 结果不符, got %+v", found)
	}
}

func TestMdb003DropTableScopedByDatabase(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()

	mdbExec(t, e, sess, "CREATE DATABASE mdb4")
	mdbExec(t, e, sess, "CREATE TABLE mdb_drop (id INT PRIMARY KEY, v INT)")
	mdbExec(t, e, sess, "INSERT INTO mdb_drop (id, v) VALUES (1, 7)")
	mdbExec(t, e, sess, "USE mdb4")
	mdbExec(t, e, sess, "CREATE TABLE mdb_drop (id INT PRIMARY KEY, v INT)")
	mdbExec(t, e, sess, "INSERT INTO mdb_drop (id, v) VALUES (1, 8)")

	// DROP 只删本库同名表
	mdbExec(t, e, sess, "DROP TABLE mdb_drop")
	rows := mdbRows(t, e, sess, "SHOW TABLES")
	if len(rows) != 0 {
		t.Fatalf("mdb4 DROP 后应无表, got %+v", rows)
	}

	mdbExec(t, e, sess, "USE default")
	rows = mdbRows(t, e, sess, "SELECT v FROM mdb_drop WHERE id = 1")
	if len(rows) != 1 || rows[0][0].I != 7 {
		t.Fatalf("default 库 mdb_drop 应保留且数据为 7, got %+v", rows)
	}
}
