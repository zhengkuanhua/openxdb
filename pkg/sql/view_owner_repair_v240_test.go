package sql_test

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.4.0 W16-3 端到端：REPAIR VIEW OWNER 语句的解析与执行路径。
//
// 纯迁移语义（DB 为空 → 目标库、影子表联动、冲突整体失败）在
// view_owner_repair_internal_test.go 中用构造的存量目录覆盖；这里锁定真实
// 引擎上的可观测行为：语法宽容度、目标库校验、对已归属条目零改动（幂等），
// 以及迁移命令不破坏既有的按库寻址能力。

// w163Repair 执行 REPAIR 语句并返回三个迁移计数。
func w163Repair(t *testing.T, e *sql.Engine, sess *sql.Session, stmt string) (int64, int64, int64) {
	t.Helper()
	res, err := e.ExecuteAsSession(stmt, "root", sess)
	if err != nil {
		t.Fatalf("Execute(%q): %v", stmt, err)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != 3 {
		t.Fatalf("Execute(%q): want single row with 3 counters, got %#v", stmt, res.Rows)
	}
	return res.Rows[0][0].I, res.Rows[0][1].I, res.Rows[0][2].I
}

// TestW16RepairViewOwnerNoopOnOwnedEntries 已带库归属的视图/物化视图不被迁移，
// 重复执行零改动，且视图与物化视图继续正常工作。
func TestW16RepairViewOwnerNoopOnOwnedEntries(t *testing.T) {
	e := newEngine(t)
	sa := w16SetupDB(t, e, "w163a")
	w16Exec(t, e, sa, "CREATE DATABASE w163b")

	w16Exec(t, e, sa, "CREATE TABLE t (id INT PRIMARY KEY, tag VARCHAR(8))")
	w16Exec(t, e, sa, "INSERT INTO t VALUES (1, 'a')")
	w16Exec(t, e, sa, "CREATE VIEW v AS SELECT id FROM t")
	w16Exec(t, e, sa, "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t")

	// TO / FOR / IN 三种连接词等价，大小写不敏感。
	for _, stmt := range []string{
		"REPAIR VIEW OWNER TO w163b",
		"REPAIR VIEW OWNER FOR w163b",
		"REPAIR VIEW OWNER IN w163b",
		"repair view owner w163b",
	} {
		nv, nm, ns := w163Repair(t, e, sa, stmt)
		if nv != 0 || nm != 0 || ns != 0 {
			t.Fatalf("%q: want no-op counters, got (%d,%d,%d)", stmt, nv, nm, ns)
		}
	}

	// 迁移命令未改变任何归属：视图仍属 w163a，且跨库不可见。
	if n := len(w16Exec(t, e, sa, "SELECT id FROM v").Rows); n != 1 {
		t.Fatalf("view after repair: want 1 row, got %d", n)
	}
	if n := len(w16Exec(t, e, sa, "SHOW VIEWS").Rows); n != 1 {
		t.Fatalf("show views in owner db: want 1, got %d", n)
	}
	w16Err(t, e, sa, "SELECT id FROM w163b.v", "not exist")

	// 物化视图仍可按库刷新。
	w16Exec(t, e, sa, "REFRESH MATERIALIZED VIEW mv")
	if n := len(w16Exec(t, e, sa, "SELECT id FROM mv").Rows); n != 1 {
		t.Fatalf("matview after repair: want 1 row, got %d", n)
	}
}

// TestW16RepairViewOwnerTargetValidation 目标库必须存在；库名缺失或带点号直接报错。
func TestW16RepairViewOwnerTargetValidation(t *testing.T) {
	e := newEngine(t)
	sess := newEngineSession(t, e)

	w16Err(t, e, sess, "REPAIR VIEW OWNER TO nosuchdb_w163", "unknown database")
	w16Err(t, e, sess, "REPAIR VIEW OWNER", "database name")
	w16Err(t, e, sess, "REPAIR VIEW OWNER TO a.b", "unexpected token")
	// REPAIR 后缺少 VIEW/OWNER 时给出明确语法错误，不静默忽略。
	w16Err(t, e, sess, "REPAIR TABLE OWNER TO x", "expected VIEW")
	w16Err(t, e, sess, "REPAIR VIEW TO x", "expected OWNER")
}

// newEngineSession 归还一个 default 库上的会话（不建库）。
func newEngineSession(t *testing.T, e *sql.Engine) *sql.Session {
	t.Helper()
	s := e.NewSession()
	if _, err := e.ExecuteAsSession("SELECT 1", "root", s); err != nil {
		t.Fatalf("warm up session: %v", err)
	}
	return s
}
