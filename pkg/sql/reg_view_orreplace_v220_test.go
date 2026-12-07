package sql_test

import "testing"

// v2.2.0 W10 回归：CREATE OR REPLACE VIEW（TC-VIEW-101）。
// 语义：同名视图已存在时原地替换定义（不报 view already exists），不存在时等价普通创建；
// 与 IF NOT EXISTS 互斥；非视图对象不支持 OR REPLACE。

func TestW10CreateOrReplaceView(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)

	// 首次创建（OR REPLACE 语义等价普通 CREATE）。
	mustExec(t, e, "CREATE OR REPLACE VIEW v1 AS SELECT id, name FROM users WHERE id = 1")
	rows := mustRows(t, e, "SELECT id FROM v1")
	if len(rows) != 1 {
		t.Fatalf("first create: want 1 row, got %d", len(rows))
	}

	// 同名替换：列集合变化也应生效。
	mustExec(t, e, "CREATE OR REPLACE VIEW v1 AS SELECT id, name, age FROM users")
	rows = mustRows(t, e, "SELECT id, name, age FROM v1")
	if len(rows) == 0 {
		t.Fatalf("replace: want rows, got none")
	}

	// 替换后原视图定义不再生效（原先 WHERE id = 1 的过滤消失）。
	mustExec(t, e, "CREATE OR REPLACE VIEW v1 AS SELECT id FROM users")
	res := mustExec(t, e, "SELECT * FROM v1")
	if len(res.Columns) != 1 {
		t.Fatalf("replace columns: want 1 column, got %d", len(res.Columns))
	}

	// 重复普通 CREATE 仍报已存在（不回归）。
	mustErr(t, e, "CREATE VIEW v1 AS SELECT id FROM users", "view already exists")

	// OR REPLACE 与 IF NOT EXISTS 互斥。
	mustErr(t, e, "CREATE OR REPLACE VIEW IF NOT EXISTS v1 AS SELECT id FROM users", "IF NOT EXISTS is not allowed")

	// 非视图对象不支持 OR REPLACE。
	mustErr(t, e, "CREATE OR REPLACE TABLE t9 (id INT)", "expected VIEW or FUNCTION after OR REPLACE")
	mustErr(t, e, "CREATE OR REPLACE MATERIALIZED VIEW mv9 AS SELECT id FROM users", "expected VIEW or FUNCTION after OR REPLACE")
}

func TestW10CreateOrReplaceViewKeepsDependents(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)

	mustExec(t, e, "CREATE VIEW v2 AS SELECT id, name FROM users")
	mustExec(t, e, "CREATE VIEW v3 AS SELECT id FROM v2")
	rows := mustRows(t, e, "SELECT id FROM v3")
	before := len(rows)

	// 替换被依赖的视图（仍保留 id 列），依赖视图继续可用。
	mustExec(t, e, "CREATE OR REPLACE VIEW v2 AS SELECT id, name, age FROM users")
	rows = mustRows(t, e, "SELECT id FROM v3")
	if len(rows) != before {
		t.Fatalf("dependent view: want %d rows, got %d", before, len(rows))
	}

	// 自引用仍判循环错误，OR REPLACE 不得绕过环检查。
	mustErr(t, e, "CREATE OR REPLACE VIEW v2 AS SELECT id FROM v2", "cyclic")
}
