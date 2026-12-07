package sql_test

import (
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.4.0 W17-1：CREATE OR REPLACE FUNCTION
//
// 口径：OR REPLACE 命中同名存储函数时整体覆盖定义（参数、返回值、函数体、
// 复合体标记），保留 Created 时间戳；未命中时等价于普通创建。同名存储过程
// 仍视为冲突（跨类型不可覆盖），IF NOT EXISTS 与 OR REPLACE 互斥。

// w171FuncStatus 按名取 SHOW FUNCTION STATUS 单行，列序与 MySQL 8.0 一致：
// 0 Db / 1 Name / 2 Type / 3 Definer / 4 Modified / 5 Created ...
func w171FuncStatus(t *testing.T, e *sql.Engine, name string) []string {
	t.Helper()
	res := mustExec(t, e, "SHOW FUNCTION STATUS")
	for _, row := range res.Rows {
		if row[1].String() != name {
			continue
		}
		out := make([]string, len(row))
		for i := range row {
			out[i] = row[i].String()
		}
		return out
	}
	t.Fatalf("SHOW FUNCTION STATUS 未列出函数 %s", name)
	return nil
}

// TestW171CreateOrReplaceFunctionOverride 覆盖体、参数个数与返回值类型的替换，
// 且覆盖后 Created 不变、Modified 前进。
func TestW171CreateOrReplaceFunctionOverride(t *testing.T) {
	e := newEngine(t)

	mustExec(t, e, "CREATE FUNCTION rf_add(a INT) RETURNS INT RETURN a + 1")
	if rows := mustRows(t, e, "SELECT rf_add(1)"); rows[0][0].I != 2 {
		t.Fatalf("rf_add(1) 期望 2，实际 %+v", rows[0])
	}
	before := w171FuncStatus(t, e, "rf_add")
	time.Sleep(1100 * time.Millisecond)

	// 同签名覆盖：函数体替换生效
	mustExec(t, e, "CREATE OR REPLACE FUNCTION rf_add(a INT) RETURNS INT RETURN a + 100")
	if rows := mustRows(t, e, "SELECT rf_add(1)"); rows[0][0].I != 101 {
		t.Fatalf("覆盖后 rf_add(1) 期望 101，实际 %+v", rows[0])
	}
	// 覆盖不新增条目
	if res := mustExec(t, e, "SHOW FUNCTION STATUS LIKE 'rf_add'"); len(res.Rows) != 1 {
		t.Fatalf("覆盖后应仍只有 1 个 rf_add，实际 %d", len(res.Rows))
	}

	// 参数个数变化：旧签名不再可用，新签名生效
	mustExec(t, e, "CREATE OR REPLACE FUNCTION rf_add(a INT, b INT) RETURNS INT RETURN a * b")
	if rows := mustRows(t, e, "SELECT rf_add(3, 4)"); rows[0][0].I != 12 {
		t.Fatalf("新签名 rf_add(3, 4) 期望 12，实际 %+v", rows[0])
	}
	mustErr(t, e, "SELECT rf_add(1)", "expects 2 argument")

	// 返回值类型变化：SHOW CREATE FUNCTION 反映新定义
	mustExec(t, e, "CREATE OR REPLACE FUNCTION rf_add(a INT, b INT) RETURNS TEXT RETURN 'x'")
	show := mustExec(t, e, "SHOW CREATE FUNCTION rf_add")
	if len(show.Rows) != 1 {
		t.Fatalf("SHOW CREATE FUNCTION 应有 1 行，实际 %d", len(show.Rows))
	}
	ddl := show.Rows[0][2].String()
	if !strings.Contains(strings.ToUpper(ddl), "TEXT") {
		t.Fatalf("SHOW CREATE FUNCTION 未反映 TEXT 返回类型: %q", ddl)
	}

	// Created 保留、Modified 前进
	after := w171FuncStatus(t, e, "rf_add")
	if after[5] != before[5] {
		t.Fatalf("覆盖后 Created 应保持不变: before=%q after=%q", before[5], after[5])
	}
	if after[4] == before[4] {
		t.Fatalf("覆盖后 Modified 应前进: before=%q after=%q", before[4], after[4])
	}
}

// TestW171CreateOrReplaceFunctionCreateWhenMissing 覆盖不存在的函数时按普通创建处理。
func TestW171CreateOrReplaceFunctionCreateWhenMissing(t *testing.T) {
	e := newEngine(t)

	mustExec(t, e, "CREATE OR REPLACE FUNCTION rf_new(a INT) RETURNS INT BEGIN RETURN a * 2; END")
	if rows := mustRows(t, e, "SELECT rf_new(21)"); rows[0][0].I != 42 {
		t.Fatalf("OR REPLACE 新建后 rf_new(21) 期望 42，实际 %+v", rows[0])
	}
	// 复合体标记随覆盖写入：SHOW CREATE FUNCTION 保留 BEGIN ... END（W15-4 口径）
	show := mustExec(t, e, "SHOW CREATE FUNCTION rf_new")
	ddl := show.Rows[0][2].String()
	if !strings.Contains(strings.ToUpper(ddl), "BEGIN") || !strings.Contains(strings.ToUpper(ddl), "END") {
		t.Fatalf("复合体函数重建应保留 BEGIN/END: %q", ddl)
	}
	// 再次覆盖为单语句体，复合体标记应被清除
	mustExec(t, e, "CREATE OR REPLACE FUNCTION rf_new(a INT) RETURNS INT RETURN a * 3")
	show = mustExec(t, e, "SHOW CREATE FUNCTION rf_new")
	ddl = show.Rows[0][2].String()
	if strings.Contains(strings.ToUpper(ddl), "BEGIN") {
		t.Fatalf("覆盖为单语句体后不应保留 BEGIN: %q", ddl)
	}
	if rows := mustRows(t, e, "SELECT rf_new(2)"); rows[0][0].I != 6 {
		t.Fatalf("覆盖后 rf_new(2) 期望 6，实际 %+v", rows[0])
	}
}

// TestW171CreateOrReplaceFunctionNegative OR REPLACE 的冲突与语法边界。
func TestW171CreateOrReplaceFunctionNegative(t *testing.T) {
	e := newEngine(t)

	// 同名存储过程不可被 OR REPLACE 覆盖
	mustExec(t, e, "CREATE PROCEDURE rf_p(IN a INT) BEGIN SELECT 1 END")
	mustErr(t, e, "CREATE OR REPLACE FUNCTION rf_p(a INT) RETURNS INT RETURN a",
		"name already used by a procedure")

	// OR REPLACE 与 IF NOT EXISTS 互斥
	mustErr(t, e, "CREATE OR REPLACE FUNCTION IF NOT EXISTS rf_c(a INT) RETURNS INT RETURN a",
		"IF NOT EXISTS is not allowed together with OR REPLACE")

	// 普通 CREATE 的同名冲突口径不变（OR REPLACE 才允许覆盖）
	mustExec(t, e, "CREATE FUNCTION rf_c(a INT) RETURNS INT RETURN a")
	mustErr(t, e, "CREATE FUNCTION rf_c(a INT) RETURNS INT RETURN a + 1", "function already exists")
	// IF NOT EXISTS 仍静默跳过，不覆盖既有定义
	mustExec(t, e, "CREATE FUNCTION IF NOT EXISTS rf_c(a INT) RETURNS INT RETURN a + 1")
	if rows := mustRows(t, e, "SELECT rf_c(1)"); rows[0][0].I != 1 {
		t.Fatalf("IF NOT EXISTS 不应覆盖既有定义，期望 1，实际 %+v", rows[0])
	}

	// OR REPLACE 不对其他对象生效
	mustErr(t, e, "CREATE OR REPLACE TABLE rf_t (id INT)", "expected VIEW or FUNCTION after OR REPLACE")
	mustErr(t, e, "CREATE OR REPLACE PROCEDURE rf_p2(IN a INT) BEGIN SELECT 1 END",
		"expected VIEW or FUNCTION after OR REPLACE")

	// 视图的 OR REPLACE 语义不受影响
	mustExec(t, e, "CREATE TABLE rf_base (id INT PRIMARY KEY, v INT)")
	mustExec(t, e, "INSERT INTO rf_base (id, v) VALUES (1, 10)")
	mustExec(t, e, "CREATE VIEW rf_v AS SELECT id, v FROM rf_base")
	mustExec(t, e, "CREATE OR REPLACE VIEW rf_v AS SELECT id FROM rf_base")
	if rows := mustRows(t, e, "SELECT * FROM rf_v"); len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("CREATE OR REPLACE VIEW 结果不符: %+v", rows)
	}
}

// TestW171CreateOrReplaceFunctionRollback 覆盖动作随事务回滚撤销。
func TestW171CreateOrReplaceFunctionRollback(t *testing.T) {
	e := newEngine(t)

	mustExec(t, e, "CREATE FUNCTION rf_tx(a INT) RETURNS INT RETURN a + 1")
	mustExec(t, e, "BEGIN")
	mustExec(t, e, "CREATE OR REPLACE FUNCTION rf_tx(a INT) RETURNS INT RETURN a + 50")
	mustExec(t, e, "ROLLBACK")
	if rows := mustRows(t, e, "SELECT rf_tx(1)"); rows[0][0].I != 2 {
		t.Fatalf("回滚后应恢复旧定义，期望 2，实际 %+v", rows[0])
	}
}
