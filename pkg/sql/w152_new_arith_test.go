package sql_test

import (
	"testing"
)

// TestW152InsertValuesExpr 覆盖 v2.3.0 W15-2 的 VALUES 表达式能力：
// 算术组合、标量函数、多行混排，以及裸列引用的拒绝口径。
func TestW152InsertValuesExpr(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE expr_t (id INT PRIMARY KEY, v INT, s TEXT)")

	// 算术表达式与函数调用：VALUES 单元格不再局限于字面量。
	mustExec(t, e, "INSERT INTO expr_t (id, v, s) VALUES (1 + 2, 4 * 5 - 2, UPPER('ab'))")
	rows := mustRows(t, e, "SELECT id, v, s FROM expr_t")
	if len(rows) != 1 || rows[0][0].I != 3 || rows[0][1].I != 18 || rows[0][2].S != "AB" {
		t.Fatalf("VALUES 表达式结果不符: %+v", rows)
	}

	// 同一多行 INSERT 中字面量行与表达式行混排，RowExprs 逐行对齐不串位。
	mustExec(t, e, "INSERT INTO expr_t (id, v, s) VALUES (12, 100, 'raw'), (20 + 8, 7 * 3, 'x')")
	rows = mustRows(t, e, "SELECT id, v, s FROM expr_t WHERE id >= 12 ORDER BY id")
	if len(rows) != 2 || rows[0][0].I != 12 || rows[0][1].I != 100 || rows[0][2].S != "raw" {
		t.Fatalf("混排行第 1 行不符: %+v", rows)
	}
	if rows[1][1].I != 21 {
		t.Fatalf("混排行表达式行不符: %+v", rows[1])
	}

	// 负例：VALUES 表达式不允许引用列（无行上下文）。
	mustErr(t, e, "INSERT INTO expr_t (id, v, s) VALUES (id + 1, 1, 'no')", "not allowed in VALUES expression")
}

// TestW152TriggerInsertValuesArith 覆盖触发器单语句体中 INSERT ... VALUES 的
// NEW./OLD. 算术组合（W15-2 的主要缺陷场景）。
func TestW152TriggerInsertValuesArith(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t_src (id INT PRIMARY KEY, v INT)")
	mustExec(t, e, "CREATE TABLE t_audit (id INT PRIMARY KEY, dbl INT, tag TEXT)")

	mustExec(t, e, "CREATE TRIGGER trg_ins AFTER INSERT ON t_src FOR EACH ROW INSERT INTO t_audit (id, dbl, tag) VALUES (NEW.id, NEW.v * 2, 'ins')")
	mustExec(t, e, "INSERT INTO t_src (id, v) VALUES (1, 5)")

	rows := mustRows(t, e, "SELECT id, dbl, tag FROM t_audit")
	if len(rows) != 1 || rows[0][0].I != 1 || rows[0][1].I != 10 || rows[0][2].S != "ins" {
		t.Fatalf("AFTER INSERT 触发器算术结果不符: %+v", rows)
	}

	// AFTER DELETE 触发器：OLD 引用参与算术组合。
	mustExec(t, e, "CREATE TRIGGER trg_del AFTER DELETE ON t_src FOR EACH ROW INSERT INTO t_audit (id, dbl, tag) VALUES (OLD.id + 100, OLD.v * 3, 'del')")
	mustExec(t, e, "DELETE FROM t_src WHERE id = 1")
	rows = mustRows(t, e, "SELECT id, dbl, tag FROM t_audit WHERE tag = 'del'")
	if len(rows) != 1 || rows[0][0].I != 101 || rows[0][1].I != 15 {
		t.Fatalf("AFTER DELETE 触发器 OLD 算术结果不符: %+v", rows)
	}

	// 负例：未定义的行引用需在解析/创建期被拒绝。
	mustErr(t, e, "CREATE TRIGGER trg_bad AFTER INSERT ON t_src FOR EACH ROW INSERT INTO t_audit (id, dbl, tag) VALUES (NEW.nope * 2, 1, 'bad')", "unknown column in NEW.nope")
}

// TestW152TriggerSetNewArith 覆盖单语句触发器体 SET NEW.<col> = <expr> 与
// 复合体中的同类赋值（BEFORE 回写生效）。
func TestW152TriggerSetNewArith(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE t_row (id INT PRIMARY KEY, v INT)")

	// 单语句体：SET NEW.v = NEW.v + 100，写入前回写。
	mustExec(t, e, "CREATE TRIGGER trg_set BEFORE INSERT ON t_row FOR EACH ROW SET NEW.v = NEW.v + 100")
	mustExec(t, e, "INSERT INTO t_row (id, v) VALUES (1, 5)")
	rows := mustRows(t, e, "SELECT v FROM t_row WHERE id = 1")
	if len(rows) != 1 || rows[0][0].I != 105 {
		t.Fatalf("单语句 SET NEW 回写不符: %+v", rows)
	}

	// 复合体中的条件回写：IF NEW.v > 100 THEN SET NEW.v = NEW.v * 2。
	mustExec(t, e, "CREATE TRIGGER trg_set2 BEFORE INSERT ON t_row FOR EACH ROW BEGIN IF NEW.v > 100 THEN SET NEW.v = NEW.v * 2; END IF; END")
	mustExec(t, e, "INSERT INTO t_row (id, v) VALUES (2, 5)")
	rows = mustRows(t, e, "SELECT v FROM t_row WHERE id = 2")
	if len(rows) != 1 || rows[0][0].I != 210 {
		t.Fatalf("复合体条件 SET NEW 回写不符: %+v", rows)
	}

	// 边界：非触发器上下文中的 SET NEW.col 不应被当作行赋值接受。
	mustErr(t, e, "SET NEW.v = 1", "expected")
}
