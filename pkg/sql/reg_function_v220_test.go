package sql_test

import (
	"testing"
)

// v2.2.0 W10 回归：CREATE FUNCTION / DROP FUNCTION / SHOW FUNCTION STATUS
// （TC-FUN-113）与过程入参 VARCHAR(n)（TC-PROC-102）。
//
// 口径：函数与过程共用 m:procedures 目录并以 IsFunction 区分类型；W10 只登记
// 元数据与解析层类型声明，不做函数体表达式求值（用户函数暂不能在表达式中被
// 调用，见 KNOWN_LIMITATIONS.md）。

func TestW10CreateDropFunction(t *testing.T) {
	e := newEngine(t)

	// 单语句 RETURN 体。
	mustExec(t, e, "CREATE FUNCTION sx_f_add(a INT, b INT) RETURNS INT RETURN a+b")
	// BEGIN...END 体（含 RETURN）。
	mustExec(t, e, "CREATE FUNCTION sx_f_body(a INT) RETURNS INT BEGIN RETURN a END")
	// 带特性词与显式 IN 的写法应被接受。
	mustExec(t, e, "CREATE FUNCTION sx_f_char(IN a INT) RETURNS TEXT DETERMINISTIC NO SQL SQL SECURITY INVOKER BEGIN RETURN 'x' END")

	// 重名创建报错；IF NOT EXISTS 静默跳过。
	mustErr(t, e, "CREATE FUNCTION sx_f_add(a INT, b INT) RETURNS INT RETURN a+b", "function already exists")
	mustExec(t, e, "CREATE FUNCTION IF NOT EXISTS sx_f_add(a INT, b INT) RETURNS INT RETURN a+b")

	// 函数体必须含 RETURN。
	mustErr(t, e, "CREATE FUNCTION sx_f_bad(a INT) RETURNS INT BEGIN SELECT 1 END", "function body must contain RETURN")
	// 函数参数不允许 OUT / INOUT。
	mustErr(t, e, "CREATE FUNCTION sx_f_out(OUT a INT) RETURNS INT RETURN a", "function parameter cannot be OUT")
	mustErr(t, e, "CREATE FUNCTION sx_f_inout(INOUT a INT) RETURNS INT RETURN a", "function parameter cannot be INOUT")
	// 缺 RETURNS 子句。
	mustErr(t, e, "CREATE FUNCTION sx_f_noret(a INT) RETURN a", "expected keyword RETURNS")

	// DROP FUNCTION 可移除；再 DROP 报不存在，IF EXISTS 静默。
	mustExec(t, e, "DROP FUNCTION sx_f_char")
	mustErr(t, e, "DROP FUNCTION sx_f_char", "function not exists")
	mustExec(t, e, "DROP FUNCTION IF EXISTS sx_f_char")
}

func TestW10ShowFunctionStatus(t *testing.T) {
	e := newEngine(t)

	mustExec(t, e, "CREATE FUNCTION sx_f_a(a INT) RETURNS INT RETURN a")
	mustExec(t, e, "CREATE FUNCTION sx_f_b(a INT) RETURNS INT RETURN a")
	mustExec(t, e, "CREATE PROCEDURE sx_p_c(IN a INT) BEGIN SELECT 1 END")

	// 11 列口径与 SHOW PROCEDURE STATUS 一致。
	res := mustExec(t, e, "SHOW FUNCTION STATUS")
	if len(res.Columns) != 11 {
		t.Fatalf("SHOW FUNCTION STATUS: want 11 columns, got %d", len(res.Columns))
	}
	if len(res.Rows) != 2 {
		t.Fatalf("SHOW FUNCTION STATUS: want 2 rows, got %d", len(res.Rows))
	}
	for _, row := range res.Rows {
		if got := row[2].String(); got != "FUNCTION" {
			t.Fatalf("SHOW FUNCTION STATUS: Type column want FUNCTION, got %q", got)
		}
		if got := row[1].String(); got == "sx_p_c" {
			t.Fatalf("SHOW FUNCTION STATUS: must not list procedures")
		}
	}

	// LIKE 过滤。
	res = mustExec(t, e, "SHOW FUNCTION STATUS LIKE 'sx_f_a%'")
	if len(res.Rows) != 1 {
		t.Fatalf("SHOW FUNCTION STATUS LIKE: want 1 row, got %d", len(res.Rows))
	}

	// SHOW PROCEDURE STATUS 不列出函数（不回归）。
	res = mustExec(t, e, "SHOW PROCEDURE STATUS")
	if len(res.Rows) != 1 {
		t.Fatalf("SHOW PROCEDURE STATUS: want 1 row, got %d", len(res.Rows))
	}
	if got := res.Rows[0][2].String(); got != "PROCEDURE" {
		t.Fatalf("SHOW PROCEDURE STATUS: Type column want PROCEDURE, got %q", got)
	}

	// SHOW PROCEDURES 也只列过程。
	rows := mustRows(t, e, "SHOW PROCEDURES")
	if len(rows) != 1 {
		t.Fatalf("SHOW PROCEDURES: want 1 row, got %d", len(rows))
	}

	// v2.3.0 W15-4：SHOW CREATE FUNCTION 已接入，旧“not supported”口径作废，
	// 改校验重建结果（详细口径见 w15_show_test.go TestW15ShowCreateFunction）。
	cfRes := mustExec(t, e, "SHOW CREATE FUNCTION sx_f_a")
	if len(cfRes.Rows) != 1 || cfRes.Rows[0][0].String() != "sx_f_a" {
		t.Fatalf("SHOW CREATE FUNCTION sx_f_a: unexpected result %+v", cfRes.Rows)
	}
}

func TestW10FunctionProcedureNameConflict(t *testing.T) {
	e := newEngine(t)

	mustExec(t, e, "CREATE PROCEDURE sx_dup(IN a INT) BEGIN SELECT 1 END")
	// 同名建函数被拒绝。
	mustErr(t, e, "CREATE FUNCTION sx_dup(a INT) RETURNS INT RETURN a", "name already used by a procedure")

	mustExec(t, e, "CREATE FUNCTION sx_dup_f(a INT) RETURNS INT RETURN a")
	// 同名建过程被拒绝。
	mustErr(t, e, "CREATE PROCEDURE sx_dup_f(IN a INT) BEGIN SELECT 1 END", "name already used by a function")
	// CALL 不得执行同名函数；DROP PROCEDURE 不得误删同名函数。
	mustErr(t, e, "CALL sx_dup_f(1)", "name refers to a function")
	mustErr(t, e, "DROP PROCEDURE sx_dup_f", "name refers to a function")
	// DROP FUNCTION 不得误删同名过程。
	mustErr(t, e, "DROP FUNCTION sx_dup", "name refers to a procedure")

	// 两者各自仍在目录中。
	res := mustExec(t, e, "SHOW FUNCTION STATUS")
	if len(res.Rows) != 1 {
		t.Fatalf("after conflicts: want 1 function, got %d", len(res.Rows))
	}
	res = mustExec(t, e, "SHOW PROCEDURE STATUS")
	if len(res.Rows) != 1 {
		t.Fatalf("after conflicts: want 1 procedure, got %d", len(res.Rows))
	}
}

func TestW10ProcedureVarcharParam(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)

	// TC-PROC-102：VARCHAR(n) 入参建过程成功，参数可传入过程体。
	mustExec(t, e, "CREATE PROCEDURE sx_p_v(IN a VARCHAR(10)) BEGIN INSERT INTO users(id, name) VALUES(313, @a) END")
	mustExec(t, e, "CALL sx_p_v('varchar-ok')")
	rows := mustRows(t, e, "SELECT name FROM users WHERE id = 313")
	if len(rows) != 1 {
		t.Fatalf("varchar param: want 1 row, got %d", len(rows))
	}
	if got := rows[0][0].String(); got != "varchar-ok" {
		t.Fatalf("varchar param: want %q, got %q", "varchar-ok", got)
	}

	// 其它常见类型声明也应被接受（元数据归一）。
	mustExec(t, e, "CREATE PROCEDURE sx_p_dec(IN d DECIMAL(10,2)) BEGIN SELECT 1 END")
	mustExec(t, e, "CREATE PROCEDURE sx_p_char(IN c CHAR(4)) BEGIN SELECT 1 END")
	mustExec(t, e, "CREATE PROCEDURE sx_p_integer(IN i INTEGER) BEGIN SELECT 1 END")

	// 不支持的类型仍报错。
	mustErr(t, e, "CREATE PROCEDURE sx_p_bad(IN b BLOB) BEGIN SELECT 1 END", "unsupported parameter type")
}
