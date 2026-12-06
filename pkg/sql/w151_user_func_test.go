package sql_test

import "testing"

// TestW151UserFuncInExpr 覆盖 v2.3.0 W15-1：用户定义函数在表达式中的调用
// （SELECT 投影 / WHERE 条件 / 嵌套 / 多参 / 复合体 RETURN）。
func TestW151UserFuncInExpr(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE uf (id INT PRIMARY KEY, v INT)")
	mustExec(t, e, "INSERT INTO uf (id, v) VALUES (1, 10), (2, 30)")

	// 单语句体。
	mustExec(t, e, "CREATE FUNCTION uf_inc(a INT) RETURNS INT RETURN a + 1")
	mustExec(t, e, "CREATE FUNCTION uf_mul(a INT, b INT) RETURNS INT RETURN a * b")
	// 复合体但只含一条 RETURN。
	mustExec(t, e, "CREATE FUNCTION uf_cmp(a INT, b INT) RETURNS INT BEGIN RETURN a * b + 10; END")

	if rows := mustRows(t, e, "SELECT uf_inc(1)"); rows[0][0].I != 2 {
		t.Fatalf("uf_inc(1) 期望 2，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT uf_mul(3, 4)"); rows[0][0].I != 12 {
		t.Fatalf("uf_mul(3, 4) 期望 12，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT uf_cmp(2, 3)"); rows[0][0].I != 16 {
		t.Fatalf("uf_cmp(2, 3) 期望 16，实际 %+v", rows[0])
	}
	// 嵌套调用。
	if rows := mustRows(t, e, "SELECT uf_inc(uf_mul(2, 3))"); rows[0][0].I != 7 {
		t.Fatalf("嵌套调用期望 7，实际 %+v", rows[0])
	}
	// 列实参 + 与内建函数组合。
	if rows := mustRows(t, e, "SELECT uf_inc(v) FROM uf WHERE id = 1"); rows[0][0].I != 11 {
		t.Fatalf("列实参期望 11，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT CONCAT('r', uf_mul(2, 5))"); len(rows) != 1 {
		t.Fatalf("与内建函数组合应有 1 行，实际 %+v", rows)
	}
	// 函数名大小写不敏感。
	if rows := mustRows(t, e, "SELECT UF_INC(41)"); rows[0][0].I != 42 {
		t.Fatalf("大小写不敏感调用期望 42，实际 %+v", rows[0])
	}
	// WHERE 条件中的用户函数。
	rows := mustRows(t, e, "SELECT id FROM uf WHERE uf_inc(v) > 20 ORDER BY id")
	if len(rows) != 1 || rows[0][0].I != 2 {
		t.Fatalf("WHERE 用户函数过滤结果不符: %+v", rows)
	}
	// 新增索引/排序路径下的表达式。
	if rows := mustRows(t, e, "SELECT uf_inc(id) FROM uf ORDER BY id LIMIT 1"); rows[0][0].I != 2 {
		t.Fatalf("ORDER BY + LIMIT 下用户函数期望 2，实际 %+v", rows[0])
	}
}

// TestW151UserFuncNegative 覆盖 W15-1 的报错口径：未定义函数、参数个数不符、
// 函数体引用非参数列、内建函数仍优先于同名用户函数。
func TestW151UserFuncNegative(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE uf2 (id INT PRIMARY KEY, v INT)")

	// 未定义函数保持"未支持"报错口径（函数名按 parser 规范化大写，与内建函数一致）。
	mustErr(t, e, "SELECT no_such_func(1)", "not supported")

	// 参数个数不符。
	mustExec(t, e, "CREATE FUNCTION uf2_one(a INT) RETURNS INT RETURN a")
	mustErr(t, e, "SELECT uf2_one(1, 2)", "expects 1 argument")

	// 函数体引用表列（非形参）报明确错误，避免静默按零值求值。
	mustExec(t, e, "CREATE FUNCTION uf2_bad(a INT) RETURNS INT RETURN a + v")
	mustErr(t, e, "SELECT uf2_bad(1)", "unknown parameter or column")

	// 内建函数优先：同名用户函数不影响内建语义。
	mustExec(t, e, "CREATE FUNCTION uf2_abs(a INT) RETURNS INT RETURN a - 1")
	mustExec(t, e, "CREATE FUNCTION ABS2(a INT) RETURNS INT RETURN a - 1")
	if rows := mustRows(t, e, "SELECT ABS(-7)"); rows[0][0].I != 7 {
		t.Fatalf("内建 ABS 应保持原语义，实际 %+v", rows[0])
	}
	// 存储函数不出现在 CALL 名字空间歧义中：同名过程创建应报冲突。
	mustExec(t, e, "CREATE FUNCTION uf2_dup() RETURNS INT RETURN 1")
	mustErr(t, e, "CREATE PROCEDURE uf2_dup() BEGIN SELECT 1; END", "name already used by a function")
}

// TestW151UserFuncRecursionGuard 覆盖 v2.3.0 W15-1 的自引用守卫：函数体在
// 表达式上下文中允许调用其它用户函数，`RETURN uf(n)` 这类自引用必须被层数
// 上限拦截并报可识别错误，而不是无限展开直到栈溢出。
func TestW151UserFuncRecursionGuard(t *testing.T) {
	e := newEngine(t)
	// 直接自引用。
	mustExec(t, e, "CREATE FUNCTION uf3_rec(a INT) RETURNS INT RETURN uf3_rec(a)")
	mustErr(t, e, "SELECT uf3_rec(1)", "nesting exceeds")
	// 间接互递归。
	mustExec(t, e, "CREATE FUNCTION uf3_a(a INT) RETURNS INT RETURN uf3_b(a)")
	mustExec(t, e, "CREATE FUNCTION uf3_b(a INT) RETURNS INT RETURN uf3_a(a)")
	mustErr(t, e, "SELECT uf3_a(1)", "nesting exceeds")
	// 守卫在出错后必须复位：正常函数与正常嵌套仍然可用。
	mustExec(t, e, "CREATE FUNCTION uf3_ok(a INT) RETURNS INT RETURN a + 1")
	if rows := mustRows(t, e, "SELECT uf3_ok(uf3_ok(1))"); len(rows) != 1 || rows[0][0].I != 3 {
		t.Fatalf("守卫复位后期望 3，实际 %+v", rows)
	}
}
