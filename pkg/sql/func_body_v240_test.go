package sql_test

import (
	"testing"
)

// v2.4.0 W17-2：多语句 / 流程控制函数体在表达式上下文中可调用
//
// 口径：单语句体 `RETURN <expr>` 走 W15-1 快速路径（行为不变）；复合体
// （DECLARE/SET/IF/CASE/LOOP/WHILE/REPEAT/FOR/BEGIN 块等）在表达式求值期
// 由过程体解释器执行，RETURN 置位后沿语句层上抛结束整个函数体。表达式上下文
// 没有会话与事务，因此含表访问、游标、动态 SQL、异常处理的语句在开始执行前
// 即被拒绝并给出明确错误。

// TestW172FuncBodyIfElseIfElse 复合体 IF / ELSEIF / ELSE 分支各自 RETURN。
func TestW172FuncBodyIfElseIfElse(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_sign(a INT) RETURNS INT BEGIN
		IF a > 0 THEN
			RETURN 1;
		ELSEIF a < 0 THEN
			RETURN 0 - 1;
		ELSE
			RETURN 0;
		END IF;
	END`)
	if rows := mustRows(t, e, "SELECT fb_sign(5)"); rows[0][0].I != 1 {
		t.Fatalf("fb_sign(5) 期望 1，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT fb_sign(0 - 5)"); rows[0][0].I != -1 {
		t.Fatalf("fb_sign(-5) 期望 -1，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT fb_sign(0)"); rows[0][0].I != 0 {
		t.Fatalf("fb_sign(0) 期望 0，实际 %+v", rows[0])
	}
	// 参数个数仍按声明校验（复合体路径不走表达式快速路径的参数检查）
	mustErr(t, e, "SELECT fb_sign()", "expects 1 argument")
}

// TestW172FuncBodyWhileLoop WHILE + DECLARE/SET 局部变量累加。
func TestW172FuncBodyWhileLoop(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_while(n INT) RETURNS INT BEGIN
		DECLARE @i INT DEFAULT 1;
		DECLARE @s INT DEFAULT 0;
		WHILE @i <= n DO
			SET @s = @s + @i;
			SET @i = @i + 1;
		END WHILE;
		RETURN @s;
	END`)
	if rows := mustRows(t, e, "SELECT fb_while(5)"); rows[0][0].I != 15 {
		t.Fatalf("fb_while(5) 期望 15，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT fb_while(0)"); rows[0][0].I != 0 {
		t.Fatalf("fb_while(0) 期望 0，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyLoopIterateExit LOOP + IF/EXIT/ITERATE 组合。
func TestW172FuncBodyLoopIterateExit(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_loop(n INT) RETURNS INT BEGIN
		DECLARE @i INT DEFAULT 0;
		DECLARE @s INT DEFAULT 0;
		LOOP
			SET @i = @i + 1;
			IF @i > n THEN
				EXIT;
			END IF;
			IF @i = 2 THEN
				ITERATE;
			END IF;
			SET @s = @s + @i;
		END LOOP;
		RETURN @s;
	END`)
	// 1..4 跳过 2 → 1 + 3 + 4
	if rows := mustRows(t, e, "SELECT fb_loop(4)"); rows[0][0].I != 8 {
		t.Fatalf("fb_loop(4) 期望 8，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyRepeat REPEAT ... UNTIL 函数体。
func TestW172FuncBodyRepeat(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_repeat(n INT) RETURNS INT BEGIN
		DECLARE @i INT DEFAULT 0;
		DECLARE @s INT DEFAULT 0;
		REPEAT
			SET @i = @i + 1;
			SET @s = @s + @i;
		UNTIL @i >= n END REPEAT;
		RETURN @s;
	END`)
	if rows := mustRows(t, e, "SELECT fb_repeat(3)"); rows[0][0].I != 6 {
		t.Fatalf("fb_repeat(3) 期望 6，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyForLoop FOR i IN a..b 计数循环。
func TestW172FuncBodyForLoop(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_for(n INT) RETURNS INT BEGIN
		DECLARE @s INT DEFAULT 0;
		FOR @i IN 1 TO n LOOP
			SET @s = @s + @i;
		END FOR;
		RETURN @s;
	END`)
	if rows := mustRows(t, e, "SELECT fb_for(4)"); rows[0][0].I != 10 {
		t.Fatalf("fb_for(4) 期望 10，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyNestedBlockReturn 嵌套 BEGIN 块内 RETURN 穿透整个函数体。
func TestW172FuncBodyNestedBlockReturn(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_nest(a INT) RETURNS INT BEGIN
		BEGIN
			IF a > 0 THEN
				RETURN 7;
			END IF;
		END;
		RETURN 8;
	END`)
	if rows := mustRows(t, e, "SELECT fb_nest(1)"); rows[0][0].I != 7 {
		t.Fatalf("fb_nest(1) 期望 7（块内 RETURN 穿透），实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT fb_nest(0)"); rows[0][0].I != 8 {
		t.Fatalf("fb_nest(0) 期望 8，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyCaseStmt CASE 语句分支 RETURN。
func TestW172FuncBodyCaseStmt(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_case(a INT) RETURNS INT BEGIN
		CASE a
			WHEN 1 THEN
				RETURN 10;
			WHEN 2 THEN
				RETURN 20;
			ELSE
				RETURN 30;
		END CASE;
	END`)
	if rows := mustRows(t, e, "SELECT fb_case(1)"); rows[0][0].I != 10 {
		t.Fatalf("fb_case(1) 期望 10，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT fb_case(2)"); rows[0][0].I != 20 {
		t.Fatalf("fb_case(2) 期望 20，实际 %+v", rows[0])
	}
	if rows := mustRows(t, e, "SELECT fb_case(9)"); rows[0][0].I != 30 {
		t.Fatalf("fb_case(9) 期望 30，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyNoReturn 执行路径未命中任何 RETURN 时报明确错误。
func TestW172FuncBodyNoReturn(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_none(a INT) RETURNS INT BEGIN
		IF a > 0 THEN
			RETURN 1;
		END IF;
	END`)
	mustErr(t, e, "SELECT fb_none(0)", "ended without RETURN")
	if rows := mustRows(t, e, "SELECT fb_none(2)"); rows[0][0].I != 1 {
		t.Fatalf("fb_none(2) 期望 1，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyRejectSQLStmt 含表访问的函数体在表达式上下文被拒绝（执行前拦截）。
func TestW172FuncBodyRejectSQLStmt(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE fb_t (id INT)")
	mustExec(t, e, `CREATE FUNCTION fb_bad_sel() RETURNS INT BEGIN
		INSERT INTO fb_t (id) VALUES (1);
		RETURN 2;
	END`)
	mustErr(t, e, "SELECT fb_bad_sel()", "are supported in function body")
	// 被拒绝时不得留下任何副作用行
	if rows := mustRows(t, e, "SELECT COUNT(*) FROM fb_t"); rows[0][0].I != 0 {
		t.Fatalf("被拒绝的函数体不应写入 fb_t，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyCallOtherFunction 函数体内可调用另一个用户函数。
func TestW172FuncBodyCallOtherFunction(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE FUNCTION fb_inc(a INT) RETURNS INT RETURN a + 1")
	mustExec(t, e, `CREATE FUNCTION fb_dbl(a INT) RETURNS INT BEGIN
		RETURN fb_inc(a) * 2;
	END`)
	if rows := mustRows(t, e, "SELECT fb_dbl(3)"); rows[0][0].I != 8 {
		t.Fatalf("fb_dbl(3) 期望 8，实际 %+v", rows[0])
	}
}

// TestW172FuncBodyLoopBudget 表达式上下文的循环预算防死循环。
func TestW172FuncBodyLoopBudget(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE FUNCTION fb_inf(n INT) RETURNS INT BEGIN
		DECLARE @i INT DEFAULT 0;
		LOOP
			SET @i = @i + 1;
		END LOOP;
		RETURN @i;
	END`)
	mustErr(t, e, "SELECT fb_inf(1)", "loop exceeded")
}
