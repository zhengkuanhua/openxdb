// Copyright 2026 OpenXDB Authors.
// SPDX-License-Identifier: Apache-2.0
//
// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.1.4 W4 内置函数族
// （TC-FUN-101~112）的回归用例。

package sql_test

import (
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// w4One 执行单列 SELECT，返回首行首列的 Value。
func w4One(t *testing.T, e *sql.Engine, stmt string) sql.Value {
	t.Helper()
	rows := mustRows(t, e, stmt)
	if len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("Execute(%q): want 1x1 result, got %dx%d", stmt, len(rows), len(rows[0]))
	}
	return rows[0][0]
}

// w4Text 同 w4One，但返回渲染文本；NULL 统一渲染为 "NULL"（Value.String 口径）。
func w4Text(t *testing.T, e *sql.Engine, stmt string) string {
	t.Helper()
	return w4One(t, e, stmt).String()
}

// TestW4StringFuncs 覆盖 TC-FUN-101~106：字符串函数族的取值、NULL 传播与
// UTF-8 字节/字符两种长度口径。
func TestW4StringFuncs(t *testing.T) {
	e := newEngine(t)
	cases := []struct{ stmt, want string }{
		// TC-FUN-101 CONCAT：多参拼接；任一实参为 NULL 则整体 NULL（MySQL 语义）。
		{"SELECT CONCAT('a', 'b', 'c')", "abc"},
		{"SELECT CONCAT('n=', 42)", "n=42"},
		{"SELECT CONCAT('a', NULL, 'b')", "NULL"},
		// TC-FUN-102 UPPER / LOWER（含 UCASE / LCASE 同义名）。
		{"SELECT UPPER('aBc')", "ABC"},
		{"SELECT LOWER('AbC')", "abc"},
		{"SELECT UCASE('x1')", "X1"},
		{"SELECT LCASE('X1')", "x1"},
		{"SELECT UPPER(NULL)", "NULL"},
		// TC-FUN-103 LENGTH / CHAR_LENGTH：前者字节数，后者字符数。中文 '中'
		// 在 UTF-8 下占 3 字节，故 LENGTH('中a')=4、CHAR_LENGTH('中a')=2。
		{"SELECT LENGTH('中a')", "4"},
		{"SELECT CHAR_LENGTH('中a')", "2"},
		{"SELECT OCTET_LENGTH('abc')", "3"},
		{"SELECT CHARACTER_LENGTH('abcd')", "4"},
		{"SELECT LENGTH(NULL)", "NULL"},
		// TC-FUN-104 SUBSTR / SUBSTRING：1-based 起点、可选长度、负起点从尾部算、
		// 起点 0 视为空串、越界截断。
		{"SELECT SUBSTR('abcdef', 2, 3)", "bcd"},
		{"SELECT SUBSTRING('abcdef', 2)", "bcdef"},
		{"SELECT SUBSTR('abcdef', -2)", "ef"},
		{"SELECT SUBSTR('abcdef', 0, 2)", ""},
		{"SELECT SUBSTR('abcdef', 4, 99)", "def"},
		{"SELECT SUBSTR('abcdef', 9)", ""},
		{"SELECT SUBSTR(NULL, 1, 2)", "NULL"},
		// TC-FUN-105 TRIM / LTRIM / RTRIM：仅按半角空格裁剪（边界见
		// KNOWN_LIMITATIONS §4：不支持 TRIM(BOTH ... FROM ...)）。
		{"SELECT TRIM('  x  ')", "x"},
		{"SELECT LTRIM('  x  ')", "x  "},
		{"SELECT RTRIM('  x  ')", "  x"},
		{"SELECT TRIM(NULL)", "NULL"},
		// TC-FUN-106 REPLACE：全部替换；from 为空串时返回原串（MySQL 语义）。
		{"SELECT REPLACE('aXbXc', 'X', '-')", "a-b-c"},
		{"SELECT REPLACE('abc', '', '_')", "abc"},
		{"SELECT REPLACE(NULL, 'a', 'b')", "NULL"},
	}
	for _, c := range cases {
		if got := w4Text(t, e, c.stmt); got != c.want {
			t.Fatalf("Execute(%q): want %q, got %q", c.stmt, c.want, got)
		}
	}
}

// TestW4NumericFuncs 覆盖 TC-FUN-107~108：数值函数族的取整规则、返回形态
// （整数结果落 INT、其余落 DECIMAL）与异常边界（除零 / 溢出返回 NULL）。
func TestW4NumericFuncs(t *testing.T) {
	e := newEngine(t)
	cases := []struct{ stmt, want string }{
		// TC-FUN-107 ROUND / CEIL / FLOOR。
		{"SELECT ROUND(3.14159, 2)", "3.14"},
		{"SELECT ROUND(3.14159)", "3"},
		{"SELECT ROUND(2.5)", "3"},
		{"SELECT ROUND(-2.5)", "-3"},
		{"SELECT ROUND(1234, -2)", "1200"},
		{"SELECT CEIL(1.2)", "2"},
		{"SELECT CEILING(1.2)", "2"},
		{"SELECT FLOOR(1.8)", "1"},
		{"SELECT ROUND(NULL, 2)", "NULL"},
		// TC-FUN-108 ABS / MOD / POWER。
		{"SELECT ABS(-5)", "5"},
		{"SELECT ABS(-1.5)", "1.5"},
		{"SELECT MOD(10, 3)", "1"},
		{"SELECT MOD(-10, 3)", "-1"},
		{"SELECT MOD(10, 0)", "NULL"},
		{"SELECT POWER(2, 10)", "1024"},
		{"SELECT POW(2, 0.5)", "1.4142"},
		{"SELECT POWER(10, 400)", "NULL"},
	}
	for _, c := range cases {
		if got := w4Text(t, e, c.stmt); got != c.want {
			t.Fatalf("Execute(%q): want %q, got %q", c.stmt, c.want, got)
		}
	}
	// 整数结果落 INT（而不是 "3.0000" 形态），保证客户端解析一致。
	if v := w4One(t, e, "SELECT ROUND(3.14159)"); v.Kind != "INT" {
		t.Fatalf("ROUND integer form: want Kind INT, got %q", v.Kind)
	}
}

// TestW4NullFuncs 覆盖 TC-FUN-109：IFNULL / COALESCE / NULLIF。
func TestW4NullFuncs(t *testing.T) {
	e := newEngine(t)
	cases := []struct{ stmt, want string }{
		{"SELECT IFNULL(NULL, 'x')", "x"},
		{"SELECT IFNULL('keep', 'x')", "keep"},
		{"SELECT COALESCE(NULL, NULL, 3)", "3"},
		{"SELECT COALESCE('first', 'second')", "first"},
		{"SELECT COALESCE(NULL, NULL)", "NULL"},
		{"SELECT NULLIF(1, 1)", "NULL"},
		{"SELECT NULLIF(1, 2)", "1"},
		{"SELECT NULLIF('a', 'a')", "NULL"},
		{"SELECT NULLIF('a', 'b')", "a"},
	}
	for _, c := range cases {
		if got := w4Text(t, e, c.stmt); got != c.want {
			t.Fatalf("Execute(%q): want %q, got %q", c.stmt, c.want, got)
		}
	}
}

// TestW4TimeFuncs 覆盖 TC-FUN-110：NOW / CURDATE 及其同义关键字的返回格式，
// 并验证同一语句内多次出现取同一时刻（语句级时间戳，非逐行取样）。
func TestW4TimeFuncs(t *testing.T) {
	e := newEngine(t)
	for _, stmt := range []string{"SELECT NOW()", "SELECT CURRENT_TIMESTAMP()"} {
		got := w4Text(t, e, stmt)
		if _, err := time.Parse("2006-01-02 15:04:05", got); err != nil {
			t.Fatalf("Execute(%q): want datetime format, got %q (%v)", stmt, got, err)
		}
	}
	for _, stmt := range []string{"SELECT CURDATE()", "SELECT CURRENT_DATE()"} {
		got := w4Text(t, e, stmt)
		if _, err := time.Parse("2006-01-02", got); err != nil {
			t.Fatalf("Execute(%q): want date format, got %q (%v)", stmt, got, err)
		}
	}
	// NOW 与 CURDATE 必须自洽：日期部分一致。
	res := mustExec(t, e, "SELECT NOW(), CURDATE()")
	if len(res.Rows) != 1 || len(res.Rows[0]) != 2 {
		t.Fatalf("SELECT NOW(), CURDATE(): want 1x2, got %dx%d", len(res.Rows), len(res.Rows[0]))
	}
	if dt := res.Rows[0][0].S; len(dt) < 10 || dt[:10] != res.Rows[0][1].S {
		t.Fatalf("NOW()=%q 与 CURDATE()=%q 日期部分不一致", dt, res.Rows[0][1].S)
	}
}

// TestW4CastFunc 覆盖 TC-FUN-111：CAST(expr AS type) 的类型归一与转换。
func TestW4CastFunc(t *testing.T) {
	e := newEngine(t)
	cases := []struct{ stmt, want string }{
		{"SELECT CAST('12' AS INT)", "12"},
		{"SELECT CAST(12 AS TEXT)", "12"},
		{"SELECT CAST('1.234' AS DECIMAL(10,2))", "1.23"},
		{"SELECT CAST(1.9 AS INT)", "1"},
		{"SELECT CAST(NULL AS INT)", "NULL"},
	}
	for _, c := range cases {
		if got := w4Text(t, e, c.stmt); got != c.want {
			t.Fatalf("Execute(%q): want %q, got %q", c.stmt, c.want, got)
		}
	}
	// 类型落地：CAST AS INT 返回 INT kind，AS TEXT 返回 TEXT kind。
	if v := w4One(t, e, "SELECT CAST('12' AS INT)"); v.Kind != "INT" {
		t.Fatalf("CAST(... AS INT): want Kind INT, got %q", v.Kind)
	}
	if v := w4One(t, e, "SELECT CAST(12 AS TEXT)"); v.Kind != "TEXT" {
		t.Fatalf("CAST(... AS TEXT): want Kind TEXT, got %q", v.Kind)
	}
}

// TestW4ConnectionID 覆盖 TC-FUN-112：CONNECTION_ID() 在同一会话内稳定、
// 不同会话彼此不同，且不参与查询缓存。
func TestW4ConnectionID(t *testing.T) {
	e := newEngine(t)
	first := w4One(t, e, "SELECT CONNECTION_ID()")
	if first.Kind != "INT" {
		t.Fatalf("CONNECTION_ID(): want Kind INT, got %q", first.Kind)
	}
	if first.I <= 0 {
		t.Fatalf("CONNECTION_ID(): want positive id, got %d", first.I)
	}
	if again := w4One(t, e, "SELECT CONNECTION_ID()"); again.I != first.I {
		t.Fatalf("CONNECTION_ID(): want stable %d in same session, got %d", first.I, again.I)
	}
	// 独立会话（NewSession）分配不同 ID。
	sess := e.NewSession()
	res, err := e.ExecuteAsSession("SELECT CONNECTION_ID()", "root", sess)
	if err != nil {
		t.Fatalf("ExecuteTextAsSession(CONNECTION_ID): %v", err)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		t.Fatalf("CONNECTION_ID(): want 1x1, got %dx%d", len(res.Rows), len(res.Rows[0]))
	}
	fresh := res.Rows[0][0]
	if fresh.I == first.I {
		t.Fatalf("CONNECTION_ID(): want distinct id across sessions, got %d twice", fresh.I)
	}
	if fresh.I <= 0 {
		t.Fatalf("CONNECTION_ID(): want positive id for new session, got %d", fresh.I)
	}
}

// TestW4FuncsWithFrom 验证函数在带 FROM 的投影、WHERE 与 UPDATE SET 三个
// 求值路径上一致生效（分别对应 finishSelect / evalExprForRow / evalSetExpr）。
func TestW4FuncsWithFrom(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE w4_fun (id INT, name TEXT)")
	mustExec(t, e, "INSERT INTO w4_fun (id, name) VALUES (1, ' ab '), (2, 'cd')")

	rows := mustRows(t, e, "SELECT id, UPPER(TRIM(name)), LENGTH(name) FROM w4_fun ORDER BY id")
	if len(rows) != 2 {
		t.Fatalf("SELECT with funcs: want 2 rows, got %d", len(rows))
	}
	if got := rows[0][1].S; got != "AB" {
		t.Fatalf("UPPER(TRIM(name)) row1: want AB, got %q", got)
	}
	if got := rows[1][2].String(); got != "2" {
		t.Fatalf("LENGTH(name) row2: want 2, got %q", got)
	}

	// WHERE 位置：表达式求值路径。
	rows = mustRows(t, e, "SELECT id FROM w4_fun WHERE UPPER(name) = UPPER('cd')")
	if len(rows) != 1 || rows[0][0].String() != "2" {
		t.Fatalf("WHERE UPPER(name): want id 2, got %v", rows)
	}

	// UPDATE SET 位置：evalSetExpr 路径。
	mustExec(t, e, "UPDATE w4_fun SET name = CONCAT(TRIM(name), '!') WHERE id = 1")
	rows = mustRows(t, e, "SELECT name FROM w4_fun WHERE id = 1")
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0].S != "ab!" {
		t.Fatalf("UPDATE SET CONCAT: want ab!, got %v", rows)
	}
}

// TestW4FuncUnknownStillRejected 验证未注册函数名仍保持原有报错，避免本次
// 白名单扩展把任意 ident(...) 放进解析器。
func TestW4FuncUnknownStillRejected(t *testing.T) {
	e := newEngine(t)
	if _, err := e.Execute("SELECT NOSUCHFUNC(1)"); err == nil {
		t.Fatal("SELECT NOSUCHFUNC(1): want error, got nil")
	}
}
