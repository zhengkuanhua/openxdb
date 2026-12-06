package sql_test

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.3.0 W13-1：用户变量会话级隔离与 MySQL 兼容语义专项测试。
// 覆盖：跨连接隔离、大小写不敏感、数值保真（小数/指数）、表达式参与
// （SELECT @a+1 / SELECT col+@n FROM t）、未设置报错、同名覆盖。

// execOn 在指定会话上执行语句。
func execOn(t *testing.T, e *sql.Engine, sess *sql.Session, stmt string) *sql.Result {
	t.Helper()
	res, err := e.ExecuteAsSession(stmt, sql.SuperUser, sess)
	if err != nil {
		t.Fatalf("ExecuteAsSession(%q): %v", stmt, err)
	}
	return res
}

// execErrOn 断言语句在指定会话上返回包含 wantSub 的错误。
func execErrOn(t *testing.T, e *sql.Engine, sess *sql.Session, stmt, wantSub string) {
	t.Helper()
	_, err := e.ExecuteAsSession(stmt, sql.SuperUser, sess)
	if err == nil {
		t.Fatalf("ExecuteAsSession(%q): want error containing %q, got nil", stmt, wantSub)
	}
	if !strings.Contains(err.Error(), wantSub) {
		t.Fatalf("ExecuteAsSession(%q): want error containing %q, got %v", stmt, wantSub, err)
	}
}

// TestW131UserVarSessionIsolation 用户变量按连接隔离：同连接可见、新连接不可见。
func TestW131UserVarSessionIsolation(t *testing.T) {
	e := newEngine(t)
	sess1 := e.NewSession()
	sess2 := e.NewSession()

	execOn(t, e, sess1, "SET @a=1")
	if got := execOn(t, e, sess1, "SELECT @a"); got.Rows[0][0].I != 1 {
		t.Fatalf("同会话 SELECT @a: want 1, got %+v", got.Rows[0][0])
	}
	// 跨连接不可见（TC-SES-101 口径）。
	execErrOn(t, e, sess2, "SELECT @a", "user variable not set: @a")
	// 另一会话独立赋值互不覆盖。
	execOn(t, e, sess2, "SET @a=2")
	if got := execOn(t, e, sess2, "SELECT @a"); got.Rows[0][0].I != 2 {
		t.Fatalf("sess2 SELECT @a: want 2, got %+v", got.Rows[0][0])
	}
	if got := execOn(t, e, sess1, "SELECT @a"); got.Rows[0][0].I != 1 {
		t.Fatalf("sess1 SELECT @a 被 sess2 覆盖: want 1, got %+v", got.Rows[0][0])
	}
}

// TestW131UserVarCaseInsensitive 用户变量名大小写不敏感（MySQL 语义）。
func TestW131UserVarCaseInsensitive(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()

	execOn(t, e, sess, "SET @CaseA=7")
	if got := execOn(t, e, sess, "SELECT @casea"); got.Rows[0][0].I != 7 {
		t.Fatalf("SELECT @casea: want 7, got %+v", got.Rows[0][0])
	}
	execOn(t, e, sess, "SET @MiX=9")
	if got := execOn(t, e, sess, "SELECT @mIx"); got.Rows[0][0].I != 9 {
		t.Fatalf("SELECT @mIx: want 9, got %+v", got.Rows[0][0])
	}
	// WHERE 路径同样大小写不敏感。
	execOn(t, e, sess, "CREATE TABLE w131_ci(id INT, PRIMARY KEY (id))")
	execOn(t, e, sess, "INSERT INTO w131_ci VALUES (7)")
	got := execOn(t, e, sess, "SELECT id FROM w131_ci WHERE id=@CASEA")
	if len(got.Rows) != 1 || got.Rows[0][0].I != 7 {
		t.Fatalf("WHERE id=@CASEA: want 1 行 7, got %+v", got.Rows)
	}
}

// TestW131UserVarNumericPreserved 数值保真：小数不再被截为 0，指数按整数取值。
func TestW131UserVarNumericPreserved(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()

	execOn(t, e, sess, "SET @d=1.5")
	v := execOn(t, e, sess, "SELECT @d").Rows[0][0]
	if v.S != "1.5" {
		t.Fatalf("SELECT @d: want 1.5, got Kind=%s S=%q I=%d", v.Kind, v.S, v.I)
	}
	execOn(t, e, sess, "SET @neg=-3")
	if got := execOn(t, e, sess, "SELECT @neg").Rows[0][0].I; got != -3 {
		t.Fatalf("SELECT @neg: want -3, got %d", got)
	}
	execOn(t, e, sess, "SET @e=1e3")
	if got := execOn(t, e, sess, "SELECT @e").Rows[0][0].I; got != 1000 {
		t.Fatalf("SELECT @e(1e3): want 1000, got %d", got)
	}
	execOn(t, e, sess, "SET @s='xyz'")
	if got := execOn(t, e, sess, "SELECT @s").Rows[0][0].S; got != "xyz" {
		t.Fatalf("SELECT @s: want xyz, got %q", got)
	}
}

// TestW131UserVarInExpression 用户变量可参与算术表达式（常量列与表列两条路径）。
func TestW131UserVarInExpression(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	execOn(t, e, sess, "SET @n=5")

	if got := execOn(t, e, sess, "SELECT @n+1"); got.Rows[0][0].I != 6 {
		t.Fatalf("SELECT @n+1: want 6, got %+v", got.Rows[0][0])
	}
	execOn(t, e, sess, "CREATE TABLE w131_t(id INT, score INT, PRIMARY KEY (id))")
	execOn(t, e, sess, "INSERT INTO w131_t VALUES (1,10),(2,20)")
	got := execOn(t, e, sess, "SELECT score+@n FROM w131_t ORDER BY id")
	if len(got.Rows) != 2 || got.Rows[0][0].I != 15 || got.Rows[1][0].I != 25 {
		t.Fatalf("SELECT score+@n FROM w131_t: want [15 25], got %+v", got.Rows)
	}
	// 表达式中变量未设置同样报错，不静默按 0 计算。
	execErrOn(t, e, sess, "SELECT @nosuch+1", "user variable not set: @nosuch")
}

// TestW131UserVarOverwrite 同名重复赋值以最后一次为准（会话内覆盖）。
func TestW131UserVarOverwrite(t *testing.T) {
	e := newEngine(t)
	sess := e.NewSession()
	execOn(t, e, sess, "SET @v=1")
	execOn(t, e, sess, "SET @v='second'")
	if got := execOn(t, e, sess, "SELECT @v").Rows[0][0].S; got != "second" {
		t.Fatalf("SET @v 覆盖: want second, got %q", got)
	}
}
