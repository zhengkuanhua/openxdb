package sql_test

// v2.1.0 D2/D4：反引号引用标识符（`db`.`tbl` / `col`）回归测试。
// 缺陷：词法器不含反引号分支，MySQL 标准写法直接报
// "unexpected character '`' at N"，导致 mysql CLI 的 COM_INIT_DB 修复
// 链路（内部拼 `USE \`db\``）以及各语言驱动的标识符转义全部不可用。
// 修复：词法器新增 lexBacktickIdent，去引号后按 tokIdent 产出（`` 反转义）。

import (
	"testing"
)

// TestBacktickIdentBasic 反引号包裹库名/表名/列名，等价于裸标识符。
func TestBacktickIdentBasic(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE DATABASE `d4a`")
	mustExec(t, e, "USE `d4a`")
	mustExec(t, e, "CREATE TABLE `ta` (`id` INT PRIMARY KEY, `v` TEXT)")
	mustExec(t, e, "INSERT INTO `ta` (`id`, `v`) VALUES (1, 'x')")

	rows := mustRows(t, e, "SELECT `id`, `v` FROM `ta`")
	if len(rows) != 1 || rows[0][0].I != 1 || rows[0][1].S != "x" {
		t.Fatalf("SELECT `id`,`v` FROM `ta`: got %+v", rows)
	}
	// 全限定名各段均可加反引号。
	rows = mustRows(t, e, "SELECT `id` FROM `d4a`.`ta` WHERE `id` = 1")
	if len(rows) != 1 || rows[0][0].I != 1 {
		t.Fatalf("qualified backtick select: got %+v", rows)
	}
}

// TestBacktickIdentKeywordAndSpecial 引号内关键字/空格/数字开头不被误判，
// 原样作为对象名。
func TestBacktickIdentKeywordAndSpecial(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE `select order` (`from` INT)")
	mustExec(t, e, "INSERT INTO `select order` (`from`) VALUES (7)")
	rows := mustRows(t, e, "SELECT `from` FROM `select order`")
	if len(rows) != 1 || rows[0][0].I != 7 {
		t.Fatalf("keyword-named table: got %+v", rows)
	}
	// 数字开头（裸标识符非法）在反引号内合法。
	mustExec(t, e, "CREATE TABLE `2026log` (`id` INT)")
	mustExec(t, e, "INSERT INTO `2026log` VALUES (1)")
	if n := len(mustRows(t, e, "SELECT `id` FROM `2026log`")); n != 1 {
		t.Fatalf("digit-leading table: want 1 row, got %d", n)
	}
}

// TestBacktickIdentEscape 连续两个反引号表示一个字面反引号。
func TestBacktickIdentEscape(t *testing.T) {
	e := newEngine(t)
	// 表名 a`b，SQL 字面写为 `a``b`。
	mustExec(t, e, "CREATE TABLE `a``b` (`id` INT)")
	mustExec(t, e, "INSERT INTO `a``b` VALUES (3)")
	rows := mustRows(t, e, "SELECT `id` FROM `a``b`")
	if len(rows) != 1 || rows[0][0].I != 3 {
		t.Fatalf("escaped backtick table: got %+v", rows)
	}
}

// TestBacktickIdentErrors 未闭合与空标识符必须报错（不得静默产出空名）。
func TestBacktickIdentErrors(t *testing.T) {
	e := newEngine(t)
	for _, stmt := range []string{
		"SELECT * FROM `unterminated",
		"SELECT 1 FROM ``",
	} {
		if _, err := e.Execute(stmt); err == nil {
			t.Fatalf("Execute(%q): want error, got nil", stmt)
		}
	}
}

// TestBacktickUseUnknownDatabase 反引号形式的 USE 未知库仍报错（COM_INIT_DB 链路）。
func TestBacktickUseUnknownDatabase(t *testing.T) {
	e := newEngine(t)
	if _, err := e.Execute("USE `no_such_db_xyz`"); err == nil {
		t.Fatalf("USE `no_such_db_xyz`: want error, got nil")
	}
}
