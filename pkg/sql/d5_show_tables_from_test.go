package sql

// v2.1.0 D5 缺陷修复验收用例：SHOW TABLES [FROM|IN <db>] 指定库列举。
//
// 缺陷背景（真机 201/202/203 复验 2026-12-01）：
//   `SHOW TABLES FROM <db>` 报 `unexpected token "FROM" at 12`，解析器只接受裸
//   SHOW TABLES。而 MySQL 客户端工具链（mysqldump、DBeaver、JDBC 元数据探测、
//   information_schema 兜底脚本）普遍以该形式跨库列举表，缺失即工具链不可用；
//   D2 已修复"SHOW TABLES 未按当前库过滤"，但指定库形式仍缺，属同一 SHOW 层的
//   剩余兼容缺口。
//
// 修复口径：解析器接受可选的 FROM / IN <db>（IN 为 MySQL 同义词），库名走标识符
// 通道（支持反引号）；执行器以显式库名优先于会话 CurrentDB，显式库不存在时按
// execUse 同口径报 `database not exists: <db>`，不静默返回空结果集。
//
// 覆盖点：
//  1. TestD5ShowTablesFromDatabase：跨库列举，FROM 与 IN 同义且结果一致；
//  2. TestD5ShowTablesFromOverridesSession：显式库名优先于会话 CurrentDB，
//     且不污染会话状态（后续裸 SHOW TABLES 仍按原当前库）；
//  3. TestD5ShowTablesFromUnknownDatabase：未知库报 database not exists；
//  4. TestD5ShowTablesFromDefaultAndQuoted：default 库与反引号库名可用；
//  5. TestD5ShowTablesNoFromUnchanged：裸 SHOW TABLES 行为不回退（D2 口径）。

import (
	"strings"
	"testing"
)

// d5TableNames 返回 SHOW TABLES 结果的首列（表名）序列。
func d5TableNames(res *Result) []string {
	out := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		out = append(out, row[0].S)
	}
	return out
}

// d5Prep 建好 a_db / b_db 两个库并各建一张表。
func d5Prep(t *testing.T) (*Executor, *Session) {
	t.Helper()
	e := newD1Node(t, "node-d5").e
	sess := e.NewSession()
	d1Exec(t, e, sess, "CREATE DATABASE a_db")
	d1Exec(t, e, sess, "CREATE DATABASE b_db")
	d1Exec(t, e, sess, "USE a_db")
	d1Exec(t, e, sess, "CREATE TABLE t_a (id INT PRIMARY KEY)")
	d1Exec(t, e, sess, "USE b_db")
	d1Exec(t, e, sess, "CREATE TABLE t_b (id INT PRIMARY KEY)")
	d1Exec(t, e, sess, "USE a_db")
	return e, sess
}

// hasOnly 判断表名集合恰好等于 want（顺序无关）。
func hasOnly(got []string, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	set := make(map[string]int, len(got))
	for _, g := range got {
		set[g]++
	}
	for _, w := range want {
		if set[w] == 0 {
			return false
		}
		set[w]--
	}
	return true
}

// TestD5ShowTablesFromDatabase：FROM / IN 两种写法等价，且各自只返回目标库的表。
func TestD5ShowTablesFromDatabase(t *testing.T) {
	e, sess := d5Prep(t)

	fromA := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES FROM a_db"))
	if !hasOnly(fromA, "t_a") {
		t.Fatalf("SHOW TABLES FROM a_db: got %v, want [t_a]", fromA)
	}
	inA := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES IN a_db"))
	if !hasOnly(inA, "t_a") {
		t.Fatalf("SHOW TABLES IN a_db: got %v, want [t_a] (IN 应等价 FROM)", inA)
	}
	fromB := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES FROM b_db"))
	if !hasOnly(fromB, "t_b") {
		t.Fatalf("SHOW TABLES FROM b_db: got %v, want [t_b]", fromB)
	}
}

// TestD5ShowTablesFromOverridesSession：显式库优先于会话当前库，且不改写会话状态。
func TestD5ShowTablesFromOverridesSession(t *testing.T) {
	e, sess := d5Prep(t)
	if sess.CurrentDB != "a_db" {
		t.Fatalf("precondition CurrentDB=%q, want a_db", sess.CurrentDB)
	}
	got := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES FROM b_db"))
	if !hasOnly(got, "t_b") {
		t.Fatalf("SHOW TABLES FROM b_db with CurrentDB=a_db: got %v, want [t_b]", got)
	}
	if sess.CurrentDB != "a_db" {
		t.Fatalf("SHOW TABLES FROM 不应改写会话 CurrentDB，got %q", sess.CurrentDB)
	}
	bare := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES"))
	if !hasOnly(bare, "t_a") {
		t.Fatalf("后续裸 SHOW TABLES: got %v, want [t_a]", bare)
	}
}

// TestD5ShowTablesFromUnknownDatabase：未知库按 MySQL 语义报错，不静默返回空集。
func TestD5ShowTablesFromUnknownDatabase(t *testing.T) {
	e, sess := d5Prep(t)
	d1ExecErr(t, e, sess, "SHOW TABLES FROM no_such_db", "database not exists: no_such_db")
	d1ExecErr(t, e, sess, "SHOW TABLES IN no_such_db", "database not exists: no_such_db")
}

// TestD5ShowTablesFromDefaultAndQuoted：default 库与反引号库名均可用。
func TestD5ShowTablesFromDefaultAndQuoted(t *testing.T) {
	e, sess := d5Prep(t)
	d1Exec(t, e, sess, "USE default")
	d1Exec(t, e, sess, "CREATE TABLE in_default (id INT PRIMARY KEY)")
	d1Exec(t, e, sess, "USE a_db")
	defaultTables := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES FROM `default`"))
	if !hasOnly(defaultTables, "in_default") {
		t.Fatalf("SHOW TABLES FROM `default`: got %v, want [in_default]", defaultTables)
	}
	quoted := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES FROM `b_db`"))
	if !hasOnly(quoted, "t_b") {
		t.Fatalf("SHOW TABLES FROM `b_db`: got %v, want [t_b]", quoted)
	}
}

// TestD5ShowTablesNoFromUnchanged：裸 SHOW TABLES 仍只列当前库（D2 口径不回退）。
func TestD5ShowTablesNoFromUnchanged(t *testing.T) {
	e, sess := d5Prep(t)
	got := d5TableNames(d1Exec(t, e, sess, "SHOW TABLES"))
	if !hasOnly(got, "t_a") {
		t.Fatalf("SHOW TABLES: got %v, want [t_a]（不得混入 b_db 的表）", got)
	}
	d1Exec(t, e, sess, "USE b_db")
	got = d5TableNames(d1Exec(t, e, sess, "SHOW TABLES"))
	if !hasOnly(got, "t_b") {
		t.Fatalf("SHOW TABLES after USE b_db: got %v, want [t_b]", got)
	}
	if strings.Contains(strings.Join(got, ","), "t_a") {
		t.Fatalf("SHOW TABLES after USE b_db 泄漏 a_db 表: %v", got)
	}
}
