// Copyright 2026 OpenXDB Authors.
// SPDX-License-Identifier: Apache-2.0
//
// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.1.4 W5 DESCRIBE 语句
// （TC-DDL-111）的回归用例。

package sql_test

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// describeRows 把结果集渲染成 [][]string，NULL 值统一渲染为 "<NULL>"，便于逐格比对。
func describeRows(t *testing.T, e *sql.Engine, stmt string) [][]string {
	t.Helper()
	res := mustExec(t, e, stmt)
	if len(res.Columns) == 0 {
		t.Fatalf("Execute(%q): expected result set, got DML result", stmt)
	}
	out := make([][]string, 0, len(res.Rows))
	for _, r := range res.Rows {
		cells := make([]string, len(r))
		for i, v := range r {
			if v.Kind == "NULL" {
				cells[i] = "<NULL>"
				continue
			}
			cells[i] = v.S
			if v.Kind == "INT" {
				cells[i] = strings.TrimSpace(v.S)
				if cells[i] == "" {
					cells[i] = "<INT>"
				}
			}
		}
		out = append(out, cells)
	}
	return out
}

// TestDescribeColumnList 覆盖 TC-DDL-111 主链路：DESCRIBE 输出 MySQL 六列
// （Field / Type / Null / Key / Default / Extra），并校验主键 PRI、列级 UNIQUE 的 UNI、
// 普通索引成员的 MUL、精度参数回放、DEFAULT 回放与 AUTO_INCREMENT 的 extra。
func TestDescribeColumnList(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, `CREATE TABLE w5_cols (
		id INT AUTO_INCREMENT PRIMARY KEY,
		name VARCHAR(32) UNIQUE,
		score DECIMAL(12,2) DEFAULT 3.14,
		day DATE DEFAULT '2026-01-01',
		doc JSON,
		note TEXT,
		KEY idx_note (note)
	)`)

	res := mustExec(t, e, "DESCRIBE w5_cols")
	wantCols := []string{"Field", "Type", "Null", "Key", "Default", "Extra"}
	if len(res.Columns) != len(wantCols) {
		t.Fatalf("columns: want %v, got %v", wantCols, res.Columns)
	}
	for i, want := range wantCols {
		if res.Columns[i] != want {
			t.Fatalf("column %d: want %q, got %q", i, want, res.Columns[i])
		}
	}

	want := [][]string{
		{"id", "INT", "NO", "PRI", "<NULL>", "auto_increment"},
		{"name", "TEXT(32)", "YES", "UNI", "<NULL>", ""},
		{"score", "DECIMAL(12,2)", "YES", "", "3.14", ""},
		{"day", "DATE", "YES", "", "'2026-01-01'", ""},
		{"doc", "TEXT", "YES", "", "<NULL>", ""},
		{"note", "TEXT", "YES", "MUL", "<NULL>", ""},
	}
	got := describeRows(t, e, "DESCRIBE w5_cols")
	if len(got) != len(want) {
		t.Fatalf("row count: want %d, got %d (%v)", len(want), len(got), got)
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("row %d width: want %d, got %d", i, len(want[i]), len(got[i]))
		}
		for j := range want[i] {
			if got[i][j] != want[i][j] {
				t.Fatalf("row %d col %s: want %q, got %q (row=%v)", i, wantCols[j], want[i][j], got[i][j], got[i])
			}
		}
	}
}

// TestDescribeStatementAliases 覆盖 TC-DDL-111 等价入口：DESCRIBE / DESC / describe /
// SHOW COLUMNS FROM|IN / SHOW FULL COLUMNS / SHOW FULL FIELDS / EXPLAIN <t> 结果完全一致。
func TestDescribeStatementAliases(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE w5_alias (id INT PRIMARY KEY, code TEXT UNIQUE, v DECIMAL(8,2))")

	base := describeRows(t, e, "DESCRIBE w5_alias")
	if len(base) != 3 {
		t.Fatalf("want 3 columns, got %d", len(base))
	}
	aliases := []string{
		"DESC w5_alias",
		"describe w5_alias",
		"Describe w5_alias",
		"SHOW COLUMNS FROM w5_alias",
		"SHOW COLUMNS IN w5_alias",
		"SHOW FULL COLUMNS FROM w5_alias",
		"SHOW FULL FIELDS FROM w5_alias",
		"EXPLAIN w5_alias",
		"EXPLAIN SELECT * FROM w5_alias",
	}
	for _, stmt := range aliases {
		got := describeRows(t, e, stmt)
		if stmt == "EXPLAIN SELECT * FROM w5_alias" {
			// EXPLAIN <SELECT> 仍走执行计划分支，只校验不被误判为 DESCRIBE（有结果集且非列清单）。
			if len(got) == len(base) && strings.Join(got[0], "|") == strings.Join(base[0], "|") {
				t.Fatalf("%q: EXPLAIN SELECT 被误判为 DESCRIBE", stmt)
			}
			continue
		}
		if len(got) != len(base) {
			t.Fatalf("%q: want %d rows, got %d", stmt, len(base), len(got))
		}
		for i := range base {
			if strings.Join(got[i], "|") != strings.Join(base[i], "|") {
				t.Fatalf("%q row %d: want %v, got %v", stmt, i, base[i], got[i])
			}
		}
	}
}

// TestDescribeAfterAlter 覆盖列清单随 DDL 变更同步：ADD COLUMN / MODIFY COLUMN / CREATE INDEX
// 之后 DESCRIBE 立即呈现新的类型参数与 Key。
func TestDescribeAfterAlter(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE w5_alter (id INT PRIMARY KEY, amount INT)")
	mustExec(t, e, "ALTER TABLE w5_alter ADD COLUMN remark VARCHAR(16)")
	mustExec(t, e, "ALTER TABLE w5_alter MODIFY COLUMN amount DECIMAL(10,2)")
	mustExec(t, e, "CREATE INDEX idx_remark ON w5_alter (remark)")

	got := describeRows(t, e, "DESCRIBE w5_alter")
	want := [][]string{
		{"id", "INT", "NO", "PRI", "<NULL>", ""},
		{"amount", "DECIMAL(10,2)", "YES", "", "<NULL>", ""},
		{"remark", "TEXT(16)", "YES", "MUL", "<NULL>", ""},
	}
	if len(got) != len(want) {
		t.Fatalf("want %d rows, got %d (%v)", len(want), len(got), got)
	}
	for i := range want {
		if strings.Join(got[i], "|") != strings.Join(want[i], "|") {
			t.Fatalf("row %d: want %v, got %v", i, want[i], got[i])
		}
	}
}

// TestDescribeCompositePK 复合主键：每个成员均为 PRI + Null=NO；复合唯一索引成员按 MySQL
// 口径回落为 MUL（仅单列唯一索引为 UNI）。
func TestDescribeCompositePK(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE w5_ck (a INT, b INT, c TEXT, PRIMARY KEY (a, b), UNIQUE KEY uk_bc (b, c))")

	got := describeRows(t, e, "DESCRIBE w5_ck")
	want := [][]string{
		{"a", "INT", "NO", "PRI", "<NULL>", ""},
		{"b", "INT", "NO", "PRI", "<NULL>", ""},
		{"c", "TEXT", "YES", "MUL", "<NULL>", ""},
	}
	if len(got) != len(want) {
		t.Fatalf("want %d rows, got %d (%v)", len(want), len(got), got)
	}
	for i := range want {
		if strings.Join(got[i], "|") != strings.Join(want[i], "|") {
			t.Fatalf("row %d: want %v, got %v", i, want[i], got[i])
		}
	}
}

// TestDescribeErrors 覆盖错误口径：表不存在、缺表名、SHOW COLUMNS 缺 FROM/IN。
func TestDescribeErrors(t *testing.T) {
	e := newEngine(t)
	mustErr(t, e, "DESCRIBE no_such_table", "table not exists")
	mustErr(t, e, "DESC no_such_table", "table not exists")
	mustErr(t, e, "SHOW COLUMNS FROM no_such_table", "table not exists")
	mustErr(t, e, "EXPLAIN no_such_table", "table not exists")
	mustErr(t, e, "DESCRIBE", "table name")
	mustErr(t, e, "SHOW COLUMNS w5_x", "FROM or IN")
}
