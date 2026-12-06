package sql_test

// v2.3.0 W15-4 / W15-5 回归：
//   - SHOW CREATE FUNCTION <name>：由存储函数元数据重建 CREATE FUNCTION 文本；
//   - SHOW AUDITLOG [LIMIT n]：parser 接入内存审计环缓冲倒序查询。
//
// 口径说明：函数命名空间全局（与 SHOW FUNCTION STATUS 一致），但 SHOW CREATE
// FUNCTION 为只读自省语句，不属于管理语句白名单；SHOW AUDITLOG 属管理语句，
// 仅超级用户可执行（authz.go isAdminStmt）。

import (
	"strings"
	"testing"
)

// TestW15ShowCreateFunction 校验 6 列口径与两种函数体形态的重建结果。
func TestW15ShowCreateFunction(t *testing.T) {
	e := newEngine(t)

	// 单语句 RETURN 体。
	mustExec(t, e, "CREATE FUNCTION sx_cf_add(a INT, b INT) RETURNS INT RETURN a+b")
	res := mustExec(t, e, "SHOW CREATE FUNCTION sx_cf_add")
	if len(res.Columns) != 6 {
		t.Fatalf("SHOW CREATE FUNCTION: want 6 columns, got %d", len(res.Columns))
	}
	if got := res.Columns[0]; got != "Function" {
		t.Fatalf("SHOW CREATE FUNCTION: column0 want Function, got %q", got)
	}
	if got := res.Columns[2]; got != "Create Function" {
		t.Fatalf("SHOW CREATE FUNCTION: column2 want Create Function, got %q", got)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("SHOW CREATE FUNCTION: want 1 row, got %d", len(res.Rows))
	}
	if got := res.Rows[0][0].String(); got != "sx_cf_add" {
		t.Fatalf("Function column want sx_cf_add, got %q", got)
	}
	ddl := res.Rows[0][2].String()
	for _, want := range []string{
		"CREATE FUNCTION `sx_cf_add`(`a` INT, `b` INT) RETURNS INT",
		"RETURN a+b",
	} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("SHOW CREATE FUNCTION ddl missing %q, got:\n%s", want, ddl)
		}
	}
	// 单语句体不得被包成 BEGIN...END。
	if strings.Contains(ddl, "BEGIN") {
		t.Fatalf("single-statement body must not be wrapped in BEGIN...END, got:\n%s", ddl)
	}

	// BEGIN...END 体（存储时不保留包裹词，重建需补回）。
	mustExec(t, e, "CREATE FUNCTION sx_cf_body(a INT) RETURNS INT BEGIN RETURN a + 1 END")
	res = mustExec(t, e, "SHOW CREATE FUNCTION sx_cf_body")
	ddl = res.Rows[0][2].String()
	if !strings.Contains(ddl, "BEGIN\n") || !strings.Contains(ddl, "\nEND") {
		t.Fatalf("BEGIN...END body must be rebuilt with wrappers, got:\n%s", ddl)
	}
	if !strings.Contains(ddl, "RETURN a + 1") {
		t.Fatalf("BEGIN...END body content lost, got:\n%s", ddl)
	}

	// 非 INT 返回类型 + 无参函数。
	mustExec(t, e, "CREATE FUNCTION sx_cf_txt() RETURNS TEXT RETURN 'x'")
	res = mustExec(t, e, "SHOW CREATE FUNCTION sx_cf_txt")
	ddl = res.Rows[0][2].String()
	if !strings.Contains(ddl, "`sx_cf_txt`() RETURNS TEXT") {
		t.Fatalf("TEXT return type / empty param list wrong, got:\n%s", ddl)
	}

	// db 限定写法：函数命名空间全局，限定前缀被忽略。
	res = mustExec(t, e, "SHOW CREATE FUNCTION dbx.sx_cf_txt")
	if got := res.Rows[0][0].String(); got != "sx_cf_txt" {
		t.Fatalf("qualified name: Function column want sx_cf_txt, got %q", got)
	}

	// 不存在 / 同名过程：一律按“函数不存在”报错。
	mustErr(t, e, "SHOW CREATE FUNCTION sx_cf_missing", "function does not exist")
	mustExec(t, e, "CREATE PROCEDURE sx_cf_proc(IN a INT) BEGIN SELECT 1 END")
	mustErr(t, e, "SHOW CREATE FUNCTION sx_cf_proc", "function does not exist")
}

// TestW15ShowAuditLog SHOW AUDITLOG parser 接入：列口径、倒序、LIMIT 生效。
func TestW15ShowAuditLog(t *testing.T) {
	e := newEngine(t)

	// 先产生若干审计记录（DML/DDL 均记审计）。
	mustExec(t, e, "CREATE TABLE sx_audit_t (id INT PRIMARY KEY, v INT)")
	mustExec(t, e, "INSERT INTO sx_audit_t (id, v) VALUES (1, 10)")
	mustExec(t, e, "UPDATE sx_audit_t SET v = 20 WHERE id = 1")

	res := mustExec(t, e, "SHOW AUDITLOG")
	if len(res.Columns) != 10 {
		t.Fatalf("SHOW AUDITLOG: want 10 columns, got %d", len(res.Columns))
	}
	wantCols := []string{"id", "time", "user", "event", "object", "success", "duration_ms", "slow", "error", "detail"}
	for i, want := range wantCols {
		if got := res.Columns[i]; got != want {
			t.Fatalf("SHOW AUDITLOG: column%d want %q, got %q", i, want, got)
		}
	}
	if len(res.Rows) == 0 {
		t.Fatalf("SHOW AUDITLOG: want at least 1 record, got 0")
	}

	// 倒序：首行 id 应为最大。
	total := len(res.Rows)
	firstID := res.Rows[0][0].String()
	lastID := res.Rows[total-1][0].String()
	if firstID <= lastID {
		t.Fatalf("SHOW AUDITLOG must be newest-first, got first=%s last=%s", firstID, lastID)
	}

	// LIMIT n 生效。
	res2 := mustExec(t, e, "SHOW AUDITLOG LIMIT 2")
	if len(res2.Rows) != 2 {
		t.Fatalf("SHOW AUDITLOG LIMIT 2: want 2 rows, got %d", len(res2.Rows))
	}
	if res2.Rows[0][0].String() != firstID {
		t.Fatalf("SHOW AUDITLOG LIMIT 2: first row should be newest record %s, got %s",
			firstID, res2.Rows[0][0].String())
	}

	// LIMIT 超过记录数时按实际条数返回（不报错）。
	res3 := mustExec(t, e, "SHOW AUDITLOG LIMIT 100000")
	if len(res3.Rows) != total {
		t.Fatalf("SHOW AUDITLOG LIMIT oversized: want %d rows, got %d", total, len(res3.Rows))
	}

	// 非法 LIMIT 必须报错，不得静默全量。
	mustErr(t, e, "SHOW AUDITLOG LIMIT x", "limit")
}
