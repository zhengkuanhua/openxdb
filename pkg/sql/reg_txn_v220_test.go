package sql_test

import "testing"

// TestW10StartTransaction 覆盖 v2.2.0 W10 / TC-TXN-101：
// START TRANSACTION 与 BEGIN 等价，支持 READ WRITE / READ ONLY 特性词，
// 事务内写入在 ROLLBACK 后回滚、在 COMMIT 后持久。
func TestW10StartTransaction(t *testing.T) {
	e := newEngine(t)
	setupUsers(t, e)

	// 纯开启：语法必须被接受（不得报 unsupported statement）。
	mustExec(t, e, "START TRANSACTION")
	mustExec(t, e, "ROLLBACK")

	// 特性词形式。
	mustExec(t, e, "START TRANSACTION READ WRITE")
	mustExec(t, e, "ROLLBACK")
	mustExec(t, e, "START TRANSACTION READ ONLY")
	mustExec(t, e, "ROLLBACK")

	// 事务内写入 + ROLLBACK：数据不得残留。
	mustExec(t, e, "START TRANSACTION")
	mustExec(t, e, "INSERT INTO users(id, name, age) VALUES(901, 'txn-rollback', 20)")
	mustExec(t, e, "ROLLBACK")
	rows := mustRows(t, e, "SELECT name FROM users WHERE id = 901")
	if len(rows) != 0 {
		t.Fatalf("START TRANSACTION + ROLLBACK: want 0 rows, got %d", len(rows))
	}

	// 事务内写入 + COMMIT：数据持久。
	mustExec(t, e, "START TRANSACTION")
	mustExec(t, e, "INSERT INTO users(id, name, age) VALUES(902, 'txn-commit', 21)")
	mustExec(t, e, "COMMIT")
	rows = mustRows(t, e, "SELECT name FROM users WHERE id = 902")
	if len(rows) != 1 {
		t.Fatalf("START TRANSACTION + COMMIT: want 1 row, got %d", len(rows))
	}
	if got := rows[0][0].String(); got != "txn-commit" {
		t.Fatalf("START TRANSACTION + COMMIT: want %q, got %q", "txn-commit", got)
	}

	// 拼写错误必须有明确报错，不能静默通过。
	mustErr(t, e, "START", "expected keyword TRANSACTION")
	mustErr(t, e, "START TRANSACTIONX", "expected keyword TRANSACTION")
}
