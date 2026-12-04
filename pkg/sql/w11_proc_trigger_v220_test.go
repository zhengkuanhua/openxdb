package sql_test

import "testing"

// v2.2.0 W11 回归：协议层复合体切分后的语义层闭环。
// TC-PROC-101 多语句过程体、TC-PROC-106 OUT 参数 SET 回写、TC-TRIG-101 BEGIN...END 复合触发器。

// TestW11ProcMultiStatementBody 覆盖 TC-PROC-101：过程体含多条分号分隔语句，
// 由 CREATE PROCEDURE 整体保存、CALL 时逐条执行。
func TestW11ProcMultiStatementBody(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE sx_emp (id INT PRIMARY KEY, name TEXT)")
	mustExec(t, e, "CREATE PROCEDURE sx_p_multi() BEGIN INSERT INTO sx_emp(id,name) VALUES(311,'a'); INSERT INTO sx_emp(id,name) VALUES(312,'b') END")
	mustExec(t, e, "CALL sx_p_multi()")
	got := mustRows(t, e, "SELECT COUNT(*) FROM sx_emp")
	if len(got) != 1 || got[0][0].I != 2 {
		t.Fatalf("multi statement body count mismatch: %v", got)
	}
}

// TestW11ProcOutParamSet 覆盖 TC-PROC-106：OUT 参数过程体内 SET <param> = <expr>
// 可正确求值并回写调用方 @变量（末位无分号的单语句过程体同样成立）。
func TestW11ProcOutParamSet(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE PROCEDURE sx_p_out(OUT o INT) BEGIN SET o=1 END")
	mustExec(t, e, "CALL sx_p_out(@r)")
	got := mustRows(t, e, "SELECT @r")
	if len(got) != 1 || got[0][0].I != 1 {
		t.Fatalf("OUT param writeback mismatch: %v", got)
	}
}

// TestW11ProcOutParamMultiStmt 覆盖 OUT 参数与多语句过程体组合：SET 回写后
// 继续执行写入语句，两条路径互不干扰。
func TestW11ProcOutParamMultiStmt(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE sx_emp (id INT PRIMARY KEY, name TEXT)")
	mustExec(t, e, "CREATE PROCEDURE sx_p_out2(OUT o INT) BEGIN SET o=7; INSERT INTO sx_emp(id,name) VALUES(313,'c') END")
	mustExec(t, e, "CALL sx_p_out2(@r2)")
	got := mustRows(t, e, "SELECT @r2")
	if len(got) != 1 || got[0][0].I != 7 {
		t.Fatalf("OUT param with multi statement body mismatch: %v", got)
	}
	rows := mustRows(t, e, "SELECT COUNT(*) FROM sx_emp")
	if len(rows) != 1 || rows[0][0].I != 1 {
		t.Fatalf("OUT param multi statement insert mismatch: %v", rows)
	}
}

// TestW11ProcInoutParam 覆盖 INOUT 参数回写：初始值取调用方当前值，过程体累加后写回。
func TestW11ProcInoutParam(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "SET @n = 5")
	mustExec(t, e, "CREATE PROCEDURE sx_p_inout(INOUT n INT) BEGIN SET n = n + 1 END")
	mustExec(t, e, "CALL sx_p_inout(@n)")
	got := mustRows(t, e, "SELECT @n")
	if len(got) != 1 || got[0][0].I != 6 {
		t.Fatalf("INOUT param writeback mismatch: %v", got)
	}
}

// TestW11TriggerCompositeBody 覆盖 TC-TRIG-101：BEGIN...END 复合体触发器整体保存，
// 触发时执行体内全部语句。
func TestW11TriggerCompositeBody(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE sx_emp (id INT PRIMARY KEY, name TEXT)")
	mustExec(t, e, "CREATE TABLE sx_audit (id INT, tag TEXT)")
	mustExec(t, e, "CREATE TRIGGER sx_trg_c AFTER INSERT ON sx_emp FOR EACH ROW BEGIN INSERT INTO sx_audit(id,tag) VALUES(NEW.id,'a'); END")
	mustExec(t, e, "INSERT INTO sx_emp(id,name) VALUES(401,'z')")
	got := mustRows(t, e, "SELECT id, tag FROM sx_audit")
	if len(got) != 1 || got[0][0].I != 401 || got[0][1].S != "a" {
		t.Fatalf("composite trigger body mismatch: %v", got)
	}
}

// TestW11TriggerCompositeMultiStmt 覆盖复合体触发器中的多语句体：两条写入均生效。
func TestW11TriggerCompositeMultiStmt(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE sx_emp (id INT PRIMARY KEY, name TEXT)")
	mustExec(t, e, "CREATE TABLE sx_audit (id INT, tag TEXT)")
	mustExec(t, e, "CREATE TRIGGER sx_trg_c2 AFTER INSERT ON sx_emp FOR EACH ROW BEGIN INSERT INTO sx_audit(id,tag) VALUES(NEW.id,'a'); INSERT INTO sx_audit(id,tag) VALUES(403,'b'); END")
	mustExec(t, e, "INSERT INTO sx_emp(id,name) VALUES(402,'z')")
	got := mustRows(t, e, "SELECT COUNT(*) FROM sx_audit")
	if len(got) != 1 || got[0][0].I != 2 {
		t.Fatalf("composite trigger multi statement mismatch: %v", got)
	}
}
