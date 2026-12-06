package sql_test

import "testing"

// v2.2.0 W10（TC-REG-004）：BLOB 的 X'...' 十六进制字面量。
//
// 词法层把 X'...' 解析为独立的 tokHexString，字面量层直接产出 Kind=BLOB 的值，
// 于是 BLOB 列无需经过 hex 文本校验即可落字节；写入字符列时按原始字节还原。
// BLOB 值内部统一以大写 hex 文本承载，读取/导出行为与既有 BLOB 完全一致。

func TestW10BlobHexLiteralWrite(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE b2 (id INT, raw BLOB, PRIMARY KEY (id))")
	// 大小写关键字与大小写十六进制均等价。
	mustExec(t, e, "INSERT INTO b2(id, raw) VALUES (1, X'62696e')")
	mustExec(t, e, "INSERT INTO b2(id, raw) VALUES (2, x'0A0B')")
	mustExec(t, e, "INSERT INTO b2(id, raw) VALUES (3, X'')")
	rows := mustRows(t, e, "SELECT id, raw FROM b2 ORDER BY id")
	if len(rows) != 3 {
		t.Fatalf("TC-REG-004: want 3 rows, got %d", len(rows))
	}
	want := []string{"62696E", "0A0B", ""}
	for i, w := range want {
		if rows[i][1].Kind != "BLOB" || rows[i][1].S != w {
			t.Fatalf("TC-REG-004 row %d: got %+v, want BLOB/%s", i, rows[i][1], w)
		}
	}
	// UPDATE 路径同样接受 X''；空值可被覆盖为等长字节串。
	mustExec(t, e, "UPDATE b2 SET raw = X'62696E' WHERE id = 3")
	rows = mustRows(t, e, "SELECT raw FROM b2 WHERE id = 3")
	if rows[0][0].S != "62696E" {
		t.Fatalf("TC-REG-004 overwrite: got %q", rows[0][0].S)
	}
}

func TestW10BlobHexLiteralInvalid(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE b3 (id INT, raw BLOB, PRIMARY KEY (id))")
	// 非 hex 字符
	mustErr(t, e, "INSERT INTO b3(id, raw) VALUES (1, X'zz')", "invalid hex literal")
	// 奇数长度
	mustErr(t, e, "INSERT INTO b3(id, raw) VALUES (1, X'123')", "invalid hex literal")
	// 未闭合
	mustErr(t, e, "INSERT INTO b3(id, raw) VALUES (1, X'6162)", "unterminated hex literal")
}

func TestW10BlobHexLiteralIntoText(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE b4 (id INT, note TEXT, PRIMARY KEY (id))")
	// X'' 是二进制字符串：写入字符列取原始字节，得到普通字符串值。
	mustExec(t, e, "INSERT INTO b4(id, note) VALUES (1, X'414243')")
	rows := mustRows(t, e, "SELECT note FROM b4 WHERE id = 1")
	if rows[0][0].Kind != "TEXT" || rows[0][0].S != "ABC" {
		t.Fatalf("hex into TEXT: got %+v, want TEXT/ABC", rows[0][0])
	}
}

// v2.3.0 W13-2（TC-REG-003 转正）：BLOB 列的普通字符串写入不再按 hex 校验报错。
// 口径：合法 hex 文本仍按 hex 解释（旧数据兼容），其余文本按 UTF-8 原始字节落库，
// 读回即原串（Value.Bytes / OutputText 还原），与 MySQL 普通字符串写 BLOB 语义一致。
func TestW10BlobPlainTextSemanticsUnchanged(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE b5 (id INT, raw BLOB, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO b5(id, raw) VALUES (1, '0a1b')")
	rows := mustRows(t, e, "SELECT raw FROM b5 WHERE id = 1")
	if rows[0][0].Kind != "BLOB" || rows[0][0].S != "0A1B" {
		t.Fatalf("hex text into BLOB: got %+v, want BLOB/0A1B", rows[0][0])
	}
	// 非 hex 文本（TC-REG-003 原 KNOWN）：写入成功，内部 hex 承载所有 UTF-8 字节。
	mustExec(t, e, "INSERT INTO b5(id, raw) VALUES (2, 'xyz')")
	rows = mustRows(t, e, "SELECT raw FROM b5 WHERE id = 2")
	if rows[0][0].Kind != "BLOB" || rows[0][0].S != "78797A" {
		t.Fatalf("plain text into BLOB: got %+v, want BLOB/78797A", rows[0][0])
	}
	if got := string(rows[0][0].Bytes()); got != "xyz" {
		t.Fatalf("plain text bytes: got %q, want %q", got, "xyz")
	}
	if got := rows[0][0].OutputText(); got != "xyz" {
		t.Fatalf("plain text output: got %q, want %q", got, "xyz")
	}
}
