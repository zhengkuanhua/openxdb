package sql_test

// v2.3.0 W13-2（TC-REG-003 转正）：BLOB 普通字符串口径。
//
// 决策（方案 B）：写入侧普通字符串按 UTF-8 原始字节落库、内部仍以大写 hex 承载；
// 输出侧协议 / CSV / JSON / PARQUET / TEXT 转换统一还原为原始字节，二进制载荷
// （非法 UTF-8 或含控制字符）回落大写 hex，保证导出再导入可逆。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestW132BlobPlainTextRoundtrip(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE bt (id INT, raw BLOB, PRIMARY KEY (id))")
	// 普通字符串（非 hex 形态）不再报 invalid BLOB hex。
	mustExec(t, e, "INSERT INTO bt(id, raw) VALUES (1, 'bin'), (2, '中文内容'), (3, X'0A1B')")

	rows := mustRows(t, e, "SELECT id, raw FROM bt ORDER BY id")
	if len(rows) != 3 {
		t.Fatalf("want 3 rows, got %d", len(rows))
	}
	// 内部 hex 承载：'bin' → 62696E；'中文内容' → UTF-8 字节 hex
	if got := string(rows[0][1].Bytes()); got != "bin" {
		t.Fatalf("row1 bytes = %q, want %q", got, "bin")
	}
	if got := rows[0][1].S; got != "62696E" {
		t.Fatalf("row1 internal hex = %q, want 62696E", got)
	}
	if got := rows[1][1].OutputText(); got != "中文内容" {
		t.Fatalf("row2 output = %q, want 中文内容", got)
	}
	// 二进制载荷不可安全转文本 → 回落大写 hex
	if got := rows[2][1].OutputText(); got != "0A1B" {
		t.Fatalf("row3 output = %q, want 0A1B", got)
	}

	// 等值查询（走全表/索引两条路径都应命中普通字符串）
	rows = mustRows(t, e, "SELECT id FROM bt WHERE raw = 'bin'")
	if len(rows) != 1 || rows[0][0].I != 1 {
		t.Fatalf("equality lookup by plain text: got %+v", rows)
	}
	// hex 文本仍按 hex 解释，命中 0A1B 以外的同字节值
	mustExec(t, e, "INSERT INTO bt(id, raw) VALUES (4, '62696E')")
	rows = mustRows(t, e, "SELECT id FROM bt WHERE raw = 'bin' ORDER BY id")
	if len(rows) != 2 || rows[0][0].I != 1 || rows[1][0].I != 4 {
		t.Fatalf("hex text should decode to same bytes: got %+v", rows)
	}
}

func TestW132BlobCastAndTextProjection(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE bc (id INT, raw BLOB, note TEXT, PRIMARY KEY (id))")
	// CAST 文本为 BLOB：取文本字节，不再把 "0a1b" 当 hex 解释
	mustExec(t, e, "INSERT INTO bc(id, raw) SELECT 1, CAST('0a1b' AS BLOB)")
	rows := mustRows(t, e, "SELECT raw FROM bc WHERE id = 1")
	if got := string(rows[0][0].Bytes()); got != "0a1b" {
		t.Fatalf("CAST text->BLOB bytes = %q, want %q", got, "0a1b")
	}
	// BLOB → TEXT 投影：普通字符串还原原串，二进制回落大写 hex
	mustExec(t, e, "CREATE TABLE bt2 (id INT, raw BLOB, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO bt2(id, raw) VALUES (1, 'hello'), (2, X'FF00')")
	mustExec(t, e, "UPDATE bt2 SET raw = raw WHERE id = 1")
	rows = mustRows(t, e, "SELECT CAST(raw AS TEXT) FROM bt2 ORDER BY id")
	if rows[0][0].Kind != "TEXT" || rows[0][0].S != "hello" {
		t.Fatalf("BLOB->TEXT plain: got %+v", rows[0][0])
	}
	if rows[1][0].S != "FF00" {
		t.Fatalf("BLOB->TEXT binary fallback: got %+v", rows[1][0])
	}
}

func TestW132BlobExportPlainText(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE be (id INT, raw BLOB, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO be VALUES (1, 'xyz'), (2, X'0A1B')")

	// CSV：普通字符串写原文本，二进制写大写 hex
	dir := testDir(t)
	csvPath := filepath.Join(dir, "w132.csv")
	mustExec(t, e, "EXPORT TABLE be TO '"+csvPath+"'")
	raw, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read csv: %v", err)
	}
	got := string(raw)
	if !strings.Contains(got, "xyz") || !strings.Contains(got, "0A1B") {
		t.Fatalf("csv content = %q, want xyz and 0A1B", got)
	}

	// CSV 再导入：两种形态都可逆
	mustExec(t, e, "CREATE TABLE be2 (id INT, raw BLOB, PRIMARY KEY (id))")
	mustExec(t, e, "IMPORT INTO be2 FROM '"+csvPath+"'")
	rows := mustRows(t, e, "SELECT id, raw FROM be2 ORDER BY id")
	if len(rows) != 2 {
		t.Fatalf("import rows = %d, want 2", len(rows))
	}
	if got := string(rows[0][1].Bytes()); got != "xyz" {
		t.Fatalf("import row1 = %q, want xyz", got)
	}
	if rows[1][1].S != "0A1B" {
		t.Fatalf("import row2 internal hex = %q, want 0A1B", rows[1][1].S)
	}

	// JSON：同上口径
	jsonPath := filepath.Join(dir, "w132.jsonl")
	mustExec(t, e, "EXPORT TABLE be TO '"+jsonPath+"' FORMAT JSON")
	jraw, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read json: %v", err)
	}
	if js := string(jraw); !strings.Contains(js, "\"xyz\"") || !strings.Contains(js, "\"0A1B\"") {
		t.Fatalf("json content = %q", js)
	}
}
