// Copyright 2026 OpenXDB Authors.
// SPDX-License-Identifier: Apache-2.0
//
// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.1.4 W1
// 类型白名单扩展（TC-DDL-101~106、TC-DDL-110）的回归用例。

package sql_test

import (
	"testing"
)

// TestTypeWhitelistCreate 覆盖 TC-DDL-101~106：BIGINT/BOOLEAN/FLOAT/DOUBLE/DATETIME/JSON
// 六种 MySQL 常用类型声明建表成功（归一到内核五种存储类型），以及带精度参数与
// 同类别名（NUMERIC/VARBINARY/VARCHAR/STRING）一并放行。
func TestTypeWhitelistCreate(t *testing.T) {
	e := newEngine(t)
	ddls := []string{
		"CREATE TABLE w1_bigint (c BIGINT)",
		"CREATE TABLE w1_bool (c BOOLEAN)",
		"CREATE TABLE w1_float (c FLOAT)",
		"CREATE TABLE w1_double (c DOUBLE)",
		"CREATE TABLE w1_datetime (c DATETIME)",
		"CREATE TABLE w1_json (c JSON)",
		"CREATE TABLE w1_numeric (c NUMERIC(12,2))",
		"CREATE TABLE w1_varbinary (c VARBINARY(16))",
		"CREATE TABLE w1_varchar (c VARCHAR(32))",
		"CREATE TABLE w1_string (c STRING)",
		"CREATE TABLE w1_bigint_param (c BIGINT(20))",
		"CREATE TABLE w1_smallint (c SMALLINT)",
	}
	for _, ddl := range ddls {
		mustExec(t, e, ddl)
	}
}

// TestTypeWhitelistRoundTrip 校验归一后的读写语义：BIGINT 走 INT64、JSON/TEXT 原样、
// DATETIME 按 DATE 截断、FLOAT/DOUBLE 走 DECIMAL 存储。
func TestTypeWhitelistRoundTrip(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE w1_rt (id INT, big BIGINT, flag BOOLEAN, score DOUBLE, day DATETIME, doc JSON, PRIMARY KEY (id))")
	mustExec(t, e, "INSERT INTO w1_rt VALUES (1, 1234567890123, 1, 3.25, '2026-12-02 10:30:00', '{\"a\":1}')")

	rows := mustRows(t, e, "SELECT big, flag, score, day, doc FROM w1_rt WHERE id = 1")
	if len(rows) != 1 {
		t.Fatalf("want 1 row, got %d", len(rows))
	}
	r := rows[0]
	if r[0].Kind != "INT" || r[0].I != 1234567890123 {
		t.Fatalf("bigint: want INT 1234567890123, got %+v", r[0])
	}
	if r[1].Kind != "INT" || r[1].I != 1 {
		t.Fatalf("boolean: want INT 1, got %+v", r[1])
	}
	if r[2].Kind != "DECIMAL" {
		t.Fatalf("double: want DECIMAL kind, got %+v", r[2])
	}
	if r[3].Kind != "DATE" || r[3].S != "2026-12-02" {
		t.Fatalf("datetime: want DATE 2026-12-02, got %+v", r[3])
	}
	if r[4].Kind != "TEXT" || r[4].S != `{"a":1}` {
		t.Fatalf("json: want TEXT {\"a\":1}, got %+v", r[4])
	}
}

// TestTypeWhitelistAlter tc-ddl-110：ALTER TABLE ADD COLUMN 带长度参数复用类型归一，
// 且 MODIFY COLUMN 同样接受扩展类型。
func TestTypeWhitelistAlter(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE w1_alter (id INT, PRIMARY KEY (id))")
	mustExec(t, e, "ALTER TABLE w1_alter ADD COLUMN nick VARCHAR(20)")
	mustExec(t, e, "ALTER TABLE w1_alter ADD COLUMN big BIGINT")
	mustExec(t, e, "ALTER TABLE w1_alter ADD COLUMN doc JSON")
	mustExec(t, e, "INSERT INTO w1_alter (id, nick, big, doc) VALUES (2, 'ox', 42, '{\"k\":true}')")

	rows := mustRows(t, e, "SELECT nick, big, doc FROM w1_alter WHERE id = 2")
	if len(rows) != 1 || rows[0][0].S != "ox" || rows[0][1].I != 42 || rows[0][2].S != `{"k":true}` {
		t.Fatalf("alter add column: got %+v", rows)
	}
	// MODIFY COLUMN 走同一归一：BIGINT(DATE 别名) 与 DOUBLE 均可。
	mustExec(t, e, "ALTER TABLE w1_alter MODIFY COLUMN nick VARCHAR(40)")
	mustExec(t, e, "ALTER TABLE w1_alter MODIFY COLUMN big DOUBLE")
}

// TestTypeWhitelistReject 未知类型仍报错（原 FLOAT 用例改为真正未知类型）。
func TestTypeWhitelistReject(t *testing.T) {
	e := newEngine(t)
	mustErr(t, e, "CREATE TABLE w1_bad (c GEOGRAPHY)", "unsupported column type")
	mustErr(t, e, "CREATE TABLE w1_bad2 (id INT, c POINT)", "unsupported column type")
}

// TestTypeWhitelistCaseInsensitive 类型名大小写不敏感。
func TestTypeWhitelistCaseInsensitive(t *testing.T) {
	e := newEngine(t)
	mustExec(t, e, "CREATE TABLE w1_lower (a bigint, b boolean, c json, d datetime)")
	rows := mustRows(t, e, "SELECT a, b, c, d FROM w1_lower")
	_ = rows
	mustExec(t, e, "ALTER TABLE w1_lower ADD COLUMN e varchar(8)")
}
