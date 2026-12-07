// Copyright 2026 OpenXDB Authors.
// SPDX-License-Identifier: Apache-2.0
//
// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.1.4 W5 DESCRIBE 语句
// （TC-DDL-111）的执行实现与列元数据回显口径。

package sql

import (
	"strconv"
	"strings"
)

// execDescribe 执行 DESCRIBE <t> / DESC <t> / SHOW COLUMNS FROM <t> / EXPLAIN <t>
// （v2.1.4 W5，TC-DDL-111）。
//
// 口径（与 MySQL 保持列级一致，值级按内核语义裁剪）：
//   - Field：列名原样；
//   - Type：内核归一后的类型（INT / TEXT / DATE / DECIMAL / BLOB）原文大写，并回放精度参数
//     （VARCHAR(32) → TEXT(32)、DECIMAL(12,2) → DECIMAL(12,2)）；不保留原始 MySQL 类型名与
//     显示宽度（BIGINT → INT），与 SHOW CREATE TABLE 的回显同一事实源（见 1.12）；
//   - Null：主键列 "NO"，其余列 "YES"，与 information_schema.columns.IS_NULLABLE 同一口径
//     （内核尚未实现 NULL 语义，该列只作展示兼容，不代表非主键列可写入 NULL）；
//   - Key：PRI（主键，含复合主键成员）/ UNI（单列唯一索引，含列级 UNIQUE）/ MUL（其余索引成员）；
//   - Default：列级 DEFAULT 字面量原样回放（DECIMAL 走数值形式、其余走引号字面量），
//     未声明 DEFAULT 时返回 NULL 值（不是字符串 "NULL"）；
//   - Extra：AUTO_INCREMENT 列返回 auto_increment，其余空串。
//
// 表不存在返回 "table not exists: <t>"，与 SHOW CREATE TABLE / SHOW INDEX 同一错误口径。
func (e *Executor) execDescribe(sess *Session, s *DescribeStmt) (*Result, error) {
	tx, err := e.getTx(sess)
	if err != nil {
		return nil, err
	}
	if e.autocommit(sess) {
		defer tx.Rollback()
	}
	tabs, err := loadTables(tx.Get)
	if err != nil {
		return nil, err
	}
	meta := e.lookupTableInStmt(sess, tx, tabs, s.Table)
	if meta == nil {
		return nil, &SQLError{Msg: "table not exists: " + s.Table}
	}
	res := &Result{Columns: []string{"Field", "Type", "Null", "Key", "Default", "Extra"}}
	res.Rows = make([][]Value, 0, len(meta.Columns))
	for _, c := range meta.Columns {
		def := Value{Kind: "NULL"}
		if c.Default != nil {
			def = StrVal(formatDefaultLiteral(*c.Default))
		}
		extra := ""
		if c.AutoIncrement {
			extra = "auto_increment"
		}
		key := describeColumnKey(meta, c.Name)
		nullable := "YES"
		if key == "PRI" {
			nullable = "NO"
		}
		res.Rows = append(res.Rows, []Value{
			StrVal(c.Name),
			StrVal(describeColumnType(c)),
			StrVal(nullable),
			StrVal(key),
			def,
			StrVal(extra),
		})
	}
	return res, nil
}

// sameIntParams 比较两个精度参数切片是否等价（用于 ALTER MODIFY 的幂等判定）。
func sameIntParams(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// describeColumnType 拼接内核归一类型与精度参数：类型名 + "(p)" / "(p,s)"。
// 与 buildCreateTableSQL 的列类型渲染保持同一规则（参数按 Params 原样回放）。
func describeColumnType(c ColumnDef) string {
	if len(c.Params) == 0 {
		return c.Type
	}
	ps := make([]string, len(c.Params))
	for i, p := range c.Params {
		ps[i] = strconv.Itoa(p)
	}
	return c.Type + "(" + strings.Join(ps, ",") + ")"
}

// describeColumnKey 计算 DESCRIBE 的 Key 列取值：PRI > UNI > MUL。
// 复合主键的每个成员均为 PRI；复合唯一索引的成员按 MySQL 口径回落为 MUL（仅单列唯一索引为 UNI）。
func describeColumnKey(meta *TableMeta, col string) string {
	pkCols := meta.PKCols
	if len(pkCols) == 0 && meta.PK != "" {
		pkCols = []string{meta.PK}
	}
	for _, k := range pkCols {
		if k == col {
			return "PRI"
		}
	}
	key := ""
	for _, in := range meta.Indexes {
		cols := in.Cols
		if len(cols) == 0 && in.Col != "" {
			cols = []string{in.Col}
		}
		hit := false
		for _, ic := range cols {
			if ic == col {
				hit = true
				break
			}
		}
		if !hit {
			continue
		}
		if in.Unique && len(cols) == 1 {
			return "UNI"
		}
		key = "MUL"
	}
	return key
}
