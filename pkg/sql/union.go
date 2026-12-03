package sql

// v2.2.0 W7：顶层集合运算 UNION / UNION ALL（TC-QRY-105）。
//
// 语义要点（对齐 MySQL）：
//   - 各段按书写顺序左结合求值：a UNION ALL b UNION c ≡ (a UNION ALL b) UNION c；
//   - 非 ALL 分支（UNION / UNION DISTINCT）对整个累积结果去重，与 DISTINCT 同口径；
//   - UNION ALL 保留全部重复行；
//   - 输出列名取第一段；
//   - 顶层的 ORDER BY / LIMIT / OFFSET 作用于整个集合结果（parser 已把尾段
//     排序分页提升到根语句）。
//
// 实现策略：各段递归复用 execSelect，避免给所有 *SelectStmt 消费者（视图 /
// 物化视图 / 递归 CTE / 分布式子查询）增加集合运算分支。

// execUnionSelect 执行带集合运算的顶层 SELECT。
func (e *Executor) execUnionSelect(sess *Session, s *SelectStmt) (*Result, error) {
	first := unionSegmentStmt(s)
	res, err := e.execSelect(sess, first)
	if err != nil {
		return nil, err
	}
	cols := append([]string(nil), res.Columns...)
	types := append([]string(nil), res.ColTypes...)
	nullable := append([]bool(nil), res.ColNullable...)
	rows := res.Rows
	for _, arm := range s.Unions {
		if arm.Select == nil {
			return nil, &SQLError{Msg: "invalid UNION operand"}
		}
		sub, err := e.execSelect(sess, unionSegmentStmt(arm.Select))
		if err != nil {
			return nil, err
		}
		if len(sub.Columns) != len(cols) {
			// 对齐 MySQL 错误文案（ER_WRONG_NUMBER_OF_COLUMNS_IN_SELECT）。
			return nil, &SQLError{Msg: "The used SELECT statements have a different number of columns"}
		}
		// 类型口径：各段一致才声明类型，否则置未知交给协议层按字符串下发。
		if len(sub.ColTypes) != len(types) {
			types = nil
		} else {
			for i := range types {
				if types[i] != sub.ColTypes[i] {
					types = nil
					break
				}
			}
		}
		rows = append(rows, sub.Rows...)
		if !arm.All {
			rows = dedupUnionRows(rows)
		}
	}
	if items := orderByItems(s); len(items) > 0 {
		// 集合结果无表元数据，排序键一律按输出列名 / 表达式在结果行上求值。
		rel := &Rel{Cols: cols}
		if err := orderRowsByItems(rel, rows, items); err != nil {
			return nil, err
		}
	}
	rows = applyOffsetLimit(rows, s.Offset, s.HasLimit, s.Limit)
	out := &Result{Columns: cols, Rows: rows}
	if len(types) > 0 {
		out.ColTypes = types
	}
	if len(nullable) > 0 {
		out.ColNullable = nullable
	}
	return out, nil
}

// unionSegmentStmt 复制单个 UNION 段并摘掉集合运算与整体排序分页字段，
// 使该段按普通 SELECT 执行（避免递归进入集合运算分支）。
func unionSegmentStmt(seg *SelectStmt) *SelectStmt {
	c := *seg
	c.Unions = nil
	c.OrderBy = nil
	c.OrderBys = nil
	c.Limit = 0
	c.HasLimit = false
	c.Offset = 0
	c.ForUpdate = false
	return &c
}

// dedupUnionRows 按行去重（保留首个出现的行序），复用 DISTINCT 的去重键口径。
func dedupUnionRows(rows [][]Value) [][]Value {
	if len(rows) < 2 {
		return rows
	}
	seen := make(map[string]struct{}, len(rows))
	out := rows[:0]
	for _, r := range rows {
		k := rowDedupKey(r)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, r)
	}
	return out
}
