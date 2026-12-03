package sql

import (
	"sort"
	"strings"
)

// v2.2.0 W7：ORDER BY 表达式排序（TC-QRY-106）。
//
// 语义口径：
//   - ORDER BY 项可以是任意表达式（列/字面量/算术/内置标量与 JSON 函数/CAST/
//     括号），按表达式求值结果排序；
//   - 裸列名 / 限定列名仍保留 Ref/Col 形式，使索引序免排序、单列快路径、
//     DISTINCT 相邻去重等既有优化不受影响（表达式项一律不走这些快路径）；
//   - 多列 ORDER BY 统一按 OrderBys 逐键比较，首个非零键决定顺序（稳定排序）；
//   - 排序键先全部求值再排序：求值错误直接返回，不在比较函数里吞错导致
//     静默退化为物理键序（W6 DECIMAL 排序缺陷的教训）。

// orderByItems 返回实际参与排序的 ORDER BY 项：优先多列 OrderBys，
// 缺失时退回单列 OrderBy（部分内部构造路径只填 OrderBy）。
func orderByItems(s *SelectStmt) []OrderBy {
	if s == nil {
		return nil
	}
	if len(s.OrderBys) > 0 {
		return s.OrderBys
	}
	if s.OrderBy != nil {
		return []OrderBy{*s.OrderBy}
	}
	return nil
}

// hasOrderByExpr 判断排序项中是否存在表达式键。
func hasOrderByExpr(items []OrderBy) bool {
	for i := range items {
		if items[i].Expr != nil {
			return true
		}
	}
	return false
}

// stripExprRef 去除表达式内列引用的表限定前缀，返回新树（原地不改原 AST）。
// 旧单表路径（finishSelect / 分组结果）只有一张表，限定名与裸名同义；
// 该路径上的表达式求值器只认裸列名，故先剥前缀再求值。
func stripExprRef(e *Expr) *Expr {
	if e == nil {
		return nil
	}
	out := *e
	out.Ref = ""
	if e.Left != nil {
		out.Left = stripExprRef(e.Left)
	}
	if e.Right != nil {
		out.Right = stripExprRef(e.Right)
	}
	if len(e.Args) > 0 {
		args := make([]*Expr, len(e.Args))
		for i := range e.Args {
			args[i] = stripExprRef(e.Args[i])
		}
		out.Args = args
	}
	return &out
}

// orderByDescText 生成 EXPLAIN 用的排序描述文本（多列逗号分隔，表达式取原样）。
func orderByDescText(items []OrderBy) string {
	parts := make([]string, 0, len(items))
	for i := range items {
		name := items[i].Col
		if items[i].Expr != nil {
			name = items[i].Expr.Raw
			if name == "" {
				name = "expr"
			}
		}
		parts = append(parts, name+" "+orderDir(items[i].Desc))
	}
	return strings.Join(parts, ", ")
}

// sortRowsByOrderKeys 按多列排序键稳定排序 rows（原地）。
// key 为单行单键取值器（可返回错误）；键值全部预先算好再排序，
// 求值失败即返回错误，绝不退化为"吞错继续比较"。
func sortRowsByOrderKeys(rows [][]Value, items []OrderBy, key func(row []Value, ob *OrderBy) (Value, error)) error {
	if len(rows) < 2 || len(items) == 0 {
		return nil
	}
	keys := make([][]Value, len(rows))
	for i, row := range rows {
		ks := make([]Value, len(items))
		for j := range items {
			v, err := key(row, &items[j])
			if err != nil {
				return err
			}
			ks[j] = v
		}
		keys[i] = ks
	}
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		for j := range items {
			cmp := compareVal(keys[idx[a]][j], keys[idx[b]][j])
			if cmp == 0 {
				continue
			}
			if items[j].Desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	})
	sorted := make([][]Value, len(rows))
	for i, k := range idx {
		sorted[i] = rows[k]
	}
	copy(rows, sorted)
	return nil
}

// orderRowsByItems Rel 路径排序：表达式键在 Rel 行上求值，列键按限定名取值
// （与既有 finishRel / 窗口排序口径一致）。
func orderRowsByItems(rel *Rel, rows [][]Value, items []OrderBy) error {
	return sortRowsByOrderKeys(rows, items, func(row []Value, ob *OrderBy) (Value, error) {
		if ob.Expr != nil {
			return evalExprForRow(rel, row, ob.Expr)
		}
		return relValue(rel, row, qualifiedName(ob.Ref, ob.Col))
	})
}

// orderMetaRows 旧单表路径排序：meta 行按裸列名取值；表达式键在等价 Rel
// 行（列名取表定义中的裸列名，表达式先剥限定前缀）上求值。
func orderMetaRows(meta *TableMeta, rows [][]Value, items []OrderBy) error {
	var rel *Rel
	return sortRowsByOrderKeys(rows, items, func(row []Value, ob *OrderBy) (Value, error) {
		if ob.Expr == nil {
			// 旧路径口径：meta 行按裸列名取值（rowValue 只认裸列名）。
			return rowValue(meta, row, ob.Col)
		}
		if rel == nil {
			cols := make([]string, len(meta.Columns))
			for i := range meta.Columns {
				cols[i] = meta.Columns[i].Name
			}
			rel = &Rel{Cols: cols}
		}
		return evalExprForRow(rel, row, stripExprRef(ob.Expr))
	})
}
