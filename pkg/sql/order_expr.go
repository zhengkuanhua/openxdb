package sql

import (
	"sort"
	"strconv"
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

// ---- v2.2.0 W8：ORDER BY 直接书写聚合函数（TC-QRY-114） ----
//
// MySQL 语义允许 ORDER BY 使用聚合函数（ORDER BY SUM(sal)），即使该聚合不在
// SELECT 列表。分组路径下每组聚合值不落在输出列上，因此由 groupRel 额外计算
// "隐藏聚合列"（列名 __obagg_N，不对外暴露）：排序时把 ORDER BY 表达式中的聚合
// 节点替换为对该隐藏列的引用，排序完成后再裁剪掉隐藏列。

// orderByAggHiddenPrefix 是隐藏聚合列名的前缀，用户列名不会与之冲突
// （裸列名不允许以 __ 开头的约定由既有 DDL 校验保证，且该列只存在于分组结果中间态）。
const orderByAggHiddenPrefix = "__obagg_"

// orderByAggHidden 描述一次 ORDER BY 聚合键的隐藏列需求。
type orderByAggHidden struct {
	cols    []SelectColumn   // 隐藏聚合列定义（Name 即隐藏列名）
	replace map[*Expr]string // ORDER BY 表达式中的聚合节点 -> 隐藏列名
}

// aggExprToSelectColumn 把 ORDER BY 中的聚合函数节点转成聚合列定义。
// 仅支持单实参形态（SUM(sal) / SUM(a+b)）与 COUNT(*)，其余形态返回 false，
// 由下游表达式求值给出明确报错。
func aggExprToSelectColumn(e *Expr) (SelectColumn, bool) {
	if e == nil || !isAggFuncName(e.Fn) {
		return SelectColumn{}, false
	}
	agg := strings.ToUpper(e.Fn)
	sc := SelectColumn{Agg: agg, Name: e.Raw}
	if sc.Name == "" {
		sc.Name = agg
	}
	switch len(e.Args) {
	case 0:
		if agg != "COUNT" {
			return SelectColumn{}, false
		}
		return sc, true
	case 1:
		a := e.Args[0]
		if a.isPlainColumn() {
			sc.Ref, sc.Col = a.Ref, a.Col
		} else {
			sc.Expr = a
		}
		return sc, true
	}
	return SelectColumn{}, false
}

// collectOrderByAggHidden 扫描 ORDER BY 项，收集需要额外计算的聚合函数。
// 无聚合键时返回 nil，调用方据此保持原有路径零开销。
func collectOrderByAggHidden(s *SelectStmt) *orderByAggHidden {
	if s == nil {
		return nil
	}
	items := orderByItems(s)
	if len(items) == 0 {
		return nil
	}
	h := &orderByAggHidden{replace: make(map[*Expr]string)}
	for i := range items {
		collectAggExprNodes(items[i].Expr, h)
	}
	if len(h.cols) == 0 {
		return nil
	}
	return h
}

// collectAggExprNodes 递归收集表达式中的聚合节点，并为每个节点登记隐藏列。
func collectAggExprNodes(e *Expr, h *orderByAggHidden) {
	if e == nil {
		return
	}
	if isAggFuncName(e.Fn) {
		sc, ok := aggExprToSelectColumn(e)
		if !ok {
			return
		}
		name := orderByAggHiddenPrefix + strconv.Itoa(len(h.cols))
		sc.Name = name
		h.cols = append(h.cols, sc)
		h.replace[e] = name
		return
	}
	collectAggExprNodes(e.Left, h)
	collectAggExprNodes(e.Right, h)
	for _, a := range e.Args {
		collectAggExprNodes(a, h)
	}
}

// rewriteOrderByAggExpr 深拷贝表达式，并把聚合节点替换为隐藏列引用。
func rewriteOrderByAggExpr(e *Expr, rep map[*Expr]string) *Expr {
	if e == nil {
		return nil
	}
	if name, ok := rep[e]; ok {
		return &Expr{Col: name, Raw: name}
	}
	out := *e
	out.Left = rewriteOrderByAggExpr(e.Left, rep)
	out.Right = rewriteOrderByAggExpr(e.Right, rep)
	if len(e.Args) > 0 {
		args := make([]*Expr, len(e.Args))
		for i := range e.Args {
			args[i] = rewriteOrderByAggExpr(e.Args[i], rep)
		}
		out.Args = args
	}
	return &out
}

// applyOrderByAggHidden 把 ORDER BY 表达式中的聚合节点替换为隐藏列引用，
// 返回还原函数。AST 属于语句对象、可能被重复执行（预处理/视图），
// 因此替换必须是可还原的临时改写。
func applyOrderByAggHidden(s *SelectStmt, h *orderByAggHidden) func() {
	if h == nil || s == nil || len(h.replace) == 0 {
		return func() {}
	}
	if len(s.OrderBys) > 0 {
		saved := make([]*Expr, len(s.OrderBys))
		for i := range s.OrderBys {
			saved[i] = s.OrderBys[i].Expr
			s.OrderBys[i].Expr = rewriteOrderByAggExpr(saved[i], h.replace)
		}
		return func() {
			for i := range s.OrderBys {
				s.OrderBys[i].Expr = saved[i]
			}
		}
	}
	if s.OrderBy != nil {
		saved := s.OrderBy.Expr
		s.OrderBy.Expr = rewriteOrderByAggExpr(saved, h.replace)
		return func() { s.OrderBy.Expr = saved }
	}
	return func() {}
}

// trimOrderByAggHidden 去掉隐藏聚合列，恢复 SELECT 列表列数。
func trimOrderByAggHidden(res *Result, keep int) {
	if res == nil || keep <= 0 || len(res.Columns) <= keep {
		return
	}
	res.Columns = res.Columns[:keep]
	if len(res.ColTypes) > keep {
		res.ColTypes = res.ColTypes[:keep]
	}
	if len(res.ColNullable) > keep {
		res.ColNullable = res.ColNullable[:keep]
	}
	for i := range res.Rows {
		if len(res.Rows[i]) > keep {
			res.Rows[i] = res.Rows[i][:keep]
		}
	}
}

// exprHasAggFunc 判断表达式（含嵌套）是否包含聚合函数节点。
func exprHasAggFunc(e *Expr) bool {
	if e == nil {
		return false
	}
	if isAggFuncName(e.Fn) {
		return true
	}
	if exprHasAggFunc(e.Left) || exprHasAggFunc(e.Right) {
		return true
	}
	for _, a := range e.Args {
		if exprHasAggFunc(a) {
			return true
		}
	}
	return false
}

// orderByHasAggFunc 判断 ORDER BY 是否含聚合函数排序键。
func orderByHasAggFunc(s *SelectStmt) bool {
	items := orderByItems(s)
	for i := range items {
		if exprHasAggFunc(items[i].Expr) {
			return true
		}
	}
	return false
}

// selectListHasAgg 判断 SELECT 列表是否含聚合列（隐式单组判据）。
func selectListHasAgg(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	for i := range s.Columns {
		if s.Columns[i].Agg != "" {
			return true
		}
	}
	return false
}

// dropAggOrderByItems 临时剔除 ORDER BY 中的聚合键。
// 仅用于无 GROUP BY 的隐式单组查询：结果恒为一行，聚合排序键对定序无意义，
// 剔除后既不误报错误、也不改变结果。返回还原函数。
func dropAggOrderByItems(s *SelectStmt) func() {
	if s == nil {
		return func() {}
	}
	if len(s.OrderBys) > 0 {
		saved := s.OrderBys
		kept := make([]OrderBy, 0, len(saved))
		for i := range saved {
			if !exprHasAggFunc(saved[i].Expr) {
				kept = append(kept, saved[i])
			}
		}
		if len(kept) == len(saved) {
			return func() {}
		}
		s.OrderBys = kept
		return func() { s.OrderBys = saved }
	}
	if s.OrderBy != nil && exprHasAggFunc(s.OrderBy.Expr) {
		saved := s.OrderBy
		s.OrderBy = nil
		return func() { s.OrderBy = saved }
	}
	return func() {}
}
