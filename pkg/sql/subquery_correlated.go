package sql

import (
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// v2.2.0 W9：关联（correlated）EXISTS 子查询的外层列绑定（TC-QRY-107）。
//
// 语义口径（对齐 MySQL）：子查询内的列引用先在内层作用域解析（FROM/JOIN 表名、
// 表别名、FROM 派生表别名、CTE 名）；内层解析不到时回退绑定外层查询的当前行。
//
// 实现路线：不改各求值函数的签名、不引入跨 goroutine 共享状态，而是在行级把
// "引用外层表的列"替换为当前外层行的字面量，得到一份子查询副本后按普通子查询
// 执行（复用既有执行 / 跨分片归并 / 主键点查路径）。
//
// 覆盖面与已知边界：
//   - 支持：WHERE 条件（含 AND/OR/NOT 条件树）、JOIN ON 中的限定形式外层引用，
//     左值 / 右值 / 算术表达式叶子 / 函数实参叶子均可；
//   - 裸列名的外层回退需要表元数据，本实现按内层语义处理（内层无该列时仍报
//     unknown column），避免在不读元数据的前提下误绑；
//   - 关联引用出现在子查询投影 / GROUP BY / HAVING / ORDER BY 时不处理，由
//     执行期报 unknown column；
//   - 多层嵌套关联（子查询内的子查询再引用最外层）只绑一层；
//   - 逐行执行子查询，复杂度 O(外层行数 × 子查询代价)，大表应改写为 JOIN。

// subScope 子查询自身可见的命名作用域。
type subScope struct {
	names map[string]bool
}

func newSubScope() *subScope {
	return &subScope{names: make(map[string]bool)}
}

func (sc *subScope) add(name string) {
	if name == "" {
		return
	}
	sc.names[scopeKey(name)] = true
}

// scopeKey 作用域比较键：去库前缀并统一小写。
func scopeKey(name string) string {
	if i := strings.LastIndex(name, "."); i >= 0 {
		name = name[i+1:]
	}
	return strings.ToLower(name)
}

// isOuter 判定限定列引用是否属于外层：ref 不在子查询可见名集合内即为外层。
func (sc *subScope) isOuter(ref string) bool {
	if ref == "" {
		return false
	}
	return !sc.names[scopeKey(ref)]
}

// isOuterName 判定 "t.col" 形式的完整引用是否指向外层。
func (sc *subScope) isOuterName(name string) bool {
	if name == "" {
		return false
	}
	i := strings.LastIndex(name, ".")
	if i < 0 {
		return false
	}
	return !sc.names[scopeKey(name[:i])]
}

// subqueryScope 收集子查询的可见名（FROM 表/别名、派生表别名、JOIN 右端、CTE 名）。
func subqueryScope(sub *SelectStmt) *subScope {
	sc := newSubScope()
	if sub == nil {
		return sc
	}
	for i := range sub.CTEs {
		sc.add(sub.CTEs[i].Name)
	}
	sc.add(sub.From)
	sc.add(sub.FromAlias)
	sc.add(sub.SubAlias)
	for i := range sub.Joins {
		sc.add(sub.Joins[i].Table)
		sc.add(sub.Joins[i].Alias)
	}
	return sc
}

// subqueryHasOuterRef 静态判定子查询 WHERE / JOIN ON 是否引用外层列（限定形式）。
func subqueryHasOuterRef(sub *SelectStmt) bool {
	if sub == nil {
		return false
	}
	sc := subqueryScope(sub)
	if whereHasOuterRef(sc, sub.Where) {
		return true
	}
	for i := range sub.Joins {
		if condsHaveOuterRef(sc, sub.Joins[i].On) {
			return true
		}
	}
	return false
}

func whereHasOuterRef(sc *subScope, w *Where) bool {
	if w == nil {
		return false
	}
	return condsHaveOuterRef(sc, w.Conds)
}

func condsHaveOuterRef(sc *subScope, conds []Cond) bool {
	for i := range conds {
		if condHasOuterRef(sc, &conds[i]) {
			return true
		}
	}
	return false
}

func condHasOuterRef(sc *subScope, c *Cond) bool {
	if c == nil {
		return false
	}
	if sc.isOuter(c.Ref) {
		return true
	}
	if sc.isOuterName(c.RightRef) {
		return true
	}
	if exprHasOuterRef(sc, c.LeftExpr) || exprHasOuterRef(sc, c.RightExpr) {
		return true
	}
	if c.LeftCase != nil {
		for i := range c.LeftCase.Branches {
			if whereHasOuterRef(sc, &c.LeftCase.Branches[i].Conds) {
				return true
			}
		}
	}
	return false
}

func exprHasOuterRef(sc *subScope, ex *Expr) bool {
	if ex == nil {
		return false
	}
	if ex.Fn != "" {
		for _, a := range ex.Args {
			if exprHasOuterRef(sc, a) {
				return true
			}
		}
		return false
	}
	if ex.Op == "" {
		if ex.Val != nil {
			return false
		}
		return sc.isOuter(ex.Ref)
	}
	return exprHasOuterRef(sc, ex.Left) || exprHasOuterRef(sc, ex.Right)
}

// bindOuterRow 生成"外层列已替换为当前外层行字面量"的子查询副本。
// 调用方须先用 subqueryHasOuterRef 确认存在外层引用。
func bindOuterRow(rel *Rel, row []Value, sc *subScope, sub *SelectStmt) (*SelectStmt, error) {
	nsub := *sub
	w, err := bindOuterWhere(rel, row, sc, sub.Where)
	if err != nil {
		return nil, err
	}
	nsub.Where = w
	if len(sub.Joins) > 0 {
		joins := make([]JoinClause, len(sub.Joins))
		copy(joins, sub.Joins)
		for i := range joins {
			if len(joins[i].On) == 0 {
				continue
			}
			ons := make([]Cond, len(joins[i].On))
			for k := range joins[i].On {
				nc, err := bindOuterCond(rel, row, sc, joins[i].On[k])
				if err != nil {
					return nil, err
				}
				ons[k] = nc
			}
			joins[i].On = ons
		}
		nsub.Joins = joins
	}
	return &nsub, nil
}

// bindOuterWhere 返回外层列已绑定的新 Where（不改动原 AST）。
func bindOuterWhere(rel *Rel, row []Value, sc *subScope, w *Where) (*Where, error) {
	if w == nil || w.IsEmpty() {
		return w, nil
	}
	leaves := make([]*Cond, 0, len(w.Conds))
	if w.Root == nil {
		for i := range w.Conds {
			leaves = append(leaves, &w.Conds[i])
		}
	} else {
		w.Root.leaves(&leaves)
	}
	bound := make([]Cond, len(leaves))
	for i, c := range leaves {
		nc, err := bindOuterCond(rel, row, sc, *c)
		if err != nil {
			return nil, err
		}
		bound[i] = nc
	}
	if w.Root == nil {
		return &Where{Conds: bound}, nil
	}
	idx := 0
	root := rebuildTreeWithConds(w.Root, bound, &idx)
	out := &Where{}
	out.setRoot(root)
	return out, nil
}

// rebuildTreeWithConds 按中序把条件树叶子替换为 bound 中的元素。
func rebuildTreeWithConds(n *CondNode, bound []Cond, idx *int) *CondNode {
	if n == nil {
		return nil
	}
	if n.Kind == CondNodeLeaf {
		if n.Leaf == nil {
			return nil
		}
		c := &bound[*idx]
		*idx = *idx + 1
		return &CondNode{Kind: CondNodeLeaf, Leaf: c}
	}
	children := make([]*CondNode, 0, len(n.Children))
	for _, ch := range n.Children {
		if r := rebuildTreeWithConds(ch, bound, idx); r != nil {
			children = append(children, r)
		}
	}
	return &CondNode{Kind: n.Kind, Children: children}
}

// bindOuterCond 单条件外层列绑定：外层列就地改写为字面量叶子表达式。
func bindOuterCond(rel *Rel, row []Value, sc *subScope, c Cond) (Cond, error) {
	nc := c
	if c.LeftExpr != nil {
		ne, err := bindOuterExpr(rel, row, sc, c.LeftExpr)
		if err != nil {
			return nc, err
		}
		nc.LeftExpr = ne
	} else if c.LeftCase != nil {
		ncc, err := bindOuterCase(rel, row, sc, c.LeftCase)
		if err != nil {
			return nc, err
		}
		nc.LeftCase = ncc
	} else if sc.isOuter(c.Ref) {
		v, err := outerColumnValue(rel, row, qualifiedName(c.Ref, c.Col))
		if err != nil {
			return nc, err
		}
		nc.LeftExpr = &Expr{Op: "", Val: &v, Raw: qualifiedName(c.Ref, c.Col)}
		nc.Ref, nc.Col = "", ""
	}
	if c.RightRef != "" && sc.isOuterName(c.RightRef) {
		v, err := outerColumnValue(rel, row, c.RightRef)
		if err != nil {
			return nc, err
		}
		nc.RightExpr = &Expr{Op: "", Val: &v, Raw: c.RightRef}
		nc.RightRef = ""
	} else if c.RightExpr != nil {
		ne, err := bindOuterExpr(rel, row, sc, c.RightExpr)
		if err != nil {
			return nc, err
		}
		nc.RightExpr = ne
	}
	return nc, nil
}

// bindOuterCase 绑定 CASE 表达式分支条件中的外层列。
func bindOuterCase(rel *Rel, row []Value, sc *subScope, cc *CaseWhenClause) (*CaseWhenClause, error) {
	if cc == nil {
		return nil, nil
	}
	out := *cc
	if len(cc.Branches) == 0 {
		return &out, nil
	}
	branches := make([]CaseBranch, len(cc.Branches))
	copy(branches, cc.Branches)
	for i := range branches {
		nw, err := bindOuterWhere(rel, row, sc, &branches[i].Conds)
		if err != nil {
			return nil, err
		}
		if nw != nil {
			branches[i].Conds = *nw
		}
	}
	out.Branches = branches
	return &out, nil
}

// bindOuterExpr 表达式外层列绑定：命中外层叶子时替换为字面量叶子（结构共享）。
func bindOuterExpr(rel *Rel, row []Value, sc *subScope, ex *Expr) (*Expr, error) {
	if ex == nil {
		return nil, nil
	}
	if ex.Fn != "" {
		if len(ex.Args) == 0 {
			return ex, nil
		}
		args := make([]*Expr, len(ex.Args))
		for i, a := range ex.Args {
			na, err := bindOuterExpr(rel, row, sc, a)
			if err != nil {
				return nil, err
			}
			args[i] = na
		}
		cp := *ex
		cp.Args = args
		return &cp, nil
	}
	if ex.Op == "" {
		if ex.Val != nil || !sc.isOuter(ex.Ref) {
			return ex, nil
		}
		v, err := outerColumnValue(rel, row, qualifiedName(ex.Ref, ex.Col))
		if err != nil {
			return nil, err
		}
		return &Expr{Op: "", Val: &v, Raw: ex.Raw}, nil
	}
	if ex.Op == "NEG" {
		nr, err := bindOuterExpr(rel, row, sc, ex.Right)
		if err != nil {
			return nil, err
		}
		cp := *ex
		cp.Right = nr
		return &cp, nil
	}
	nl, err := bindOuterExpr(rel, row, sc, ex.Left)
	if err != nil {
		return nil, err
	}
	nr, err := bindOuterExpr(rel, row, sc, ex.Right)
	if err != nil {
		return nil, err
	}
	cp := *ex
	cp.Left = nl
	cp.Right = nr
	return &cp, nil
}

// outerColumnValue 取外层行中指定列的值（支持限定名与唯一裸名后缀）。
func outerColumnValue(rel *Rel, row []Value, name string) (Value, error) {
	idx := relColIndex(rel, name)
	if idx < 0 || idx >= len(row) {
		return Value{}, &SQLError{Msg: "unknown column: " + name}
	}
	return row[idx], nil
}

// existsSubqueryBound 关联 EXISTS 行级求值：绑定外层列后按普通子查询执行。
func (e *Executor) existsSubqueryBound(sess *Session, tx txn.Txn, rel *Rel, row []Value, sub *SelectStmt) (bool, error) {
	if rel == nil || !subqueryHasOuterRef(sub) {
		// 无外层行上下文（无从绑定）或判定为非关联：保持既有语义。
		return e.existsSubquery(sess, tx, sub)
	}
	nsub, err := bindOuterRow(rel, row, subqueryScope(sub), sub)
	if err != nil {
		return false, err
	}
	return e.existsSubquery(sess, tx, nsub)
}

// collectSubOuterCols 收集关联子查询中引用外层关系的列（裸列名），
// 供列投影下推把这些外层列并入 needed：否则外层 rel 缺少被关联列，
// 行级绑定时会报 unknown column（TC-QRY-107）。
func collectSubOuterCols(sub *SelectStmt, set map[string]bool) {
	if sub == nil {
		return
	}
	sc := subqueryScope(sub)
	collectWhereOuterCols(sc, sub.Where, set)
	for i := range sub.Joins {
		collectCondsOuterCols(sc, sub.Joins[i].On, set)
	}
}

func collectWhereOuterCols(sc *subScope, w *Where, set map[string]bool) {
	if w == nil {
		return
	}
	collectCondsOuterCols(sc, w.Conds, set)
}

func collectCondsOuterCols(sc *subScope, conds []Cond, set map[string]bool) {
	for i := range conds {
		collectCondOuterCols(sc, &conds[i], set)
	}
}

func collectCondOuterCols(sc *subScope, c *Cond, set map[string]bool) {
	if c == nil {
		return
	}
	if c.Col != "" && sc.isOuter(c.Ref) {
		set[baseColName(c.Col)] = true
	}
	if c.RightRef != "" && sc.isOuterName(c.RightRef) {
		set[baseColName(c.RightRef)] = true
	}
	collectExprOuterCols(sc, c.LeftExpr, set)
	collectExprOuterCols(sc, c.RightExpr, set)
	if c.LeftCase != nil {
		for i := range c.LeftCase.Branches {
			collectWhereOuterCols(sc, &c.LeftCase.Branches[i].Conds, set)
		}
	}
	// 嵌套子查询：继续按各自作用域收集外层引用列。
	collectSubOuterCols(c.Sub, set)
}

func collectExprOuterCols(sc *subScope, ex *Expr, set map[string]bool) {
	if ex == nil {
		return
	}
	if ex.Fn != "" {
		for _, a := range ex.Args {
			collectExprOuterCols(sc, a, set)
		}
		return
	}
	if ex.Op == "" {
		if ex.Val == nil && sc.isOuter(ex.Ref) {
			// 表达式叶子与 Cond 一致：列名落在 Col，Ref 仅为限定前缀。
			if ex.Col != "" {
				set[baseColName(ex.Col)] = true
			} else {
				set[baseColName(ex.Ref)] = true
			}
		}
		return
	}
	collectExprOuterCols(sc, ex.Left, set)
	collectExprOuterCols(sc, ex.Right, set)
}
