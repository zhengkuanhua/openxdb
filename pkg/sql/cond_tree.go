package sql

import (
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// v2.1.3 W3：条件表达式树。
//
// 引入 CondNode 使 WHERE / HAVING / CASE WHEN / CHECK OPTION 等复用 Where 的场景
// 支持 OR / NOT / 括号条件组，并保持旧 AND 平面路径（Root == nil）零回归。
//
// 设计要点：
//   - 双轨求值：IsFlat() 为真时走历史 AND 循环（不引入任何新代价与新风险），
//     否则走 evalNode 递归——保证既有 115 条回归用例的路径完全不变；
//   - Leaf 持有 *Cond 且指向 Where.Conds 中的元素，使 map[*Cond]subqueryResult
//     缓存键与历史一致（子查询预计算缓存依赖指针相等）；
//   - Truth 三值类型为后续 NULL 三值语义预留，当前 Leaf 只产出 TRUE/FALSE。

// isNullValue 判定 Value 是否为 SQL NULL（条件求值中 IS [NOT] NULL 的判定基元）。
func isNullValue(v Value) bool {
	return strings.EqualFold(v.Kind, "NULL")
}

// CondNodeKind 条件树节点类型。
type CondNodeKind uint8

const (
	// CondNodeLeaf 单条件叶子，Leaf 非空。
	CondNodeLeaf CondNodeKind = iota
	// CondNodeAnd 合取：全部子节点为真才为真。
	CondNodeAnd
	// CondNodeOr 析取：任一子节点为真即为真。
	CondNodeOr
	// CondNodeNot 取反：有且仅有一个子节点。
	CondNodeNot
)

// Truth 三值逻辑结果（SQL 的 TRUE / FALSE / UNKNOWN）。
type Truth uint8

const (
	TruthFalse Truth = iota
	TruthTrue
	TruthUnknown
)

func (t Truth) String() string {
	switch t {
	case TruthTrue:
		return "TRUE"
	case TruthFalse:
		return "FALSE"
	}
	return "UNKNOWN"
}

// CondNode 条件表达式树节点。
type CondNode struct {
	Kind     CondNodeKind
	Children []*CondNode
	Leaf     *Cond
}

// AndNode 构造合取节点（子节点顺序保留；单子节点时直接返回该子节点）。
func AndNode(children ...*CondNode) *CondNode {
	return groupNode(CondNodeAnd, children)
}

// OrNode 构造析取节点（单子节点时直接返回该子节点）。
func OrNode(children ...*CondNode) *CondNode {
	return groupNode(CondNodeOr, children)
}

// NotNode 构造取反节点。
func NotNode(child *CondNode) *CondNode {
	if child == nil {
		return nil
	}
	return &CondNode{Kind: CondNodeNot, Children: []*CondNode{child}}
}

// LeafNode 构造叶子节点（c 必须指向 Where.Conds 中的元素）。
func LeafNode(c *Cond) *CondNode {
	if c == nil {
		return nil
	}
	return &CondNode{Kind: CondNodeLeaf, Leaf: c}
}

func groupNode(kind CondNodeKind, children []*CondNode) *CondNode {
	kept := make([]*CondNode, 0, len(children))
	for _, ch := range children {
		if ch != nil {
			kept = append(kept, ch)
		}
	}
	switch len(kept) {
	case 0:
		return nil
	case 1:
		return kept[0]
	}
	return &CondNode{Kind: kind, Children: kept}
}

// setRoot 设置条件树并按中序重建 Conds 快照，同时把每个叶子重绑到 Conds 元素地址。
//
// 指针重绑是必须的：子查询预计算缓存以 map[*Cond]subqueryResult 为键，
// 若叶子仍指向解析期临时变量的地址，同一条件在不同行上的缓存键会错乱。
func (w *Where) setRoot(root *CondNode) {
	w.Root = root
	if root == nil {
		w.Conds = nil
		return
	}
	ptrs := make([]*Cond, 0, 4)
	root.leaves(&ptrs)
	w.Conds = make([]Cond, len(ptrs))
	for i, p := range ptrs {
		w.Conds[i] = *p
	}
	i := 0
	rebindLeaves(root, w.Conds, &i)
}

// rebindLeaves 按中序把叶子重新指向 conds 中的元素（与 leaves 顺序一致）。
func rebindLeaves(n *CondNode, conds []Cond, i *int) {
	if n == nil {
		return
	}
	if n.Kind == CondNodeLeaf {
		if n.Leaf != nil && *i < len(conds) {
			n.Leaf = &conds[*i]
			*i = *i + 1
		}
		return
	}
	for _, ch := range n.Children {
		rebindLeaves(ch, conds, i)
	}
}

// IsEmpty 条件是否为空（无 WHERE）。Root != nil 时 Conds 必有叶子，两处判定一致。
func (w *Where) IsEmpty() bool {
	if w == nil {
		return true
	}
	return w.Root == nil && len(w.Conds) == 0
}

// IsFlat 条件是否为旧式 AND 平面（可用 Conds 直接判真）。
// Root == nil 视为平面；Root 为纯叶子或纯叶子构成的 AND 也视为平面。
func (w *Where) IsFlat() bool {
	if w == nil {
		return true
	}
	if w.Root == nil {
		return true
	}
	return isFlatNode(w.Root)
}

func isFlatNode(n *CondNode) bool {
	if n == nil {
		return true
	}
	switch n.Kind {
	case CondNodeLeaf:
		return true
	case CondNodeAnd:
		for _, ch := range n.Children {
			if !isFlatNode(ch) {
				return false
			}
		}
		return true
	}
	return false
}

// FlatConds 返回可安全下推的合取子集（用于索引选择、范围扫描等优化）。
//
// 非平面条件返回 AND 根链路上可确定的叶子（如 a = 1 AND (b = 2 OR c = 3) 返回 a = 1）；
// 这些条件对整行命中是必要条件，下推不会漏行。OR / NOT 子树内部的叶子不可下推。
func (w *Where) FlatConds() []Cond {
	if w == nil {
		return nil
	}
	if w.Root == nil || w.IsFlat() {
		return w.Conds
	}
	out := make([]Cond, 0, len(w.Conds))
	collectAndLeaves(w.Root, &out)
	return out
}

func collectAndLeaves(n *CondNode, out *[]Cond) {
	if n == nil {
		return
	}
	switch n.Kind {
	case CondNodeLeaf:
		if n.Leaf != nil {
			*out = append(*out, *n.Leaf)
		}
	case CondNodeAnd:
		for _, ch := range n.Children {
			collectAndLeaves(ch, out)
		}
	}
}

// leaves 收集树内全部叶子（中序），用于构造 Conds 快照。
func (n *CondNode) leaves(out *[]*Cond) {
	if n == nil {
		return
	}
	switch n.Kind {
	case CondNodeLeaf:
		if n.Leaf != nil {
			*out = append(*out, n.Leaf)
		}
	default:
		for _, ch := range n.Children {
			ch.leaves(out)
		}
	}
}

// rootConds 把树节点按中序展开为 Cond 值列表。
func rootConds(n *CondNode) []Cond {
	ptrs := make([]*Cond, 0, 4)
	n.leaves(&ptrs)
	conds := make([]Cond, 0, len(ptrs))
	for _, p := range ptrs {
		conds = append(conds, *p)
	}
	return conds
}

// String 条件树的可读形式（调试与错误信息用）。
func (n *CondNode) String() string {
	if n == nil {
		return "TRUE"
	}
	switch n.Kind {
	case CondNodeLeaf:
		if n.Leaf == nil {
			return "TRUE"
		}
		return n.Leaf.Col + " " + n.Leaf.Op
	case CondNodeNot:
		if len(n.Children) != 1 {
			return "NOT(?)"
		}
		return "NOT " + n.Children[0].String()
	case CondNodeAnd:
		s := "("
		for i, ch := range n.Children {
			if i > 0 {
				s += " AND "
			}
			s += ch.String()
		}
		return s + ")"
	case CondNodeOr:
		s := "("
		for i, ch := range n.Children {
			if i > 0 {
				s += " OR "
			}
			s += ch.String()
		}
		return s + ")"
	}
	return "?"
}

// evalNode 对条件树求值（带 tx：子查询条件走 matchCondRelCached，含缓存分支）。
// cache 为 nil 时子查询动态执行，语义与 matchWhereRel 一致。
func (e *Executor) evalNode(sess *Session, tx txn.Txn, rel *Rel, row []Value, n *CondNode, cache map[*Cond]subqueryResult) (Truth, error) {
	if n == nil {
		return TruthTrue, nil
	}
	switch n.Kind {
	case CondNodeLeaf:
		if n.Leaf == nil {
			return TruthTrue, nil
		}
		ok, err := e.matchCondRelCached(sess, tx, rel, row, n.Leaf, cache)
		if err != nil {
			return TruthUnknown, err
		}
		if ok {
			return TruthTrue, nil
		}
		return TruthFalse, nil
	case CondNodeAnd:
		res := TruthTrue
		for _, ch := range n.Children {
			t, err := e.evalNode(sess, tx, rel, row, ch, cache)
			if err != nil {
				return TruthUnknown, err
			}
			if t == TruthFalse {
				return TruthFalse, nil
			}
			if t == TruthUnknown {
				res = TruthUnknown
			}
		}
		return res, nil
	case CondNodeOr:
		res := TruthFalse
		for _, ch := range n.Children {
			t, err := e.evalNode(sess, tx, rel, row, ch, cache)
			if err != nil {
				return TruthUnknown, err
			}
			if t == TruthTrue {
				return TruthTrue, nil
			}
			if t == TruthUnknown {
				res = TruthUnknown
			}
		}
		return res, nil
	case CondNodeNot:
		if len(n.Children) != 1 {
			return TruthUnknown, errf("condition tree: NOT requires exactly one operand")
		}
		t, err := e.evalNode(sess, tx, rel, row, n.Children[0], cache)
		if err != nil {
			return TruthUnknown, err
		}
		switch t {
		case TruthTrue:
			return TruthFalse, nil
		case TruthFalse:
			return TruthTrue, nil
		}
		return TruthUnknown, nil
	}
	return TruthUnknown, errf("condition tree: unknown node kind %d", n.Kind)
}
