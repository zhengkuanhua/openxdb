package sql

import (
	"strings"
	"sync"
	"sync/atomic"
)

// 用户定义函数在表达式中的求值（v2.3.0 W15-1）。
//
// W10 只登记 CREATE FUNCTION 元数据，表达式里调用用户函数会报
// `function "x" not supported`（见 KNOWN_LIMITATIONS）。本文件把该能力补齐：
// 表达式求值期若函数名既不在通用标量函数族、也不在 JSON 函数族，则回落到
// m:procedures 目录中 IsFunction=true 的条目，按函数体 RETURN 表达式求值。
//
// 支持形态：单语句体 `RETURN <expr>`，以及复合体中只含一条 RETURN 语句的
// 形式（CREATE FUNCTION 的 BEGIN/END 包裹词不入库，Body 即其内部文本）。
// 含多条语句或流程控制（IF/LOOP 等）的函数体在表达式上下文中报明确错误，
// 属于既有 KNOWN_LIMITATIONS 范围。

// userFuncLookup 由 Executor 装配的目录读取器（nil = 未装配，用户函数不可用）。
// 单一引擎部署下唯一；多引擎并存时取最近装配者，与生产实际一致。
var (
	userFuncMu     sync.RWMutex
	userFuncLookup func(name string) *ProcedureMeta
)

// installUserFuncLookup 把执行器的函数目录读取器登记为表达式求值期可用。
func (e *Executor) installUserFuncLookup() {
	userFuncMu.Lock()
	userFuncLookup = e.lookupUserFunc
	userFuncMu.Unlock()
}

// lookupUserFunc 按名（大小写不敏感）在 m:procedures 目录里查用户函数。
// 读不到目录或未命中返回 nil，由调用方按"未支持函数"处理。
func (e *Executor) lookupUserFunc(name string) *ProcedureMeta {
	tx, err := e.tm.Begin()
	if err != nil {
		return nil
	}
	defer func() { _ = tx.Rollback() }()
	procs, err := loadProcedures(tx.Get)
	if err != nil {
		return nil
	}
	for _, p := range procs {
		if p != nil && p.IsFunction && strings.EqualFold(p.Name, name) {
			return p
		}
	}
	return nil
}

// userFuncPlan 是函数体的解析结果缓存（按 Body + 参数名作键，DDL 变更自然失效）。
type userFuncPlan struct {
	params []string
	expr   *Expr
}

var (
	userFuncPlanMu    sync.Mutex
	userFuncPlanCache = map[string]*userFuncPlan{}
	userFuncPlanErr   = map[string]error{}
)

// userFuncMaxDepth 限制用户函数表达式的嵌套求值层数。函数体在表达式中允许调用
// 其它用户函数（含同名自引用），缺少上限时 `RETURN uf(n)` 这类函数体会无限展开
// 直至栈耗尽；这里在进入求值前拦截，报可识别的错误而非崩进程。取 128 是因为
// 正常业务嵌套远小于该值，同时避免自引用时把目录读放大多轮。计数为进程级共享，
// 极端并发下可能提前触发；该情形只影响报错时机，不改变正常运行结果。
const userFuncMaxDepth = 128

// userFuncDepth 为当前正在求值的用户函数层数。
var userFuncDepth int32

// evalUserFuncValue 尝试按用户定义函数求值。
// handled=false 表示目录中没有同名函数（调用方继续按未支持函数报错）。
func evalUserFuncValue(fn string, args []Value) (Value, bool, error) {
	userFuncMu.RLock()
	lookup := userFuncLookup
	userFuncMu.RUnlock()
	if lookup == nil {
		return Value{}, false, nil
	}
	meta := lookup(fn)
	if meta == nil {
		return Value{}, false, nil
	}
	// 递归层数守卫：自引用函数体不会无限展开。
	if d := atomic.AddInt32(&userFuncDepth, 1); d > userFuncMaxDepth {
		atomic.AddInt32(&userFuncDepth, -1)
		return Value{}, true, errf("function %q: expression call nesting exceeds %d levels (self-referencing body?)", fn, userFuncMaxDepth)
	}
	defer atomic.AddInt32(&userFuncDepth, -1)
	if meta.Compound && hasMultiStatementBody(meta.Body) {
		return Value{}, true, errf("function %q: multi-statement body is not supported in expression context", fn)
	}
	exprText, err := functionReturnExpr(meta.Body)
	if err != nil {
		return Value{}, true, errf("function %q: %v", fn, err)
	}
	plan, err := loadUserFuncPlan(meta.Name, meta, exprText)
	if err != nil {
		return Value{}, true, errf("function %q: %v", fn, err)
	}
	if len(args) != len(plan.params) {
		return Value{}, true, errf("function %q expects %d argument(s), got %d", fn, len(plan.params), len(args))
	}
	bound, err := bindUserFuncArgs(plan, args)
	if err != nil {
		return Value{}, true, errf("function %q: %v", fn, err)
	}
	v, err := evalExprForRow(nil, nil, bound)
	if err != nil {
		return Value{}, true, errf("function %q: %v", fn, err)
	}
	return v, true, nil
}

// functionReturnExpr 从函数体原文取 RETURN 后的表达式文本。
func functionReturnExpr(body string) (string, error) {
	s := strings.TrimSpace(body)
	if s == "" {
		return "", errf("function body required")
	}
	for len(s) > 0 && strings.HasSuffix(s, ";") {
		s = strings.TrimSpace(s[:len(s)-1])
	}
	if len(s) < 6 || !strings.EqualFold(s[:6], "RETURN") {
		return "", errf("function body must be a single RETURN statement in expression context")
	}
	expr := strings.TrimSpace(s[6:])
	if expr == "" {
		return "", errf("RETURN requires an expression")
	}
	return expr, nil
}

// hasMultiStatementBody 判断复合体函数体是否含多条语句（分号分隔、且存在非空段）。
func hasMultiStatementBody(body string) bool {
	n := 0
	for _, part := range strings.Split(body, ";") {
		if strings.TrimSpace(part) != "" {
			n++
		}
	}
	return n > 1
}

// loadUserFuncPlan 解析并缓存函数体表达式（键含参数名，参数变更即失效）。
func loadUserFuncPlan(name string, meta *ProcedureMeta, exprText string) (*userFuncPlan, error) {
	var params []string
	for _, p := range meta.Params {
		params = append(params, p.Name)
	}
	key := name + "\x00" + strings.Join(params, ",") + "\x00" + exprText

	userFuncPlanMu.Lock()
	defer userFuncPlanMu.Unlock()
	if plan, ok := userFuncPlanCache[key]; ok {
		return plan, nil
	}
	if err, ok := userFuncPlanErr[key]; ok {
		return nil, err
	}
	plan, err := parseUserFuncPlan(params, exprText)
	if err != nil {
		userFuncPlanErr[key] = err
		return nil, err
	}
	userFuncPlanCache[key] = plan
	return plan, nil
}

// parseUserFuncPlan 把 RETURN 表达式按普通 SELECT 投影解析成 Expr。
func parseUserFuncPlan(params []string, exprText string) (*userFuncPlan, error) {
	stmt, err := Parse("SELECT " + exprText)
	if err != nil {
		return nil, err
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok || len(sel.Columns) != 1 {
		return nil, errf("cannot parse RETURN expression")
	}
	expr := selectColumnExpr(sel.Columns[0])
	if expr == nil {
		return nil, errf("RETURN expression is not evaluable")
	}
	return &userFuncPlan{params: params, expr: expr}, nil
}

// selectColumnExpr 把解析后的投影列还原成可求值 Expr。
func selectColumnExpr(sc SelectColumn) *Expr {
	if sc.Expr != nil {
		return sc.Expr
	}
	if sc.Var != "" || sc.Agg != "" || sc.Window != nil {
		return nil
	}
	if sc.Func != "" {
		return &Expr{Fn: sc.Func, Raw: sc.Raw}
	}
	if sc.Col != "" {
		return &Expr{Ref: sc.Ref, Col: sc.Col, Raw: sc.Raw}
	}
	return nil
}

// bindUserFuncArgs 复制函数体表达式并把形参替换为实参字面量。
// 未匹配的列引用说明函数体引用了表列或未声明标识，报明确错误。
func bindUserFuncArgs(plan *userFuncPlan, args []Value) (*Expr, error) {
	return bindUserFuncExpr(plan.expr, plan.params, args)
}

// bindUserFuncExpr 递归替换表达式树中的形参引用。
func bindUserFuncExpr(ex *Expr, params []string, args []Value) (*Expr, error) {
	if ex == nil {
		return nil, nil
	}
	out := *ex
	if len(ex.Args) > 0 {
		out.Args = make([]*Expr, len(ex.Args))
		for i, a := range ex.Args {
			na, err := bindUserFuncExpr(a, params, args)
			if err != nil {
				return nil, err
			}
			out.Args[i] = na
		}
	}
	if ex.Op != "" {
		var err error
		if out.Left, err = bindUserFuncExpr(ex.Left, params, args); err != nil {
			return nil, err
		}
		if out.Right, err = bindUserFuncExpr(ex.Right, params, args); err != nil {
			return nil, err
		}
		return &out, nil
	}
	if ex.Fn != "" || ex.Val != nil {
		return &out, nil
	}
	if ex.Col == "" {
		return &out, nil
	}
	for i, p := range params {
		if strings.EqualFold(p, ex.Col) && ex.Ref == "" {
			v := args[i]
			return &Expr{Val: &v, Raw: ex.Raw}, nil
		}
	}
	return nil, errf("unknown parameter or column %q in function body", qualifiedName(ex.Ref, ex.Col))
}
