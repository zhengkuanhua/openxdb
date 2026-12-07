// v2.3.0 W14-2：派生查询路径的表寻址。
//
// 背景：多库隔离在 SELECT 主路径与 DDL 路径已按 (库, 表) 定位（resolveTableDB
// + findTableInDB），但派生查询路径——Rel 执行（relFromTable）、分布式排序、
// JOIN 右侧路由、IN 子查询路由、投影下推探测——仍以裸表名调用 findTable，
// 只比对 TableMeta.Name 并返回首个命中，跨库存在同名表时会串到别的库上。
//
// 本文件的 lookupTableInStmt 统一这些路径的寻址口径：与 execSelect 主路径
// 完全一致（未限定库名取会话当前库，限定名按 db.tbl 解析且库必须存在，
// 命中判定为 (库, 表) 精确匹配，不跨库回退同名表）。返回 nil 表示"未能定位"，
// 各调用方沿用原有的回退/报错行为，既有可观测语义不变。
package sql

import (
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// lookupTableInStmt 把语句中的表名（允许 db.tbl 库限定）解析为物理表元数据。
//
// 未限定库名时不做额外的库存在性校验（沿用会话当前库），避免在热点优化
// 路径上重复读元数据；限定库名时库不存在视为未命中。information_schema
// 虚拟表不在此解析（由各分支自行短路）。
func (e *Executor) lookupTableInStmt(sess *Session, tx txn.Txn, tabs []*TableMeta, name string) *TableMeta {
	if name == "" || isInfoSchemaName(name) {
		return nil
	}
	db := sess.CurrentDB
	if db == "" {
		db = defaultDB
	}
	tbl := name
	if i := strings.IndexByte(name, '.'); i >= 0 {
		db, tbl = name[:i], name[i+1:]
		if tbl == "" || strings.Contains(tbl, ".") {
			return nil
		}
		dbs, err := loadDatabases(tx.Get)
		if err != nil || !findDatabase(dbs, db) {
			return nil
		}
	}
	return findTableInDB(tabs, db, tbl)
}

// lookupTableInDB 以调用方已解析出的 (库, 表) 定址物理表元数据。
//
// execSelect 主路径在进入派生查询前已用 resolveTableDB 求出 selDB 并把
// s.From 归一为裸表名，库归属只剩局部变量；派生路径必须把 selDB 显式
// 传进来复用，不能用会话当前库重新推断——限定名 FROM 归一化后库前缀已
// 丢失，重新推断会串到当前库的同名表。
func (e *Executor) lookupTableInDB(tabs []*TableMeta, db, tbl string) *TableMeta {
	if tbl == "" || isInfoSchemaName(tbl) {
		return nil
	}
	if db == "" {
		db = defaultDB
	}
	return findTableInDB(tabs, db, tbl)
}

// stmtQualifiedName 把 (库, 表) 还原成派生路径可再次解析的限定表名；
// 库等于会话当前库时返回裸表名，保持既有别名与日志形态。
func stmtQualifiedName(sess *Session, db, tbl string) string {
	cur := defaultDB
	if sess != nil && sess.CurrentDB != "" {
		cur = sess.CurrentDB
	}
	if db == "" {
		db = defaultDB
	}
	if db == cur {
		return tbl
	}
	return db + "." + tbl
}

// sessDefaultDB 返回会话当前库（未 USE 时回落 defaultDB）；供按库寻址的
// 视图/物化视图路径在没有 sess 或 sess 为空时取解析基准库。
func sessDefaultDB(sess *Session) string {
	if sess != nil && sess.CurrentDB != "" {
		return sess.CurrentDB
	}
	return defaultDB
}
