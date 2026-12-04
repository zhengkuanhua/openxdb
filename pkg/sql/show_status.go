// v2.1.4 W6（TC-SES-102 / TC-PROC-105）：SHOW STATUS 与 SHOW PROCEDURE STATUS。
//
// 两句均为只读自省语句，数据全部取自既有注入源（连接源、catalog 表清单、
// region 路由、慢查询环形缓冲、binlog 位点、查询缓存统计、metrics 注册表
// 快照与过程目录），未装配的数据源按 SHOW STATS 的既有口径输出 0，
// 不引入新计数器、不伪造数值。
package sql

import (
	"sort"

	"github.com/zhengkuanhua/openxdb/pkg/metrics"
	"github.com/zhengkuanhua/openxdb/pkg/version"
)

// procStatusColumns SHOW PROCEDURE STATUS 标准结果集列序（与 MySQL 8.0 一致，
// 客户端与 mysqldump 按列序取值，不得随意调整顺序）。
var procStatusColumns = []string{
	"Db",
	"Name",
	"Type",
	"Definer",
	"Modified",
	"Created",
	"Security_type",
	"Comment",
	"character_set_client",
	"collation_connection",
	"Database Collation",
}

// statusRow SHOW STATUS 结果集单行（Variable_name / Value）。
type statusRow struct {
	name string
	val  Value
}

// execShowStatus SHOW [GLOBAL|SESSION] STATUS [LIKE '<pattern>']（v2.1.4 W6 / TC-SES-102）。
//
// OpenXDB 无会话级独立状态变量表，GLOBAL 与 SESSION 返回同一结果集：
// 作用域仅作语法兼容，口径与 SHOW STATS / Prometheus 导出同源，避免两份漂移。
func (e *Executor) execShowStatus(sess *Session, s *ShowStatusStmt) (*Result, error) {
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
	conns := int64(0)
	if e.connSource != nil {
		conns = e.connSource()
	}
	lsn := uint64(0)
	if e.binlogLSN != nil {
		if n, err := e.binlogLSN(); err == nil {
			lsn = n
		}
	}
	qcOn, qcHits, qcMisses, _ := e.qc.Stats()
	var snap metrics.Snapshot
	if e.m != nil {
		snap = e.m.Snapshot()
	}

	rows := make([]statusRow, 0, 20)
	add := func(name string, v Value) {
		rows = append(rows, statusRow{name: name, val: v})
	}
	add("Version", StrVal(version.ServerVersion))
	add("Version_comment", StrVal("OpenXDB"))
	add("Threads_connected", IntVal(conns))
	add("Queries", IntVal(snap.SQLTotal))
	add("Slow_queries", IntVal(int64(len(e.SlowQueries()))))
	add("Open_tables", IntVal(int64(len(tabs))))
	add("Com_commit", IntVal(snap.TxnCommit))
	add("Com_rollback", IntVal(snap.TxnRollback))
	add("OpenXDB_region_count", IntVal(int64(len(e.router.AllRegions()))))
	add("OpenXDB_binlog_lsn", IntVal(int64(lsn)))
	add("OpenXDB_query_cache_enabled", boolVal(qcOn))
	add("Qcache_hits", IntVal(qcHits))
	add("Qcache_misses", IntVal(qcMisses))
	add("OpenXDB_storage_bytes", IntVal(snap.StorageBytes))
	add("OpenXDB_connection_id", IntVal(sessionConnID(sess)))

	sort.Slice(rows, func(i, j int) bool { return rows[i].name < rows[j].name })

	res := &Result{Columns: []string{"Variable_name", "Value"}}
	for _, r := range rows {
		if s.HasLike && !likeMatch(r.name, s.Like) {
			continue
		}
		res.Rows = append(res.Rows, []Value{StrVal(r.name), r.val})
	}
	return res, nil
}

// execShowProcedureStatus SHOW PROCEDURE STATUS [LIKE '<pattern>']
// （v2.1.4 W6 / TC-PROC-105）。
//
// 与 M15-3 的 SHOW PROCEDURES（procedure/params/statement 三列）并存：
// 本语句按 MySQL 标准 11 列输出，供 Navicat / mysqldump / ORM 反查过程清单。
// 过程目录为全库共享键（m:procedures），Db 列取会话当前库（空按 default 口径）。
// Modified / Created 取 W6 起记录的 UTC 时间戳；W6 之前写入的存量目录无时间，
// 输出 NULL 而不做回填推断。
func (e *Executor) execShowProcedureStatus(sess *Session, s *ShowProcedureStatusStmt) (*Result, error) {
	return e.showRoutineStatus(sess, s.Like, s.HasLike, false)
}

// execShowFunctionStatus SHOW FUNCTION STATUS [LIKE '<pattern>']
// （v2.2.0 W10 / TC-FUN-113）：11 列口径与 SHOW PROCEDURE STATUS 一致，
// Type 列输出 FUNCTION，仅列出 IsFunction 条目。
func (e *Executor) execShowFunctionStatus(sess *Session, s *ShowFunctionStatusStmt) (*Result, error) {
	return e.showRoutineStatus(sess, s.Like, s.HasLike, true)
}

// showRoutineStatus 过程 / 函数状态列表的公共实现，按 isFunction 过滤类型。
func (e *Executor) showRoutineStatus(sess *Session, like string, hasLike bool, isFunction bool) (*Result, error) {
	tx, err := e.getTx(sess)
	if err != nil {
		return nil, err
	}
	if e.autocommit(sess) {
		defer tx.Rollback()
	}
	procs, err := loadProcedures(tx.Get)
	if err != nil {
		return nil, err
	}
	sort.Slice(procs, func(i, j int) bool { return procs[i].Name < procs[j].Name })
	db := defaultDB
	if sess != nil && sess.CurrentDB != "" {
		db = sess.CurrentDB
	}
	definer := sessionAccount(sess)
	timeVal := func(ts string) Value {
		if ts == "" {
			return nullValue()
		}
		return StrVal(ts)
	}

	res := &Result{Columns: procStatusColumns}
	for _, p := range procs {
		if p.IsFunction != isFunction {
			continue
		}
		if hasLike && !likeMatch(p.Name, like) {
			continue
		}
		kind := "PROCEDURE"
		if isFunction {
			kind = "FUNCTION"
		}
		res.Rows = append(res.Rows, []Value{
			StrVal(db),
			StrVal(p.Name),
			StrVal(kind),
			StrVal(definer),
			timeVal(p.ModifiedAt),
			timeVal(p.CreatedAt),
			StrVal("DEFINER"),
			StrVal(""),
			StrVal("utf8mb4"),
			StrVal("utf8mb4_general_ci"),
			StrVal("utf8mb4_general_ci"),
		})
	}
	return res, nil
}
