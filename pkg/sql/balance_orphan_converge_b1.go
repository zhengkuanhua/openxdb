package sql

// 本文件为 OpenXDB v2.6.0 B1 修复的收敛补丁（AIGC 合规声明：本文件由 AI 辅助生成，
// 内容经人工复核；保留声明，请勿删除）。
//
// 背景：F-B1a 的止血是"本机持有孤儿行 → 不把 owner 迁走"，但如果某 region 的归属
// 后来已经回到本机（例如 failover/迁移后本机成为 owner），早期 region-push 记下的
// local-extra 登记就成了过期账：本机行即权威，账本却仍把本机记成"持有别人没有的行"，
// 于是 balance 每轮都 SKIP 该 region，永不收敛，SHOW ORPHAN REPLICAS 也长期非空。
//
// 现场证据（20261219 16:58 node-a）：region 9223372036854776449 登记 rows=17，
// 而 `show region routes` 中该 region 的 owner 就是 node-a（local=true），
// 日志每 3 秒一条 `balance SKIP migrate region ... local orphan_replica rows=17`。
//
// 收敛规则（保守且安全）：仅当本机 router 视图里该 region 的 owner 明确等于本机
// selfID 时，才清除该 region 的孤儿登记；归属他机或归属未知一律保留登记，继续按
// F-B1a 拦截迁移。

import (
	"log"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// clearStaleOrphanOwnedSelf 清除"本机已是 owner"的过期孤儿登记，返回仍需拦迁移的登记。
//
// held 是 LocalOrphanRowCounts() 的结果（region -> 孤儿行数）。本函数不修改入参，
// 只返回过滤后的新 map；对已清除的 region 打日志，便于三机压测时按日志核对收敛。
func (e *Executor) clearStaleOrphanOwnedSelf(held map[storage.ID]int) map[storage.ID]int {
	if len(held) == 0 {
		return held
	}
	keep := make(map[storage.ID]int, len(held))
	for rid, rows := range held {
		if rows <= 0 {
			continue
		}
		if rg, ok := e.router.FindRegion(rid); ok && rg.Node == e.selfID {
			if e.mgr != nil {
				e.mgr.ForgetLocalOrphan(rid)
			}
			log.Printf("sql: balance clear stale orphan_replica region %d (rows=%d): local route owner is self, local rows are authoritative",
				rid, rows)
			continue
		}
		keep[rid] = rows
	}
	if len(keep) == 0 {
		return nil
	}
	return keep
}
