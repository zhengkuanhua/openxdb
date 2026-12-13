package sql

import (
	"fmt"
	"log"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// ErrCodePartialRead 集群模式部分读显式拒绝的错误码（v2.5.0 W18-2）。
// 语义：本次读只覆盖了部分 region（或只读到 failover 接管副本），
// 结果不可作为完整答案使用，调用方必须显式感知，禁止静默近似返回。
const ErrCodePartialRead = "PARTIAL_READ"

// localTakeoverSource 判定本机对 region 的读取是否处于"failover 降级接管"状态。
//
// 返回 (接管来源节点, true) 表示：路由归属已落在本机，但本机不是该 region 的
// 原始权威持有者——条目带有 SourceOwner（见 FailoverDownNode：接管后
// changed.SourceOwner = downID），本机数据来自"存活副本中行数最多者"的快照，
// 其完整性无法证明。这类 region 若按普通本地 region 直接扫描，就会出现
// v2.4.0 及之前版本的静默少算（真机复验 SELECT COUNT(*) 54 → 14 且无报错）。
func (e *Executor) localTakeoverSource(rid storage.ID) (string, bool) {
	if e.mgr == nil || e.router == nil || !e.clusterEnabled() {
		return "", false
	}
	// 只约束"本机即归属"的本地读分支：远端归属分支由 resolveOwnerForRead 负责。
	if !e.regionLocal(rid) {
		return "", false
	}
	rg, ok := e.router.FindRegion(rid)
	if !ok || rg.SourceOwner == "" {
		return "", false
	}
	// SourceOwner 有两个写入来源，只有 failover 接管才代表"本地副本可能是降级镜像"：
	//   1. FailoverDownNode / HandleNodeDown：写入原主节点 ID（本闸门关注的情形）；
	//   2. 路由视图自愈：写入标记串 routeViewHealSource，仅记录归属改写来源，
	//      数据仍由存活节点完整拉取，不得按部分读拒绝（否则误伤正常读）。
	if rg.SourceOwner == routeViewHealSource {
		return "", false
	}
	// v2.6.0 R5：SourceOwner 指向本机自身时不是"降级接管"。
	// 真机 20261213 E 组复现：节点自身处于少数派期间，本机把 region 记为
	// SourceOwner == selfID（接管来源错记为自身），节点恢复 UP 后既不会有
	// HandleNodeUp(self) 回调（该函数入口对 selfID 直接返回）来清空该标记，
	// 也不会被对端回迁覆盖，于是本机对该 region 永久返回 PARTIAL_READ
	// （集群 alive_nodes=3、down=- 仍不可读）。本机就是数据原始持有者，
	// 不存在"降级镜像"语义，直接按普通本地 region 放行；
	// 残留标记由路由视图收敛/回迁流程清理，不影响读正确性。
	if rg.SourceOwner == e.selfID {
		return "", false
	}
	return rg.SourceOwner, true
}

// partialReadGuard 读路径统一闸门（v2.5.0 W18-2）：
// 命中"failover 降级接管"时不再静默返回本地副本。
//   - allowPartial=false（默认 allow_partial_read=off）：显式返回 PARTIAL_READ 错误；
//   - allowPartial=true：保留旧行为，但打 WARN 并标注 region/来源节点，供存量过渡。
//
// where 用于标识触发读路径（count/scan/point-get/...），便于运维按日志定位。
func (e *Executor) partialReadGuard(rid storage.ID, allowPartial bool, where string) error {
	src, ok := e.localTakeoverSource(rid)
	if !ok {
		return nil
	}
	if allowPartial {
		log.Printf("sql: WARN partial read rid=%d where=%s owner=%s takeover_from=%s (%s): serving local takeover copy only, result may be incomplete (allow_partial_read=on)",
			rid, where, e.selfID, src, e.nodeDownReason(src))
		return nil
	}
	return &SQLError{Code: ErrCodePartialRead, Msg: fmt.Sprintf(
		"partial read: region %d is served by a failover takeover on %s (source owner %s: %s) - completeness of the local takeover copy cannot be verified; set allow_partial_read=on to accept the possibly incomplete result",
		rid, e.selfID, src, e.nodeDownReason(src))}
}

// countFastPathNeedsFallback COUNT 快速路径的集群准入判定（v2.5.0 W18-2）。
// 两种情形都必须回退慢路径，否则本地 CountRange 只数到本机持有的那部分行：
//  1. 存在归属远端的 region（原有 G1 保护）；
//  2. 归属本机但本机是 failover 降级接管者（SourceOwner 非空，新增）。
//
// 回退后由 scanMergedCluster 统一按 partialReadGuard 给出 PARTIAL_READ 显式报错。
func (e *Executor) countFastPathNeedsFallback(meta *TableMeta) bool {
	if !e.clusterEnabled() {
		return false
	}
	for _, rg := range e.regionsOf(meta) {
		if !e.regionLocal(rg.RegionID) {
			return true
		}
		if _, takeover := e.localTakeoverSource(rg.RegionID); takeover {
			return true
		}
	}
	return false
}
