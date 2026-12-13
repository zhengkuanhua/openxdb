package sql

// v2.6.0 R7-1：孤儿 region 归属自愈（owner 空 → 本机持有则落盘补记）。
//
// 真机 20261213 现场（t1 不可写）：
//   - failover 把 region 9223372036854776449 的 owner 置空（reassigned to unknown）；
//   - 该 region 随后不再出现在权威路由视图（85 条）里，但持有节点本地仍有数据行；
//   - authoritativeRouteView() 只在**返回的副本**上把 Node=="" 的条目补记 selfID，
//     从不落盘本机 router，于是本机 router 里该 region 仍是 Node=="" + 旧 RegionEpoch；
//   - 本机 p1Epoch 快照却记录了更高 ownership epoch（failover 期间写入），
//     regionOwnerFence 判定"本机视图陈旧"永久拒写：
//       cluster track write fenced: region 9223372036854776449 reassigned to unknown
//       at ownership epoch ... local route view epoch ... is stale
//   - 而广播出去的权威视图里 owner=本机，对端把写转发给本机 → 本机又拒写，
//     该 region 彻底不可写（可用性丢失），不同节点 fence 口径也不一致（分裂风险）。
//
// 修复口径：均衡轮对"router 中 owner 为空且本机物理持有数据"的孤儿 region 做一次
// 落盘补记（owner=本机、RegionEpoch=当前集群纪元、清空 SourceOwner），并清掉该 region
// 残留的更高纪元 ownership 快照，使
//   1) 本机 router 与权威广播视图同源；
//   2) regionOwnerFence 不再以"视图陈旧"永久拒写；
//   3) 补记后立刻重推权威视图，对端按新 owner 收敛转发目标。
//
// 边界：只处理"本机物理持有数据"的孤儿；本机不持有的孤儿一律不动（留给真实持有者
// 或人工 ASSIGN），绝不凭空把归属判给本机，fencing 语义未被削弱。

import (
	"log"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// orphanAdoptSource 孤儿归属补记的日志来源标记（不写入 SourceOwner）。
const orphanAdoptSource = "orphan-adopt"

// clearStaleP1Snapshot 清掉某 region 残留的 ownership 快照（R7-1 配套）。
//
// 仅在"快照纪元高于本地 router 纪元"时清理：此时本地 router 已是本机归属，
// 但 regionOwnerFence 会用更高的快照纪元继续判定视图陈旧并永久拒写（真机 t1）。
// 权威视图里该 region 已无 owner，fence 的保护对象（他人的新归属）不存在，
// 清快照只做解冻，不改写归属与纪元，也不影响其它 region 的 fence 语义。
func (e *Executor) clearStaleP1Snapshot(rid storage.ID) {
	if e.router == nil {
		return
	}
	rg, ok := e.router.FindRegion(rid)
	if !ok {
		return
	}
	e.p1Mu.Lock()
	ep, has := e.p1Epoch[rid]
	if has && ep.regionEpoch > rg.RegionEpoch {
		delete(e.p1Epoch, rid)
	}
	e.p1Mu.Unlock()
	if has && ep.regionEpoch > rg.RegionEpoch {
		owner := ep.owner
		if owner == "" {
			owner = "unknown"
		}
		log.Printf("sql: orphan region adopt: rid=%d cleared stale ownership snapshot (snapshot epoch=%d owner=%q > local view epoch=%d)",
			rid, ep.regionEpoch, owner, rg.RegionEpoch)
	}
}

// healOrphanRegionOwners 孤儿 region 归属自愈（R7-1）。返回补记落盘的 region 数。
//
// 调用时机：均衡轮（balanceRun）每轮。该轮处于视图可能刚被权威源清理的窗口之后，
// 正好覆盖 failover/迁移把 owner 置空的情形。
func (e *Executor) healOrphanRegionOwners(reason string) int {
	if e.router == nil || e.selfID == "" || e.tm == nil {
		// e.tm == nil：单机/测试桩，无数据面可直接判定，保守不动。
		return 0
	}
	return e.adoptOrphanRegionOwners(reason, e.regionHoldsLocal)
}

// adoptOrphanRegionOwners 以可注入的 holdsFn 实现孤儿补记，便于单测覆盖。
// holdsFn 返回该 region 是否在本机物理持有数据；返回错误时跳过该 region 并记日志
// （绝不因单个 region 读写失败就把归属判给本机）。
func (e *Executor) adoptOrphanRegionOwners(reason string, holdsFn func(sharding.RegionInfo) (bool, error)) int {
	if e.router == nil || e.selfID == "" || holdsFn == nil {
		return 0
	}
	epoch := e.clusterTermForRouteSync()
	adopted := 0
	for _, rg := range e.router.AllRegions() {
		if rg.Node != "" {
			continue // 已有归属：正常 region 不参与，交给 reconcile/failover/balance
		}
		holds, err := holdsFn(rg)
		if err != nil {
			log.Printf("sql: orphan region adopt(%s): rid=%d check local data failed: %v", reason, rg.RegionID, err)
			continue
		}
		if !holds {
			continue
		}
		// SourceOwner 语义是"接管来源（原主节点）"，孤儿补记不是 failover 接管，
		// 必须传空串清除历史标记，否则会污染后续回迁判定与 PARTIAL_READ 口径。
		if err := e.router.SetRegionNodeEpochSource(rg.RegionID, e.selfID, epoch, ""); err != nil {
			log.Printf("sql: orphan region adopt(%s): rid=%d set owner %q failed: %v", reason, rg.RegionID, e.selfID, err)
			continue
		}
		adopted++
		log.Printf("sql: orphan region adopt(%s): rid=%d owner \"\" -> %q (epoch=%d, local data present, source=%s)",
			reason, rg.RegionID, e.selfID, epoch, orphanAdoptSource)
		// 归属快照收敛：p1Epoch 里残留的 ownership 快照（真机为 failover 写入的
		// "reassigned to unknown"）若纪元高于本地视图，regionOwnerFence 会继续判定
		// 视图陈旧并永久拒写，region 变成"有归属却写不进"的死区。这里只做"解冻"，
		// 不伪造更高纪元（会破坏 epoch 单调性与对端校验）。
		e.clearStaleP1Snapshot(rg.RegionID)
	}
	if adopted == 0 {
		return 0
	}
	if err := e.persistRegions(); err != nil {
		log.Printf("sql: orphan region adopt(%s): persist %d adopted owner(s) failed: %v", reason, adopted, err)
	}
	return adopted
}
