package sql

// M6 高可用与故障转移（HA/Failover）。
//
// 形态（详见 docs/T15_m6_ha.md）：
//   - 故障检测：cluster.Manager 心跳超时把 NodeInfo.State 置 DOWN，并异步回调
//     Executor.FailoverDownNode（由 db.StartCluster 装配）；
//   - Region 自动重指派：down 节点持有的显式 region，从存活节点副本取最全数据
//     （创建者/最近接收者，按行数最多者），经 REGION_PUSH 推送到新持有者
//     （首个存活远端，无则回本节点），路由归属落盘 m:regions；
//   - 读 failover：getKVCluster / scanMergedCluster 遇归属节点 down 时先自动
//     重指派再按新路由转发；无存活目标则回退本节点本地副本，不向客户端报错；
//   - 单机模式（mgr == nil）与无 down 节点时全部路径零触发（M4/M5 行为不变）。

import (
	"fmt"
	"log"
	"net"
	"sort"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// regionProbeTimeout 生成"远端 region 不可达"错误时的存活探测超时（NEW-6）：
// 仅在归属节点已判 DOWN 的失败路径上使用（正常读路径不探测），
// 短超时避免错误响应被网络探测拖慢。
const regionProbeTimeout = 300 * time.Millisecond

// FailoverDownNode 触发节点离线后的 region 自动重指派（M6 故障检测回调/手动入口）。
// 遍历路由表，将 Node == downID 的显式 region 重指派到存活节点：
//   - 目标 = 存活节点中 region 负载最少者（v2.0.9 R2 F1-a：负载平手时远端优先、
//     本机兜底；同一轮内计数自增，down 节点的整批 region 在存活节点间分摊）；
//   - 数据源 = 存活节点 + 本节点中该 region 键空间行数最多的副本（最全数据）；
//   - 推送（REGION_PUSH）+ 本节点路由归属更新 + 落盘。
//
// 幂等：完成记录按「down 节点 + clusterEpoch」去重（failoverDone 存完成时的
// 代次，v2.0.9 R2 F2-a / D2）。同一代次内重复触发直接返回 0（心跳回调与读路径
// 并发时另由 failoverMu 串行化）；代次前进后允许重新处理；节点回 UP 且回迁
// 成功时由 HandleNodeUp 复位该记录，因此同一节点二次/三次宕机仍会被重新重指派。
func (e *Executor) FailoverDownNode(downID string) (int, error) {
	if e.mgr == nil {
		return 0, nil
	}
	e.failoverMu.Lock()
	defer e.failoverMu.Unlock()
	// P1 quorum 前置：复用 P0 quorumGuard（多数派确认或 clusterEpoch 授权）。
	// quorum 不足 → 降级只读，不执行重指派；不置 failoverDone，
	// 允许 quorum 恢复后由读路径/心跳再次触发重试。
	if err := e.quorumOK(); err != nil {
		log.Printf("sql: failover down node %s skipped: quorum not met: %v", downID, err)
		return 0, err
	}
	if e.failoverDone == nil {
		e.failoverDone = map[string]uint64{}
	}
	// v2.0.9 R2 F2-a（D2）：幂等键 = down 节点 + 当前 clusterEpoch。
	// 同代次已完成 → 直接返回 0（重复搬迁防护）；代次前进 → 视为新的一次
	// 宕机处理窗口，允许重新重指派（failoverDone 不再是一辈子的布尔）。
	if e.failoverDoneAtLocked(downID) {
		return 0, nil
	}
	// B1（D4.5 §6 第 1 项）：上次因"无存活副本"未能完整重指派时，冷却窗口内
	// 直接返回（幂等，避免读路径高频重试打爆扫描/推送）；窗口外重新尝试，
	// 使"副本补齐 / 原节点恢复"后同一 down 节点可被自动重新接管。
	if !e.b1RetryAllowed(downID) {
		return 0, nil
	}

	var moved int
	var firstErr error
	// pendingB1 本次是否存在"无存活副本"的 region（存在则不置 failoverDone，
	// 保留后续重试机会）。
	pendingB1 := false
	// v2.0.9 R2 F1-a：整轮共用一份负载计划，逐 region 计数自增实现分摊，
	// 避免该 down 节点的整批 region 全部落到同一个存活节点。
	plan := e.newFailoverTargetPlan(downID)
	for _, rg := range e.router.AllRegions() {
		if rg.Node != downID {
			continue
		}
		err := e.failoverRegionP1Plan(rg, downID, plan)
		if err == nil {
			e.clearB1Pending(rg.RegionID)
			moved++
			continue
		}
		if isNoLiveCopy(err) {
			// B1：该 region 在存活节点上无任何副本 —— 记录 pending 而不永久放弃，
			// 待副本补齐（EnsureRegionReplicas）或原节点恢复后再次尝试。
			e.recordB1Pending(rg.RegionID, downID)
			pendingB1 = true
			// v2.0.8 Q3：按 region 限频，首次全量输出，窗口期内降为计数汇总。
			e.logNoLiveCopyDeferred(rg.RegionID, err)
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	// v2.0.9 R2 F3（P10）：整轮重指派落定后，做一次全量覆盖式权威归属广播。
	// 增量广播（broadcastRegionViewEpoch）只含本次变更条目，救不回"迁移期间
	// 不可达、视图仍留陈旧 owner"的对端；这里按落定后的权威视图整网覆盖一遍。
	// 放在整轮之后而不是逐 region：一次宕机涉及多 region，逐条全量推送会把
	// 开销放大到 O(regions × nodes)。
	if moved > 0 {
		if _, err := e.broadcastAuthoritativeRouteView("failover-down-node:" + downID); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if pendingB1 {
		// 不置 failoverDone：冷却窗口后允许重试；同时尝试补齐副本以避免
		// 该 region 长期裸奔（B1 主动冗余触发点）。
		e.setB1RetryAt(downID)
		e.b1EnsureAsync()
		// v2.0.9 B2（P2a）：重指派已完成部分搬动，异步触发一次均衡做布局自愈
		// （自动均衡关闭时为空操作，行为与 v2.0.8 一致）。
		if moved > 0 {
			e.triggerAutoBalance("failover-down-node:" + downID)
		}
		return moved, firstErr
	}
	// v2.0.9 R2 F2-a（D2）：记录"该 down 节点在本代次内已完成重指派"——
	// 值为完成时的 clusterEpoch，作为幂等键；epoch 源未装配（单机/旧路径）
	// 时记 0，语义退化为"同节点一次"，复位入口仍在（HandleNodeUp）。
	e.failoverDone[downID] = e.clusterTermForRouteSync()
	e.clearB1RetryAt(downID)
	// v2.0.9 B2（P2a）：重指派把 down 节点的 region 整批收归到"首个存活远端"，
	// 天然造成一侧多一侧少；此处异步触发一次均衡，使布局自愈不依赖人工 BALANCE。
	if moved > 0 {
		e.triggerAutoBalance("failover-down-node:" + downID)
	}
	return moved, firstErr
}

// failoverDoneAtLocked downID 的重指派完成记录是否仍命中当前 clusterEpoch（幂等短路判据）。
// 调用方必须持有 e.failoverMu（FailoverDownNode 主体路径即持锁调用）。
func (e *Executor) failoverDoneAtLocked(downID string) bool {
	doneEpoch, ok := e.failoverDone[downID]
	if !ok {
		return false
	}
	// 同代次内已完成：挡住乱序心跳 / 读路径的重复触发（不重复搬迁）。
	// 代次前进说明集群已换届，上一代次的完成记录不再代表"本次宕机已处理"。
	return doneEpoch == e.clusterTermForRouteSync()
}

// failoverDoneEpoch 返回 downID 的完成记录及是否命中当前代次（观测/测试用，自取锁）。
func (e *Executor) failoverDoneEpoch(downID string) (uint64, bool) {
	e.failoverMu.Lock()
	defer e.failoverMu.Unlock()
	doneEpoch, ok := e.failoverDone[downID]
	if !ok {
		return 0, false
	}
	return doneEpoch, doneEpoch == e.clusterTermForRouteSync()
}

// resetFailoverDone 复位 nodeID 的重指派完成记录（v2.0.9 R2 F2-a / D2 的复位点）。
// 仅在 HandleNodeUp 回迁成功后调用：节点已回 UP 并接回数据，上一轮 failover 的
// 完成记录不再有防护意义，若不复位则同一节点二次/三次宕机会被永久短路
// （P5 R2 复验二三轮 granted=0 即该缺陷）。自取 failoverMu，调用方不得持锁。
// 返回是否确有复位（无记录时为 false，便于区分"首次 UP"与"回迁后复位"）。
func (e *Executor) resetFailoverDone(nodeID string) bool {
	e.failoverMu.Lock()
	defer e.failoverMu.Unlock()
	doneEpoch, ok := e.failoverDone[nodeID]
	if !ok {
		return false
	}
	delete(e.failoverDone, nodeID)
	// 打点：复位是"恢复重指派能力"的唯一动作，运维需要能按节点追溯。
	log.Printf("sql: failover done reset node=%s done_epoch=%d cluster_epoch=%d",
		nodeID, doneEpoch, e.clusterTermForRouteSync())
	return true
}

// failoverRegion 将单个 region 从 down 节点重指派到存活节点（见 FailoverDownNode）。
// 数据源选择：ASSIGN REGION 从不删除源节点数据，创建者/最近接收者必然保留副本，
// 取存活节点中该 region 键空间行数最多者（最全副本）；目标 = 存活节点中 region
// 负载最少者（v2.0.9 R2 F1-a：由 failoverTargetPlan 统一裁决，同轮计数自增分摊）。
func (e *Executor) failoverRegion(rg sharding.RegionInfo, downID string) error {
	return e.failoverRegionPlan(rg, downID, e.newFailoverTargetPlan(downID))
}

// failoverRegionPlan 是 failoverRegion 的计划版：目标取自 plan 的负载序首位。
func (e *Executor) failoverRegionPlan(rg sharding.RegionInfo, downID string, plan *failoverTargetPlan) error {
	if plan == nil {
		plan = e.newFailoverTargetPlan(downID)
	}
	// 候选目标：存活节点（含本节点）按当前 region 负载升序，取最闲者；
	// 负载平手时远端优先、本机兜底。极端情况（无任何候选）回本节点。
	target := e.selfID
	if targets := e.failoverTargets(plan); len(targets) > 0 {
		target = targets[0]
	}
	// 数据源：存活节点 + 本节点中该 region 键空间行数最多的副本。
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		// 开放上界：半开区间覆盖全部 r{rid} 物理键（与 execAssignRegion 一致）
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	srcID := e.selfID
	best := -1
	var srcRows []cluster.QueryRow
	for _, n := range e.mgr.ListNodes() {
		if n.ID == downID || n.State == cluster.StateDown {
			continue
		}
		pairs, err := e.scanRegionRows(n.ID, start, end)
		if err != nil || len(pairs) <= best {
			continue
		}
		best = len(pairs)
		srcID = n.ID
		srcRows = make([]cluster.QueryRow, 0, len(pairs))
		for _, kv := range pairs {
			srcRows = append(srcRows, cluster.QueryRow{Key: kv.Key, Value: kv.Value})
		}
	}
	if best <= 0 {
		// 存活节点上均无该 region 的真实数据（0 行也算无副本），
		// 禁止把 region 重指派给任意节点并落盘——否则会污染权威路由
		// （无数据 region 被标记归属某节点，后续 failover/迁移基于错误视图决策）。
		return &SQLError{Msg: fmt.Sprintf("no live data copy for region %d (node %s down)", rg.RegionID, downID)}
	}
	// 数据已在目标节点本地：仅更新路由归属并落盘。
	if target == e.selfID {
		if srcID != e.selfID {
			if err := e.putLocalRows(srcRows); err != nil {
				return err
			}
		}
		// P3：记录接管来源（原主），原主恢复 UP 后据此自动回迁。
		_ = e.recordRegionEpochOwnerFor(rg.RegionID, e.selfID, downID)
		if err := e.router.SetRegionNode(rg.RegionID, e.selfID); err != nil {
			return err
		}
		if err := e.persistRegions(); err != nil {
			return err
		}
		// 路由变更全网广播：仅同步本次重指派条目，避免全量视图扩散残留漂移。
		changed := rg
		changed.Node = e.selfID
		changed.Local = false
		changed.SourceOwner = downID
		plan.take(target)
		return e.broadcastRegionView([]sharding.RegionInfo{changed}, nil)
	}
	// 构建权威路由视图（显式化本地归属；本次 region 归属目标节点）。
	regions := e.router.AllRegions()
	for i := range regions {
		if regions[i].RegionID == rg.RegionID {
			regions[i].Node = target
			regions[i].Local = false
		} else if regions[i].Node == "" {
			// 仅本地真正持有数据的 region 补记为本节点；未持有者保持未指派，
			// 避免 Node=="" 但数据在别处的 region 被无条件补记污染为本地归属。
			holds, err := e.regionHoldsLocal(regions[i])
			if err != nil {
				return err
			}
			if holds {
				regions[i].Node = e.selfID
				regions[i].Local = false
			}
		}
	}
	// 推送数据 + 路由视图到目标节点（目标节点同一 WriteBatch 写数据 + 学路由 + 落盘）
	if err := e.mgr.PushRegion(target, rg, srcRows, regions, srcID); err != nil {
		return err
	}
	// P3：记录接管来源（原主），原主恢复 UP 后据此自动回迁。
	_ = e.recordRegionEpochOwnerFor(rg.RegionID, target, downID)
	if err := e.router.SetRegionNode(rg.RegionID, target); err != nil {
		return err
	}
	if err := e.persistRegions(); err != nil {
		return err
	}
	// 路由变更全网广播：仅同步本次重指派条目，避免全量视图扩散残留漂移。
	changed := rg
	changed.Node = target
	changed.Local = false
	changed.SourceOwner = downID
	plan.take(target)
	return e.broadcastRegionView([]sharding.RegionInfo{changed}, nil)
}

// broadcastRegionView 将本次路由变更条目增量广播到所有已注册远端节点（纯路由同步）。
// 路由变更（ASSIGN/SPLIT/failover/migrate）后调用，使各节点视图收敛一致；
// routes 只含本次变更的 region 条目（禁止传全量视图，否则会把本机残留漂移
// 扩散到全网）；deleteIDs 用于 SPLIT 广播移除旧 region。
// 条目内 Node=="" 且本机真正持有数据的 region 补记为本节点，
// 使其他节点学到明确远端归属，避免 Node=="" 语义污染。
func (e *Executor) broadcastRegionView(routes []sharding.RegionInfo, deleteIDs []storage.ID) error {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return nil
	}
	out := make([]sharding.RegionInfo, 0, len(routes))
	for i := range routes {
		if routes[i].Node == "" {
			holds, err := e.regionHoldsLocal(routes[i])
			if err != nil {
				return err
			}
			if holds {
				routes[i].Node = e.selfID
				routes[i].Local = false
			}
		}
		out = append(out, routes[i])
	}
	return e.mgr.BroadcastRegions(out, deleteIDs, e.selfID)
}

// ---------------------------------------------------------------------------
// v2.0.9 R2 F3（P10）：权威归属广播
//
// 缺陷（D4.5 §11）：迁移/failover 落定后只做增量广播（broadcastRegionView /
// broadcastRegionViewEpoch，Authoritative=false，仅含本次变更条目），对端按
// upsert 合并。某个节点在迁移期间不可达（宕机/网络分区），其本地视图仍保留
// 陈旧的 owner；它复活后既不会收到"增量"里的历史条目，也不会主动纠正自己，
// 于是同一 region 在不同节点显示不同归属（SHOW REGION ROUTES 各说各话），
// 读写按各自视图转发，出现"双主"错觉与碎片化写入。
//
// 修复：落定方（完成归属变更并落盘的一方）作为权威源，落定后向全部存活对端
// 单播**全量**归属快照（Authoritative=true，接收端 convergeRouteView 覆盖陈旧
// owner 并收敛多余条目）；对端不可达时登记待补推，节点回 UP 时补推。
// 该广播只同步路由、不带数据行，故对端副本条数不变。
// ---------------------------------------------------------------------------

// authoritativeRouteView 构造本节点权威全量归属视图（纯路由，不含数据行）。
// 未指派条目（Node==""）只在本机物理持有该 region 时补记本节点，避免把
// Node=="" 的"未指派"语义扩散成对端眼中的远端归属污染。
func (e *Executor) authoritativeRouteView() ([]sharding.RegionInfo, error) {
	routes := e.router.AllRegions()
	for i := range routes {
		if routes[i].Node != "" {
			continue
		}
		holds, err := e.regionHoldsLocal(routes[i])
		if err != nil {
			return nil, err
		}
		if holds {
			routes[i].Node = e.selfID
			routes[i].Local = false
		}
	}
	return routes, nil
}

// syncAuthoritativeRouteViewTo 向单个对端单播全量权威归属视图（F3）。
// 与 PushRouteViewToNode 的区别：后者用于重启节点主动刷新（同样全量），
// 本函数是落定后的权威覆盖入口，失败由调用方登记待补推而不阻断落定。
func (e *Executor) syncAuthoritativeRouteViewTo(nodeID string) error {
	if e.mgr == nil || nodeID == "" || nodeID == e.selfID {
		return nil
	}
	routes, err := e.authoritativeRouteView()
	if err != nil {
		return err
	}
	return e.mgr.SyncRouteViewToEpochWithImplicit(nodeID, routes, e.implicitRoutesForViewSync(), e.selfID, e.clusterTermForRouteSync())
}

// broadcastAuthoritativeRouteView 落定后的权威归属全量覆盖式广播（F3）。
// reason 仅用于日志定位（failover/migrate/node-up 等）。
// 返回成功推送的对端数；单对端失败不阻断其余对端，也不回滚已落定的归属，
// 只把该对端登记为待补推并返回首个错误供调用方记日志。
func (e *Executor) broadcastAuthoritativeRouteView(reason string) (int, error) {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return 0, nil
	}
	routes, err := e.authoritativeRouteView()
	if err != nil {
		return 0, err
	}
	implicit := e.implicitRoutesForViewSync()
	term := e.clusterTermForRouteSync()
	pushed := 0
	var firstErr error
	for _, n := range e.mgr.ListNodes() {
		if n.ID == "" || n.ID == e.selfID {
			continue
		}
		// 已判 DOWN 的对端不发起推送（dial 必失败且耗时），直接登记待补推。
		if e.mgr.EffectiveState(n.ID) == cluster.StateDown {
			e.recordRouteViewPending(n.ID)
			continue
		}
		// v2.6.0 R7-4：已失联但尚未被判 DOWN 的对端同样不发起推送。
		// 隔离期间心跳要等到判定窗口才置 DOWN，此窗口内每次全量广播都会在
		// 它身上白等一次 dialTimeout(3s)；这里以 300ms 探活（缓存 2s）提前
		// 筛掉，并登记待补推，等它回 UP 后由 HandleNodeUp 补齐。
		if !e.reachableCached(n.ID) {
			e.recordRouteViewPending(n.ID)
			continue
		}
		if err := e.mgr.SyncRouteViewToEpochWithImplicit(n.ID, routes, implicit, e.selfID, term); err != nil {
			log.Printf("sql: authoritative route view broadcast to %s failed (reason=%s): %v", n.ID, reason, err)
			e.recordRouteViewPending(n.ID)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		e.clearRouteViewPending(n.ID)
		pushed++
	}
	log.Printf("sql: authoritative route view broadcast reason=%s pushed=%d regions=%d term=%d", reason, pushed, len(routes), term)
	return pushed, firstErr
}

// recordRouteViewPending 登记"权威归属视图待补推"对端（幂等）。
func (e *Executor) recordRouteViewPending(nodeID string) {
	if nodeID == "" || nodeID == e.selfID {
		return
	}
	e.routeViewMu.Lock()
	defer e.routeViewMu.Unlock()
	if e.routeViewPending == nil {
		e.routeViewPending = make(map[string]struct{})
	}
	if _, ok := e.routeViewPending[nodeID]; !ok {
		log.Printf("sql: authoritative route view pending recorded node=%s", nodeID)
	}
	e.routeViewPending[nodeID] = struct{}{}
}

// clearRouteViewPending 清除待补推登记（补推成功或对端已收敛）。
func (e *Executor) clearRouteViewPending(nodeID string) bool {
	e.routeViewMu.Lock()
	defer e.routeViewMu.Unlock()
	if _, ok := e.routeViewPending[nodeID]; !ok {
		return false
	}
	delete(e.routeViewPending, nodeID)
	log.Printf("sql: authoritative route view pending cleared node=%s", nodeID)
	return true
}

// RouteViewPendingNodes 返回当前待补推对端列表（观测/运维排障用，升序）。
func (e *Executor) RouteViewPendingNodes() []string {
	e.routeViewMu.Lock()
	defer e.routeViewMu.Unlock()
	out := make([]string, 0, len(e.routeViewPending))
	for id := range e.routeViewPending {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// routeViewPendingNode 判断对端是否在待补推集合内（测试观测用）。
func (e *Executor) routeViewPendingNode(nodeID string) bool {
	e.routeViewMu.Lock()
	defer e.routeViewMu.Unlock()
	_, ok := e.routeViewPending[nodeID]
	return ok
}

// flushPendingRouteView 补推权威归属视图给此前不可达的对端（F3）。
// 对端不在待补推集合内时直接返回（无副作用），补推成功即清除登记。
func (e *Executor) flushPendingRouteView(nodeID string) error {
	if e.mgr == nil || nodeID == "" || nodeID == e.selfID {
		return nil
	}
	if !e.routeViewPendingNode(nodeID) {
		return nil
	}
	if err := e.syncAuthoritativeRouteViewTo(nodeID); err != nil {
		log.Printf("sql: authoritative route view pending flush to %s failed: %v", nodeID, err)
		return err
	}
	e.clearRouteViewPending(nodeID)
	log.Printf("sql: authoritative route view pending flushed node=%s", nodeID)
	return nil
}

// scanRegionRows 扫描 region 键空间 [start, end) 在指定节点上的全量物理行。
// nodeID == 本节点时走本地事务扫描；否则 QUERY_REQ 转发。
func (e *Executor) scanRegionRows(nodeID string, start, end []byte) ([]storage.KVPair, error) {
	if nodeID == e.selfID {
		e.incLocal()
		tx, err := e.tm.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		return e.scanMerged(tx, []storage.KeyRange{{Start: start, End: end}})
	}
	e.incRemote()
	rows, err := e.mgr.ScanRemote(nodeID, start, end, 0, 0, "")
	if err != nil {
		return nil, err
	}
	pairs := make([]storage.KVPair, 0, len(rows))
	for _, row := range rows {
		pairs = append(pairs, storage.KVPair{Key: row.Key, Value: row.Value})
	}
	return pairs, nil
}

// putLocalRows 将物理键行直接写入本地存储（region 重指派回本节点时恢复远端副本）。
func (e *Executor) putLocalRows(rows []cluster.QueryRow) error {
	tx, err := e.tm.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, row := range rows {
		if err := tx.Put(row.Key, row.Value); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// resolveRegionOwner 读路径的 region 持有者决策（M6 读 failover）：
//  1. 原归属在线 → 原归属；
//  2. 原归属 down → 触发自动重指派（FailoverDownNode，幂等）→ 新归属；
//  3. 重指派后仍无存活持有者 → 回退本节点本地副本（不向客户端报错）。
func (e *Executor) resolveRegionOwner(rid storage.ID) string {
	node := e.regionNode(rid)
	if e.mgr == nil || !e.mgr.IsDown(node) {
		return node
	}
	// P1：failover 路由条目陈旧（epoch 落后于本机已见快照）→ 视为无效，
	// 以本机快照为准重新决策（FailoverDownNode 幂等，重复调用安全）。
	if rg, ok := e.router.FindRegion(rid); ok && e.staleFailover(rg) {
		log.Printf("sql: stale failover entry invalidated rid=%d epoch=%d < known=%d", rid, rg.RegionEpoch, e.regionEpochOf(rid))
		_, _ = e.FailoverDownNode(node)
		node = e.regionNode(rid)
		if node == "" || e.mgr.IsDown(node) {
			return e.selfID
		}
		return node
	}
	_, _ = e.FailoverDownNode(node)
	node = e.regionNode(rid)
	if node == "" || e.mgr.IsDown(node) {
		return e.selfID
	}
	return node
}

// resolveReadOwner 读路径的 region 持有者决策（v1.21.0 NEW-6）：
// 语义与 resolveRegionOwner 相同，但在"归属节点不可达 / 重指派后无存活持有者 /
// 只能回退本节点本地副本"这一档上默认改为显式报错。
//
// 背景（v1.21.0 Phase A 真机复验 §10.4）：停掉持有 region 的节点后，读请求
// 静默回退本地副本，SELECT COUNT(*) 由 54 变 14 而 SQL 层无任何报错，调用方
// 无法区分"数据就这么多"与"部分区段读不到"，属于静默错误结果。
//
// allow_partial_read=on 时退回旧行为：回退本地副本并打 WARN，返回可能不完整的
// 结果（供存量部署过渡，默认关闭）。
func (e *Executor) resolveReadOwner(rid storage.ID) (string, error) {
	return e.resolveOwnerForRead(rid, e.AllowPartialRead())
}

// resolveOwnerForRead 读路径持有者决策的实体实现：allowPartial 为 false 时
// 不做"本地副本尽力服务"回退（写路径的唯一性判定必须走此模式，见 v2.0.8 Q1）。
func (e *Executor) resolveOwnerForRead(rid storage.ID, allowPartial bool) (string, error) {
	origin := e.regionNode(rid)
	// 与 resolveRegionOwner 走同一条决策链（含陈旧 failover 条目失效、幂等重指派）。
	resolved := e.resolveRegionOwner(rid)
	// v2.6.0 R7-3：远端 owner 可达性前置快判。owner 在心跳判定 DOWN 之前就已经
	// 不可达的窗口里，原实现会把请求直接发出去、逐键等协议层 dial 超时（3s），
	// 一条写语句（唯一性检查 + 索引键 + 主键）可累积到 20s 以上才报错
	// （20261213 18:44 真机 20889ms）。这里用 300ms 短探活 + 2s 节点级缓存提前
	// 判定：写路径立即给出明确错误，读路径（allow_partial_read=on）落到本地副本
	// 分支；重指派交给后台 kickAsyncFailover，不阻塞当前语句。
	if resolved != e.selfID {
		if e.ownerReachableQuick(resolved) {
			return resolved, nil
		}
		if !allowPartial {
			return "", &SQLError{Msg: fmt.Sprintf("region owner unreachable: region %d (owner %s: tcp probe timeout %s) - owner node does not answer, failover is being triggered in background; retry after route convergence, or set allow_partial_read=on to serve the local replica (possibly incomplete result)",
				rid, resolved, ownerProbeTimeout)}
		}
		resolved = e.selfID
	}
	if e.mgr == nil || origin == "" { // 单机/未指派：不存在跨区缺失
		return resolved, nil
	}
	// v2.5.0 W18-2：归属已落到本机，但本机是 failover 降级接管（SourceOwner 非空、
	// 数据源为"存活副本中行数最多者"的快照）时，本地副本完整性不可证明。此前该档
	// 被 origin == e.selfID 直接豁免，导致 failover 落盘之后的每次读都静默返回部分行。
	if perr := e.partialReadGuard(rid, allowPartial, "owner-resolve"); perr != nil {
		return "", perr
	}
	if origin == e.selfID { // 本节点本就是归属（自持有）
		return resolved, nil
	}
	if allowPartial {
		log.Printf("sql: WARN partial read rid=%d owner=%s unreachable (%s): serving local replica only, result may be incomplete (allow_partial_read=on)",
			rid, origin, e.nodeDownReason(origin))
		return resolved, nil
	}
	return "", &SQLError{Msg: fmt.Sprintf("remote region unavailable: region %d (%s: %s) - data held by an unreachable node; set allow_partial_read=on to fall back to the local replica (possibly incomplete result)",
		rid, origin, e.nodeDownReason(origin))}
}

// nodeDownReason 生成"对端不可达"的可读原因：优先给出存活探测结果
// （dial tcp <addr>: connect: connection refused / i/o timeout），
// 探测不通但连接建立成功时回落为 node down，便于运维直接定位节点与端口。
func (e *Executor) nodeDownReason(nodeID string) string {
	addr := ""
	if e.mgr != nil {
		a, err := e.mgr.NodeAddr(nodeID)
		if err != nil {
			return "state down, address unknown: " + err.Error()
		}
		addr = a
	}
	if addr == "" {
		return "state down"
	}
	conn, err := net.DialTimeout("tcp", addr, regionProbeTimeout)
	if err != nil {
		return err.Error()
	}
	_ = conn.Close()
	return "state down at " + addr
}

// HandleNodeUp 节点恢复 UP 后的集群轨装配入口（P3 HA，由 Manager.SetOnUp 回调）：
//  1. join 同步路由：把本机权威 region 路由表同步给恢复节点（region 级对齐兜底，
//     避免恢复节点凭旧路由表服务导致路由分裂；PushAllRegionsToNode 内部已做
//     数据面 READY 前置，见 db.StartCluster 装配）。
//  2. failover 接管回迁：若本机持有该节点原主 region 的接管条目（SourceOwner ==
//     nodeID，即此前 failover 重指派记录），自动回迁数据与路由（TryRejoinAsFollower
//     幂等：路由 epoch 陈旧即跳过，原主数据完整性以新 epoch 为准）。
//  3. 复位 failover 完成记录（v2.0.9 R2 F2-a）：回迁成功后清除 failoverDone[nodeID]
//     并打点 `failover done reset`，恢复该节点二次/三次宕机的重指派能力。
//
// 单机模式与节点未注册时无操作（零回归）；回迁失败不阻断路由同步。
// D4.4 修复（A 簇）：对端重启回 UP 的首次通知可能早于其监听就绪（注册表广播
// 先于 ListenAndServe 完成），此时推送与回迁会因连接被拒而失败；由于 DOWN->UP
// 只会触发一次，失败即永久丢失，重启节点将长期保留孤立读视图。因此按短间隔
// 有限重试，直到路由推送成功且回迁无失败（推送与回迁均幂等）。
func (e *Executor) HandleNodeUp(nodeID string) (int, error) {
	if e.mgr == nil || nodeID == "" || nodeID == e.selfID {
		return 0, nil
	}
	// v2.6.0 R7-4：节点回 UP 时清掉它残留的探活缓存与 kick 限频。
	// 否则 R7-3 的 2s 陈旧「不可达」结论会把这个刚恢复的 owner 继续判成
	// 不可达并快速拒读/拒写（真机 D4.4 重启刷新权威路由即为此场景）。
	e.forgetReachState(nodeID)
	// v2.6.0 R7-5：节点回 UP 时同时清掉该节点在 notheld 退避表里的全部条目。
	// 隔离期它被判"未持有 region"可能只是链路不通导致的校验失败；恢复后必须
	// 立刻允许重新尝试该候选，不能沿用旧退避把刚恢复的副本压 8s。
	e.notholdClearTarget(nodeID)
	// v2.1.0 D1（库目录跨节点同步）：节点回 UP 先做元数据追赶，再走路由同步/回迁。
	//  1. 重放积压的表目录/库目录 DDL（离线期 broadcastDatabaseDDL 已把请求落盘到
	//     m:ddl:pending，此处按序重放，节点在线即收敛）；
	//  2. 以本机库目录为准，把该节点缺失的库逐库补齐（覆盖"节点加入晚于建库"以及
	//     pending 丢失的极端场景）。
	// 两步均幂等、尽力而为：失败仍登记 pending，不阻断路由同步与 failover 回迁，
	// 也不改变返回值语义。
	if n, err := e.ReplayPendingDDL(); err != nil {
		log.Printf("sql: node up %s replay pending ddl failed (left %d): %v", nodeID, n, err)
	}
	if err := e.SyncDatabaseCatalogToNode(nodeID); err != nil {
		log.Printf("sql: node up %s database catalog sync failed: %v", nodeID, err)
	}
	var lastErr error
	for attempt := 0; attempt < nodeUpSyncAttempts; attempt++ {
		if attempt > 0 {
			time.Sleep(nodeUpSyncInterval)
		}
		// 先同步权威路由（本机视图为最新，恢复节点以对齐为准）。
		if err := e.syncRegionsToNode(nodeID); err != nil {
			lastErr = err
			log.Printf("sql: node up %s route sync failed (attempt %d/%d): %v",
				nodeID, attempt+1, nodeUpSyncAttempts, err)
			continue
		}
		log.Printf("sql: node up %s route synced", nodeID)
		// 再执行 failover 接管回迁（依赖路由表已学习到接管来源）。
		migrated, rejoinErr := e.rejoinOwnedRegions(nodeID)
		if rejoinErr != nil {
			lastErr = rejoinErr
			continue
		}
		// v2.0.9 R2 F2-a（落地 D2）：回迁成功即复位该节点的 failover 完成记录。
		// failoverDone 存的是"down 节点 + 完成时的 clusterEpoch"，节点已回 UP 并
		// 接回数据后再保留该条目，会让同一节点的二次/三次宕机被永久短路（P5 R2
		// 复验二三轮 granted=0 即此缺陷）。复位放在回迁成功之后：回迁失败仍保留
		// 记录，由上面的重试分支继续；同代次幂等键与 b1RetryAllowed 冷却仍在，
		// 复位不会引出高频重试。
		e.resetFailoverDone(nodeID)
		// v2.0.9 R2 F3（P10）：复活节点必须被权威归属"全量覆盖"一次。
		// 上面的 syncRegionsToNode 是副本语义（claim=false，只推本机持有/归属
		// 本节点的 region），不会覆盖对端在不可达期间残留的陈旧 owner；此处补
		// 一次全量权威视图单播，使对端视图与本机权威视图逐条一致。推送失败
		// 登记待补推（下次 UP 或下次落定广播时重试），不阻断回迁结果返回。
		if err := e.syncAuthoritativeRouteViewTo(nodeID); err != nil {
			log.Printf("sql: node up %s authoritative route view push failed: %v", nodeID, err)
			e.recordRouteViewPending(nodeID)
		} else {
			e.clearRouteViewPending(nodeID)
		}
		// B1（D4.5 §6 第 1 项）：节点回 UP 且回迁完成后补齐副本——该节点磁盘
		// 可能被清空/重建，此时按现存副本重新冗余，避免 region 长期单副本裸奔。
		e.b1EnsureAsync()
		// v2.0.9 B2（P2a）：回迁把 region 成批搬回原主，本机 region 数骤降、原主
		// 骤增；此处异步触发一次均衡让布局自愈，不再依赖人工 BALANCE
		// （自动均衡关闭时 triggerAutoBalance 直接返回，行为与 v2.0.8 一致）。
		if migrated > 0 {
			e.triggerAutoBalance("node-up:" + nodeID)
		}
		return migrated, nil
	}
	return 0, lastErr
}

// rejoinOwnedRegions 回迁本机此前从 nodeID 接管（SourceOwner == nodeID）的 region。
// 返回成功回迁数；任一 region 回迁失败即返回错误，交由 HandleNodeUp 重试。
// takeoverReconcileInterval 接管标记对账的冷却窗口：同一原主节点在该窗口内
// 最多被补触发一次 HandleNodeUp（回迁本身幂等，窗口只为避免重复扫描/推送）。
const takeoverReconcileInterval = 30 * time.Second

// pendingTakeoverOwners 返回本轮需要补触发回迁的 SourceOwner 列表。
//
// 语义：region 上挂着 SourceOwner == 原主（非本机）的接管标记，说明本机是该
// region 的接管副本；若原主此刻已回到集群（未被标记 DOWN），该标记属于"陈旧
// 欠账"，需要补一次 HandleNodeUp 走回迁 + 权威视图覆盖把它清掉。原主仍 DOWN
// 时保持标记（此时本地副本确实是降级镜像，读路径照旧拦截）。
//
// 返回前即记账冷却时间戳，调用方无需再判断频率；同一原主在窗口内只返回一次。
func (e *Executor) pendingTakeoverOwners(now time.Time) []string {
	if e.mgr == nil || e.selfID == "" || e.router == nil {
		return nil
	}
	candidates := make(map[string]struct{})
	for _, rg := range e.router.AllRegions() {
		so := rg.SourceOwner
		if so == "" || so == e.selfID {
			continue
		}
		// routeViewHealSource 只是路由自愈写入的"来源标记"哨兵，不是节点 ID；
		// 未注册的 ID 同理无法触发节点 UP 处理，两者都必须跳过（真机
		// 20261213 部署 R6 首轮即命中 route-view-heal 伪原主并报
		// "node not registered"）。
		if so == routeViewHealSource {
			continue
		}
		if _, ok := e.mgr.GetNode(so); !ok {
			continue
		}
		if e.mgr.IsDown(so) {
			continue
		}
		candidates[so] = struct{}{}
	}
	if len(candidates) == 0 {
		return nil
	}
	e.takeoverMu.Lock()
	defer e.takeoverMu.Unlock()
	out := make([]string, 0, len(candidates))
	for so := range candidates {
		if last, ok := e.takeoverAt[so]; ok && now.Sub(last) < takeoverReconcileInterval {
			continue
		}
		if e.takeoverAt == nil {
			e.takeoverAt = make(map[string]time.Time, len(candidates))
		}
		e.takeoverAt[so] = now
		out = append(out, so)
	}
	sort.Strings(out)
	return out
}

// reconcileTakeoverOwners 对账陈旧接管标记（R6）：原主已 UP 但标记还在时，
// 补触发一次该节点的 UP 处理，让 rejoinOwnedRegions 把 region 回迁并清理标记，
// 从而恢复本地读。异步执行（HandleNodeUp 内部含睡眠重试），同一时刻只允许
// 一个对账在跑，重复触发直接返回。
func (e *Executor) reconcileTakeoverOwners() {
	if e.mgr == nil || e.selfID == "" {
		return
	}
	e.takeoverMu.Lock()
	if e.takeoverBusy {
		e.takeoverMu.Unlock()
		return
	}
	e.takeoverBusy = true
	e.takeoverMu.Unlock()
	defer func() {
		e.takeoverMu.Lock()
		e.takeoverBusy = false
		e.takeoverMu.Unlock()
	}()
	for _, so := range e.pendingTakeoverOwners(time.Now()) {
		log.Printf("sql: takeover reconcile: source owner %s is UP but stale takeover marker remains, retrigger node up rejoin", so)
		n, err := e.HandleNodeUp(so)
		if err != nil {
			log.Printf("sql: takeover reconcile: node up %s rejoin failed (left %d region(s) pending): %v", so, n, err)
			continue
		}
		log.Printf("sql: takeover reconcile: node up %s rejoined %d region(s)", so, n)
	}
}

func (e *Executor) rejoinOwnedRegions(nodeID string) (int, error) {
	migrated := 0
	var firstErr error
	for _, rg := range e.router.AllRegions() {
		if rg.SourceOwner != nodeID {
			continue
		}
		if err := e.tryRejoinAsFollower(rg, nodeID); err != nil {
			log.Printf("sql: node up %s rejoin region %d failed: %v", nodeID, rg.RegionID, err)
			// NEW-1 修复（重启双主分叉）：回迁被目标以归属纪元陈旧拒绝时，本机
			// 不得继续按旧视图自持该 region 归属——立即向权威源拉取路由视图收敛
			// （同类 stale-epoch rejoin 不保留归属旧视图）；本机残留数据随后续
			// 权威推送/回迁归并对齐，此处不删除任何数据（不静默丢弃）。
			e.scheduleRouteResync()
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		migrated++
	}
	return migrated, firstErr
}

const (
	// nodeUpSyncAttempts 节点回 UP 后路由推送 + 回迁的最大尝试次数（覆盖对端
	// 监听就绪窗口；全失败视为对端仍不可用，交由后续心跳/重启对齐兜底）。
	nodeUpSyncAttempts = 6
	// nodeUpSyncInterval 相邻两次尝试的间隔。
	nodeUpSyncInterval = 500 * time.Millisecond
)

// syncRegionsToNode 将本机权威 region 路由表同步到目标节点（join 同步路由）。
// 复用复制轨 pushRegionsToNode 的副本语义分支（claim=false，D4.4 修复）：
// 只推送本节点持有/归属本节点的 region，并按本节点声明权威归属，接收端保持
// 该归属（local=false），不再把第三方 region 误判为目标本地（旧 claim 语义
// 会把全部 region 判给目标节点，重启节点据此形成孤立读视图并静默本地写）。
// 含数据/路由装载与 epoch 校验；推送全部成功即声明目标节点数据面就绪并广播
// （全网读路径 READY 前置放行跨节点聚合读）；目标不可达/推送失败返回错误，
// 由 HandleNodeUp 记录，下一次 UP 回调重试（尽力而为）。
func (e *Executor) syncRegionsToNode(nodeID string) error {
	if e.mgr == nil || e.selfID == nodeID {
		return nil
	}
	if err := e.pushRegionsToNode(nodeID, false); err != nil {
		return err
	}
	return e.mgr.SetDataReady(nodeID, true)
}

// tryRejoinAsFollower 复制轨装配版（P3 region 级对齐兜底）：
// 将 SourceOwner == 原主的 region 从接管节点回迁数据/路由到原主（follower 语义），
// 成功返回 nil；已回迁/epoch 陈旧/键空间无数据时返回 nil（幂等）。
func (e *Executor) tryRejoinAsFollower(rg sharding.RegionInfo, rejoinID string) error {
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	rows, err := e.scanRegionRows(e.selfID, start, end)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		// 接管节点已无该 region 真实数据（回迁无意义），仅归还路由归属。
		log.Printf("sql: rejoin region %d to %s: no local data, route only", rg.RegionID, rejoinID)
		return e.routeOnlyRejoin(rg, rejoinID)
	}
	// 复制轨 P1 对齐：目标持有校验 + 数据/路由推送（携带新 epoch），
	// 失败（目标未就绪/陈旧 epoch 拒绝）返回错误由调用方跳过。
	if err := e.PushRegionEpochTo(rejoinID, rg, rows, e.selfID); err != nil {
		return err
	}
	return nil
}

// routeOnlyRejoin 无数据场景的纯路由归还：仅将 region 归属改回原主并广播，
// 不推送数据（避免把空数据覆盖原主可能存在的本地副本）。
func (e *Executor) routeOnlyRejoin(rg sharding.RegionInfo, rejoinID string) error {
	if e.mgr == nil {
		return nil
	}
	updated := rg
	updated.Node = rejoinID
	updated.Local = false
	updated.SourceOwner = ""
	// 不 bump epoch：无数据变更，仅归属归还；接收端按 epoch 幂等接受。
	if err := e.router.SetRegionNodeEpochSource(rg.RegionID, rejoinID, rg.RegionEpoch, ""); err != nil {
		return err
	}
	if err := e.persistRegions(); err != nil {
		return err
	}
	return e.broadcastRegionView([]sharding.RegionInfo{updated}, nil)
}

// PushRegionEpochTo 将 region 数据与路由按新 epoch 推送到目标节点（回迁专用）。
// 复用 cluster.Manager.PushRegionEpoch（复制轨 TryRejoinAsFollower 同款通道）：
// 携带 clusterEpoch + regionEpoch，接收端 checkRegionPushEpoch 校验通过才装载。
// 目标节点未就绪/不可达时返回错误，由调用方决定跳过。
func (e *Executor) PushRegionEpochTo(target string, rg sharding.RegionInfo, rows []storage.KVPair, srcID string) error {
	if e.mgr == nil || e.epochSrc == nil {
		// mgr 为空：单机/测试桩无可推送通道；epochSrc 为空：无纪元源，无法生成
		// 合法 regionEpoch/clusterEpoch，推过去也会被接收端 checkRegionPushEpoch 拒绝。
		// 两者都按"目标维度不可用"跳过，与 R5 persistRegions 的 tm==nil 保护同款口径。
		return nil
	}
	regionEpoch := e.nextRegionEpoch(rg.RegionID, e.epochSrc.AcquireEpoch())
	regions := e.router.AllRegions()
	for i := range regions {
		if regions[i].RegionID == rg.RegionID {
			regions[i].Node = target
			regions[i].Local = false
			regions[i].RegionEpoch = regionEpoch
			regions[i].SourceOwner = ""
		}
	}
	clusterEpoch := e.epochSrc.AcquireEpoch()
	srcRows := make([]cluster.QueryRow, 0, len(rows))
	for _, kv := range rows {
		srcRows = append(srcRows, cluster.QueryRow{Key: kv.Key, Value: kv.Value})
	}
	if err := e.mgr.PushRegionEpoch(target, rg, srcRows, regions, srcID, clusterEpoch); err != nil {
		return err
	}
	if err := e.router.SetRegionNodeEpochSource(rg.RegionID, target, regionEpoch, ""); err != nil {
		return err
	}
	if err := e.persistRegions(); err != nil {
		return err
	}
	updated := rg
	updated.Node = target
	updated.Local = false
	updated.RegionEpoch = regionEpoch
	updated.SourceOwner = ""
	return e.broadcastRegionViewEpoch([]sharding.RegionInfo{updated}, nil, clusterEpoch)
}

// recordRegionEpochOwnerFor 旧路径（无 epoch）fallback：将 failover 接管来源
// （原主）记录到本机路由，供原主恢复 UP 后回迁决策；epoch 未启用时落盘
// SourceOwner 字段本身即可（路由视图随 m:regions 持久化）。
func (e *Executor) recordRegionEpochOwnerFor(rid storage.ID, owner, source string) error {
	if rg, ok := e.router.FindRegion(rid); ok {
		rg.SourceOwner = source
		_ = e.router.SetRegionNodeEpochSource(rid, owner, rg.RegionEpoch, source)
	}
	return e.persistRegions()
}
