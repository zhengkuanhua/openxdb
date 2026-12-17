package sql

// v2.0.9 R2 F3+（自愈）：归属视图多端收敛 + 未收敛强制动作。
//
// 背景（D4.5 §11.11 P5 复验现场）：三机 43 region 的终态是 node-a/node-c 为
// {15,14,14}，node-b 的 SHOW REGION ROUTES 长期停在 {16,14,13}；node-b 日志每 tick
// 输出 `converged=false spread=3 ... reason=converged migrated=0
// action=skip-no-spread`，既不自愈也不求助，视图差异与偏斜永久残留。
//
// 根因是两条能力缺口：
//  1. 收敛判定口径错：balanceRun 只比"本机 vs 最轻对端"（localCount <=
//     minRegions+1）就判定本轮无事可做，并把 reason 硬编码成 converged——而
//     converged 字段本身是按**全局活节点极差**算的，于是同一行出现
//     converged=false + reason=converged 的自相矛盾，且该分支不做任何动作；
//  2. 自愈通道缺失：均衡是"推式"的（只推本机超额 region），当本机不是最重节点
//     时没有任何机制去纠正他端陈旧视图，也没有机制请最重节点立即重分配。
//
// 本文件补齐第 2 条：多端视图按"纪元优先 + 多数票"选出权威 owner 回写本机，
// 再用既有权威视图全量广播（ha.go broadcastAuthoritativeRouteView）把结论推给
// 全对端，最后显式请求最重节点立即跑一轮均衡（cluster BALANCE_REQUEST）。
// 只改路由归属，不动 region 数据与副本，可反复执行（幂等）。

import (
	"log"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

const (
	// routeViewHealInterval 视图自愈的最小间隔。自动均衡 tick 默认 3s，若每 tick
	// 都做跨节点拉取会放大链路开销；这里按 10s 节流，保证"视图不一致最迟 10s 内
	// 被发现并纠正"，同时不影响收敛场景的正常 tick 节奏。
	routeViewHealInterval = 10 * time.Second
	// routeViewHealSource 归属改写来源标记（写入 owner 变更来源，便于审计）。
	routeViewHealSource = "route-view-heal"
)

// routeViewOwnerChange 视图收敛得出的单条归属改写。
type routeViewOwnerChange struct {
	RegionID storage.ID
	From     string
	To       string
	Epoch    uint64
}

// routeViewOwner 单个 owner 在某 region 上的得票与最高纪元。
type routeViewOwner struct {
	node  string
	votes int
	epoch uint64
}

// pickAuthoritativeOwner 在多个候选 owner 中选权威值：
//  1. 纪元（RegionEpoch）高者胜——纪元是 owner 变更的权威序号，高纪元一定比低
//     纪元新（与 applyRouteSync 的 checkPushEpoch 判据同源，不会互相打架）；
//  2. 同纪元取票数多者（多数票）——现场 node-a/node-c 都认为 owner 是 X、只有
//     node-b 认为是 Y 时，X 胜出；
//  3. 仍并列（两端 1:1）时取 NodeID 字典序最小者，保证各端各自裁决也得到同一
//     结论，不会来回改。
func pickAuthoritativeOwner(tally map[string]*routeViewOwner) *routeViewOwner {
	var best *routeViewOwner
	for _, v := range tally {
		if v == nil || v.node == "" {
			continue
		}
		switch {
		case best == nil:
			best = v
		case v.epoch != best.epoch:
			if v.epoch > best.epoch {
				best = v
			}
		case v.votes != best.votes:
			if v.votes > best.votes {
				best = v
			}
		case v.node < best.node:
			best = v
		}
	}
	return best
}

// reconcileRouteViewOwners 计算"本机视图应如何按权威值改写"。
//
// self=本机视图（Node 已补记为具体节点 id），peers=各存活对端的视图。
// 返回需要改写的条目（只含 owner 与本机不同的 region）；纯内存计算，无副作用、
// 无网络、无落盘，便于单元测试直接覆盖"多数票覆盖""高纪元不被降级"等场景。
func reconcileRouteViewOwners(self map[storage.ID]sharding.RegionInfo, peers []map[storage.ID]sharding.RegionInfo) []routeViewOwnerChange {
	if len(self) == 0 || len(peers) == 0 {
		return nil
	}
	views := make([]map[storage.ID]sharding.RegionInfo, 0, len(peers)+1)
	views = append(views, self)
	views = append(views, peers...)

	ids := make([]storage.ID, 0, len(self))
	for rid := range self {
		ids = append(ids, rid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	var out []routeViewOwnerChange
	for _, rid := range ids {
		cur := self[rid]
		curOwner := cur.Node
		if curOwner == "" {
			// 本机无归属（未分配/隐式条目）不参与改写：缺省归属不能被"有主"覆盖，
			// 否则会把未分配 region 凭空指派给某节点。
			continue
		}
		tally := make(map[string]*routeViewOwner, len(views))
		for _, v := range views {
			rg, ok := v[rid]
			if !ok || rg.Node == "" {
				continue
			}
			tv := tally[rg.Node]
			if tv == nil {
				tv = &routeViewOwner{node: rg.Node}
				tally[rg.Node] = tv
			}
			tv.votes++
			if rg.RegionEpoch > tv.epoch {
				tv.epoch = rg.RegionEpoch
			}
		}
		if len(tally) < 2 {
			// 各端一致（或只有一端有该 region）：无需改写。
			continue
		}
		best := pickAuthoritativeOwner(tally)
		if best == nil || best.node == curOwner {
			continue
		}
		if selfVote := tally[curOwner]; selfVote != nil && selfVote.epoch > best.epoch {
			// 本地纪元更新：说明本机持有更晚的 owner 变更，不降级（避免被陈旧端
			// 反向覆盖，这正是"陈旧端把新主改回去"的防线）。
			continue
		}
		epoch := best.epoch + 1
		if epoch == 0 {
			epoch = 1
		}
		out = append(out, routeViewOwnerChange{RegionID: rid, From: curOwner, To: best.node, Epoch: epoch})
	}
	return out
}

// adoptUnassignedOwnerChanges 计算"本机未指派、但对端权威一致指向本机"的归位改写。
//
// 现场形态（D4.5 §11.11 三机复验：772/773/774/791）：本机条目 Node=="" 时，
// SHOW REGION ROUTES 的 node 列一律按"未指派 → 本机"渲染（regionNode），对端推送来的
// 视图也把空 owner 补记成发送方自己，于是三端展示完全一致、逐条差异为 0；但落盘视图
// 里本机 Node 仍是空串。reconcileRouteViewOwners 出于"缺省归属不能被凭空指派"的防线
// 会永久跳过这类条目（本机在 tally 里投的就是自己，len(tally)<2 → 不改写），
// 于是 healed 恒为 0 → persistRegions 从不执行 → 空归属永远不归位：重启、继续跑均衡
// 都不会自愈，只能人工 ASSIGN。
//
// 这里只归位"权威值就是本机"这一种情形：
//   - 本机原本就把该 region 当本地（regionLocal：Node=="" 视同本机），改写后读写
//     行为完全不变，只是把"缺省事实"显式落盘，消除展示层靠缺省撑起来的归属；
//   - 对端明确指向其他节点时不动（缺省归属不能被远端单方认领，仍需人工/均衡决策）；
//   - 对端之间互相分歧时不动（不做"分歧中自判胜"）。
//
// 补充约束：只有本机 Local=true（确实持有该 region 键空间）的条目才归位——否则把
// owner 补成本机会让 regionLocal 立刻把读写打到本机空数据面。
//
// pending 为改写前本机 Node=="" 的条目（保留原始空归属与 Local 标记），
// peers 为各存活对端视图（Node 已补记为对端自身）。纯内存计算，无副作用。
func adoptUnassignedOwnerChanges(pending map[storage.ID]sharding.RegionInfo, peers []map[storage.ID]sharding.RegionInfo, selfID string) []routeViewOwnerChange {
	if len(pending) == 0 || len(peers) == 0 || selfID == "" {
		return nil
	}
	ids := make([]storage.ID, 0, len(pending))
	for rid := range pending {
		ids = append(ids, rid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	var out []routeViewOwnerChange
	for _, rid := range ids {
		if _, ok := pending[rid]; !ok {
			continue
		}
		// 权威票只来自对端：本机这条是"未指派"，投自己等于把缺省当证据。
		tally := make(map[string]*routeViewOwner, len(peers))
		for _, v := range peers {
			rg, ok := v[rid]
			if !ok || rg.Node == "" {
				continue
			}
			tv := tally[rg.Node]
			if tv == nil {
				tv = &routeViewOwner{node: rg.Node}
				tally[rg.Node] = tv
			}
			tv.votes++
			if rg.RegionEpoch > tv.epoch {
				tv.epoch = rg.RegionEpoch
			}
		}
		if !pending[rid].Local {
			// 本机不持有该 region（Local=false：只是从对端学来的视图条目）时绝不归位：
			// owner 一旦补成本机，regionLocal 立刻为真，读写会打到本机空数据面，
			// 而数据实际在别处——路由"看起来一致"却丢数据，属最坏结果。
			continue
		}
		if len(tally) != 1 {
			// 对端之间存在分歧时不归位：缺省归属只能被"全体对端一致指向本机"补记，
			// 否则等于让本机在一票分歧里给自己判胜（远端单方认领同理拒绝）。
			continue
		}
		best := pickAuthoritativeOwner(tally)
		if best == nil || best.node != selfID {
			continue
		}
		epoch := best.epoch + 1
		if epoch == 0 {
			epoch = 1
		}
		out = append(out, routeViewOwnerChange{RegionID: rid, From: "", To: selfID, Epoch: epoch})
	}
	return out
}

// heaviestNodeID 返回计数最多的节点 id（并列取字典序最小，保证各端结论一致）。
func heaviestNodeID(counts map[string]int) string {
	best := ""
	bestN := -1
	for id, n := range counts {
		switch {
		case bestN < 0 || n > bestN:
			best, bestN = id, n
		case n == bestN && id < best:
			best = id
		}
	}
	return best
}

// livePeerIDs 列出存活远端节点 id（与 balanceRun 的候选口径一致：跳过自身与 DOWN）。
func (e *Executor) livePeerIDs() []string {
	if e.mgr == nil {
		return nil
	}
	var out []string
	for _, n := range e.mgr.ListNodes() {
		if n.ID == e.selfID || e.mgr.IsDown(n.ID) {
			continue
		}
		out = append(out, n.ID)
	}
	return out
}

// healRouteViewsFromPeers 拉取各存活对端视图，按权威值改写本机归属。
// 返回本次改写的 region 条数；0 表示各端一致或无可比对的存活对端。
// 只改路由（不做数据搬迁），改写后落盘 persistRegions，供重启后台恢复一致。
func (e *Executor) healRouteViewsFromPeers(reason string) int {
	if e.mgr == nil || e.router == nil || e.selfID == "" {
		return 0
	}
	// v2.6.0 R5：先清理"接管来源指向本机自身"的残留标记（不依赖存活对端）。
	// 少数派期间本机可能把 region 记为 SourceOwner == selfID；此类标记既不会由
	// HandleNodeUp(selfID) 清理（该入口对 selfID 直接返回），也不会被对端回迁覆盖，
	// 使本机对该 region 永久返回 PARTIAL_READ（真机 20261213 E 组：alive_nodes=3、
	// down=- 仍不可读）。本机即原始持有者，标记无语义，直接清除。
	cleared := e.clearSelfSourceOwner()
	peers := e.livePeerIDs()
	if len(peers) == 0 {
		return cleared
	}
	self := make(map[storage.ID]sharding.RegionInfo)
	// 改写前 Node=="" 的条目单独留档：自愈要把"对端一致指向本机"的空归属补记落盘
	// （见 adoptUnassignedOwnerChanges），补记后本机视图才和展示层真正同源。
	unassigned := make(map[storage.ID]sharding.RegionInfo)
	for _, rg := range e.router.AllRegions() {
		if rg.Node == "" {
			unassigned[rg.RegionID] = rg
			rg.Node = e.selfID
			rg.Local = true
		}
		self[rg.RegionID] = rg
	}
	if len(self) == 0 {
		return cleared
	}
	var peerViews []map[storage.ID]sharding.RegionInfo
	for _, id := range peers {
		routes, err := e.mgr.FetchRouteView(id)
		if err != nil {
			// 对端不可达/未装配 router：跳过该节点，绝不伪造其归属。
			log.Printf("sql: route view heal(%s): fetch view from %s failed: %v", reason, id, err)
			continue
		}
		m := make(map[storage.ID]sharding.RegionInfo, len(routes))
		for _, rg := range routes {
			if rg.Node == "" {
				rg.Node = id
			}
			m[rg.RegionID] = rg
		}
		peerViews = append(peerViews, m)
	}
	if len(peerViews) == 0 {
		return cleared
	}
	changes := reconcileRouteViewOwners(self, peerViews)
	// 缺省归属的条目不得走 reconcile 的多数票改写：self 已把 Node=="" 预填成 selfID，
	// reconcile 里"本机无归属不参与改写"的防线会因此失效，导致对端两票就能把本机
	// 缺省 region 判给远端——而本机此时仍按 regionLocal 当本地在读写（数据面风险）。
	// 这类条目只允许 adopt（对端一致指向本机）补记，其余保留缺省等人工/均衡决策。
	if len(unassigned) > 0 {
		kept := changes[:0]
		for _, ch := range changes {
			if _, isUnassigned := unassigned[ch.RegionID]; isUnassigned {
				continue
			}
			kept = append(kept, ch)
		}
		changes = kept
	}
	// 缺省归属归位：对端已一致认定"该 region 属本机"时，把本机空 owner 补记落盘，
	// 否则展示层显示 node-b、落盘视图却是空串，CONSISTENCY 只能报差异（现场 8 行
	// owner_mismatch 的直接成因）。
	changes = append(changes, adoptUnassignedOwnerChanges(unassigned, peerViews, e.selfID)...)
	// v2.6.0 A-2（20261217 baseline F3/F5）：自愈改写必须过全局归属纪元授权闸门。
	// 现场缺陷是"恢复节点用低于已知全局 epoch 的自我声明抢回 owner、且改写 epoch
	// 取自对端条目本地自增值"，低纪元一旦落盘，多数票按"纪元高者胜"会把 owner
	// 判给降级视图，写成功的数据留在原主成为孤儿（RPO≠0）。
	healClusterEpoch := e.routeViewHealClusterEpoch()
	authorized := make([]routeViewOwnerChange, 0, len(changes))
	for _, ch := range changes {
		ok, epoch := e.authorizeRouteViewHeal(ch)
		if !ok {
			continue
		}
		ch.Epoch = epoch
		authorized = append(authorized, ch)
	}
	changes = authorized
	// v2.6.0 A-2（baseline F4）：孤儿副本保护。某节点若在该 region 上登记了"推送
	// 未覆盖的本地行"，说明那批已写入的数据就在它那边；把归属改判给"缺行方"会让
	// 这批行彻底不可见（现场 203 的两个成功写就是这样丢的）。改判要么留给孤儿持有
	// 者自己，要么等对账消化（孤儿登记清空）后再按常规流程走。
	if len(changes) > 0 {
		changes = e.filterOrphanUnsafeOwnerChanges(reason, changes, peers)
	}
	healed := 0
	for _, ch := range changes {
		if err := e.router.SetRegionNodeEpochSource(ch.RegionID, ch.To, ch.Epoch, routeViewHealSource); err != nil {
			log.Printf("sql: route view heal(%s): rid=%d rewrite %q -> %q failed: %v",
				reason, ch.RegionID, ch.From, ch.To, err)
			continue
		}
		healed++
		// v2.6.0 A-2：改写结果同步进全局归属快照，后续自愈/接管按同一水位比较，
		// 避免"路由条目 epoch 改了、快照还停在旧值"导致低纪元声明再度胜出。
		if healClusterEpoch != 0 {
			e.recordRegionEpochOwner(ch.RegionID, healClusterEpoch, ch.Epoch, ch.To)
		}
		from := ch.From
		if from == "" {
			from = "unassigned"
		}
		log.Printf("sql: route view heal(%s): rid=%d owner %q -> %q (authoritative epoch=%d)",
			reason, ch.RegionID, from, ch.To, ch.Epoch)
	}
	if healed > 0 {
		if err := e.persistRegions(); err != nil {
			log.Printf("sql: route view heal(%s): persist %d rewritten owner(s) failed: %v", reason, healed, err)
		}
	}
	return healed + cleared
}

// routeViewHealClusterEpoch 自愈改写可用的全局归属授权纪元：
// P1 启用且有取号源时取 clusterEpoch，否则 0（表示不做额外授权约束，零回归）。
func (e *Executor) routeViewHealClusterEpoch() uint64 {
	if e.epochSrc == nil || !e.p1Enabled() {
		return 0
	}
	return e.epochSrc.Epoch()
}

// authorizeRouteViewHeal 自愈改写的归属纪元授权闸门（v2.6.0 A-2，baseline F3/F5）。
//
// 现场缺陷（20261217 baseline 三机真机复跑）：隔离恢复后 node-b 以"本地归属为空 +
// 对端陈旧视图"的方式把 region 归属改回自己，改写 epoch 取的是对端条目的本地自增值
// （11704782256752033800），低于前一次接管广播的权威 epoch
// （11709912588979535900）。低纪元一旦落盘，多数票按"纪元高者胜"会把 owner 判给
// 这个降级视图，而已写成功的数据留在原主成为无人对账的孤儿副本 → RPO≠0。
//
// 规则（P1 未启用 → 原样放行，零回归）：
//  1. 水位取"路由条目 epoch / 本机归属快照 regionEpoch / 快照 clusterEpoch /
//     全局授权 clusterEpoch"四者最大；改写 epoch 由水位抬升，不再沿用对端自增值；
//  2. 目标是本机的改写（自我声明夺主）在水位不低于其声明时一律拒绝——恢复节点不得
//     用低于已知全局 epoch 的自我声明参与 owner 竞争；
//  3. 同一 term（= 接管广播使用的 clusterEpoch）内已被记录过 owner 的 region，不得
//     再判给第二个 owner——failover-takeover-remote 之后 term 内单主。
//
// 返回 (是否放行, 授权后的改写 epoch)。
func (e *Executor) authorizeRouteViewHeal(ch routeViewOwnerChange) (bool, uint64) {
	if e.epochSrc == nil || !e.p1Enabled() {
		return true, ch.Epoch
	}
	clusterEpoch := e.epochSrc.Epoch()

	e.p1Mu.Lock()
	snap, hasSnap := e.p1Epoch[ch.RegionID]
	e.p1Mu.Unlock()

	floor := e.regionEpochOf(ch.RegionID)
	if hasSnap {
		if snap.regionEpoch > floor {
			floor = snap.regionEpoch
		}
		if snap.clusterEpoch > floor {
			floor = snap.clusterEpoch
		}
	}
	if clusterEpoch > floor {
		floor = clusterEpoch
	}

	// 规则 3：同 term 内单主（failover-takeover-remote 之后的 term 冻结）。
	// 判定用"全局授权纪元未超过快照接管 term"表达：只要本机看到的授权号还没新过
	// 已记录 owner 的那次接管，就不允许自愈把归属改判给别人——改判必须由更新的
	// failover/重指派（会带新的 clusterEpoch）发起。
	if hasSnap && snap.owner != "" && snap.owner != ch.To &&
		snap.clusterEpoch != 0 && clusterEpoch <= snap.clusterEpoch {
		log.Printf("sql: route view heal: rid=%d reject second owner %q in term %d (owner=%q already decided)",
			ch.RegionID, ch.To, snap.clusterEpoch, snap.owner)
		return false, 0
	}
	// 规则 2：低纪元自我声明不得夺主。
	if ch.To == e.selfID && ch.Epoch <= floor {
		log.Printf("sql: route view heal: rid=%d reject low-epoch self claim by %q (epoch=%d <= floor=%d)",
			ch.RegionID, ch.To, ch.Epoch, floor)
		return false, 0
	}
	// 规则 1：统一由全局授权纪元抬升。
	if floor == ^uint64(0) {
		log.Printf("sql: route view heal: rid=%d reject rewrite %q -> %q (ownership epoch overflow)",
			ch.RegionID, ch.From, ch.To)
		return false, 0
	}
	return true, floor + 1
}

// clearSelfSourceOwner 清除 SourceOwner 指向本机自身的残留接管标记（v2.6.0 R5）。
//
// 语义边界：只清"本机自持、却把自己记为接管来源"的错记条目；对端 failover 接管
// 条目（SourceOwner 为对端 ID）一律不动，它们由 HandleNodeUp -> rejoinOwnedRegions
// 回迁清理。归属与 owner 纪元保持不变（epoch 传当前值，幂等，不推进纪元），
// 因此本函数只影响 PARTIAL_READ 判定，不影响路由收敛与数据搬迁。
func (e *Executor) clearSelfSourceOwner() int {
	if e.router == nil || e.selfID == "" {
		return 0
	}
	cleared := 0
	for _, rg := range e.router.AllRegions() {
		if rg.SourceOwner != e.selfID {
			continue
		}
		node := rg.Node
		if node == "" {
			node = e.selfID
		}
		if err := e.router.SetRegionNodeEpochSource(rg.RegionID, node, rg.RegionEpoch, ""); err != nil {
			log.Printf("sql: route view heal: rid=%d clear self takeover marker failed: %v", rg.RegionID, err)
			continue
		}
		cleared++
		log.Printf("sql: route view heal: rid=%d cleared self takeover marker (source_owner=%s)", rg.RegionID, e.selfID)
	}
	if cleared > 0 {
		if err := e.persistRegions(); err != nil {
			log.Printf("sql: route view heal: persist %d cleared self takeover marker(s) failed: %v", cleared, err)
		}
	}
	return cleared
}

// maybeHealRouteView 按 routeViewHealInterval 节流的视图自愈（收敛态下的兜底）。
// 调用方须持有 balanceMu（本函数只被 balanceRun 调用），故节流时间戳无需再加锁。
func (e *Executor) maybeHealRouteView(reason string) int {
	if e.mgr == nil || !e.autoBalanceEnabled() {
		return 0
	}
	now := time.Now()
	if !e.routeViewHealAt.IsZero() && now.Sub(e.routeViewHealAt) < routeViewHealInterval {
		return 0
	}
	e.routeViewHealAt = now
	healed := e.healRouteViewsFromPeers(reason)
	if healed > 0 {
		log.Printf("sql: route view heal(%s): %d region owner(s) rewritten from peer majority", reason, healed)
	}
	return healed
}

// resyncAndRequestRebalance 未收敛（全局极差 > 阈值）而本机无超额可迁时的强制动作：
//  1. 重同步：多端视图按权威值收敛本机归属，再把（已纠正的）权威全量视图广播给
//     全对端——任一端陈旧都能在这一步被纠正，不依赖对端重启或人工 BALANCE；
//  2. 重分配：显式请求最重节点立即跑一轮均衡，把"请最重侧动手"变成跨节点动作，
//     不再出现"我不动、他也不动"的僵局。
//
// 调用方须持有 balanceMu。
func (e *Executor) resyncAndRequestRebalance(heavy, reason string) {
	healed := e.healRouteViewsFromPeers(reason)
	if pushed, err := e.broadcastAuthoritativeRouteView(reason); err != nil {
		log.Printf("sql: route view resync(%s): authoritative broadcast failed: %v", reason, err)
	} else if pushed > 0 {
		log.Printf("sql: route view resync(%s): authoritative view pushed to %d node(s)", reason, pushed)
	}
	if heavy != "" && heavy != e.selfID && e.mgr != nil {
		if err := e.mgr.RequestRebalance(heavy, reason); err != nil {
			log.Printf("sql: rebalance request(%s) -> %s failed: %v", reason, heavy, err)
		}
	}
	atomic.AddInt64(&e.routeHeals, 1)
	log.Printf("sql: balance not converged but no local excess: resync done (healed=%d), rebalance requested from %q",
		healed, heavy)
}

// HandlePeerRebalanceRequest 处理对端"立即重分配"请求（cluster BALANCE_REQUEST 的
// 服务端装配点，db.StartCluster 注入）。异步执行一轮均衡，避免占用对端连接的读
// 循环；同一时刻只允许一个对端请求在跑，重复请求直接忽略（本地 tick 会兜底）。
func (e *Executor) HandlePeerRebalanceRequest(reason string) error {
	if e.mgr == nil || !e.autoBalanceEnabled() {
		return nil
	}
	if !e.peerRebalanceBusy.CompareAndSwap(false, true) {
		return nil
	}
	go func() {
		defer e.peerRebalanceBusy.Store(false)
		migrated, err := e.balanceOnce()
		if err != nil {
			log.Printf("sql: WARN balance triggered by peer request (%s) failed (migrated=%d): %v",
				reason, migrated, err)
			return
		}
		log.Printf("sql: balance triggered by peer request (%s) done: migrated=%d", reason, migrated)
	}()
	return nil
}

// orphanHold 某节点对某 region 的孤儿副本登记（推送未覆盖的本地行数）。
type orphanHold struct {
	node string
	rows int
}

// filterOrphanUnsafeOwnerChanges 过滤掉"把归属改判给缺行方"的自愈改写。
//
// v2.6.0 A-2（baseline F4）：region 推送时若接收端本地已有推送未覆盖的行，接收端
// 会登记一条 orphan_replica（见 cluster.orphan_replica.go）。这条登记的含义是
// "真实数据在它那边，我这边没有"。若此时按多数票/纪元把 owner 判给另一个没有这批
// 数据的节点，写入就算"成功"也会立刻读不到——20261217 baseline 真机复跑中
// node-c 上那两条成功写正是这样变成孤儿的（RPO≠0）。
//
// 判据保守且单向：
//   - 改判目标自己就是孤儿持有者 → 放行（把归属交回数据所在方，反而让数据可见）；
//   - 改判目标不是持有者、而别的节点持有 → 拒绝并记日志，等对账消化后再改判；
//   - 探针不可用（旧节点/对端不可达）→ 不据此拦截，避免把兼容问题变成归属死锁。
//
// 纯读探针，不修改任何节点状态；不改变 region 数据与副本。
func (e *Executor) filterOrphanUnsafeOwnerChanges(reason string, changes []routeViewOwnerChange, peers []string) []routeViewOwnerChange {
	if e.mgr == nil || len(changes) == 0 {
		return changes
	}
	holders := make(map[storage.ID][]orphanHold)
	for _, id := range peers {
		orphans, err := e.mgr.FetchOrphanReplicas(id)
		if err != nil {
			// 旧节点不识别该帧或对端不可达：跳过，不伪造"无孤儿"结论。
			continue
		}
		for _, o := range orphans {
			rid, perr := strconv.ParseUint(o.RegionID, 10, 64)
			if perr != nil || o.Rows <= 0 {
				continue
			}
			holders[storage.ID(rid)] = append(holders[storage.ID(rid)], orphanHold{node: id, rows: o.Rows})
		}
	}
	if len(holders) == 0 {
		return changes
	}
	return selectOrphanSafeOwnerChanges(reason, changes, holders)
}

// selectOrphanSafeOwnerChanges 判定逻辑本体（纯函数，便于单测覆盖三种分支）：
//  1. 该 region 无孤儿登记 → 原样放行；
//  2. 改判目标自己就是孤儿持有者 → 放行（归属交回数据所在方，数据反而可见）；
//  3. 改判目标不是持有者、而别的节点持有孤儿行 → 丢弃该改写并记日志。
func selectOrphanSafeOwnerChanges(reason string, changes []routeViewOwnerChange, holders map[storage.ID][]orphanHold) []routeViewOwnerChange {
	kept := make([]routeViewOwnerChange, 0, len(changes))
	for _, ch := range changes {
		hs := holders[ch.RegionID]
		if len(hs) == 0 {
			kept = append(kept, ch)
			continue
		}
		targetHolds := false
		for _, h := range hs {
			if h.node == ch.To {
				targetHolds = true
				break
			}
		}
		if targetHolds {
			kept = append(kept, ch)
			continue
		}
		h := hs[0]
		log.Printf("sql: route view heal(%s): rid=%d reject owner %q -> %q (orphan_replica rows=%d held by %q, pending reconcile)",
			reason, ch.RegionID, ch.From, ch.To, h.rows, h.node)
	}
	return kept
}
