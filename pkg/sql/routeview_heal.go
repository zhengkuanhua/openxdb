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
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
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
	// healRejectLogWindow 自愈拒绝日志的聚合窗口（v2.6.0 A-6）。
	healRejectLogWindow = 60 * time.Second
)

// healRejectState 自愈拒绝日志的聚合状态（v2.6.0 A-6）。
//
// 现场（20261217 15:05-15:47）：隔离恢复后 40 分钟产出 8872 条单条
// `route view heal: rid=... reject low-epoch self claim`，每轮 85 个 region 各打一行。
// 日志本身成了负担（格式化 + journal 写入），且把真正有价值的改写记录淹没，导致
// 排查时无法一眼看出"这一轮到底改了几条"。这里按 60s 窗口聚合：窗口内首条保留完整
// 细节（便于定位样本），其余只计数，窗口结束输出一行汇总。
var (
	healRejectMu    sync.Mutex
	healRejectCount int
	healRejectKinds = make(map[string]int)
	healRejectSince = time.Now()
)

// noteHealReject 记录一次被授权闸门拒绝的自愈改写（按窗口聚合输出）。
func noteHealReject(kind, detail string) {
	healRejectMu.Lock()
	defer healRejectMu.Unlock()
	healRejectCount++
	healRejectKinds[kind]++
	if healRejectCount == 1 && detail != "" {
		log.Printf("sql: route view heal: first rejected rewrite in window: %s", detail)
	}
	if time.Since(healRejectSince) < healRejectLogWindow {
		return
	}
	parts := make([]string, 0, len(healRejectKinds))
	for k, v := range healRejectKinds {
		parts = append(parts, k+"="+strconv.Itoa(v))
	}
	sort.Strings(parts)
	log.Printf("sql: route view heal: %d rewrite(s) rejected in last %s (%s)",
		healRejectCount, healRejectLogWindow, strings.Join(parts, " "))
	healRejectCount = 0
	healRejectKinds = make(map[string]int)
	healRejectSince = time.Now()
}

// routeViewOwnerChange 视图收敛得出的单条归属改写。
type routeViewOwnerChange struct {
	RegionID storage.ID
	From     string
	To       string
	Epoch    uint64
	// PeerBacked 表示该改判的权威值至少被一个存活对端的视图声明支持。
	// v2.6.0 A-3：区分"本机单方自声明"与"对端背书的统一裁决"——前者必须服从
	// 低纪元闸门（恢复节点不得用低 epoch 抢回 owner），后者是按高水位统一改判的
	// 结果，允许即使目标就是本机、或与本机 term 内旧记录不同也放行，否则三端
	// 各持己见会永久僵持（现场 20261217：20 条 region owner 60s 不收敛）。
	PeerBacked bool
	// AuthorityEpoch 权威值（未抬升）自身携带的最高 regionEpoch。闸门用它判断
	// 权威来源是不是"陈旧另一端"：低于本机快照 regionEpoch 即为陈旧，仍须按
	// term 冻结拒绝，避免 A-2 挡掉的"陈旧视图反向覆盖"被 A-3 重新放进来。
	AuthorityEpoch uint64
	// SoloClaim 表示本机是该 region 归属的**唯一主张者**、且全体存活对端一致
	// 指向另一个 owner（本机票 0 张对端票，权威票全部来自对端）。
	//
	// v2.6.0 A-4：A-3 把 20 条分歧压到 4 条后剩下的僵持形态是——本机记录
	// owner=自己且 regionEpoch 高于对端声明的 epoch，于是"本地纪元更新不降级"
	// 分支永久跳过，而对端两端一致认为 owner 是别人，也各自固守。根因是三端
	// regionEpoch 各自自增、彼此不可比，靠比较本地 epoch 永远判不出谁更新。
	// 因此引入"单方主张"这一显式判据：本机没有任何对端背书的声明不能压过对端
	// 共识，允许按统一裁决改判（epoch 由全局水位抬升，落盘后全局可比）。
	SoloClaim bool
	// DeadOwner 表示本次改判的原 owner（From）已不在存活集合内，且存活节点已构成
	// 多数派（N/2+1）。v2.6.0 A-8（真机 20261218 第二轮 baseline）现场活锁：
	// 三节点隔离 node-c 后，node-a/node-b 上部分 region 的 owner 仍是 node-c，
	// reconcile 已算出"存活侧一致指向存活副本持有者"，但授权闸门把它钉死两处——
	// ① A-4 的 SoloClaim 要求 peerCount>=2，三节点单点失联时 peerCount=1 恒不成立；
	// ② 三端 regionEpoch 各自自增、不可比，本机快照纪元更高即被判"陈旧来源"。
	// 结果归属无法改判，region 只能以 takeover 副本对外服务并全程返回 PARTIAL_READ，
	// 隔离期多数派写 0 成功（65s 内 552 次 reject low-epoch self claim）。死主接管
	// 属于集群级 failover 语义，授权来源是"存活多数派"本身，因此不受 term 冻结与
	// 不可比纪元约束；少数派（存活数 < quorum）不得置位。
	DeadOwner bool
}

// routeViewOwner 单个 owner 在某 region 上的得票与最高纪元。
type routeViewOwner struct {
	node  string
	votes int
	epoch uint64
	// peerVotes 其中来自存活对端视图的票数（不含本机）。
	peerVotes int
}

// pickAuthoritativeOwner 在多个候选 owner 中选权威值：
//  0. "全体存活对端一致"优先——当 peerCount>=2（至少两个存活对端）且某个候选拿到
//     全部对端票时，直接以它为准，不再和本机单方自增的 regionEpoch 比较：三端
//     regionEpoch 各自自增、彼此不可比，让本机 epoch 参与比较等于让不可比数字决定
//     归属（v2.6.0 A-4：现场 202 正是靠本地更高 epoch 独占权威值，从而永不改判）。
//     这里必须要求 peerCount>=2：只有 1 个存活对端时，"对端有票"在两端各自视角
//     都成立，若照此优先会让双方互相改判形成来回拉锯，1:1 仍须交给字典序裁决。
//  1. 纪元（RegionEpoch）高者胜——纪元是 owner 变更的权威序号，高纪元一定比低
//     纪元新（与 applyRouteSync 的 checkPushEpoch 判据同源，不会互相打架）；
//  2. 同纪元取票数多者（多数票）——现场 node-a/node-c 都认为 owner 是 X、只有
//     node-b 认为是 Y 时，X 胜出；
//  3. 仍并列（两端 1:1）时取 NodeID 字典序最小者，保证各端各自裁决也得到同一
//     结论，不会来回改。
func pickAuthoritativeOwner(tally map[string]*routeViewOwner, peerCount int) *routeViewOwner {
	if peerCount >= 2 {
		for _, v := range tally {
			if v != nil && v.node != "" && v.peerVotes == peerCount {
				return v
			}
		}
	}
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

// reconcileRouteViewOwners 兼容封装：调用方不提供存活对端信息时，死主接管（A-8）
// 判定不生效，行为与 A-4 版本完全一致（既有单测与不带存活信息的调用零回归）。
func reconcileRouteViewOwners(self map[storage.ID]sharding.RegionInfo, peers []map[storage.ID]sharding.RegionInfo) []routeViewOwnerChange {
	return reconcileRouteViewOwnersAlive(self, peers, nil, "")
}

// stringInSlice 判断 id 是否在字符串切片中（v2.6.0 A-8 存活集合判定用）。
func stringInSlice(list []string, id string) bool {
	for _, s := range list {
		if s == id {
			return true
		}
	}
	return false
}

// reconcileRouteViewOwnersAlive 计算"本机视图应如何按权威值改写"，并额外按
// alivePeers（成功取回视图的对端 id）判定本条改判是否属于"死主接管"（A-8）。
//
// self=本机视图（Node 已补记为具体节点 id），peers=各存活对端的视图。
// 返回需要改写的条目（只含 owner 与本机不同的 region）；纯内存计算，无副作用、
// 无网络、无落盘，便于单元测试直接覆盖"多数票覆盖""高纪元不被降级"等场景。
func reconcileRouteViewOwnersAlive(self map[storage.ID]sharding.RegionInfo, peers []map[storage.ID]sharding.RegionInfo, alivePeers []string, selfID string) []routeViewOwnerChange {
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
		for vi, v := range views {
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
			if vi > 0 {
				// views[0] 是本机视图，其余为存活对端。
				tv.peerVotes++
			}
			if rg.RegionEpoch > tv.epoch {
				tv.epoch = rg.RegionEpoch
			}
		}
		if len(tally) < 2 {
			// 各端一致（或只有一端有该 region）：无需改写。
			// v2.6.0 A-9：但"各端一致地指向一个已失联的 owner"并不等于视图一致，
			// 而是集体停在死主上——reconcile 靠票数分歧驱动，这种形态永远算不出
			// 改判，A-8 的死主接管因此拿不到候选（20261218 真机 baseline 实测：
			// 隔离 node-c 后 201/202 视图都仍是 node-c，写路径持续 PARTIAL_READ）。
			// 这里单独识别，仍由 markDeadOwnerTakeovers 复核多数派授权。
			if ch, ok := deadOwnerTakeoverChange(rid, curOwner, selfID, alivePeers); ok {
				out = append(out, ch)
			}
			continue
		}
		peerCount := len(peers)
		best := pickAuthoritativeOwner(tally, peerCount)
		if best == nil || best.node == curOwner {
			continue
		}
		selfVote := tally[curOwner]
		// v2.6.0 A-4：本机单方主张（本机票无任何对端背书）面对"全体存活对端一致
		// 指向他人"时，不再靠比较不可比的本地 epoch 死守，交给统一裁决改判。
		// 判据要求 peerCount>=2 且对端票全给同一候选：只有 1 个存活对端时两端视角
		// 对称，按此放宽会互相改判形成拉锯；对端之间存在第三种意见时也仍交由
		// A-2/A-3 的纪元与冻结规则处理，不做自判胜。
		soloClaim := selfVote != nil && selfVote.peerVotes == 0 &&
			peerCount >= 2 && best.peerVotes == peerCount
		// v2.6.0 A-8：死主接管候选——本机视图记录的原 owner 不是本机、且不在存活
		// 对端集合内（已失联），而权威值指向的候选 owner 在存活集合内。此形态下
		// "本地纪元更新不降级"的防线不再适用：它防的是陈旧端反向覆盖，而死主已经
		// 不可能再写数据，继续固守只会让 region 永久停留在 PARTIAL_READ 不可写。
		deadOwner := false
		if len(alivePeers) > 0 && selfID != "" && curOwner != selfID && best.node != curOwner {
			// 存活集合 = 本机 + 成功取回视图的对端：目标 owner 是本机时同样算存活。
			targetAlive := best.node == selfID || stringInSlice(alivePeers, best.node)
			deadOwner = !stringInSlice(alivePeers, curOwner) && targetAlive
		}
		if selfVote != nil && selfVote.epoch > best.epoch && !soloClaim && !deadOwner {
			// 本地纪元更新：说明本机持有更晚的 owner 变更，不降级（避免被陈旧端
			// 反向覆盖，这正是"陈旧端把新主改回去"的防线）。单方主张除外（A-4）。
			continue
		}
		epoch := best.epoch + 1
		if epoch == 0 {
			epoch = 1
		}
		out = append(out, routeViewOwnerChange{
			RegionID:       rid,
			From:           curOwner,
			To:             best.node,
			Epoch:          epoch,
			PeerBacked:     best.peerVotes > 0,
			AuthorityEpoch: best.epoch,
			SoloClaim:      soloClaim,
			DeadOwner:      deadOwner,
		})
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
		// 该路径只在"对端全体一致指向同一 owner"时走到，tally 仅一个候选，
		// 传 peerCount=0 表示不启用 A-4 的"全体对端一致优先"分支。
		best := pickAuthoritativeOwner(tally, 0)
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
	// alivePeers 记录真正取回视图的对端：FetchRouteView 成功即证明该节点此刻可达，
	// 死主接管（A-8）用它区分"存活副本持有者"与"失联原主"。
	alivePeers := make([]string, 0, len(peers))
	for _, id := range peers {
		routes, err := e.mgr.FetchRouteView(id)
		if err != nil {
			// 对端不可达/未装配 router：跳过该节点，绝不伪造其归属。
			log.Printf("sql: route view heal(%s): fetch view from %s failed: %v", reason, id, err)
			continue
		}
		alivePeers = append(alivePeers, id)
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
	changes := reconcileRouteViewOwnersAlive(self, peerViews, alivePeers, e.selfID)
	// v2.6.0 A-8：复核"死主接管"是否具备授权来源（存活侧达到多数派），
	// 少数派场景撤销标记，交由原闸门继续约束。
	changes = e.markDeadOwnerTakeovers(changes, alivePeers)
	// v2.6.0 A-6：三端视图完全一致（无任何 owner 差、也无缺省归属）时直接返回，
	// 不再走后续授权闸门与落盘路径。现场每一轮 10s 自愈都会把 85 个 region 全量
	// 过一遍闸门，即使一条都不需要改，也要为每条构造 fmt 参数（拒绝日志），是
	// "空闲态 CPU 也不低"的一部分成本。
	if len(changes) == 0 && len(unassigned) == 0 {
		return cleared
	}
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

// deadOwnerTakeoverChange 识别"存活侧集体停在已失联 owner 上"的死主接管改判（v2.6.0 A-9）。
//
// 动机（20261218 A-8 真机 baseline）：三节点隔离 node-c 后，201 与 202 的视图都仍记录
// owner=node-c，两端完全一致 → reconcile 需要的"归属分歧"（len(tally)>=2）压根不成立，
// A-8 的死主分支永远进不去；写路径则持续命中 PARTIAL_READ（本机 takeover 副本的
// SourceOwner 仍指向死主 node-c，完整性无法验证），多数派写被全量拒绝，验收等价于
// "集群不可写"。这是"一致地错"而非"一致地对"，必须在分歧判定之外单独识别。
//
// 判据（同时满足）：
//  1. 本机视图记录的原 owner 非空、且不是本机；
//  2. 原 owner 不在存活集合（本机 + 成功取回视图的对端）内；
//  3. 本机是存活集合中按 region id 确定性选出的接管者：三节点隔离一台时存活侧是
//     本机 + 1 个对端，若两端都认为"该我接"，会形成改判拉锯、epoch 互相抬升，
//     所以按 region id 取模选唯一接管者，另一侧等它改判后经视图同步收敛。
//
// 多数派授权（存活数 >= N/2+1）不在这里校验：交由 markDeadOwnerTakeovers 统一复核，
// 少数派场景会撤销 DeadOwner 标记，退回原闸门继续约束。
func deadOwnerTakeoverChange(rid storage.ID, curOwner, selfID string, alivePeers []string) (routeViewOwnerChange, bool) {
	if curOwner == "" || selfID == "" || curOwner == selfID {
		return routeViewOwnerChange{}, false
	}
	alive := make([]string, 0, len(alivePeers)+1)
	alive = append(alive, selfID)
	for _, id := range alivePeers {
		if id != selfID {
			alive = append(alive, id)
		}
	}
	sort.Strings(alive)
	if len(alive) < 2 {
		// 存活集合只有本机：没有任何第二个节点能证明死主真的不在，不得单方接管。
		return routeViewOwnerChange{}, false
	}
	if stringInSlice(alive, curOwner) {
		// 原 owner 仍在存活集合内：不属于死主，走常规分歧/纪元裁决。
		return routeViewOwnerChange{}, false
	}
	to := alive[int(uint64(rid)%uint64(len(alive)))]
	if to != selfID {
		return routeViewOwnerChange{}, false
	}
	return routeViewOwnerChange{
		RegionID:  rid,
		From:      curOwner,
		To:        selfID,
		DeadOwner: true,
	}, true
}

// markDeadOwnerTakeovers 标记"原 owner 已失联"的归属改判（v2.6.0 A-8）。
//
// 现场缺陷（20261218 真机第二轮 baseline）：三节点隔离 node-c，node-a 上部分 region
// 的 owner 仍是 node-c。reconcile 每轮都已算出"存活侧一致指向存活副本持有者"的改判，
// 但授权闸门把它连续拒绝 552 次（reject low-epoch self claim）：
//   - A-4 的 SoloClaim 门槛是 peerCount>=2，三节点单点失联时存活对端只有 1 个，
//     该判据恒不成立，无法走"对端共识穿透"通道；
//   - 三端 regionEpoch 各自自增不可比，本机快照纪元更高即被判"陈旧来源"。
//
// 于是归属永久无法改判，region 只能以 takeover 副本对外服务并全程返回
// PARTIAL_READ，隔离期 7 条多数派写 0 成功，验收 FAIL（数据本身一致、无 RPO 损失）。
//
// 判据（三者同时满足才置位 DeadOwner）：
//  1. From（本机视图记录的原 owner）不是本机，且不在存活集合内（FetchRouteView 失败）；
//  2. 改判目标 To 在存活集合内——否则等于把归属指给另一个死节点；
//  3. 存活集合（本机 + 取回视图的对端）达到多数派 N/2+1：少数派不得把失联原主的
//     归属单方面划给自己，这是本修复与"少数派抢主"的分界线。
func (e *Executor) markDeadOwnerTakeovers(changes []routeViewOwnerChange, alivePeers []string) []routeViewOwnerChange {
	if len(changes) == 0 || e.mgr == nil || e.selfID == "" {
		return changes
	}
	alive := make(map[string]struct{}, len(alivePeers)+1)
	alive[e.selfID] = struct{}{}
	for _, id := range alivePeers {
		alive[id] = struct{}{}
	}
	total := len(e.mgr.ListNodes())
	if total <= 1 {
		return changes
	}
	if len(alive) < total/2+1 {
		// 少数派：不授予死主接管权，撤销 reconcile 已给出的候选标记，
		// 交由原闸门（term 冻结 / 纪元比较）继续约束。
		for i := range changes {
			changes[i].DeadOwner = false
		}
		return changes
	}
	for i := range changes {
		from := changes[i].From
		if from == "" || from == e.selfID {
			continue
		}
		if _, ok := alive[from]; ok {
			continue
		}
		if _, ok := alive[changes[i].To]; !ok {
			continue
		}
		changes[i].DeadOwner = true
	}
	return changes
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

	// v2.6.0 A-8：原主已失联的死主接管直接放行。授权来源是"存活多数派"自身
	// （markDeadOwnerTakeovers 已校验存活数 >= N/2+1、目标在存活侧、From 不可达），
	// 因此不受 term 冻结与不可比 regionEpoch 约束；epoch 仍由全局水位统一抬升，
	// 落盘后全局可比，不会把低纪元再一次写回。
	if ch.DeadOwner {
		if floor == ^uint64(0) {
			noteHealReject("epoch-overflow", fmt.Sprintf("rid=%d %q -> %q", ch.RegionID, ch.From, ch.To))
			return false, 0
		}
		return true, floor + 1
	}

	// v2.6.0 A-3：判定权威来源是否"同代"。只有对端背书、且其权威纪元不低于本机
	// 已记录的接管水位时，才视为统一裁决（可穿透 term 冻结）；否则说明这是另一端
	// 的陈旧视图，仍走 A-2 原闸门（现场不能因为放宽收敛而把陈旧覆盖放回来）。
	//
	// v2.6.0 A-4：单方主张（本机无对端背书的自我声明被全体对端共识否决）必须能穿透
	// 本机快照纪元比较。三端 regionEpoch 各自自增、不可比，用"本机快照纪元更高"当
	// 陈旧判据会把这种僵持永久钉住（现场 4 条 region 收敛后仍不散）。此形态下本机
	// 主张本身没有任何对端证据，权威值是由全体存活对端给出的统一裁决。
	//
	// 但单方主张的穿透有边界：只在本机快照记录的 owner 是**本机自己**（或未记录）时
	// 成立。若快照已记录 term 内接管给了别的节点（A-2 现场：owner=node-c），说明本机
	// 只是过渡持有者，改判必须仍服从 term 冻结，否则 A-2 挡掉的"陈旧端把新主改回去"
	// 会被 A-4 重新放进来。
	soloAllowed := ch.SoloClaim &&
		(!hasSnap || snap.owner == "" || snap.owner == e.selfID)
	staleAuthority := (!ch.PeerBacked && !soloAllowed) ||
		(hasSnap && snap.regionEpoch != 0 && ch.AuthorityEpoch < snap.regionEpoch && !soloAllowed)

	// 规则 3：同 term 内单主（failover-takeover-remote 之后的 term 冻结）。
	// 判定用"全局授权纪元未超过快照接管 term"表达：只要本机看到的授权号还没新过
	// 已记录 owner 的那次接管，就不允许自愈把归属改判给别人——改判必须由更新的
	// failover/重指派（会带新的 clusterEpoch）发起。
	//
	// v2.6.0 A-3 例外：同代的对端统一裁决不受此限。三端各自记录过不同 owner（各自
	// failover/adopt 过一次）时，term 冻结会让每一端都固守自己的旧记录、谁也不改判，
	// 形成永久分歧（现场 20 条 region 60s 不收敛）；此时按"纪元最高 + 票数 + 节点
	// 字典序"得到的权威值必须能覆盖本机旧记录，否则收敛通道形同失效。
	if staleAuthority && hasSnap && snap.owner != "" && snap.owner != ch.To &&
		snap.clusterEpoch != 0 && clusterEpoch <= snap.clusterEpoch {
		noteHealReject("second-owner", fmt.Sprintf("rid=%d to=%q term=%d owner=%q already decided",
			ch.RegionID, ch.To, snap.clusterEpoch, snap.owner))
		return false, 0
	}
	// 规则 2：低纪元自我声明不得夺主。仅约束"本机单方主张"——恢复节点不得用低于
	// 已知全局 epoch 的自我声明参与 owner 竞争。若权威值同时被存活对端声明支持
	// 且不是陈旧来源，说明这不是自我声明而是集群共识，允许放行（epoch 由规则 1
	// 统一抬升到水位之上）。
	if ch.To == e.selfID && ch.Epoch <= floor && staleAuthority {
		noteHealReject("low-epoch-self-claim", fmt.Sprintf("rid=%d to=%q epoch=%d <= floor=%d",
			ch.RegionID, ch.To, ch.Epoch, floor))
		return false, 0
	}
	// 规则 1：统一由全局授权纪元抬升。
	if floor == ^uint64(0) {
		noteHealReject("epoch-overflow", fmt.Sprintf("rid=%d %q -> %q", ch.RegionID, ch.From, ch.To))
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
//
// v2.6.0 A-6：节流时间戳改由 healMu 保护，本函数可在不持有 balanceMu 的路径上调用
// （自动均衡循环里的独立自愈 tick）。此前本函数要求调用方持 balanceMu，而函数内部
// 要做跨节点 RPC，一旦对端 accept 后不回包就会长期独占 balanceMu，把全部 SQL 路径
// 一起拖死（20261217 真机现象）。
// healMu 同时负责"自愈执行体串行化"：独立 tick 与未收敛重同步可能并发触发，
// 两者都会改写归属元数据，必须互斥（这把锁只影响自愈自身，不影响任何 SQL 路径）。
func (e *Executor) maybeHealRouteView(reason string) int {
	if e.mgr == nil || !e.autoBalanceEnabled() {
		return 0
	}
	e.healMu.Lock()
	defer e.healMu.Unlock()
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

// routeViewHealLoop 独立归属视图自愈循环（v2.6.0 A-6）。
//
// 与自动均衡共享启停（同一个 stop channel），但**不持有 balanceMu**：自愈内部是
// 跨节点拉取，一旦对端 accept 后不回包，锁在均衡轮里就意味着全部 SQL 路径排队挂死
// （20261217 真机 15:07-15:35 现象）。挪到独立循环后最坏影响只是"本轮自愈失败"。
func (e *Executor) routeViewHealLoop(stop <-chan struct{}) {
	interval := routeViewHealInterval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			e.maybeHealRouteView("auto-tick")
		}
	}
}

// resyncAndRequestRebalance 未收敛（全局极差 > 阈值）而本机无超额可迁时的强制动作：
//  1. 重同步：多端视图按权威值收敛本机归属，再把（已纠正的）权威全量视图广播给
//     全对端——任一端陈旧都能在这一步被纠正，不依赖对端重启或人工 BALANCE；
//  2. 重分配：显式请求最重节点立即跑一轮均衡，把"请最重侧动手"变成跨节点动作，
//     不再出现"我不动、他也不动"的僵局。
//
// v2.6.0 A-6：本函数改在**后台 goroutine**里执行，调用方（持 balanceMu 的均衡轮）
// 只做提交。此前三步跨节点 RPC 全在 balanceMu 内跑，对端 accept 不回包时会长期独占
// 本机 balanceMu，导致全部 SQL 路径排队挂死（20261217 真机 15:07-15:35 现象）；
// 未收敛节点每 tick 都会走到这里，叠加效应尤其致命。resyncBusy 保证同一时刻只有
// 一轮重同步在跑，重复提交直接丢弃（下一 tick 会再提交）。
func (e *Executor) resyncAndRequestRebalance(heavy, reason string) {
	if e.mgr == nil {
		return
	}
	if !e.resyncBusy.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer e.resyncBusy.Store(false)
		e.runResyncAndRequestRebalance(heavy, reason)
	}()
}

// runResyncAndRequestRebalance 执行一次重同步 + 请求重分配（不持有 balanceMu）。
func (e *Executor) runResyncAndRequestRebalance(heavy, reason string) {
	// 自愈执行体串行化（与 maybeHealRouteView 共用 healMu）。
	e.healMu.Lock()
	healed := e.healRouteViewsFromPeers(reason)
	e.healMu.Unlock()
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
