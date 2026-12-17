package sql

// P1 HA 防路由分裂（集群轨）：在 P0（epoch/quorum 机制）基础上，
// 对 region 重指派引入"两步校验"（持有校验 + epoch 校验），保证分区
// 双端并发重指派至多一端成功，陈旧 failover 条目失效。
//
// 机制（详见 docs/HA_BRAIN_SPLIT_DESIGN.md §3.3）：
//   - regionEpoch：per-region owner 变更纪元。重指派成功后 +1，写入路由
//     持久化（RegionInfo.RegionEpoch）与本机快照（p1Epoch）；随路由广播
//     携带，接收端对照本地快照，陈旧消息拒绝更新路由并记日志。
//   - 持有校验：failoverRegion 选择目标副本后、推送路由前，调用
//     regionHoldsLocal(rg) 验证目标真实持有该 region 键空间数据；
//     不通过则跳过该候选，尝试下一候选。
//   - resolveRegionOwner：读取 failover 路由时对照 p1Epoch 快照，
//     陈旧 failover 条目视为无效（返回原归属/触发重指派，不采用陈旧决策）。
//   - FailoverDownNode：执行前复用 P0 quorumGuard（quorum 多数派确认或
//     clusterEpoch 授权）；quorum 不足降级只读，不执行重指派。
//   - 开关兼容：ha_epoch_enabled / ha_quorum_enabled 默认关闭时 M6 旧行为
//     零回归；新旧节点混合时旧节点消息不带 epoch（clusterEpoch=0）跳过校验
//     （版本协商防呆）。
//
// 启用条件（e.epochSrc != nil && e.quorumArb != nil 且 haCfg.EpochEnabled()）：
//   - 未装配（单机/M6 兼容）：epoch 校验恒放行，FailoverDownNode 不强制 quorum；
//   - haCfg 缺失或 epoch 开关关闭：消息不带 epoch 语义（PushRegionEpoch 仍可
//     被调用但接收端 clusterEpoch=0 跳过校验——发送侧同样不取新号，
//     见 failoverRegion 条件判断），零回归。

import (
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// p1RegionEpoch 本机已重指派 region 的 epoch 快照（大者胜）。
type p1RegionEpoch struct {
	clusterEpoch uint64 // 完成重指派的 clusterEpoch（消息级全局纪元）
	regionEpoch  uint64 // 该 region owner 变更纪元
	owner        string // 该纪元对应的 owner（重指派/收敛后的路由归属）
}

// holdsChecker 可注入持有校验钩子（默认 nil = 使用 regionHoldsLocalTarget
// 真实键空间扫描）。测试/特殊部署可注入以隔离网络与存储依赖。
type holdsChecker func(rg sharding.RegionInfo, target string) (bool, error)

// holdsRegion 执行目标节点持有校验：优先注入钩子，否则走真实键空间扫描。
func (e *Executor) holdsRegion(rg sharding.RegionInfo, target string) (bool, error) {
	if e.holdsChecker != nil {
		return e.holdsChecker(rg, target)
	}
	return e.regionHoldsLocalTarget(rg, target)
}

// errNodeUnreachableError 表示持有校验的目标节点「联系不上」（网络/传输层失败）。
//
// v2.0.9 R2 F1-b（D4.5 §11 R2/R4 FAIL）：旧实现把远端扫描失败一律折成
// (false, nil)「未持有」，于是「暂时联系不上」被当成「数据不在那里」——
// failover 把可达但失联的候选判成无副本、副本补齐把失联节点踢出持有者集合、
// 均衡把不可达目标当成可迁移目标，最终结果与真实副本分布不符。
//
// 本错误类型把两个语义彻底分开：
//   - 不可达：以 error 形式上抛，调用方可据此跳过候选、冷却重试；
//   - 未持有：仍以 (false, nil) 表达，属于正常结论而非故障。
type errNodeUnreachableError struct {
	node  string
	rid   storage.ID
	cause error
}

func (e *errNodeUnreachableError) Error() string {
	return fmt.Sprintf("sql: node %s unreachable (holds check of region %d): %v", e.node, e.rid, e.cause)
}

// Unwrap 保留底层传输错误，便于调用方用 errors.Is/As 判断超时、拒绝连接等原因。
func (e *errNodeUnreachableError) Unwrap() error { return e.cause }

// errNodeUnreachable 构造「节点不可达」错误（rid 仅用于日志定位 region）。
func errNodeUnreachable(node string, rid storage.ID, cause error) error {
	return &errNodeUnreachableError{node: node, rid: rid, cause: cause}
}

// isNodeUnreachable 判定错误是否为「节点不可达」（区别于「未持有该 region」）。
func isNodeUnreachable(err error) bool {
	var ue *errNodeUnreachableError
	return errors.As(err, &ue)
}

// unreachableLogWindow 不可达打点的按节点限频窗口（F1-b ②）。
//
// 取值依据（P5 R2 现场）：失联节点会在每轮 failover 重指派、均衡、副本补齐里
// 各探测一次，3s 的 tick 节奏下同一节点一分钟能刷出 20+ 条同样内容的日志，把
// 真实信号淹没。窗口内同 scope+节点只输出首条明细，其余逐条计数、下次窗口
// 产出时一次性带出抑制条数。
const unreachableLogWindow = 30 * time.Second

// unreachableLogState 限频状态：按 scope+本节点+目标节点记录上次打点时间、
// 已输出条数与窗口内抑制条数。
var unreachableLogState = struct {
	mu         sync.Mutex
	last       map[string]time.Time
	count      map[string]int
	suppressed map[string]int
}{
	last:       map[string]time.Time{},
	count:      map[string]int{},
	suppressed: map[string]int{},
}

// unreachableLogKey 限频键：同一目标节点在不同 scope（holds / balance-migrate）
// 各自独立限频，便于从日志分辨是哪条链路在探测不可达节点。
func (e *Executor) unreachableLogKey(scope, node string) string {
	return scope + "|" + e.selfID + "|" + node
}

// logNodeUnreachableRateLimited 按节点限频输出不可达打点，返回本次是否实际输出。
func (e *Executor) logNodeUnreachableRateLimited(scope, node string, rid storage.ID, cause error) bool {
	key := e.unreachableLogKey(scope, node)
	now := time.Now()
	unreachableLogState.mu.Lock()
	if last, ok := unreachableLogState.last[key]; ok && now.Sub(last) < unreachableLogWindow {
		unreachableLogState.suppressed[key]++
		unreachableLogState.mu.Unlock()
		return false
	}
	suppressed := unreachableLogState.suppressed[key]
	unreachableLogState.suppressed[key] = 0
	unreachableLogState.last[key] = now
	unreachableLogState.count[key]++
	unreachableLogState.mu.Unlock()
	log.Printf("sql: node unreachable scope=%s node=%s rid=%d window=%s suppressed_since_last=%d: %v",
		scope, node, rid, unreachableLogWindow, suppressed, cause)
	return true
}

// unreachableLogCount 返回 scope+目标节点已实际输出的打点条数（测试观测用）。
func (e *Executor) unreachableLogCount(scope, node string) int {
	key := e.unreachableLogKey(scope, node)
	unreachableLogState.mu.Lock()
	defer unreachableLogState.mu.Unlock()
	return unreachableLogState.count[key]
}

// resetUnreachableLog 清空限频状态与计数（测试隔离用）。
func resetUnreachableLog() {
	unreachableLogState.mu.Lock()
	unreachableLogState.last = map[string]time.Time{}
	unreachableLogState.count = map[string]int{}
	unreachableLogState.suppressed = map[string]int{}
	unreachableLogState.mu.Unlock()
}

// unreachableTransportMarkers 传输层不可达的错误文本特征。
//
// Go net 包在不同平台/场景下的措辞不一致：Windows 拒绝连接为 connectex，
// Linux 为 connection refused，超时为 i/o timeout，对端异常关闭为
// broken pipe / connection reset，路由层为 network is unreachable。
// 均衡迁移等公共路径拿到的错误来自 cluster 客户端（短连接 dial），只能按
// 特征归类，故集中在此维护一份，避免各处散落字符串判断。
var unreachableTransportMarkers = []string{
	"dial tcp",
	"connectex",
	"connection refused",
	"no route to host",
	"i/o timeout",
	"connection reset",
	"broken pipe",
	"network is unreachable",
	"host is down",
}

// isTargetUnreachable 判定错误是否属于「目标节点联系不上」：
// 本包显式构造的不可达错误，或底层拨号/传输失败特征。
// 供 balanceRun 等公共路径在拿不到类型化错误时按候选粒度跳过使用。
func isTargetUnreachable(err error) bool {
	if err == nil {
		return false
	}
	if isNodeUnreachable(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, m := range unreachableTransportMarkers {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// errMigrateTargetError 标记「迁移在目标端交互阶段（REGION_PUSH）失败」，
// 用于把不可达归因到具体的迁移目标节点（v2.0.9 R2 F1-b ③ 归因收紧）。
//
// 背景：migrateRegion 的后半段（切路由、落盘、增量广播）与目标端无关，
// 广播打到旁路失联节点同样会返回含 connectex/connection refused 的错误。
// 若在 balanceRun 里只按错误文本判「目标不可达」，被摘掉的会是存活候选，
// 均衡因此更早停摆。包装后只有本类型才参与不可达判定。
type errMigrateTargetError struct {
	target string
	rid    storage.ID
	cause  error
}

func (e *errMigrateTargetError) Error() string {
	return fmt.Sprintf("sql: migrate region %d to node %s failed at push stage: %v", e.rid, e.target, e.cause)
}

// Unwrap 保留底层错误，便于调用方按传输特征归类或 errors.Is 判断。
func (e *errMigrateTargetError) Unwrap() error { return e.cause }

// isMigrateTargetUnreachable 判定失败是否属于「迁移目标节点不可达」：
// 必须是目标端推送阶段失败，且底层错误呈现不可达特征。
func isMigrateTargetUnreachable(err error) bool {
	var me *errMigrateTargetError
	if !errors.As(err, &me) {
		return false
	}
	return isTargetUnreachable(me.cause)
}

// failoverTargetPlan 单轮 failover 的目标选择计划（v2.0.9 R2 F1-a）。
//
// v2.0.9 P5 三机复验（D4.5 §11 R2 FAIL）暴露：重指派目标恒取"首个存活远端"，
// 一次宕机后该节点的整批 region 全部落到同一个存活节点，离线瞬间布局从
// 均衡态塌成极端偏斜（实测 spread 17→9 不收敛），只能等异步均衡慢慢拉回。
//
// 本计划把目标选择由"拓扑顺序"改为"负载序"：
//   - counts 取自 balanceRegionCounts（与均衡判据同口径的真实持有序），
//     初始即含各存活节点宕机前归属的 region 数；
//   - 每成功重指派一个 region 立刻 counts[target]++，同轮后续 region 看到的
//     负载已包含本轮已分配量，从而逐个填补最闲节点，实现轮内分摊；
//   - 负载平手时远端优先、本机兜底（沿用 P1 原有"优先交给存活远端"语义），
//     再按节点 ID 升序，保证同一拓扑下目标可复现。
type failoverTargetPlan struct {
	counts map[string]int // 节点 → 当前 region 负载（初始归属数 + 本轮已分配量）
	selfID string
	downID string
}

// newFailoverTargetPlan 采集初始负载快照构造一轮 failover 的目标计划。
func (e *Executor) newFailoverTargetPlan(downID string) *failoverTargetPlan {
	counts := map[string]int{}
	if e.router != nil {
		counts = e.balanceRegionCounts()
	}
	if counts == nil {
		counts = map[string]int{}
	}
	return &failoverTargetPlan{counts: counts, selfID: e.selfID, downID: downID}
}

// failoverTargets 按"负载升序 → 远端优先 → 节点 ID 升序"返回本轮可选目标。
// 候选 = ListNodes 中非 DOWN 且非 downID 的节点，并补入本节点（本节点可能
// 不在注册表内，如单机/未 SetNodes 场景；真实集群恒在注册表内）。
func (e *Executor) failoverTargets(plan *failoverTargetPlan) []string {
	out := make([]string, 0, 4)
	seen := make(map[string]bool, 4)
	add := func(id string) {
		if id == "" || id == plan.downID || seen[id] {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	if e.mgr != nil {
		for _, n := range e.mgr.ListNodes() {
			if n.State == cluster.StateDown {
				continue
			}
			add(n.ID)
		}
	}
	add(plan.selfID)
	sort.SliceStable(out, func(i, j int) bool {
		ci, cj := plan.counts[out[i]], plan.counts[out[j]]
		if ci != cj {
			return ci < cj
		}
		si, sj := out[i] == plan.selfID, out[j] == plan.selfID
		if si != sj {
			return !si // 负载平手：远端优先，本机兜底（零回归 P1 原语义）
		}
		return out[i] < out[j]
	})
	return out
}

// take 记录本轮已向 target 分配一个 region，供后续 region 的目标选择递增计数。
func (p *failoverTargetPlan) take(target string) {
	if p.counts == nil {
		p.counts = map[string]int{}
	}
	p.counts[target]++
}

// p1Enabled 判定 P1 防路由分裂是否启用：取号源与仲裁器均已装配，
// 且 epoch 开关开启（默认关闭 → 零回归；haCfg 缺失等同关闭）。
func (e *Executor) p1Enabled() bool {
	if e.epochSrc == nil || e.quorumArb == nil {
		return false
	}
	if e.haCfg != nil && !e.haCfg.EpochEnabled() {
		return false
	}
	return true
}

// autoFailoverEnabled 自动故障转移开关：quorum 开启后自动重指派需多数派确认；
// quorum 关闭时保留 M6 自动行为（零回归）。供 cluster 心跳装配 / 人工入口判断。
func (e *Executor) autoFailoverEnabled() bool {
	if e.quorumArb == nil {
		return true
	}
	if e.haCfg != nil && !e.haCfg.QuorumEnabled() {
		return true
	}
	// quorum 开启：自动升主/重指派需多数派确认，见 FailoverDownNode 前置仲裁。
	return true
}

// quorumOK 复用 P0 quorum 多数派仲裁：通过则返回 nil 可执行重指派；
// 失败返回错误（调用方降级只读，不重指派）。
// 仲裁器未装配或 quorum 开关关闭时放行（M6 旧行为零回归）。
func (e *Executor) quorumOK() error {
	if e.quorumArb == nil {
		return nil
	}
	if e.haCfg != nil && !e.haCfg.QuorumEnabled() {
		return nil
	}
	return e.quorumArb.QuorumOK()
}

// regionEpochOf 读取指定 region 当前 owner 变更纪元：
// 优先取路由条目携带值（持久化值，重指派成功即写入）；
// 无路由条目时回退本机快照；均无则 0。
func (e *Executor) regionEpochOf(rid storage.ID) uint64 {
	if rg, ok := e.router.FindRegion(rid); ok {
		return rg.RegionEpoch
	}
	e.p1Mu.Lock()
	defer e.p1Mu.Unlock()
	if ep, ok := e.p1Epoch[rid]; ok {
		return ep.regionEpoch
	}
	return 0
}

// recordRegionEpoch 记录 region 重指派后的 epoch 快照（大者胜）。
func (e *Executor) recordRegionEpoch(rid storage.ID, clusterEpoch, regionEpoch uint64) {
	e.p1Mu.Lock()
	defer e.p1Mu.Unlock()
	if old, ok := e.p1Epoch[rid]; ok && old.regionEpoch >= regionEpoch && old.clusterEpoch >= clusterEpoch {
		return
	}
	e.p1Epoch[rid] = p1RegionEpoch{clusterEpoch: clusterEpoch, regionEpoch: regionEpoch}
}

// staleFailover 判定 failover 路由条目是否陈旧：
//   - 未启用 P1 → 不陈旧（M6 旧行为）；
//   - 本机无该 region 快照 → 不陈旧（未重指派过，兼容首次学习）；
//   - 路由条目 RegionEpoch < 快照 regionEpoch → 陈旧（曾被更新纪元取代）。
func (e *Executor) staleFailover(rg sharding.RegionInfo) bool {
	if !e.p1Enabled() {
		return false
	}
	e.p1Mu.Lock()
	ep, ok := e.p1Epoch[rg.RegionID]
	e.p1Mu.Unlock()
	if !ok {
		return false
	}
	return rg.RegionEpoch < ep.regionEpoch
}

// regionEpochView 读取本机 region 归属快照（term + epoch + owner）。
func (e *Executor) regionEpochView(rid storage.ID) (p1RegionEpoch, bool) {
	e.p1Mu.Lock()
	defer e.p1Mu.Unlock()
	ep, ok := e.p1Epoch[rid]
	return ep, ok
}

// epochOlder 判定 (termA, epochA) 是否严格早于 (termB, epochB)：
// 以 clusterEpoch（全局单调的归属授权纪元）为第一比较键、regionEpoch 为第二
// 比较键的字典序。
//
// NEW-1 修复（重启双主分叉）：此前只用 regionEpoch 单键比较，而该值是各节点
// 本地自增序号，跨节点不可比——重启节点本地 known=2 会把多数派权威指派的
// epoch=1 判为陈旧而拒收（日志 `stale region epoch 1 < known 2`），保留旧
// 归属视图并与多数派形成双主。改为 term 优先的字典序后，权威指派不再更旧。
func epochOlder(termA, epochA, termB, epochB uint64) bool {
	if termA != termB {
		return termA < termB
	}
	return epochA < epochB
}

// markRegionViewConfirmed 标记本机 region 归属视图已与权威源对齐（收到并接受
// 带 epoch 的权威路由消息、或完成权威视图拉取后调用），解除重启后的归属视图
// 未确认写栅栏（见 ha_p3.go regionOwnerFence）。
func (e *Executor) markRegionViewConfirmed() {
	e.p1Mu.Lock()
	e.p1ViewConfirmed = true
	e.p1ViewUnconfirmed = false
	e.p1Mu.Unlock()
}

// MarkRegionViewConfirmed 对外入口（db 装配：权威路由视图拉取成功后调用）。
func (e *Executor) MarkRegionViewConfirmed() { e.markRegionViewConfirmed() }

// MarkRegionOwnershipUnconfirmed 标记"本机启动时装载了磁盘持久化的 region 归属
// 视图"（db.Open 装载 m:regions 后调用）。与权威源确认之前，集群 + quorum +
// epoch 全开场景禁止本地 region 落盘写（NEW-1 双主分叉的写路径熔断）。
func (e *Executor) MarkRegionOwnershipUnconfirmed() {
	e.p1Mu.Lock()
	e.p1ViewUnconfirmed = true
	e.p1ViewConfirmed = false
	e.p1Mu.Unlock()
}

// regionViewConfirmed 本机归属视图是否已由权威源确认（未进入未确认状态即视为
// 确认，保证非重启路径与既有行为零回归）。
func (e *Executor) regionViewConfirmed() bool {
	e.p1Mu.Lock()
	defer e.p1Mu.Unlock()
	return e.p1ViewConfirmed || !e.p1ViewUnconfirmed
}

// authorizeRegionEpoch 把 region 归属 epoch 纳入 quorum 裁决：本节点重指派取得
// 的 clusterEpoch 必须不落后于本机已观测到的任一 region 归属授权纪元，否则说明
// 本机视图落后于多数派（已知更新的授权却按旧授权重指派）→ 拒绝重指派、降级
// 只读等待收敛（NEW-1：避免重启节点凭旧视图自升主形成双主）。
func (e *Executor) authorizeRegionEpoch(clusterEpoch uint64) error {
	e.p1Mu.Lock()
	defer e.p1Mu.Unlock()
	for rid, ep := range e.p1Epoch {
		if ep.clusterEpoch > clusterEpoch {
			return fmt.Errorf("sql: region %d ownership epoch %d newer than quorum epoch %d (region view behind quorum)",
				rid, ep.clusterEpoch, clusterEpoch)
		}
	}
	return nil
}

// adoptRegionEpoch 采纳权威源的 region 归属纪元（term/epoch 大者胜），同时把
// 本机视图标记为已由权威源确认。
func (e *Executor) adoptRegionEpoch(rid storage.ID, clusterEpoch, regionEpoch uint64) {
	e.p1Mu.Lock()
	defer e.p1Mu.Unlock()
	old, ok := e.p1Epoch[rid]
	if !ok || !epochOlder(clusterEpoch, regionEpoch, old.clusterEpoch, old.regionEpoch) {
		adopted := p1RegionEpoch{clusterEpoch: clusterEpoch, regionEpoch: regionEpoch}
		if ok {
			adopted.owner = old.owner
		}
		e.p1Epoch[rid] = adopted
	}
	e.p1ViewConfirmed = true
	e.p1ViewUnconfirmed = false
}

// checkRegionPushEpoch 节点侧 P1 路由消息 epoch 校验（cluster.Server 装配调用）：
//   - 未启用 P1（epochSrc 未装配 / 开关关闭）→ 放行（零回归）；
//   - 消息不带 clusterEpoch（=0，旧节点 / ASSIGN 旧路径）→ 放行（版本协商防呆）；
//   - clusterEpoch < 本机已知最大 → 陈旧消息拒绝（分区双端至多一端获胜）；
//   - 消息归属纪元 (clusterEpoch, regionEpoch) 键序落后于本机快照 → 拒绝；
//   - 本机无该 region 归属快照（重启后尚未与权威源交换归属信息）→ 以权威源
//     为准采纳（NEW-1 修复：旧实现用本地路由条目的本地自增 epoch 对照，重启
//     节点因此拒收多数派新归属并保留旧视图）。
//
// 校验失败返回错误，接收端拒绝更新路由并记日志。
func (e *Executor) checkRegionPushEpoch(clusterEpoch, regionEpoch uint64, rid storage.ID) error {
	if !e.p1Enabled() {
		return nil
	}
	if clusterEpoch == 0 {
		// 旧节点消息（不识别 epoch 字段）：版本协商防呆，跳过校验。
		return nil
	}
	if e.epochSrc == nil {
		return nil
	}
	if clusterEpoch < e.epochSrc.Epoch() {
		e.bumpRegionConflict() // 数据冲突标记：陈旧路由消息被拒
		return fmt.Errorf("sql: stale cluster epoch %d < known %d (rid=%d)", clusterEpoch, e.epochSrc.Epoch(), rid)
	}
	ep, ok := e.regionEpochView(rid)
	if !ok {
		// 无归属快照：本机对该 region 从未采纳过任何归属纪元，以权威源为准。
		e.adoptRegionEpoch(rid, clusterEpoch, regionEpoch)
		return nil
	}
	if epochOlder(clusterEpoch, regionEpoch, ep.clusterEpoch, ep.regionEpoch) {
		e.bumpRegionConflict() // 数据冲突标记：陈旧路由消息被拒
		return fmt.Errorf("sql: stale region epoch %d (term %d) < known %d (term %d) (rid=%d)",
			regionEpoch, clusterEpoch, ep.regionEpoch, ep.clusterEpoch, rid)
	}
	// 接受：刷新快照（owner 由后续路由学习/收敛补齐）并标记视图已确认。
	e.adoptRegionEpoch(rid, clusterEpoch, regionEpoch)
	return nil
}

// nextRegionEpoch 在 clusterEpoch 授权后为本 region 取新 owner 纪元：
// 取 max(本机已知 + 1, clusterEpoch)，并记录到本机快照。
//
// NEW-1 修复：旧实现恒为本地序号 +1，epoch 跨节点不可比；新值与授权用
// clusterEpoch 同域（全局单调），全网可直接按字典序比较，权威指派不会再被
// 重启节点误判为陈旧。
func (e *Executor) nextRegionEpoch(rid storage.ID, clusterEpoch uint64) uint64 {
	next := e.regionEpochOf(rid) + 1
	if clusterEpoch > next {
		next = clusterEpoch
	}
	e.recordRegionEpoch(rid, clusterEpoch, next)
	return next
}

// failoverRegionP1 failoverRegion 的 P1 增强版（由 FailoverDownNode 调用）：
// 在原有"选副本 → 推送路由"之间插入两步校验：
//  1. quorum 前置：FailoverDownNode 已做（本函数不再重复）；
//  2. epoch 授权：启用 P1 时通过 epochSrc.AcquireEpoch() 取新 clusterEpoch；
//  3. 持有校验：逐个候选目标调用 regionHoldsLocal(rg) 验证真实持有，
//     不通过则跳过该候选尝试下一候选；
//  4. epoch 校验：重指派消息携带 clusterEpoch + regionEpoch，接收端
//     （checkRegionPushEpoch）校验通过才更新路由，陈旧消息被拒。
//
// 保持与 failoverRegion 相同的返回语义：成功 nil；跳过全部候选返回明确错误。
func (e *Executor) failoverRegionP1(rg sharding.RegionInfo, downID string) error {
	return e.failoverRegionP1Plan(rg, downID, e.newFailoverTargetPlan(downID))
}

// failoverRegionP1Plan 是 failoverRegionP1 的计划版：目标选择交由 plan 统一裁决
// （负载最少者，同一轮内计数自增分摊，v2.0.9 R2 F1-a）。
func (e *Executor) failoverRegionP1Plan(rg sharding.RegionInfo, downID string, plan *failoverTargetPlan) error {
	if plan == nil {
		plan = e.newFailoverTargetPlan(downID)
	}
	if !e.p1Enabled() {
		// 开关关闭：走 M6 旧路径（failoverRegion 内部不取号、消息不带 epoch），
		// 目标选择沿用同一份负载计划，避免两条路径行为分裂。
		return e.failoverRegionPlan(rg, downID, plan)
	}
	// epoch 授权：多数派确认（FailoverDownNode 前置）已通过，此处取新号。
	clusterEpoch := e.epochSrc.AcquireEpoch()
	// region 归属 epoch 纳入 quorum 裁决（NEW-1）：本机若已知更新的归属授权
	// 纪元，说明视图落后于多数派，拒绝按旧授权重指派（降级只读等待收敛）。
	if err := e.authorizeRegionEpoch(clusterEpoch); err != nil {
		return err
	}
	// 候选目标：存活节点（含本节点）按当前负载升序逐个持有校验，首个通过即用。
	// 负载平手时远端优先、本机兜底；每个 region 成功后计数自增，使同轮后续
	// region 落到下一个最闲节点，避免整批 region 压在同一节点（F1-a）。
	//
	// 错误语义（R2 F1-a 修正）：候选失败分两类，不可混同——
	//   - isHeldElsewhere：该候选根本没有目标 region 的数据副本，属"换下一个
	//     候选"的正常情形，跳过即可；
	//   - 其他真实错误（推送失败、持有时序/校验错误等）：必须透传，不得被
	//     吞成最后统一的 no live data copy，否则故障原因（网络/epoch/存储）
	//     会被误报为"无存活副本"，掩盖真实故障并误导运维。
	//     记录首个真实错误后继续尝试其余候选（目标选择已按负载排序，更闲的
	//     节点仍可能成功）；遍历完仍无成功则优先返回该真实错误。
	var firstRealErr error
	for _, target := range e.failoverTargets(plan) {
		// v2.6.0 R7-5：同一 (region, 候选) 若刚被判过"未持有"，退避期内直接
		// 跳过，不再发起一次注定失败的持有校验（开关 ha_failover_nothold_backoff，
		// 默认 off 时 notholdSkip 恒 false，行为与历史完全一致）。
		if e.notholdSkip(rg.RegionID, target) {
			continue
		}
		err := e.tryFailoverTargetP1(rg, downID, target, clusterEpoch)
		if err == nil {
			plan.take(target)
			// 接管成功：清掉该 region 的全部退避结论（含其他候选），下一次扫描
			// 立即恢复常规尝试节奏。
			e.notholdClearRegion(rg.RegionID)
			return nil
		}
		if isHeldElsewhere(err) {
			// 该候选未持有目标 region 键空间：跳过尝试下一候选。
			// R7-5：尝试节奏与日志按 (region, 候选) 收敛——退避期内不再重复
			// 尝试，明细日志 60s 一条并汇总抑制量（suppressed=N）。
			if logNow, suppressed := e.notholdRecord(rg.RegionID, target); logNow {
				log.Printf("%s", notholdSkipLog(target, rg.RegionID, err, suppressed))
			}
			continue
		}
		if isNodeUnreachable(err) {
			// F1-b ①：候选节点不可达——不是「未持有」，也不是需要整轮报错的
			// 致命错误，只跳过该候选继续找可达副本；明细已在持有校验处按节点
			// 限频打过点（F1-b ②），此处不重复刷。
			if firstRealErr == nil {
				firstRealErr = err
			}
			continue
		}
		if firstRealErr == nil {
			firstRealErr = err
		}
		log.Printf("sql: failover candidate %s%s failed for region %d: %v", target, e.failoverTargetAddrHint(target, err), rg.RegionID, err)
	}
	if firstRealErr != nil {
		return firstRealErr
	}
	// 全部候选均未真实持有该 region：不重指派，避免污染权威路由。
	return &SQLError{Msg: fmt.Sprintf("no live data copy for region %d (node %s down)", rg.RegionID, downID)}
}

// failoverTargetAddrHint 把候选节点在注册表中的链路地址追加到 failover 日志（W18-3）。
//
// W18-2 三节点复测出现两类错位日志，均因日志只打候选名、不打其解析地址：
//   - `candidate node-a failed for region A: ... (rid=B)`：错误文本里的 rid 属另一
//     region（根因在 cluster.applyPush 对整批路由条目做 epoch 拒绝，已在本轮修复）；
//   - `candidate node-a failed for region A: dial tcp 192.168.100.202:7791: ...`：
//     候选名是 node-a，拨号地址却属另一台主机。该现象有两种成因，只凭旧日志无法
//     区分：①注册表里该 node id 的地址本身指向别的主机（同 node_id 重复注册、
//     ADD NODE 填了别人地址、或镜像数据目录带来的 m:nodes 陈旧条目）；②日志字段
//     配错（候选名与实际拨号目标不同步）。
//
// 把解析地址与错误里的拨号目标打进同一行后：出现 [addr-mismatch] 即直接指向成因①，
// 无标记则说明候选名与拨号目标自洽，问题在注册表地址本身，可据 addr= 值核查节点配置。
func (e *Executor) failoverTargetAddrHint(target string, err error) string {
	if e.mgr == nil {
		return ""
	}
	addr, aerr := e.mgr.NodeAddr(target)
	if aerr != nil || addr == "" {
		return " (addr=<unregistered>)"
	}
	hint := " (addr=" + addr + ")"
	if dialed := dialTargetFromErr(err); dialed != "" && dialed != addr {
		hint += " [addr-mismatch: dial=" + dialed + "]"
	}
	return hint
}

// dialTargetFromErr 从网络拨号错误文本中提取实际拨号目标（host:port）。
// net 包的报错形如 `dial tcp 192.168.100.202:7791: connect: connection refused`
// 或 `dial tcp [::1]:7791: connect: ...`；无法识别时返回空串。
func dialTargetFromErr(err error) string {
	if err == nil {
		return ""
	}
	const marker = "dial tcp "
	msg := err.Error()
	i := strings.Index(msg, marker)
	if i < 0 {
		return ""
	}
	rest := msg[i+len(marker):]
	if j := strings.IndexByte(rest, ' '); j >= 0 {
		rest = rest[:j]
	}
	return strings.TrimSuffix(rest, ":")
}

// sameTermOwnerConflict 判定"同一 term 内是否为同一 region 判出第二个 owner"。
//
// 背景（20261217 baseline 三机真机复跑 F5）：隔离恢复后 node-b 以更低
// clusterEpoch 抢回 owner，与 node-a 在同一 region 上并存两个 owner；期间写入
// 成功但落在无人读的一侧，构成 RPO≠0 的现场。failover 路径必须在真正发起
// 接管前卡一道：本机快照已记录"term 内 owner=X"，若本次接管目标不是 X 且
// 使用的 term 未超过该快照，则拒绝重指派——合法回迁/换主必须带更新的
// clusterEpoch（AcquireEpoch 递增），不受影响。P1 关闭时整体跳过（零回归）。
func (e *Executor) sameTermOwnerConflict(rid storage.ID, target string, clusterEpoch uint64) error {
	if !e.p1Enabled() {
		return nil
	}
	ep, ok := e.regionEpochView(rid)
	if !ok || ep.owner == "" || ep.owner == target || ep.clusterEpoch == 0 {
		return nil
	}
	if clusterEpoch > ep.clusterEpoch {
		return nil
	}
	e.bumpRegionConflict() // 数据冲突标记：同 term 第二个 owner 被拒
	return &SQLError{Msg: fmt.Sprintf(
		"region %d owner already %s in term %d, refuse reassign to %s in the same term",
		rid, ep.owner, ep.clusterEpoch, target)}
}

// tryFailoverTargetP1 将 region rg 重指派到候选目标 target：
// 先在候选目标侧做持有校验（regionHoldsLocal），再取数据源、推送路由
// （携带 clusterEpoch + 新 regionEpoch），最后本机更新路由 + 落盘 + 广播。
// 持有校验失败返回 isHeldElsewhere 错误（调用方跳过该候选）。
func (e *Executor) tryFailoverTargetP1(rg sharding.RegionInfo, downID, target string, clusterEpoch uint64) error {
	// v2.6.0 A-2（baseline F5）：同一 term 内不得为同一 region 判出第二个 owner。
	// 现场（20261217 baseline 三机复跑）node-b 恢复后以更低纪元抢回 owner，与
	// node-a 在同一 region 上并存两个 owner，写成功的行落在没人读的那一侧。
	if err := e.sameTermOwnerConflict(rg.RegionID, target, clusterEpoch); err != nil {
		return err
	}
	// v2.6.0 R7-4 ①：候选目标可达性前置判定。被隔离节点在心跳判 DOWN 之前
	// 仍是合法候选，直接走 holdsRegion 会在协议层 dialTimeout(3s) 上空等；
	// 这里用 300ms 探活（按节点缓存 2s）先把它筛掉，返回 isNodeUnreachable，
	// 上层按"联系不上"跳过并尝试下一个候选。
	if err := e.failoverTargetProbe(target, rg.RegionID); err != nil {
		return err
	}
	// 持有校验：目标副本必须真实持有该 region 键空间数据（物理行数/元数据）。
	// regionHoldsLocal 在 target==本节点时直接查本地，否则经 REGION 扫描远端。
	holds, err := e.holdsRegion(rg, target)
	if err != nil {
		return err
	}
	if !holds {
		return errRegionNotHeld(rg.RegionID, target)
	}
	// 新 regionEpoch（owner 变更 +1）并记录本机快照。
	regionEpoch := e.nextRegionEpoch(rg.RegionID, clusterEpoch)
	// 数据源选择：存活节点 + 本节点中该 region 键空间行数最多的副本（同 failoverRegion）。
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	srcID := e.selfID
	best := -1
	var srcRows []cluster.QueryRow
	for _, n := range e.mgr.ListNodes() {
		if n.ID == downID || n.State == cluster.StateDown {
			continue
		}
		// v2.6.0 R7-4 ①：跳过探活不通的节点。否则每个 region 都要在这个
		// 尚未被判 DOWN 的失联节点上白等一次 dialTimeout(3s)，85 个 region
		// 就是 20s+ 的纯空等（20261213 现场多数派写 20889ms 的主因）。
		if !e.reachableCached(n.ID) {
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
		return &SQLError{Msg: fmt.Sprintf("no live data copy for region %d (node %s down)", rg.RegionID, downID)}
	}
	// 目标为本节点：仅更新路由归属 + 落盘 + 广播（携带新 regionEpoch）。
	if target == e.selfID {
		if srcID != e.selfID {
			if err := e.putLocalRows(srcRows); err != nil {
				return err
			}
		}
		updated := rg
		updated.Node = e.selfID
		updated.Local = false
		updated.RegionEpoch = regionEpoch
		// 回本节点接管同样要记录接管来源（原主 downID）：P3 原主恢复 UP 后
		// HandleNodeUp 依据 SourceOwner 触发 tryRejoinAsFollower 自动回迁；
		// 漏记会导致原主恢复后 owner 永不归还（数据仅靠 join 同步追平）。
		updated.SourceOwner = downID
		if err := e.router.SetRegionNodeEpochSource(rg.RegionID, e.selfID, regionEpoch, downID); err != nil {
			return err
		}
		if err := e.persistRegions(); err != nil {
			return err
		}
		e.recordRegionEpochOwner(rg.RegionID, clusterEpoch, regionEpoch, e.selfID)
		// P9：本机接管成功 → 推进集群轨归属纪元（term=本次接管使用的
		// clusterEpoch）。此后本机写路径按该 term 获得授权；若后续收到更高
		// 纪元的归属消息，本机归属被收回、写入随即被 fencing 拒绝。
		// NEW-3：仅在接管真正落地且本机即该 region owner 时才上报归属
		// （v1.20.x 无条件 selfOwns=true 是历史误授/永久 fence 的根因）。
		e.notifyLocalTakeover(rg.RegionID, clusterEpoch)
		// v2.6.0 R7-4 ②：归属已在本地落定并持久化，通知环节失败不得判失败。
		return e.broadcastRouteViewEpochDegraded([]sharding.RegionInfo{updated}, nil, clusterEpoch,
			"failover-takeover-local:"+fmt.Sprintf("%d", rg.RegionID))
	}
	// 远端目标：构建权威路由视图（同 failoverRegion，补充显式化本地归属）。
	regions := e.router.AllRegions()
	for i := range regions {
		if regions[i].RegionID == rg.RegionID {
			regions[i].Node = target
			regions[i].Local = false
			regions[i].RegionEpoch = regionEpoch
		} else if regions[i].Node == "" {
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
	// 推送数据 + 路由视图（携带 clusterEpoch + regionEpoch），接收端校验通过才更新。
	if err := e.mgr.PushRegionEpoch(target, rg, srcRows, regions, srcID, clusterEpoch); err != nil {
		return err
	}
	if err := e.router.SetRegionNodeEpochSource(rg.RegionID, target, regionEpoch, downID); err != nil {
		return err
	}
	if err := e.persistRegions(); err != nil {
		return err
	}
	e.recordRegionEpochOwner(rg.RegionID, clusterEpoch, regionEpoch, target)
	updated := rg
	updated.Node = target
	updated.Local = false
	updated.RegionEpoch = regionEpoch
	updated.SourceOwner = downID
	// v2.6.0 R7-4 ②：远端推送已成功、本机路由与持久化均已落定，收尾广播失败
	// 不得回抛成候选失败（否则上层换下一个候选再付一次广播超时）。
	return e.broadcastRouteViewEpochDegraded([]sharding.RegionInfo{updated}, nil, clusterEpoch,
		"failover-takeover-remote:"+fmt.Sprintf("%d", rg.RegionID))
}

// regionHoldsLocalTarget 判断 target 节点是否真实持有 region rg 键空间数据。
// target == 本节点：直接 regionHoldsLocal；否则经 QUERY_REQ 扫描远端键空间。
// 返回 (true, nil) 表示持有；(false, nil) 表示未持有（不视为错误）；
// 远端联系不上返回 isNodeUnreachable 错误——v2.0.9 R2 F1-b 起「不可达」不再
// 折算成「未持有」，避免把失联误判成无副本。
func (e *Executor) regionHoldsLocalTarget(rg sharding.RegionInfo, target string) (bool, error) {
	if target == e.selfID {
		return e.regionHoldsLocal(rg)
	}
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	pairs, err := e.scanRegionRows(target, start, end)
	if err != nil {
		// 远端不可达/扫描失败：与「未持有」严格区分（F1-b ①），
		// 调用方按「节点联系不上」处理（跳过候选 / 冷却重试 / 上抛真错误）。
		// 打点按节点限频（F1-b ②），避免失联节点在每轮探测里刷屏。
		e.logNodeUnreachableRateLimited("holds", target, rg.RegionID, err)
		return false, errNodeUnreachable(target, rg.RegionID, err)
	}
	return len(pairs) > 0, nil
}

// errRegionNotHeld 表示目标候选未持有 region 键空间（跳过候选信号）。
type errRegionNotHeldError struct {
	rid    storage.ID
	target string
}

func (e *errRegionNotHeldError) Error() string {
	return fmt.Sprintf("sql: region %d not held by candidate %s", e.rid, e.target)
}

func errRegionNotHeld(rid storage.ID, target string) error {
	return &errRegionNotHeldError{rid: rid, target: target}
}

func isHeldElsewhere(err error) bool {
	_, ok := err.(*errRegionNotHeldError)
	return ok
}

// broadcastRegionViewEpoch 带 clusterEpoch 的路由变更广播（P1）：
// 与 broadcastRegionView 相同，但经 BroadcastRegionsEpoch 携带 epoch，
// 接收端校验通过才更新路由（防旧分区广播覆盖新视图）。
func (e *Executor) broadcastRegionViewEpoch(routes []sharding.RegionInfo, deleteIDs []storage.ID, clusterEpoch uint64) error {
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
	return e.mgr.BroadcastRegionsEpoch(out, deleteIDs, e.selfID, clusterEpoch)
}
