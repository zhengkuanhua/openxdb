package sql

// v2.6.0 R7-4：failover 路径上的两处慢放大点修复（R7 收口）。
//
// 现场（20261213，quorum off + fence_hardening on，隔离 node-b 的
// 7788/7789/7791/3307）：
//   - node-a 多数派写 p3ctl.t1 仍需 20889ms 才返回失败，隔离恢复瞬间另有
//     5321ms 的慢成功；R7-3 的 owner 快判没有在这条链路上生效；
//   - node-a/node-c 日志里大量
//     `failover candidate node-c (addr=192.168.100.203:7791)
//     [addr-mismatch: dial=192.168.100.202:7791] failed`，
//     候选名与被拨号的目标不是同一个节点。
//
// 根因（两处，都在 failoverRegionP1Plan → tryFailoverTargetP1 内）：
//
//   ① 逐 region 数据源扫描不跳不可达节点。scanRegionRows 会对 ListNodes 里
//   每个非 DOWN 节点发起远端扫描；被隔离节点在心跳判 DOWN 之前仍留在表里，
//   每个 region 都要在它身上白等一次协议层 dialTimeout(3s)。85 个 region
//   就是一串 3s 累加，这是 20s+ 的主体。
//
//   ② 收尾的进度广播失败被当成"候选失败"。tryFailoverTargetP1 末尾
//   broadcastRegionViewEpoch → BroadcastRegionsEpoch 是**全体广播**，必然
//   含被隔离节点，失败即返回 error；而此时本机路由/落盘/epoch 记录都已落地
//   （接管实际已成功）。上层据此判候选失败 → 换下一个候选 → 每个候选再付
//   一次广播 3s，直到候选耗尽，写路径拿到 firstRealErr 后才重试。
//   日志里的 [addr-mismatch] 正是指向这条：候选是 node-c，失败错误里的拨号
//   目标却是 node-b（广播撞上了隔离节点），不是注册表地址错乱。
//
// 修复：
//   - failoverTargetProbe：候选目标先做 ownerProbeTimeout(300ms) 探活（结果
//     按节点缓存 2s），不通即返回 isNodeUnreachable，上层快速换候选；
//   - 数据源扫描跳过探活不通的节点，不再逐 region 付 3s；
//   - broadcastRouteViewEpochDegraded：归属已本地落定，广播失败不判失败。
//     存在探活不通的对端时不再发起全体增量广播（否则每次都要等它一次 dial），
//     改为登记待补推 + 由整轮末尾的全量权威广播补齐；非整轮入口走后台限频补推。

import (
	"fmt"
	"log"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// viewRepairMinInterval 非整轮入口的权威视图补推最小间隔。
const viewRepairMinInterval = 3 * time.Second

// unreachableRemotePeers 返回当前探活不通的远端节点（升序无关，仅用于判定与日志）。
// 用于在发起"全体广播"之前判断是否会撞上失联对端而空等 dial 超时。
func (e *Executor) unreachableRemotePeers() []string {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return nil
	}
	var out []string
	for _, n := range e.mgr.ListNodes() {
		if n.ID == "" || n.ID == e.selfID {
			continue
		}
		if e.reachableCached(n.ID) {
			continue
		}
		out = append(out, n.ID)
	}
	return out
}

// failoverTargetProbe 候选目标可达性前置判定（R7-4 ①）。
// 探活不通时返回 isNodeUnreachable 错误，调用方按"节点联系不上"跳过该候选，
// 不再让 holdsRegion 在协议层 dialTimeout 上白等 3s。
func (e *Executor) failoverTargetProbe(target string, rid storage.ID) error {
	if e.mgr == nil || target == "" || target == e.selfID {
		return nil
	}
	if e.reachableCached(target) {
		return nil
	}
	addr, _ := e.mgr.NodeAddr(target)
	cause := fmt.Errorf("tcp probe %s failed within %s (no rpc attempted)", addr, ownerProbeTimeout)
	log.Printf("sql: failover candidate %s fast-skipped for region %d: %v", target, rid, cause)
	return errNodeUnreachable(target, rid, cause)
}

// broadcastRouteViewEpochDegraded 带降级的 failover 进度广播（R7-4 ②）。
//
// 语义前提：调用点已把归属变更落到本机路由与持久化，广播只是"通知对端"。
// 因此广播失败绝不回滚、也不得作为候选失败上抛——否则一次失联对端就会让
// 已成功的接管被判失败，触发逐候选重试的 3s × N 空等。
//
// 分支：
//   - 无不可达对端：按原样发增量广播（失败照旧上抛，属真实异常）；
//   - 有不可达对端：跳过全体增量广播（它必然要等失联对端一次 dial），
//     给失联对端登记待补推，并（限频）后台补一次全量权威视图——可达对端
//     拿到的是语义更强的全量归属快照。
func (e *Executor) broadcastRouteViewEpochDegraded(routes []sharding.RegionInfo, deleteIDs []storage.ID, clusterEpoch uint64, reason string) error {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return nil
	}
	unreachable := e.unreachableRemotePeers()
	if len(unreachable) == 0 {
		return e.broadcastRegionViewEpoch(routes, deleteIDs, clusterEpoch)
	}
	for _, n := range unreachable {
		e.recordRouteViewPending(n)
	}
	log.Printf("sql: failover route broadcast degraded reason=%s unreachable=%v regions=%d (ownership already committed locally, authoritative view retry scheduled)", reason, unreachable, len(routes))
	e.scheduleAuthoritativeViewRepair(reason)
	return nil
}

// scheduleAuthoritativeViewRepair 后台补推一次全量权威归属视图（R7-4，限频）。
// 整轮 FailoverDownNode 末尾本身会做一次全量广播，这里主要兜住走单 region
// 重指派入口的场景；viewRepairMinInterval 内只跑一次，避免逐 region 放大。
func (e *Executor) scheduleAuthoritativeViewRepair(reason string) {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return
	}
	now := time.Now()
	e.viewRepairMu.Lock()
	if !e.viewRepairAt.IsZero() && now.Sub(e.viewRepairAt) < viewRepairMinInterval {
		e.viewRepairMu.Unlock()
		return
	}
	e.viewRepairAt = now
	e.viewRepairMu.Unlock()

	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("sql: authoritative view repair panic reason=%s: %v", reason, r)
			}
		}()
		if _, err := e.broadcastAuthoritativeRouteView(reason); err != nil {
			log.Printf("sql: authoritative view repair reason=%s err=%v", reason, err)
		}
	}()
}
