package sql

import (
	"log"
	"net"
	"strings"
	"time"
)

// v2.6.0 R7-3：写/读路径上的 owner 可达性前置快判。
//
// 问题（20261213 18:44 真机，quorum off + fence_hardening on）：
// 隔离 node-b 的 7788/7789/7791/3307 后，经 node-a 写 p3ctl.t1 阻塞 20889ms，
// 最终返回 remote region unavailable（region 9223372036854776449，owner node-b，
// dial tcp 192.168.100.202:7791: i/o timeout）。耗时构成是"每个键访问各等一次
// 协议层 dial 超时（dialTimeout=3s）+ 唯一性检查/索引键多键累加"，而此期间
// 多数派（node-a、node-c）实际存活、region 数据在本机也有副本，属于纯粹的
// 慢路径阻塞：既没有快速给出可操作错误，也没有让多数派侧继续服务。
//
// 修复意图（本文件）：
//  1. 解析出远端 owner 后，先做一次 300ms 短探活（TCP 连 owner 集群端口）；
//  2. 探活结果按节点缓存 2s，同一条语句里后续键直接短路，不再逐键等 3s；
//  3. 探活不通过即明确报"owner 不可达"，并把重指派（FailoverDownNode）挪到
//     后台异步执行（限频），让下一轮语句在 owner 已切换后恢复正常写入。
//
// 约束：探活只用于"提前判定明显不通的 owner"，不影响任何归属裁决本身——
// 归属仍由 router/FailoverDownNode/quorum 决定，本文件不写任何 owner/epoch。
const (
	// ownerProbeTimeout owner 短探活超时。取 300ms：同机房内 TCP 握手量级为
	// 亚毫秒到毫秒，300ms 足以容纳一次正常的握手与轻微抖动，又远小于协议层
	// dialTimeout(3s)，可把"明显不通"在首个键上判定出来。
	ownerProbeTimeout = 300 * time.Millisecond
	// ownerProbeTTL 探活结果缓存时长。写语句内多键访问集中在毫秒级，缓存 2s
	// 足以覆盖一条语句与紧随其后的重试；过期后重新探测，避免把"刚恢复"的
	// owner 长期判为不通。
	ownerProbeTTL = 2 * time.Second
	// ownerKickInterval 同一 owner 触发后台重指派的最小间隔，防止高频语句
	// 反复拉起 FailoverDownNode 整轮扫描。
	ownerKickInterval = 10 * time.Second
)

// reachEntry 单节点的探活结果缓存项。
type reachEntry struct {
	ok bool
	at time.Time
}

// reachableCached 带缓存的纯探活判定（不触发后台重指派）。
//   - 本机 / 空节点 / 未装配集群管理器：直接视为可达（不参与判定）；
//   - 缓存未过期：直接返回缓存结论；
//   - 否则对节点集群链路地址做 ownerProbeTimeout 的 TCP 探活并写缓存；
//   - 地址未知：不断言不可达，与旧链路行为保持一致（交给真实 RPC 判定）。
//
// v2.6.0 R7-4：从 ownerReachableQuick 中抽出。failover 的逐 region / 逐节点
// 循环已持有 failoverMu，若在那里 kick 后台重指派只会堆积无意义的等待，
// 故区分"只判定"（本函数）与"判定 + 后台重指派"（ownerReachableQuick）。
// reachableCached 与 ownerReachableQuick 共用同一份判定与缓存，区别只在于
// 前者不产生副作用（不打 owner probe failed 日志、不触发后台 failover）——
// failover/balance/广播等路径本身在处理重指派，不能在探活失败时再 kick 一次。
//
// e.reachProbe 为可注入探活实现（nil 时用真实 probeTCPAddr）：
// 单元测试用它把「可达性」与「协议层 dial」解耦，避免本地 127.0.0.1 端口
// 不可监听把候选整片筛掉，覆盖不到 holds/错误传播等既有语义。
func (e *Executor) reachableCached(node string) bool {
	if e.mgr == nil || node == "" || node == e.selfID {
		return true
	}
	now := time.Now()
	e.reachMu.Lock()
	if ent, ok := e.reachCache[node]; ok && now.Sub(ent.at) < ownerProbeTTL {
		okv := ent.ok
		e.reachMu.Unlock()
		return okv
	}
	e.reachMu.Unlock()

	addr, err := e.mgr.NodeAddr(node)
	if err != nil || addr == "" {
		// 地址未知：不在这里下结论，交给真实 RPC 去判失败。
		return true
	}
	reachable := true
	if e.reachProbe != nil {
		reachable = e.reachProbe(addr, ownerProbeTimeout) == nil
	} else {
		reachable = probeTCPAddr(addr, ownerProbeTimeout)
	}

	e.reachMu.Lock()
	if e.reachCache == nil {
		e.reachCache = make(map[string]reachEntry)
	}
	e.reachCache[node] = reachEntry{ok: reachable, at: now}
	e.reachMu.Unlock()
	return reachable
}

// SetReachProbe 注入可达性探活实现（仅测试使用）。
func (e *Executor) SetReachProbe(fn func(addr string, timeout time.Duration) error) {
	e.reachProbe = fn
}

// ownerReachableQuick 判断远端 owner 是否可达（带 2s 缓存）。
// 在 reachableCached 之上补两件事：不可达时的节点级日志、以及后台重指派 kick。
//
// 返回 false 时调用方应快速失败，而不是把请求发出去等 dial 超时。
func (e *Executor) ownerReachableQuick(node string) bool {
	if e.reachableCached(node) {
		return true
	}
	addr, _ := e.mgr.NodeAddr(node)
	log.Printf("sql: owner probe failed node=%s addr=%s timeout=%s (fast-fail this statement, failover moved to background)", node, addr, ownerProbeTimeout)
	e.kickAsyncFailover(node)
	return false
}

// probeTCPAddr 对 addr 做一次带超时的 TCP 探活。addr 缺少端口时按默认集群
// 链路端口补齐（防御性处理，正常 NodeAddr 已含端口）。
func probeTCPAddr(addr string, timeout time.Duration) bool {
	target := addr
	if !strings.Contains(target, ":") {
		target = net.JoinHostPort(target, "7791")
	}
	conn, err := net.DialTimeout("tcp", target, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// kickAsyncFailover 后台触发一次 owner 重指派（FailoverDownNode 幂等且自带
// quorum 前置校验：quorum 不足时它只记日志不搬数据，不会造成脑裂）。
// 这里只负责限频与异步化，避免写语句被整轮 region 扫描拖慢。
func (e *Executor) kickAsyncFailover(node string) {
	if e.mgr == nil || node == "" || node == e.selfID {
		return
	}
	now := time.Now()
	e.reachMu.Lock()
	if e.reachKick == nil {
		e.reachKick = map[string]time.Time{}
	}
	if last, ok := e.reachKick[node]; ok && now.Sub(last) < ownerKickInterval {
		e.reachMu.Unlock()
		return
	}
	e.reachKick[node] = now
	e.reachMu.Unlock()

	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("sql: owner failover kick panic node=%s: %v", node, r)
			}
		}()
		moved, err := e.FailoverDownNode(node)
		if err != nil {
			log.Printf("sql: owner failover kick node=%s moved=%d err=%v", node, moved, err)
			return
		}
		log.Printf("sql: owner failover kick node=%s moved=%d", node, moved)
	}()
}

// resetReachCache 清空探活缓存（节点回 UP / 配置切换 / 测试使用）。
func (e *Executor) resetReachCache() {
	e.reachMu.Lock()
	e.reachCache = nil
	e.reachKick = nil
	e.reachMu.Unlock()
}

// forgetReachState 丢弃单个节点的探活结论与 kick 限频。
// 节点重新 UP（心跳恢复、重启回来）时必须调用：缓存里的「不可达」只在
// ownerProbeTTL 窗口内有效，跨过一次 UP 事件就已成陈旧结论，继续沿用会
// 把一个刚恢复的 owner 当成失联节点快速拒读/拒写。
func (e *Executor) forgetReachState(node string) {
	if node == "" {
		return
	}
	e.reachMu.Lock()
	delete(e.reachCache, node)
	delete(e.reachKick, node)
	e.reachMu.Unlock()
}
