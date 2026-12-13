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

// ownerReachableQuick 判断远端 owner 是否可达（带 2s 缓存）。
//   - 本机 / 空 owner / 未装配集群管理器：直接视为可达（不参与判定）；
//   - 缓存未过期：直接返回缓存结论；
//   - 否则对 owner 集群链路地址做 ownerProbeTimeout 的 TCP 探活并写缓存。
//
// 返回 false 时调用方应快速失败，而不是把请求发出去等 dial 超时。
func (e *Executor) ownerReachableQuick(node string) bool {
	if e.mgr == nil || node == "" || node == e.selfID {
		return true
	}
	now := time.Now()
	e.reachMu.Lock()
	if ent, ok := e.reachCache[node]; ok && now.Sub(ent.at) < ownerProbeTTL {
		ok := ent.ok
		e.reachMu.Unlock()
		return ok
	}
	e.reachMu.Unlock()

	addr, err := e.mgr.NodeAddr(node)
	if err != nil || addr == "" {
		// 地址未知：不据此断言不可达，交给原有链路逻辑判定。
		return true
	}
	ok := probeTCPAddr(addr, ownerProbeTimeout)

	e.reachMu.Lock()
	if e.reachCache == nil {
		e.reachCache = map[string]reachEntry{}
	}
	e.reachCache[node] = reachEntry{ok: ok, at: now}
	e.reachMu.Unlock()

	if !ok {
		log.Printf("sql: owner probe failed node=%s addr=%s timeout=%s (fast-fail this statement, failover moved to background)", node, addr, ownerProbeTimeout)
		e.kickAsyncFailover(node)
	}
	return ok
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
