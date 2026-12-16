package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅。
//
// v2.6.0 R7-5（后半）：写路径远端 owner 可达性前置快判。
//
// 背景：R7-3 已把"owner 可达性快判"接到读路径（resolveOwnerForRead），但写路径
// 仍缺这一层。隔离现场实测（scripts/ha_inject，2026-12-13 22:05 / 22:08）少数派
// 节点写远端 region 需要 6292ms / 23791ms 才返回 CLUSTER_MINORITY：原因不是语义
// 错，而是写进入 2PC 后逐键拨号（dialTimeout 3s）+ 协议层 ACK 等待逐步累加。
//
// 本模块在 groupOps 组装远端组之前，对远端 owner 做一次带缓存的 TCP 快判
// （ownerProbeTimeout=300ms，结论按节点缓存 ownerProbeTTL=2s）：明确不可达时立刻
// 返回 REGION_OWNER_UNREACHABLE，并顺带触发后台重指派 kick（复用 R7-3 的
// ownerReachableQuick），使写失败在毫秒级被观测到，而不是等协议层超时。
//
// 约束：
//   - 只判定"远端 owner 这一跳通不通"，不参与归属/epoch 裁决，不改路由；
//   - 开关 ha_write_owner_probe 默认 off（零回归），关闭时本模块完全短路；
//   - 探活结论缓存 2s 且可被 HandleNodeUp 的 forgetReachState 立即失效，网络抖动
//     恢复后写路径自动放行，不会把瞬时抖动固化为长期拒写。

import (
	"fmt"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// haWriteOwnerProbeSpec 注册 ha_write_owner_probe 开关。
func haWriteOwnerProbeSpec() *configSpec {
	return &configSpec{
		key: "ha_write_owner_probe",
		desc: "v2.6.0 R7-5 写路径 owner 快判：写远端 region 前对 owner 做 300ms TCP 探活" +
			"（结论缓存 2s），不可达即毫秒级返回 REGION_OWNER_UNREACHABLE 并 kick 重指派（默认 off 零回归）",
		def: "off",
		apply: func(e *Executor, v string) error {
			on, err := haParseBool(v)
			if err != nil {
				return &SQLError{Msg: "invalid value for ha_write_owner_probe: " + v + " (expected on/off)"}
			}
			e.SetWriteOwnerProbe(on)
			return nil
		},
		read: func(e *Executor) string {
			return boolValStr(e.WriteOwnerProbeEnabled())
		},
	}
}

func init() {
	ensureHAConfigSpecs()
	configSpecs = append(configSpecs, haWriteOwnerProbeSpec())
}

// SetWriteOwnerProbe 打开/关闭写路径 owner 快判。
func (e *Executor) SetWriteOwnerProbe(on bool) {
	e.writeProbeMu.Lock()
	e.writeProbeOn = on
	e.writeProbeMu.Unlock()
}

// WriteOwnerProbeEnabled 返回开关是否打开（配置真值）。
func (e *Executor) WriteOwnerProbeEnabled() bool {
	e.writeProbeMu.Lock()
	on := e.writeProbeOn
	e.writeProbeMu.Unlock()
	return on
}

// ownerProbeActive 判定快判是否实际生效：开关打开 + 已装配集群管理器 + 集群内有
// 其它节点。任一不满足都直接放行（单机/未接线场景保持历史行为）。
func (e *Executor) ownerProbeActive() bool {
	if !e.WriteOwnerProbeEnabled() {
		return false
	}
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return false
	}
	return true
}

// ownerProbeWriteAuth 写路径远端 owner 快判。返回 nil 表示放行；返回错误表示
// owner 明确不可达，调用方应直接拒写。
func (e *Executor) ownerProbeWriteAuth(rid storage.ID, owner string) error {
	if owner == "" || owner == e.selfID {
		return nil
	}
	if !e.ownerProbeActive() {
		return nil
	}
	if e.ownerReachableQuick(owner) {
		return nil
	}
	return &SQLError{Code: ErrCodeRegionOwnerUnreachable, Msg: fmt.Sprintf(
		"write to region %d rejected: region owner %q unreachable (fast probe, %s); retry shortly, failover is being kicked",
		rid, owner, "300ms")}
}
