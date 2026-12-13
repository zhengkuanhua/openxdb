package sql

// v2.6.0 R2 收口：语句级集群轨 fencing 与写入口分区授权在
// ha_quorum_enabled=off + ha_fence_hardening=on 时同样生效。
//
// 真机缺口（20261213 E 组，R1 修复部署后仍 rc=124/elapsed≈40s）说明：只把
// partitionWriteFenceOn 挂到选举开关还不够，语句级 clusterFenceEnabled 仍以
// quorum 为唯一入口条件，且 SQL 侧存在"配置已 persisted on、但
// ElectionFlagSetter 未装配/未应用"的读不到真值问题。
//
// 本组用例固定两条硬约束：
//   - 配置真值（FenceHardeningEnabled）为 on 即必须生效，不依赖 setter 装配；
//   - 少数派判定必须在写入口完成，返回可识别拒写错误而非超时。
//
// 用例覆盖：
//   - TestR2ClusterFenceEnabledByHardening：quorum off + hardening on →
//     语句级 fence 启用；hardening off → 维持零回归不拦截。
//   - TestR2StatementFenceRejectsMinorityWithoutQuorum：quorum off + hardening
//     on + 少数派 → clusterFenceCheck 返回 p3FencedPrefix 拒写错误。
//   - TestR2FenceHardeningConfigFallback：setter 未开而配置真值为 on →
//     partitionWriteFenceOn 仍为 true。

import (
	"strings"
	"testing"
)

// r2FenceCfg HAConfigSetter + fenceHardeningConfig 双实现：模拟"配置已
// persisted on，但选举开关 setter 未把值交到 SQL 层"的真机状态。
type r2FenceCfg struct {
	*fakeCfg
	fence bool
}

func (c *r2FenceCfg) FenceHardeningEnabled() bool { return c.fence }

// TestR2ClusterFenceEnabledByHardening 语句级 fence 的启用条件不再只认 quorum。
func TestR2ClusterFenceEnabledByHardening(t *testing.T) {
	on := newR1Executor(t, true, true)
	if !on.clusterFenceEnabled() {
		t.Fatal("hardening on + quorum off: clusterFenceEnabled must be true")
	}

	off := newR1Executor(t, false, false)
	if off.clusterFenceEnabled() {
		t.Fatal("hardening off + quorum off: clusterFenceEnabled must stay false（零回归）")
	}
}

// TestR2StatementFenceRejectsMinorityWithoutQuorum 语句级 fence 在 quorum 关闭时
// 必须按分区快照拒写，返回统一前缀错误而非把请求放到复制阶段。
func TestR2StatementFenceRejectsMinorityWithoutQuorum(t *testing.T) {
	e := newR1Executor(t, true, true)

	err := e.clusterFenceCheck()
	if err == nil {
		t.Fatal("hardening on + minority + quorum off: statement fence must reject")
	}
	sq, ok := err.(*SQLError)
	if !ok {
		t.Fatalf("error type = %T, want *SQLError", err)
	}
	if !strings.Contains(sq.Msg, p3FencedPrefix) {
		t.Fatalf("error msg = %q, want prefix %q", sq.Msg, p3FencedPrefix)
	}
	if sq.Code != ErrCodeClusterMinority {
		t.Fatalf("error code = %q, want %q", sq.Code, ErrCodeClusterMinority)
	}

	// 多数派侧不受影响。
	okE := newR1Executor(t, true, false)
	if err := okE.clusterFenceCheck(); err != nil {
		t.Fatalf("hardening on + majority: statement fence must pass, got %v", err)
	}
}

// TestR2FenceHardeningConfigFallback setter 读不到时按配置真值兜底生效。
func TestR2FenceHardeningConfigFallback(t *testing.T) {
	e := newR1Executor(t, false, true) // setter 显示 off
	e.haCfg = &r2FenceCfg{fakeCfg: &fakeCfg{epoch: true, quorum: false}, fence: true}

	if !e.fenceHardeningOn() {
		t.Fatal("config truth on: fenceHardeningOn must be true even if setter says off")
	}
	if !e.partitionWriteFenceOn() {
		t.Fatal("config truth on: partitionWriteFenceOn must be true")
	}
	if !e.clusterFenceEnabled() {
		t.Fatal("config truth on: clusterFenceEnabled must be true")
	}
	if err := e.partitionMinorityWriteAuth(); err == nil {
		t.Fatal("config truth on + minority: partition write auth must reject")
	}

	// 两路皆 off → 维持零回归。
	z := newR1Executor(t, false, true)
	z.haCfg = &r2FenceCfg{fakeCfg: &fakeCfg{epoch: true, quorum: false}, fence: false}
	if z.fenceHardeningOn() || z.partitionWriteFenceOn() {
		t.Fatal("hardening fully off: must keep zero regression")
	}
}
