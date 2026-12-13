package sql

// v2.6.0 R1/R2 收口：fencing 强化开启时，节点级分区拒写不再依赖
// ha_quorum_enabled，少数派写入在写入口即以 CLUSTER_MINORITY 快速拒写。
//
// 缺口复现口径（20261213 三机 quorum 隔离复测 D 组）：
//   - 配置 ha_quorum_enabled=off + P3 四开关 on；
//   - 完整隔离 202（DROP 7788/7789/7791）后写 202，rc=124、elapsed≈30s，
//     写最终未提交，但客户端拿到的是超时而非可识别的拒写错误。
// 根因：partitionWriteFenceOn() 只看 ha_write_route_enforce / ha_quorum_enabled，
// 两者皆 off 时写入口不做节点级分区授权，少数派写一路走到转发/2PC 阶段
// 干等复制超时。
//
// 用例覆盖：
//   - TestR1FenceHardeningEnablesMinorityFence：hardening on + 少数派 →
//     groupOps 入口返回 CLUSTER_MINORITY（快照口径，零 IO），计数递增。
//   - TestR1FenceHardeningOffKeepsZeroRegression：hardening off + 少数派 →
//     与 v1.20.0 C5 行为一致，仍然放行（默认生产配置零回归）。
//   - TestR1FenceHardeningMajorityStillWrites：hardening on + 多数派 →
//     分区授权放行，不影响正常写入。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// newR1Executor 构造 R1 场景执行器：quorum 关闭、P3 fence_hardening 可开关、
// 三分量集群（本机 + 两个远端 peer），探活结果由 minority 控制。
func newR1Executor(t *testing.T, hardening bool, minority bool) *Executor {
	t.Helper()
	cfg := &fakeCfg{epoch: true, quorum: false}
	e := newP1Executor(&fakeEpochSrc{known: 1}, &fakeQuorum{}, cfg, "node-a")

	stub := newElectionStub()
	stub.on["fence_hardening"] = hardening
	e.SetElectionHardeningSetter(stub)

	e.mgr = cluster.NewManager("node-a")
	e.mgr.RegisterPeer("node-b", "127.0.0.1:1")
	e.mgr.RegisterPeer("node-c", "127.0.0.1:2")
	// 少数派：两个远端均不可达（本机恒计 1 → 1/3，未达 n/2+1）。
	e.mgr.SetProber(func(string) bool { return !minority })
	return e
}

// TestR1FenceHardeningEnablesMinorityFence fence_hardening on 时，
// quorum 关闭也不影响少数派拒写：groupOps 入口直接 CLUSTER_MINORITY。
func TestR1FenceHardeningEnablesMinorityFence(t *testing.T) {
	e := newR1Executor(t, true, true)

	err := e.partitionMinorityWriteAuth()
	if err == nil {
		t.Fatal("hardening on + minority: partition write auth must reject")
	}
	sq, ok := err.(*SQLError)
	if !ok {
		t.Fatalf("error type = %T, want *SQLError", err)
	}
	if sq.Code != ErrCodeClusterMinority {
		t.Fatalf("error code = %q, want %q", sq.Code, ErrCodeClusterMinority)
	}

	// 写批次入口同样被拦（分区授权在 2PC 组装之前）。
	_, _, err = e.groupOps([]kvOp{localOp(1, "k1")})
	if err == nil {
		t.Fatal("hardening on + minority: groupOps must reject")
	}
	if sq, ok := err.(*SQLError); !ok || sq.Code != ErrCodeClusterMinority {
		t.Fatalf("groupOps error = %v, want code %q", err, ErrCodeClusterMinority)
	}
	if got := e.PartitionMinorityFencedCount(); got < 2 {
		t.Fatalf("fenced count = %d, want >= 2", got)
	}
}

// TestR1FenceHardeningOffKeepsZeroRegression hardening off 时维持 C5 原口径：
// quorum 关闭 + 少数派 仍然放行（未改变默认配置行为）。
func TestR1FenceHardeningOffKeepsZeroRegression(t *testing.T) {
	e := newR1Executor(t, false, true)

	if e.partitionWriteFenceOn() {
		t.Fatal("hardening off + quorum off: partition write fence must stay off")
	}
	if err := e.partitionMinorityWriteAuth(); err != nil {
		t.Fatalf("hardening off: partition write auth must pass, got %v", err)
	}
	if got := e.PartitionMinorityFencedCount(); got != 0 {
		t.Fatalf("fenced count = %d, want 0", got)
	}
}

// TestR1FenceHardeningMajorityStillWrites hardening on 但集群健康（多数派可达）
// 时不得误拒：分区授权放行。
func TestR1FenceHardeningMajorityStillWrites(t *testing.T) {
	e := newR1Executor(t, true, false)

	if !e.partitionWriteFenceOn() {
		t.Fatal("hardening on: partition write fence must be enabled")
	}
	if err := e.partitionMinorityWriteAuth(); err != nil {
		t.Fatalf("majority reachable: write must pass, got %v", err)
	}
	if got := e.PartitionMinorityFencedCount(); got != 0 {
		t.Fatalf("fenced count = %d, want 0", got)
	}
}
