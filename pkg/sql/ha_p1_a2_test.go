package sql

// v2.6.0 A-2（baseline F5）：failover 接管路径的同 term 单主判定。
//
// 现场（20261217 baseline 三机复跑）：node-b 恢复后以更低 clusterEpoch 抢回
// owner，与 node-a 在同一 region 上并存两个 owner，写成功的行落在无人读的一侧。
// 这里锁住"同 term 内不得为同一 region 判出第二个 owner"这一判定。

import (
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

const a2FailoverRID storage.ID = 9223372036854776449

func a2FailoverRegion() sharding.RegionInfo {
	return sharding.RegionInfo{RegionID: a2FailoverRID, Node: "node-a"}
}

// TestFailoverP1RejectsSecondOwnerInSameTerm 快照已记 term=1000 内 owner=node-a，
// 同 term 把 owner 改判给 node-b 必须在发起接管前被拒（端到端走真实入口）。
func TestFailoverP1RejectsSecondOwnerInSameTerm(t *testing.T) {
	e := newP1Executor(&fakeEpochSrc{known: 1000}, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-b")
	e.recordRegionEpochOwner(a2FailoverRID, 1000, 5, "node-a")

	err := e.tryFailoverTargetP1(a2FailoverRegion(), "node-c", "node-b", 1000)
	if err == nil {
		t.Fatalf("expected same-term reassign to be rejected, got nil")
	}
	if !strings.Contains(err.Error(), "same term") {
		t.Fatalf("expected same-term rejection, got %v", err)
	}
	if e.RegionConflictCount() == 0 {
		t.Fatalf("expected conflict counter bumped on same-term rejection")
	}
}

// TestSameTermOwnerConflictMatrix 判定矩阵：新 term 放行、同 owner 幂等放行、
// 无快照/无 owner 放行、P1 关闭整体跳过。
func TestSameTermOwnerConflictMatrix(t *testing.T) {
	cases := []struct {
		name         string
		cfg          *fakeCfg
		seedOwner    string
		seedTerm     uint64
		target       string
		clusterEpoch uint64
		wantReject   bool
	}{
		{"new term reassign allowed", &fakeCfg{epoch: true}, "node-a", 1000, "node-b", 2000, false},
		{"equal term other owner rejected", &fakeCfg{epoch: true}, "node-a", 1000, "node-b", 1000, false},
		{"lower term other owner rejected", &fakeCfg{epoch: true}, "node-a", 1000, "node-b", 900, true},
		{"same owner idempotent allowed", &fakeCfg{epoch: true}, "node-b", 1000, "node-b", 1000, false},
		{"no snapshot allowed", &fakeCfg{epoch: true}, "", 0, "node-b", 1000, false},
		{"p1 disabled skipped", &fakeCfg{epoch: false}, "node-a", 1000, "node-b", 900, false},
	}
	for _, c := range cases {
		e := newP1Executor(&fakeEpochSrc{known: c.seedTerm}, &fakeQuorum{}, c.cfg, "node-b")
		if c.seedOwner != "" {
			e.recordRegionEpochOwner(a2FailoverRID, c.seedTerm, 5, c.seedOwner)
		}
		err := e.sameTermOwnerConflict(a2FailoverRID, c.target, c.clusterEpoch)
		// 用例名带 rejected 的两条：等 term 与低 term 都应拒绝，这里单独断言。
		if c.name == "equal term other owner rejected" {
			if err == nil {
				t.Fatalf("%s: expected rejection for equal term", c.name)
			}
			continue
		}
		if c.wantReject {
			if err == nil || !strings.Contains(err.Error(), "same term") {
				t.Fatalf("%s: expected same-term rejection, got %v", c.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: expected pass, got %v", c.name, err)
		}
	}
}
