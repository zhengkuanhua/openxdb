package db

// v2.6.0 P3 选举强化的 db 层接线测试：开关解析、默认全关、缺集群时显式报错。
//
// 关注点是"默认关闭 + 不静默降级"：off 档不需要集群即可成功，
// 一旦有开关打开而集群/状态机未装配，必须返回明确错误而不是假装生效。

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// assembleElectionConsensus 在已启动的集群上装配真实一致性状态机，
// 用于验证"配置层先 SET、状态机后装配"时开关会被补应用（不静默丢弃）。
func assembleElectionConsensus(t *testing.T, d *DB) *cluster.ConsensusState {
	t.Helper()
	store := cluster.NewFileTermStore(filepath.Join(t.TempDir(), "consensus.term"))
	cs, err := cluster.NewConsensusState("node-test", store)
	if err != nil {
		t.Fatalf("NewConsensusState: %v", err)
	}
	d.ClusterSrv.SetConsensus(cs)
	return cs
}

// TestParseElectionFlagsDefaultOff 空串与非法输入的处理。
func TestParseElectionFlagsDefaultOff(t *testing.T) {
	flags, err := ParseElectionFlags("")
	if err != nil {
		t.Fatalf("空串应解析为全关，实际错误 %v", err)
	}
	if flags.Enabled() {
		t.Fatalf("空串应全关，实际 %s", flags.String())
	}

	if _, err := ParseElectionFlags("prevote=maybe"); err == nil {
		t.Fatalf("非法取值应报错")
	}
	if _, err := ParseElectionFlags("unknown_switch=on"); err == nil {
		t.Fatalf("未知开关应报错")
	}
	if _, err := ParseElectionFlags("prevote"); err == nil {
		t.Fatalf("缺少 =on/off 应报错")
	}
}

// TestParseElectionFlagsAliases 别名与全开形态。
func TestParseElectionFlagsAliases(t *testing.T) {
	flags, err := ParseElectionFlags("ha_election_prevote=on, ha_election_priority=1, ha_owner_lease_self_demote=true, fencing=on")
	if err != nil {
		t.Fatalf("别名解析失败: %v", err)
	}
	if !flags.PreVote || !flags.Priority || !flags.LeaseSelfDemote || !flags.FenceHardening {
		t.Fatalf("四个开关应全部打开，实际 %s", flags.String())
	}
	s := flags.String()
	for _, want := range []string{"prevote=true", "priority=true", "lease_self_demote=true", "fence_hardening=true"} {
		if !strings.Contains(s, want) {
			t.Fatalf("String()=%q 缺少 %q", s, want)
		}
	}

	// 混写：显式 off 覆盖默认，未给出的保持关闭。
	mixed, err := ParseElectionFlags("prevote=on,priority=off")
	if err != nil {
		t.Fatalf("混合解析失败: %v", err)
	}
	if !mixed.PreVote || mixed.Priority || mixed.LeaseSelfDemote || mixed.FenceHardening {
		t.Fatalf("混合解析结果不符: %s", mixed.String())
	}
}

// TestSetElectionFlagsAllOffWithoutCluster off 档不要求集群，且不报错（零行为变化）。
func TestSetElectionFlagsAllOffWithoutCluster(t *testing.T) {
	d := openTestDB(t)
	if err := d.SetElectionHardening(""); err != nil {
		t.Fatalf("全关不应要求集群，实际错误 %v", err)
	}
	if err := d.SetElectionFlags(DefaultElectionFlags()); err != nil {
		t.Fatalf("全关不应要求集群，实际错误 %v", err)
	}
	opts, mounted := d.ElectionHardening()
	if mounted {
		t.Fatalf("未装配集群时不应报告已装配")
	}
	if opts.Enabled() {
		t.Fatalf("未装配集群时应返回全关，实际 %s", opts.String())
	}
}

// TestSetElectionFlagsRequiresCluster 有开关打开但无状态机时必须显式报错。
func TestSetElectionFlagsRequiresCluster(t *testing.T) {
	d := openTestDB(t)
	if err := d.SetElectionHardening("prevote=on"); err == nil {
		t.Fatalf("缺少 cluster consensus 时应报错，不能静默降级")
	} else if !strings.Contains(err.Error(), "ha_election_") {
		t.Fatalf("错误信息应指明开关前缀，实际 %v", err)
	}
	if err := d.SetElectionHardening("bad=on"); err == nil {
		t.Fatalf("非法开关串应报错")
	}
}

// TestSetElectionFlagGranular 逐键切换：SET 一个键不影响其它键（config 层
// ha_election_prevote=on 不能顺手把已开的 ha_fence_hardening 关掉）。
func TestSetElectionFlagGranular(t *testing.T) {
	d := openTestDB(t)
	if _, err := d.StartCluster("127.0.0.1:0"); err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	if err := d.SetElectionFlag("ha_election_prevote", true); err != nil {
		t.Fatalf("开启 prevote: %v", err)
	}
	if err := d.SetElectionFlag("ha_fence_hardening", true); err != nil {
		t.Fatalf("开启 fence_hardening: %v", err)
	}
	flags := d.ElectionFlagValues()
	if !flags.PreVote || !flags.FenceHardening {
		t.Fatalf("两个键应同时生效，实际 %s", flags.String())
	}
	if flags.Priority || flags.LeaseSelfDemote {
		t.Fatalf("未触碰的键应保持关闭，实际 %s", flags.String())
	}
	if !d.ElectionFlagEnabled("ha_election_prevote") || !d.ElectionFlagEnabled("fence_hardening") {
		t.Fatalf("ElectionFlagEnabled 应按别名识别")
	}
	if d.ElectionFlagEnabled("ha_election_priority") {
		t.Fatalf("未开启的键不应报告开启")
	}

	if err := d.SetElectionFlag("ha_election_prevote", false); err != nil {
		t.Fatalf("关闭 prevote: %v", err)
	}
	flags = d.ElectionFlagValues()
	if flags.PreVote {
		t.Fatalf("prevote 应已关闭")
	}
	if !flags.FenceHardening {
		t.Fatalf("关闭 prevote 不应连带关闭 fence_hardening，实际 %s", flags.String())
	}
}

// TestSetElectionFlagUnknownKey 未识别的键名必须报错（拼错键名按开处理会造成事故）。
func TestSetElectionFlagUnknownKey(t *testing.T) {
	d := openTestDB(t)
	if err := d.SetElectionFlag("ha_election_prevot", true); err == nil {
		t.Fatalf("未知键名应报错")
	}
	if err := d.SetElectionFlag("", true); err == nil {
		t.Fatalf("空键名应报错")
	}
	if d.ElectionFlagEnabled("ha_election_prevot") {
		t.Fatalf("未知键不应报告开启")
	}
}

// TestSetElectionFlagRuntimeRequiresCluster 运行期（非启动期）未装配状态机且要开启，
// 必须显式报错；关闭则始终允许。
func TestSetElectionFlagRuntimeRequiresCluster(t *testing.T) {
	d := openTestDB(t)
	err := d.SetElectionFlag("ha_election_prevote", true)
	if err == nil || !strings.Contains(err.Error(), "start cluster first") {
		t.Fatalf("运行期开启应报 start cluster first，实际 %v", err)
	}
	if d.ElectionFlagEnabled("ha_election_prevote") {
		t.Fatalf("报错后不应报告开启")
	}
	if err := d.SetElectionFlag("ha_election_prevote", false); err != nil {
		t.Fatalf("关闭不应要求集群，实际 %v", err)
	}
}

// TestSetElectionFlagPendingThenApply 启动期（persisted.json 应用阶段）挂起，
// StartCluster 装配状态机后补应用——保证"持久化 on 的节点重启后真实生效"。
func TestSetElectionFlagPendingThenApply(t *testing.T) {
	d := openTestDB(t)
	d.beginElectionStartup()
	if err := d.SetElectionFlag("ha_election_prevote", true); err != nil {
		t.Fatalf("启动期应挂起而非报错，实际 %v", err)
	}
	if err := d.SetElectionFlag("ha_election_priority", true); err != nil {
		t.Fatalf("启动期逐键应用应累积，实际 %v", err)
	}
	d.endElectionStartup()

	// 挂起值对读取可见（SHOW CONFIG 回显），但状态机尚未装配。
	flags := d.ElectionFlagValues()
	if !flags.PreVote || !flags.Priority {
		t.Fatalf("启动期挂起值应可读回，实际 %s", flags.String())
	}
	if _, mounted := d.ElectionHardening(); mounted {
		t.Fatalf("集群未起时不应报告已装配")
	}

	if _, err := d.StartCluster("127.0.0.1:0"); err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	// 集群已起但状态机仍缺位（P1/P2 生产形态）：开关由 cluster.Server 挂起，
	// 此时不报"已装配到状态机"，但配置值必须可读回（SHOW CONFIG 不失真）。
	if _, mounted := d.ElectionHardening(); mounted {
		t.Fatalf("状态机未装配时不应报告已装配")
	}
	if opts, ok := d.ClusterSrv.PendingElectionOptions(); !ok || !opts.PreVote || !opts.Priority {
		t.Fatalf("开关未挂起到集群侧，实际 %+v ok=%v", opts, ok)
	}

	// 状态机后装配：SetConsensus 必须补应用挂起开关（否则"设置了但没生效"）。
	cs := assembleElectionConsensus(t, d)
	opts, mounted := d.ElectionHardening()
	if !mounted {
		t.Fatalf("装配状态机后应报告已装配")
	}
	if !opts.PreVote || !opts.Priority {
		t.Fatalf("挂起开关未补应用到状态机，实际 %+v", opts)
	}
	if got := cs.ElectionOptions(); !got.PreVote || !got.Priority {
		t.Fatalf("状态机选项未补应用，实际 %+v", got)
	}
}

// TestSetElectionFlagClusterWithoutConsensus 集群已启动但状态机缺位：
// 逐键切换成功、可读回、不报"未装配集群"，且 cluster 侧持有挂起值。
func TestSetElectionFlagClusterWithoutConsensus(t *testing.T) {
	d := openTestDB(t)
	if _, err := d.StartCluster("127.0.0.1:0"); err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	if err := d.SetElectionFlag("ha_fence_hardening", true); err != nil {
		t.Fatalf("集群已装配时应接受开关，实际 %v", err)
	}
	if !d.ElectionFlagEnabled("ha_fence_hardening") {
		t.Fatalf("开启后应可读回")
	}
	if opts, ok := d.ClusterSrv.PendingElectionOptions(); !ok || !opts.FenceHardening {
		t.Fatalf("fencing 开关应挂起到集群侧，实际 %+v ok=%v", opts, ok)
	}
	if err := d.SetElectionFlag("ha_fence_hardening", false); err != nil {
		t.Fatalf("关闭: %v", err)
	}
	if d.ElectionFlagEnabled("ha_fence_hardening") {
		t.Fatalf("关闭后不应报告开启")
	}
}

// TestSetElectionFlagPendingClearedWhenAllOff 启动期显式全关会清掉挂起值。
func TestSetElectionFlagPendingClearedWhenAllOff(t *testing.T) {
	d := openTestDB(t)
	d.beginElectionStartup()
	if err := d.SetElectionFlag("ha_fence_hardening", true); err != nil {
		t.Fatalf("启动期开启: %v", err)
	}
	if err := d.SetElectionFlag("ha_fence_hardening", false); err != nil {
		t.Fatalf("启动期关闭: %v", err)
	}
	d.endElectionStartup()
	if flags := d.ElectionFlagValues(); flags.Enabled() {
		t.Fatalf("全关后不应残留挂起值，实际 %s", flags.String())
	}
}

// TestElectionWatchdogLifecycle ha_owner_lease_self_demote 开关驱动看门狗启停，
// 关闭态不启动任何 goroutine（零行为变化）。
func TestElectionWatchdogLifecycle(t *testing.T) {
	d := openTestDB(t)
	if _, err := d.StartCluster("127.0.0.1:0"); err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	// 看门狗依赖租约状态机（无状态机则无租约可看护）。
	assembleElectionConsensus(t, d)
	if err := d.SetElectionFlag("ha_owner_lease_self_demote", false); err != nil {
		t.Fatalf("关闭态设置: %v", err)
	}
	d.electionMu.Lock()
	stop := d.electionStop
	d.electionMu.Unlock()
	if stop != nil {
		t.Fatalf("关闭态不应启动看门狗")
	}

	if err := d.SetElectionFlag("ha_owner_lease_self_demote", true); err != nil {
		t.Fatalf("开启自降级: %v", err)
	}
	d.electionMu.Lock()
	stop = d.electionStop
	d.electionMu.Unlock()
	if stop == nil {
		t.Fatalf("开启后应启动看门狗")
	}

	// 幂等：重复开启不应叠加 goroutine（stop 指针保持有效）。
	if err := d.SetElectionFlag("ha_owner_lease_self_demote", true); err != nil {
		t.Fatalf("重复开启: %v", err)
	}

	if err := d.SetElectionFlag("ha_owner_lease_self_demote", false); err != nil {
		t.Fatalf("关闭自降级: %v", err)
	}
	d.electionMu.Lock()
	stop = d.electionStop
	d.electionMu.Unlock()
	if stop != nil {
		t.Fatalf("关闭后应停止看门狗")
	}
}
