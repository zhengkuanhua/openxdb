package db

// v2.6.0 P3 选举强化的 db 层接线测试：开关解析、默认全关、缺集群时显式报错。
//
// 关注点是"默认关闭 + 不静默降级"：off 档不需要集群即可成功，
// 一旦有开关打开而集群/状态机未装配，必须返回明确错误而不是假装生效。

import (
	"strings"
	"testing"
)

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
