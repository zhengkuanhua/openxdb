package sql_test

// v2.6.0 P3：选举强化四开关在 SQL/config 层的端到端接线测试。
//
// 覆盖三件事（对应交付要求）：
//  1. SHOW CONFIG 可见四个键、默认 off、来源 default；
//  2. SET PERSIST 立即生效 + 落盘 + 重启后按持久化值装配生效；
//  3. cluster 未装配时 SET/SET PERSIST 明确报错（不静默降级）。

import (
	"testing"
)

// p3ElectionKeys 四个 P3 配置键。
var p3ElectionKeys = []string{
	"ha_election_prevote",
	"ha_election_priority",
	"ha_owner_lease_self_demote",
	"ha_fence_hardening",
}

// TestElectionConfigShownByDefault SHOW CONFIG 必须能看到四个键，默认 off + default 来源。
func TestElectionConfigShownByDefault(t *testing.T) {
	_, d := initEngineDir(t)
	for _, key := range p3ElectionKeys {
		if v := cfgValue(t, d.SQL, key); v != "off" {
			t.Fatalf("%s default: want off, got %q", key, v)
		}
		if s := cfgSource(t, d.SQL, key); s != "default" {
			t.Fatalf("%s source: want default, got %q", key, s)
		}
		// 打印真实 SHOW CONFIG 行，便于交付核对（-v 可见）。
		t.Logf("SHOW CONFIG | %-30s | %-4s | %s", key, cfgValue(t, d.SQL, key), cfgSource(t, d.SQL, key))
	}
}

// TestElectionConfigRequiresCluster cluster 未启动时开启必须明确报错（含 start cluster first），
// 且不得写入持久化文件——避免"配了但没生效"。
func TestElectionConfigRequiresCluster(t *testing.T) {
	_, d := initEngineDir(t)
	for _, key := range p3ElectionKeys {
		mustErr(t, d.SQL, "SET PERSIST "+key+" = on", "start cluster first")
		mustErr(t, d.SQL, "SET "+key+" = on", "start cluster first")
		if v := cfgValue(t, d.SQL, key); v != "off" {
			t.Fatalf("%s should stay off after rejected enable, got %q", key, v)
		}
	}
	if m := persistedConfig(t, d.SQL); len(m) != 0 {
		t.Fatalf("rejected keys must not be persisted, got %v", m)
	}
	// 非法取值在解析层拦下，文案与 ha_commit_quorum 一致。
	mustErr(t, d.SQL, "SET PERSIST ha_election_prevote = maybe", "expected on/off")
}

// TestElectionConfigSetPersistEffectiveAndReload 集群装配后：SET PERSIST 立即生效、
// 落盘、重启按持久化值装配生效（PreVote/Fence 落到共识状态机）。
func TestElectionConfigSetPersistEffectiveAndReload(t *testing.T) {
	dir, d := initEngineDir(t)
	if _, err := d.StartCluster("127.0.0.1:0"); err != nil {
		t.Fatalf("StartCluster: %v", err)
	}

	mustExec(t, d.SQL, "SET PERSIST ha_election_prevote = on")
	mustExec(t, d.SQL, "SET PERSIST ha_fence_hardening = on")
	mustExec(t, d.SQL, "SET ha_election_priority = on") // 会话级，不落盘

	for _, key := range []string{"ha_election_prevote", "ha_fence_hardening", "ha_election_priority"} {
		if v := cfgValue(t, d.SQL, key); v != "on" {
			t.Fatalf("%s after SET: want on, got %q", key, v)
		}
	}
	if v := cfgValue(t, d.SQL, "ha_owner_lease_self_demote"); v != "off" {
		t.Fatalf("untouched key must stay off, got %q", v)
	}
	if s := cfgSource(t, d.SQL, "ha_election_prevote"); s != "persisted" {
		t.Fatalf("source after SET PERSIST: want persisted, got %q", s)
	}
	flags := d.ElectionFlagValues()
	if !flags.PreVote || !flags.FenceHardening || !flags.Priority {
		t.Fatalf("flags not applied to consensus: %s", flags.String())
	}
	// 生产形态（P1/P2）集群里没有 ConsensusState 实例，开关由 cluster.Server
	// 挂起；此时 ElectionHardening() 报 false（状态机未装配）是预期行为。
	if opts, ok := d.ClusterSrv.PendingElectionOptions(); !ok || !opts.PreVote || !opts.FenceHardening {
		t.Fatalf("cluster pending = %+v ok=%v, want prevote+fence hardened", opts, ok)
	}

	// 逐键独立性：关掉一个键不影响另一个（不整串覆盖）。
	mustExec(t, d.SQL, "SET PERSIST ha_election_prevote = off")
	if v := cfgValue(t, d.SQL, "ha_fence_hardening"); v != "on" {
		t.Fatalf("fence_hardening reset by prevote off: got %q", v)
	}
	mustExec(t, d.SQL, "SET PERSIST ha_election_prevote = on")

	persisted := persistedConfig(t, d.SQL)
	for _, key := range []string{"ha_election_prevote", "ha_fence_hardening"} {
		if persisted[key] != "on" {
			t.Fatalf("persisted[%s] = %q, want on", key, persisted[key])
		}
	}
	if _, ok := persisted["ha_election_priority"]; ok {
		t.Fatalf("session-level SET must not be persisted")
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 重启：持久化值必须装配生效（不报错、不放行成装饰品）。
	d2 := openEngineDir(t, dir)
	for _, key := range []string{"ha_election_prevote", "ha_fence_hardening"} {
		if v := cfgValue(t, d2.SQL, key); v != "on" {
			t.Fatalf("%s after restart: want on, got %q", key, v)
		}
		if s := cfgSource(t, d2.SQL, key); s != "persisted" {
			t.Fatalf("%s source after restart: want persisted, got %q", key, s)
		}
	}
	// 启动期挂起值在集群装配后必须补应用（否则"重启后开关成装饰品"）。
	if flags := d2.ElectionFlagValues(); !flags.PreVote || !flags.FenceHardening {
		t.Fatalf("pending flags not applied before cluster start: %s", flags.String())
	}
	if _, err := d2.StartCluster("127.0.0.1:0"); err != nil {
		t.Fatalf("StartCluster after reopen: %v", err)
	}
	if opts, ok := d2.ClusterSrv.PendingElectionOptions(); !ok || !opts.PreVote || !opts.FenceHardening {
		t.Fatalf("flags not applied after restart: %+v ok=%v", opts, ok)
	}
	if flags := d2.ElectionFlagValues(); !flags.PreVote || !flags.FenceHardening {
		t.Fatalf("ElectionFlagValues after restart cluster start: %s", flags.String())
	}
}

// TestElectionConfigAllOffZeroRegression 全关（默认）时零行为变化：
// 未起集群也能关闭，且不产生任何持久化条目。
func TestElectionConfigAllOffZeroRegression(t *testing.T) {
	_, d := initEngineDir(t)
	for _, key := range p3ElectionKeys {
		mustExec(t, d.SQL, "SET "+key+" = off")
		if v := cfgValue(t, d.SQL, key); v != "off" {
			t.Fatalf("%s = %q after explicit off", key, v)
		}
	}
	if flags := d.ElectionFlagValues(); flags.Enabled() {
		t.Fatalf("all-off must stay disabled, got %s", flags.String())
	}
	if _, ok := d.ElectionHardening(); ok {
		t.Fatalf("no consensus state yet, ElectionHardening() should report false")
	}
}

// TestElectionConfigUnknownAliasRejected 未注册的键必须报 unknown session variable，
// 且错误信息里不得把已注册键误报为未知。
func TestElectionConfigUnknownAliasRejected(t *testing.T) {
	_, d := initEngineDir(t)
	if _, err := d.StartCluster("127.0.0.1:0"); err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	mustErr(t, d.SQL, "SET PERSIST ha_election_prevot = on", "unknown session variable")
	if v := cfgValue(t, d.SQL, "ha_election_prevote"); v != "off" {
		t.Fatalf("typo must not affect the real key, got %q", v)
	}
}
