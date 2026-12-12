package sql

// v2.6.0 P3：选举强化四开关（ha_election_prevote / ha_election_priority /
// ha_owner_lease_self_demote / ha_fence_hardening）的 SQL 层单测。
//
// 覆盖：configSpecs 注册与默认值、未装配时的明确报错、取值解析与转发、
// 逐键独立性（SET 一个键不连带清掉其它键）、底层错误透出。
// 真实选举行为由 pkg/cluster 测试与三机验证覆盖。

import (
	"strings"
	"sync"
	"testing"
)

// electionStub 最小 ElectionHardeningSetter 桩：逐键记录、可注入错误。
type electionStub struct {
	mu      sync.Mutex
	on      map[string]bool
	setErr  error
	setCall int
}

func newElectionStub() *electionStub {
	return &electionStub{on: map[string]bool{}}
}

func (s *electionStub) SetElectionFlag(name string, on bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setCall++
	if s.setErr != nil {
		return s.setErr
	}
	s.on[name] = on
	return nil
}

func (s *electionStub) ElectionFlagEnabled(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.on[name]
}

func (s *electionStub) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setCall
}

// haElectionKeys 四个注册键（顺序即 SHOW CONFIG 输出顺序）。
var haElectionKeys = []string{
	"ha_election_prevote",
	"ha_election_priority",
	"ha_owner_lease_self_demote",
	"ha_fence_hardening",
}

// TestElectionSpecsRegistered 四个键都必须注册（否则 SET / SET PERSIST / SHOW CONFIG
// 全部不认），默认全 off（零行为变化），desc 标注 P3。
func TestElectionSpecsRegistered(t *testing.T) {
	ensureHAElectionSpecs()
	for _, key := range haElectionKeys {
		sp := findConfigSpec(key)
		if sp == nil {
			t.Fatalf("%s not registered in configSpecs", key)
		}
		if sp.def != "off" {
			t.Fatalf("%s default = %q, want off (零回归)", key, sp.def)
		}
		if !strings.Contains(sp.desc, "P3") {
			t.Fatalf("%s desc should mark P3 milestone, got %q", key, sp.desc)
		}
		if sp.persistOnly {
			t.Fatalf("%s must be runtime-switchable, not persistOnly", key)
		}
	}
	// 与 ha_commit_quorum（P2）并存且互不覆盖。
	if sp := findConfigSpec("ha_commit_quorum"); sp == nil {
		t.Fatalf("ha_commit_quorum disappeared from configSpecs")
	}
}

// TestElectionSpecRequiresSetter 未装配 setter（单机/未起集群）时 SET 必须明确报错，
// 不允许静默成功——否则用户会误以为 PreVote / 自降级已生效。
func TestElectionSpecRequiresSetter(t *testing.T) {
	e := NewExecutor(nil)
	for _, key := range haElectionKeys {
		sp := findConfigSpec(key)
		if sp == nil {
			t.Fatalf("%s not registered", key)
		}
		err := sp.apply(e, "on")
		if err == nil || !strings.Contains(err.Error(), "start cluster first") {
			t.Fatalf("%s apply without setter = %v, want cluster hint", key, err)
		}
		if !strings.Contains(err.Error(), key) {
			t.Fatalf("%s apply error should name the key, got %v", key, err)
		}
		if got := e.ElectionFlagEnabled(key); got {
			t.Fatalf("%s ElectionFlagEnabled() = true without setter", key)
		}
		if got := sp.read(e); got != "off" {
			t.Fatalf("%s read = %q, want off", key, got)
		}
	}
}

// TestElectionSpecApplyForwards 装配后 on/off 正确转发到对应键并回读。
func TestElectionSpecApplyForwards(t *testing.T) {
	e := NewExecutor(nil)
	stub := newElectionStub()
	e.SetElectionHardeningSetter(stub)

	for _, key := range haElectionKeys {
		sp := findConfigSpec(key)
		if err := sp.apply(e, "on"); err != nil {
			t.Fatalf("%s apply on: %v", key, err)
		}
		if !stub.ElectionFlagEnabled(key) || !e.ElectionFlagEnabled(key) || sp.read(e) != "on" {
			t.Fatalf("%s on not applied: stub=%v read=%q", key, stub.ElectionFlagEnabled(key), sp.read(e))
		}
	}
	for _, key := range haElectionKeys {
		sp := findConfigSpec(key)
		if err := sp.apply(e, "off"); err != nil {
			t.Fatalf("%s apply off: %v", key, err)
		}
		if stub.ElectionFlagEnabled(key) || e.ElectionFlagEnabled(key) || sp.read(e) != "off" {
			t.Fatalf("%s off not applied: stub=%v read=%q", key, stub.ElectionFlagEnabled(key), sp.read(e))
		}
	}
	if got := stub.calls(); got != 2*len(haElectionKeys) {
		t.Fatalf("setter called %d times, want %d", got, 2*len(haElectionKeys))
	}
}

// TestElectionSpecApplyRejectsBadValue 非法值在解析层拦下（不接受时不下发），
// 错误文案与 ha_commit_quorum 一致（expected on/off）。
func TestElectionSpecApplyRejectsBadValue(t *testing.T) {
	e := NewExecutor(nil)
	stub := newElectionStub()
	e.SetElectionHardeningSetter(stub)
	for _, key := range haElectionKeys {
		sp := findConfigSpec(key)
		err := sp.apply(e, "maybe")
		if err == nil || !strings.Contains(err.Error(), "expected on/off") {
			t.Fatalf("%s apply(bad) = %v, want parse error", key, err)
		}
		if !strings.Contains(err.Error(), "invalid value for "+key) {
			t.Fatalf("%s error should follow ha_commit_quorum style, got %v", key, err)
		}
	}
	if got := stub.calls(); got != 0 {
		t.Fatalf("setter should not be called on bad value, calls=%d", got)
	}
	// 大小写口径与 ha_commit_quorum 逐字一致：只认小写 on/off/true/false/1/0，
	// 大写一律按非法取值拒绝（不做大小写折叠，避免各键行为不一致）。
	for _, v := range []string{"ON", "OFF", "On", "Yes"} {
		if err := findConfigSpec("ha_election_prevote").apply(e, v); err == nil {
			t.Fatalf("apply(%q) should be rejected, ha_commit_quorum only accepts lowercase", v)
		}
	}
	// 合法别名取值（true/false/1/0）必须与 on/off 等价。
	for _, v := range []string{"true", "1"} {
		if err := findConfigSpec("ha_election_prevote").apply(e, v); err != nil {
			t.Fatalf("apply(%q): %v", v, err)
		}
		if !stub.ElectionFlagEnabled("ha_election_prevote") {
			t.Fatalf("apply(%q) did not enable ha_election_prevote", v)
		}
	}
	for _, v := range []string{"false", "0"} {
		if err := findConfigSpec("ha_election_prevote").apply(e, v); err != nil {
			t.Fatalf("apply(%q): %v", v, err)
		}
		if stub.ElectionFlagEnabled("ha_election_prevote") {
			t.Fatalf("apply(%q) did not disable ha_election_prevote", v)
		}
	}
}

// TestElectionSpecPropagatesSetterError 底层拒绝（如集群未装配状态机）时错误必须
// 原样带出，便于用户定位是"没起集群"而非"键写错"。
func TestElectionSpecPropagatesSetterError(t *testing.T) {
	e := NewExecutor(nil)
	stub := newElectionStub()
	stub.setErr = electionStubErr("db: ha_election_* requires cluster HA configuration with consensus state (start cluster first)")
	e.SetElectionHardeningSetter(stub)
	err := findConfigSpec("ha_fence_hardening").apply(e, "on")
	if err == nil || !strings.Contains(err.Error(), "ha_fence_hardening=on rejected") {
		t.Fatalf("apply = %v, want key=value rejected prefix", err)
	}
	if !strings.Contains(err.Error(), "consensus state") {
		t.Fatalf("apply = %v, want underlying error surfaced", err)
	}
	if e.ElectionFlagEnabled("ha_fence_hardening") {
		t.Fatalf("must stay off after rejected enable")
	}
}

// TestElectionSpecKeysIndependent 逐键转发：开启一个键不影响其它键的当前值
// （SQL 层不得把四键合并成整串下发，否则 SET 一个键会连带清掉其它键）。
func TestElectionSpecKeysIndependent(t *testing.T) {
	e := NewExecutor(nil)
	stub := newElectionStub()
	e.SetElectionHardeningSetter(stub)

	if err := findConfigSpec("ha_election_prevote").apply(e, "on"); err != nil {
		t.Fatalf("apply prevote on: %v", err)
	}
	if err := findConfigSpec("ha_fence_hardening").apply(e, "on"); err != nil {
		t.Fatalf("apply fence on: %v", err)
	}
	if !e.ElectionFlagEnabled("ha_election_prevote") || !e.ElectionFlagEnabled("ha_fence_hardening") {
		t.Fatalf("turning on one key must not reset the other")
	}
	if err := findConfigSpec("ha_election_prevote").apply(e, "off"); err != nil {
		t.Fatalf("apply prevote off: %v", err)
	}
	if e.ElectionFlagEnabled("ha_election_prevote") {
		t.Fatalf("prevote should be off")
	}
	if !e.ElectionFlagEnabled("ha_fence_hardening") {
		t.Fatalf("fence_hardening must stay on after prevote off")
	}
	if got := stub.calls(); got != 3 {
		t.Fatalf("setter called %d times, want 3 (one per key apply)", got)
	}
}

// electionStubErr 模拟底层拒绝原因。
type electionStubErr string

func (s electionStubErr) Error() string { return string(s) }
