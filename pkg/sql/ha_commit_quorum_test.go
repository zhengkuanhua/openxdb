package sql

// v2.6.0 P2：ha_commit_quorum 开关的 SQL 层单测。
// 覆盖三件事：未装配时的明确报错、装配后的解析转发、configSpecs 注册与读取。
// 真实多数派等待由 cluster/db 层测试与三机验证覆盖。

import (
	"strings"
	"testing"
)

// cqStub 最小 CommitQuorumSetter 桩：记录调用、可注入错误。
type cqStub struct {
	on      bool
	setErr  error
	setCall int
}

func (s *cqStub) SetCommitQuorum(on bool) error {
	s.setCall++
	if s.setErr != nil {
		return s.setErr
	}
	s.on = on
	return nil
}

func (s *cqStub) CommitQuorumEnabled() bool { return s.on }

// findConfigSpec 在注册表里找指定 key 的 spec。
func findConfigSpec(key string) *configSpec {
	for _, sp := range configSpecs {
		if sp.key == key {
			return sp
		}
	}
	return nil
}

// TestCommitQuorumSpecRegistered 配置项必须注册（否则 SET/SHOW CONFIG 都不认）。
func TestCommitQuorumSpecRegistered(t *testing.T) {
	ensureHACommitQuorumSpec()
	sp := findConfigSpec("ha_commit_quorum")
	if sp == nil {
		t.Fatalf("ha_commit_quorum not registered in configSpecs")
	}
	if sp.def != "off" {
		t.Fatalf("default = %q, want off (零回归)", sp.def)
	}
	if !strings.Contains(sp.desc, "P2") {
		t.Fatalf("desc should mark P2 milestone, got %q", sp.desc)
	}
}

// TestCommitQuorumRequiresSetter 未装配（单机/未起集群）时 SET 必须明确报错，
// 不允许静默成功——否则用户会误以为 RPO=0 已生效。
func TestCommitQuorumRequiresSetter(t *testing.T) {
	e := NewExecutor(nil)
	sp := findConfigSpec("ha_commit_quorum")
	if err := sp.apply(e, "on"); err == nil || !strings.Contains(err.Error(), "start cluster first") {
		t.Fatalf("apply without setter = %v, want cluster hint", err)
	}
	if got := e.CommitQuorum(); got {
		t.Fatalf("CommitQuorum() = true without setter")
	}
	if got := sp.read(e); got != "off" {
		t.Fatalf("read = %q, want off", got)
	}
}

// TestCommitQuorumApplyForwards 装配后 on/off 正确转发并回读。
func TestCommitQuorumApplyForwards(t *testing.T) {
	e := NewExecutor(nil)
	stub := &cqStub{}
	e.SetCommitQuorumSetter(stub)
	sp := findConfigSpec("ha_commit_quorum")

	if err := sp.apply(e, "on"); err != nil {
		t.Fatalf("apply on: %v", err)
	}
	if !stub.on || !e.CommitQuorum() || sp.read(e) != "on" {
		t.Fatalf("on not applied: stub=%v read=%q", stub.on, sp.read(e))
	}
	if err := sp.apply(e, "off"); err != nil {
		t.Fatalf("apply off: %v", err)
	}
	if stub.on || e.CommitQuorum() || sp.read(e) != "off" {
		t.Fatalf("off not applied: stub=%v read=%q", stub.on, sp.read(e))
	}
	if stub.setCall != 2 {
		t.Fatalf("setter called %d times, want 2", stub.setCall)
	}
}

// TestCommitQuorumApplyRejectsBadValue 非法值必须在解析层拦下（不接受时不下发）。
func TestCommitQuorumApplyRejectsBadValue(t *testing.T) {
	e := NewExecutor(nil)
	stub := &cqStub{}
	e.SetCommitQuorumSetter(stub)
	sp := findConfigSpec("ha_commit_quorum")
	err := sp.apply(e, "maybe")
	if err == nil || !strings.Contains(err.Error(), "expected on/off") {
		t.Fatalf("apply(bad) = %v, want parse error", err)
	}
	if stub.setCall != 0 {
		t.Fatalf("setter should not be called on bad value, calls=%d", stub.setCall)
	}
}

// TestCommitQuorumApplyPropagatesSetterError 底层拒绝（例如既有 v2 binlog）时
// 错误必须原样带出，便于用户定位需重建 region 日志。
func TestCommitQuorumApplyPropagatesSetterError(t *testing.T) {
	e := NewExecutor(nil)
	stub := &cqStub{setErr: errStubReject}
	e.SetCommitQuorumSetter(stub)
	sp := findConfigSpec("ha_commit_quorum")
	err := sp.apply(e, "on")
	if err == nil || !strings.Contains(err.Error(), "rebuild") {
		t.Fatalf("apply = %v, want underlying error surfaced", err)
	}
	if e.CommitQuorum() {
		t.Fatalf("must stay off after rejected enable")
	}
}

// errStubReject 模拟底层因既有 binlog 版本不符而拒绝开启。
var errStubReject = stubErr("db: ha_commit_quorum requires binlog v3; rebuild the region log first")

type stubErr string

func (s stubErr) Error() string { return string(s) }
