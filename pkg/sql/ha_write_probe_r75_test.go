package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅。
//
// v2.6.0 R7-5（后半）：写路径远端 owner 可达性快判用例。

import (
	"strings"
	"testing"
)

// TestR75WriteProbeOffByDefault 开关默认 off：即使 owner 探活缓存里是"不可达"，
// 写路径也不拒写（零回归）。
func TestR75WriteProbeOffByDefault(t *testing.T) {
	e := newR73Executor(t, false) // node-c 在缓存中标记为不可达
	if e.WriteOwnerProbeEnabled() {
		t.Fatal("ha_write_owner_probe default must be off")
	}
	if err := e.ownerProbeWriteAuth(20, "node-c"); err != nil {
		t.Fatalf("probe off must not reject write, got %v", err)
	}
}

// TestR75WriteProbeRejectsUnreachableOwner 开关 on + owner 明确不可达：毫秒级
// 返回 REGION_OWNER_UNREACHABLE，错误里点明 owner 与快判口径。
func TestR75WriteProbeRejectsUnreachableOwner(t *testing.T) {
	e := newR73Executor(t, false)
	e.SetWriteOwnerProbe(true)
	err := e.ownerProbeWriteAuth(20, "node-c")
	if err == nil {
		t.Fatal("want rejection for unreachable owner")
	}
	sq, ok := err.(*SQLError)
	if !ok {
		t.Fatalf("error type = %T, want *SQLError", err)
	}
	if sq.Code != ErrCodeRegionOwnerUnreachable {
		t.Fatalf("error code = %q, want %q", sq.Code, ErrCodeRegionOwnerUnreachable)
	}
	if !strings.Contains(sq.Msg, "node-c") {
		t.Fatalf("error must name the owner node, got %q", sq.Msg)
	}
	if !strings.Contains(sq.Msg, "fast probe") {
		t.Fatalf("error must state fast probe, got %q", sq.Msg)
	}
	if !strings.Contains(sq.Msg, "region 20") {
		t.Fatalf("error must name the region, got %q", sq.Msg)
	}
}

// TestR75WriteProbeAllowsReachableOwner 开关 on + owner 可达：正常放行进远端组。
func TestR75WriteProbeAllowsReachableOwner(t *testing.T) {
	e := newR73Executor(t, true)
	e.SetWriteOwnerProbe(true)
	if err := e.ownerProbeWriteAuth(20, "node-c"); err != nil {
		t.Fatalf("reachable owner must pass, got %v", err)
	}
}

// TestR75WriteProbeSkipsSelfAndEmpty 本机 owner 与空 owner 不走探活（本机写不该
// 被拨号判定影响；空 owner 由上游既有分支处理）。
func TestR75WriteProbeSkipsSelfAndEmpty(t *testing.T) {
	e := newR73Executor(t, false)
	e.SetWriteOwnerProbe(true)
	if err := e.ownerProbeWriteAuth(20, e.selfID); err != nil {
		t.Fatalf("self owner must skip probe, got %v", err)
	}
	if err := e.ownerProbeWriteAuth(20, ""); err != nil {
		t.Fatalf("empty owner must skip probe, got %v", err)
	}
}

// TestR75WriteProbeNeedsRemoteNodes 单机（无远端节点）时即便开关打开也不探活，
// 避免把单机部署拖进探活路径。
func TestR75WriteProbeNeedsRemoteNodes(t *testing.T) {
	e := newR73Executor(t, false)
	e.SetWriteOwnerProbe(true)
	e.mgr = nil
	if err := e.ownerProbeWriteAuth(20, "node-c"); err != nil {
		t.Fatalf("no cluster manager must skip probe, got %v", err)
	}
}

// TestR75WriteProbeConfigSpec 开关注册口径：key / 默认 off / apply / read /
// 非法值拒绝。
func TestR75WriteProbeConfigSpec(t *testing.T) {
	e := &Executor{}
	spec := haWriteOwnerProbeSpec()
	if spec.key != "ha_write_owner_probe" {
		t.Fatalf("unexpected key %q", spec.key)
	}
	if spec.def != "off" {
		t.Fatalf("default must be off, got %q", spec.def)
	}
	if err := spec.apply(e, "on"); err != nil {
		t.Fatalf("apply on: %v", err)
	}
	if !e.WriteOwnerProbeEnabled() {
		t.Fatal("switch must be on after apply on")
	}
	if got := spec.read(e); got != "on" {
		t.Fatalf("read back = %q, want on", got)
	}
	if err := spec.apply(e, "banana"); err == nil {
		t.Fatal("invalid value must be rejected")
	}
	if err := spec.apply(e, "off"); err != nil {
		t.Fatalf("apply off: %v", err)
	}
	if e.WriteOwnerProbeEnabled() {
		t.Fatal("switch must be off after apply off")
	}
}
