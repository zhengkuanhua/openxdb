package db

// H3 quorum 默认值定稿的契约测试（v2.1.0 发版遗留项）：
//   DEV_PLAN v2.1.0 §H3 验收基准 3 要求"明确默认值结论"。本节把默认值从
//   隐式零值提升为 DefaultQuorumEnabled / DefaultEpochEnabled 两个常量，并用
//   本用例锁定三件事：
//     1) 两个默认常量本身不得被无意改动（对外部署契约）；
//     2) Open 后 DB 实际生效的开关与常量一致（防止装配处漏赋值回退到零值）；
//     3) 默认配置下写路径与升主路径的行为边界（单机放行写、开启后 N<2 拒升主），
//        这是"保留 off"结论的直接依据，也为后续改默认值提供回归护栏。

import "testing"

func TestH3QuorumDefaultValues(t *testing.T) {
	if DefaultQuorumEnabled {
		t.Fatalf("DefaultQuorumEnabled 必须保持 false（H3 定稿结论），当前为 true")
	}
	if !DefaultEpochEnabled {
		t.Fatalf("DefaultEpochEnabled 必须保持 true（epoch fencing 零回归兜底），当前为 false")
	}

	dir := t.TempDir()
	if err := Init(dir); err != nil {
		t.Fatalf("Init: %v", err)
	}
	d, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	if d.QuorumEnabled() {
		t.Fatalf("默认配置下 QuorumEnabled 应为 false（H3 定稿）")
	}
	if !d.EpochEnabled() {
		t.Fatalf("默认配置下 EpochEnabled 应为 true")
	}
	// 零回归前提：默认配置下单机写路径不得被 quorum 拦截。
	if err := d.WriteQuorumOK(); err != nil {
		t.Fatalf("单机默认配置写路径不得被 quorum 拦截: %v", err)
	}

	// 部署侧显式开启（SET PERSIST ha_quorum_enabled='on'）的语义必须真实生效。
	d.SetQuorumEnabled(true)
	if !d.QuorumEnabled() {
		t.Fatalf("SetQuorumEnabled(true) 后 QuorumEnabled 应为 true")
	}
	// N<2（未注册任何 peer）时写路径仍放行：多入口/滚动启动阶段不可误伤写入。
	if err := d.WriteQuorumOK(); err != nil {
		t.Fatalf("N<2 时写路径应放行，got %v", err)
	}
	// 但升主仲裁要求 N>=2，无集群时必须拒绝——这正是默认值保留 off 的理由：
	// 默认 on 会让"1→N 滚动起集群"的第一步就被 quorumGuard 挡下。
	if err := d.QuorumOK(); err == nil {
		t.Fatalf("开启 quorum 且未组网时 QuorumOK 应返回 ErrQuorumNotMet")
	}
}
