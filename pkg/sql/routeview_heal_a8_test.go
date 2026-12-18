// Copyright 2025 The OpenXDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.
//
// AIGC NOTICE: This file was produced with the assistance of an AI coding
// tool and has been reviewed by a human maintainer.

package sql

// v2.6.0 A-8 回归用例：原 owner 失联（死主）时，存活多数派必须能把归属改判给
// 存活副本持有者，不得因 A-4 的 peerCount>=2 门槛与不可比 regionEpoch 永久钉死。
//
// 现场背景（20261218 真机第二轮 baseline）：三节点隔离 node-c，node-a 上部分
// region 的 owner 仍是 node-c。reconcile 每轮算出改判，闸门连续拒绝 552 次
// （reject low-epoch self claim），归属无法改判 → region 只能以 takeover 副本
// 对外服务并全程 PARTIAL_READ → 隔离期 7 条多数派写 0 成功，验收 FAIL。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// TestRouteViewHealA8DeadOwnerTakeover 单存活对端 + 原 owner 失联时，
// 改判必须产出且带 DeadOwner 标记（不受"本地纪元更新不降级"阻挡）。
func TestRouteViewHealA8DeadOwnerTakeover(t *testing.T) {
	const rid = storage.ID(801)
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-c", RegionEpoch: 5000},
	}
	// 对端 node-b 的视图：owner 已指向 node-a（存活副本持有者），纪元更高。
	peerB := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-a", RegionEpoch: 6000},
	}
	out := reconcileRouteViewOwnersAlive(self, []map[storage.ID]sharding.RegionInfo{peerB}, []string{"node-b"}, "node-a")
	if len(out) != 1 {
		t.Fatalf("改写条数 = %d, want 1", len(out))
	}
	ch := out[0]
	if ch.From != "node-c" || ch.To != "node-a" {
		t.Fatalf("改写方向 %q -> %q, want node-c -> node-a", ch.From, ch.To)
	}
	if !ch.DeadOwner {
		t.Fatal("原 owner 已失联时必须标记 DeadOwner")
	}
}

// TestRouteViewHealA8DeadOwnerBlockedByHigherLocalEpoch 保护 A-4 原行为：
// 不提供存活信息（alivePeers 为空）时，本机纪元更高仍不降级。
func TestRouteViewHealA8DeadOwnerBlockedByHigherLocalEpoch(t *testing.T) {
	const rid = storage.ID(802)
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-c", RegionEpoch: 6000},
	}
	peerB := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-a", RegionEpoch: 5000},
	}
	if out := reconcileRouteViewOwners(self, []map[storage.ID]sharding.RegionInfo{peerB}); len(out) != 0 {
		t.Fatalf("无存活信息时不得改判，实际 %d 条", len(out))
	}
}

// TestRouteViewHealA8LiveOwnerNotMarked 原 owner 仍存活时不得标记 DeadOwner，
// 否则会把"存活端反向覆盖"的防线一并打掉。
func TestRouteViewHealA8LiveOwnerNotMarked(t *testing.T) {
	const rid = storage.ID(803)
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-c", RegionEpoch: 5000},
	}
	peerB := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-b", RegionEpoch: 6000},
	}
	out := reconcileRouteViewOwnersAlive(self, []map[storage.ID]sharding.RegionInfo{peerB}, []string{"node-b", "node-c"}, "node-a")
	for _, ch := range out {
		if ch.DeadOwner {
			t.Fatalf("rid=%d 原 owner 存活，不得标记 DeadOwner", ch.RegionID)
		}
	}
}

// TestRouteViewHealA8DeadOwnerAuthorizePasses 死主接管必须能穿透 term 冻结与
// 不可比 regionEpoch，epoch 由全局水位抬升。
func TestRouteViewHealA8DeadOwnerAuthorizePasses(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-a")
	// 本机快照记录：该 region 在 term 1000 内曾归属 node-c，水位 regionEpoch=6000。
	e.recordRegionEpochOwner(801, 1000, 6000, "node-c")

	ch := routeViewOwnerChange{
		RegionID:       801,
		From:           "node-c",
		To:             "node-a",
		Epoch:          5001, // 低于水位 6000，非死主场景必被拒
		PeerBacked:     true,
		AuthorityEpoch: 5000,
		DeadOwner:      true,
	}
	ok, epoch := e.authorizeRouteViewHeal(ch)
	if !ok {
		t.Fatal("死主接管必须放行")
	}
	if epoch <= 6000 {
		t.Fatalf("改写 epoch 必须由水位抬升到 > 6000，实际 %d", epoch)
	}
}

// TestRouteViewHealA8LowEpochSelfClaimStillRejected 回归保护：非死主场景的
// 低纪元自我声明仍必须被拒（A-2/A-3 防线不得被 A-8 打穿）。
func TestRouteViewHealA8LowEpochSelfClaimStillRejected(t *testing.T) {
	src := &fakeEpochSrc{known: 1000}
	e := newP1Executor(src, &fakeQuorum{}, &fakeCfg{epoch: true}, "node-a")
	e.recordRegionEpochOwner(802, 1000, 6000, "node-c")

	ch := routeViewOwnerChange{
		RegionID:       802,
		From:           "node-c",
		To:             "node-a",
		Epoch:          5001,
		PeerBacked:     false,
		AuthorityEpoch: 5000,
	}
	if ok, _ := e.authorizeRouteViewHeal(ch); ok {
		t.Fatal("非死主的低纪元自我声明必须被拒绝")
	}
}
