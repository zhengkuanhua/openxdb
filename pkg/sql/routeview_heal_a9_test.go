// Copyright 2025 The OpenXDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.
//
// AIGC NOTICE: This file was produced with the assistance of an AI coding
// tool and has been reviewed by a human maintainer.

package sql

// v2.6.0 A-9 回归用例：存活侧各端视图"一致地"停在已失联 owner 上时，
// 归属改判必须仍能产出（死主接管），否则 region 永久停在 PARTIAL_READ。
//
// 现场背景（20261218 真机 A-8 第一轮 baseline）：隔离 node-c 后，201 与 202
// 的视图都仍记录 owner=node-c，两端完全一致 → reconcile 依赖的归属分歧
// （len(tally)>=2）不成立 → A-8 死主分支拿不到候选；写路径持续 PARTIAL_READ，
// 多数派写 ok=0、rejected=7，验收 fails=3。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// TestRouteViewHealA9DeadOwnerWhenViewsAgree 两端视图都指向死主时仍要产出改判。
// 存活侧（node-a/node-b）中按 region id 选唯一接管者，故两端视角里恰有一端产出。
func TestRouteViewHealA9DeadOwnerWhenViewsAgree(t *testing.T) {
	const rid = storage.ID(9223372036854776449)
	peer := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-c"},
	}
	var got []routeViewOwnerChange
	for _, selfID := range []string{"node-a", "node-b"} {
		self := map[storage.ID]sharding.RegionInfo{
			rid: {RegionID: rid, Node: "node-c", Local: true},
		}
		other := "node-b"
		if selfID == "node-b" {
			other = "node-a"
		}
		peerCopy := map[storage.ID]sharding.RegionInfo{
			rid: {RegionID: rid, Node: "node-c"},
		}
		_ = peer
		out := reconcileRouteViewOwnersAlive(self, []map[storage.ID]sharding.RegionInfo{peerCopy},
			[]string{other}, selfID)
		got = append(got, out...)
	}
	if len(got) != 1 {
		t.Fatalf("存活侧接管条数 = %d, want 1（必须唯一）: %+v", len(got), got)
	}
	ch := got[0]
	if !ch.DeadOwner {
		t.Fatalf("DeadOwner = false, want true: %+v", ch)
	}
	if ch.From != "node-c" {
		t.Fatalf("From = %q, want node-c", ch.From)
	}
	if ch.To != ch.To || (ch.To != "node-a" && ch.To != "node-b") {
		t.Fatalf("To = %q, want 存活侧节点", ch.To)
	}
}

// TestRouteViewHealA9LiveOwnerNotDead 原 owner 仍在存活集合内不得标死主。
func TestRouteViewHealA9LiveOwnerNotDead(t *testing.T) {
	const rid = storage.ID(7)
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-b", Local: true},
	}
	peerB := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "node-b"},
	}
	out := reconcileRouteViewOwnersAlive(self, []map[storage.ID]sharding.RegionInfo{peerB},
		[]string{"node-b"}, "node-a")
	for _, ch := range out {
		if ch.DeadOwner {
			t.Fatalf("活主被标死主: %+v", ch)
		}
	}
}

// TestRouteViewHealA9UnassignedNotDead 未指派 region 不属于死主接管。
func TestRouteViewHealA9UnassignedNotDead(t *testing.T) {
	const rid = storage.ID(11)
	self := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: "", Local: true},
	}
	peerB := map[storage.ID]sharding.RegionInfo{
		rid: {RegionID: rid, Node: ""},
	}
	out := reconcileRouteViewOwnersAlive(self, []map[storage.ID]sharding.RegionInfo{peerB},
		[]string{"node-b"}, "node-a")
	for _, ch := range out {
		if ch.DeadOwner {
			t.Fatalf("未指派 region 被标死主: %+v", ch)
		}
	}
}

// TestRouteViewHealA9NoAlivePeersNoDeadClaim 存活集合只有本机时不得单方接管。
func TestRouteViewHealA9NoAlivePeersNoDeadClaim(t *testing.T) {
	const rid = storage.ID(13)
	if ch, ok := deadOwnerTakeoverChange(rid, "node-c", "node-a", nil); ok {
		t.Fatalf("单机存活时不得接管死主 region: %+v", ch)
	}
}

// TestRouteViewHealA9SingleOwnerDeterministic 同一 region 在同一存活集合下
// 只能有一个确定性接管者，避免两端互抢造成改判拉锯。
func TestRouteViewHealA9SingleOwnerDeterministic(t *testing.T) {
	owners := make(map[string]int)
	for i := 0; i < 50; i++ {
		rid := storage.ID(1000 + i)
		for _, selfID := range []string{"node-a", "node-b"} {
			if ch, ok := deadOwnerTakeoverChange(rid, "node-c", selfID, []string{"node-a", "node-b"}); ok {
				owners[ch.To]++
			}
		}
		if n := owners["node-a"] + owners["node-b"]; n != i+1 {
			t.Fatalf("第 %d 轮 region 的接管者数量 = %d, want %d（必须唯一）", i, n-i, 1)
		}
	}
}
