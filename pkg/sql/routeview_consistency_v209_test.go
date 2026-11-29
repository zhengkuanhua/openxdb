package sql

// v2.0.9 R2 F3-b 回归用例：SHOW REGION ROUTES CONSISTENCY 判定口径修正。
//
// 缺陷背景（三机真机现场）：三端 SHOW REGION ROUTES 对 772/773/774/791 四条 region
// 全部显示 owner=node-b、local=false，逐条差异为 0；但 node-b 执行 CONSISTENCY 报
// 8 行 owner_mismatch（expected_owner="-"，actual_owner=node-b，对 node-a/node-c
// 各 4 行），node-a/node-c 报 0 行。
//
// 根因：展示层与核对层不同源。
//   - 展示层 regionNode 把 Node=="" 的条目渲染成"本机"（未指派视同本地，M3 单机兼容），
//     对端拉取的视图在服务端也被补记成对端自身，于是三端显示一致；
//   - CONSISTENCY 的 expected 直接取 authoritativeRouteView().Node，空串照样透传成
//     "-"，actual 却是对端补齐后的 node-b → 同一条 region 自己跟自己报差异。
//
// 本文件覆盖的验收点：
//   - TestV209AdoptUnassignedOwnerChanges：缺省归属归位的纯函数口径（对端一致指向本机
//     才归位；指向他端/无权威票不归位；纪元 +1）；
//   - TestV209ConsistencyUnassignedMatchesShowRegionRoutes：现场形态下 CONSISTENCY
//     必须 0 行（旧实现报 2N 行），且与 SHOW REGION ROUTES 的 node 列同源；
//   - TestV209RouteViewHealAdoptsUnassignedAndPersists：对端一致认定属本机时自愈把空
//     owner 补记落盘 m:regions（旧实现 healed 恒为 0，永不 persist），Local 不被误标，
//     重复执行幂等；
//   - TestV209ConsistencyLocalUnassignedClassified：对端认定为其他节点而本机仍为缺省
//     时，单独归类 local_unassigned，不再混成 owner_mismatch，且不改写视图。

import (
	"fmt"
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v209RawSplit 建表并切分，但**不写归属**：显式 region 的 Node 保持空串，
// 复现现场"落盘视图 owner 为空、展示层按缺省渲染成本机"的形态。
func v209RawSplit(t *testing.T, ex *Executor, eng *Engine, table string, parts int) []storage.ID {
	t.Helper()
	bounds := make([]int64, 0, parts-1)
	for i := 1; i < parts; i++ {
		bounds = append(bounds, int64(i*4))
	}
	v209CreateSplit(t, eng, table, 4*parts, bounds)
	ids := v209ExplicitRegionIDs(t, eng, table)
	if len(ids) != parts {
		t.Fatalf("region 数 = %d, want %d", len(ids), parts)
	}
	for _, rid := range ids {
		rg, found := ex.router.FindRegion(rid)
		if !found {
			t.Fatalf("FindRegion(%d) 未命中", rid)
		}
		if rg.Node != "" {
			t.Fatalf("region %d 建表后 owner = %q, want 空（本用例要求缺省归属形态）", rid, rg.Node)
		}
	}
	return ids
}

// v209RawSplitConsistency 断言 CONSISTENCY 结果行数，并返回各行（node/detail/expected/actual）。
func v209ConsistencyRows(t *testing.T, ex *Executor) [][]string {
	t.Helper()
	sess := &Session{}
	res, err := ex.execShowRegionRoutesConsistency(sess)
	if err != nil {
		t.Fatalf("CONSISTENCY 执行失败: %v", err)
	}
	if got := len(res.Columns); got != 6 {
		t.Fatalf("CONSISTENCY 列数 = %d, want 6 (%v)", got, res.Columns)
	}
	rows := make([][]string, 0, len(res.Rows))
	for _, r := range res.Rows {
		vals := make([]string, 0, len(r))
		for _, v := range r {
			vals = append(vals, strings.TrimSpace(v.String()))
		}
		rows = append(rows, vals)
	}
	return rows
}

// TestV209AdoptUnassignedOwnerChanges 覆盖缺省归属归位的判定口径。
func TestV209AdoptUnassignedOwnerChanges(t *testing.T) {
	const (
		adopt  = storage.ID(11) // 对端一致指向本机 → 归位
		other  = storage.ID(12) // 对端一致指向他端 → 不动
		split  = storage.ID(13) // 对端 1:1 分歧（字典序最小非本机）→ 不动
		solo   = storage.ID(14) // 仅一端有该 region 且指向本机 → 归位
		none   = storage.ID(15) // 对端也无归属信息 → 不动
		remote = storage.ID(16) // 对端一致指向本机，但本机不持有（Local=false）→ 不动
	)
	pending := map[storage.ID]sharding.RegionInfo{
		adopt:  {RegionID: adopt, Node: "", Local: true},
		other:  {RegionID: other, Node: "", Local: true},
		split:  {RegionID: split, Node: "", Local: true},
		solo:   {RegionID: solo, Node: "", Local: true},
		none:   {RegionID: none, Node: "", Local: true},
		remote: {RegionID: remote, Node: "", Local: false},
	}
	peerA := map[storage.ID]sharding.RegionInfo{
		adopt:  {RegionID: adopt, Node: "node-b", RegionEpoch: 3},
		other:  {RegionID: other, Node: "node-a", RegionEpoch: 3},
		split:  {RegionID: split, Node: "node-b", RegionEpoch: 3},
		solo:   {RegionID: solo, Node: "node-b", RegionEpoch: 2},
		remote: {RegionID: remote, Node: "node-b", RegionEpoch: 2},
	}
	peerC := map[storage.ID]sharding.RegionInfo{
		adopt:  {RegionID: adopt, Node: "node-b", RegionEpoch: 4},
		other:  {RegionID: other, Node: "node-a", RegionEpoch: 3},
		split:  {RegionID: split, Node: "node-c", RegionEpoch: 3},
		remote: {RegionID: remote, Node: "node-b", RegionEpoch: 2},
	}

	got := adoptUnassignedOwnerChanges(pending, []map[storage.ID]sharding.RegionInfo{peerA, peerC}, "node-b")
	byRID := make(map[storage.ID]routeViewOwnerChange, len(got))
	for _, ch := range got {
		byRID[ch.RegionID] = ch
	}
	if len(got) != 2 {
		t.Fatalf("归位条数 = %d, want 2（仅 adopt/solo，对端分歧的 split 不得归位）: %v", len(got), got)
	}
	if ch, ok := byRID[adopt]; !ok {
		t.Fatalf("adopt 未归位: %v", got)
	} else if ch.To != "node-b" || ch.From != "" || ch.Epoch != 5 {
		t.Fatalf("adopt 改写 = %+v, want From=\"\" To=node-b Epoch=5（权威 epoch4+1）", ch)
	}
	if ch, ok := byRID[solo]; !ok {
		t.Fatalf("solo 未归位: %v", got)
	} else if ch.To != "node-b" || ch.Epoch != 3 {
		t.Fatalf("solo 改写 = %+v, want To=node-b Epoch=3", ch)
	}
	for _, rid := range []storage.ID{other, split, none, remote} {
		if ch, ok := byRID[rid]; ok {
			t.Fatalf("region %d 不应归位（对端未认定属本机），却得到 %+v", rid, ch)
		}
	}
	if out := adoptUnassignedOwnerChanges(pending, nil, "node-b"); out != nil {
		t.Fatalf("无对端时不应归位: %v", out)
	}
	if out := adoptUnassignedOwnerChanges(nil, []map[storage.ID]sharding.RegionInfo{peerA}, "node-b"); out != nil {
		t.Fatalf("无缺省条目时不应归位: %v", out)
	}
}

// TestV209ConsistencyUnassignedMatchesShowRegionRoutes 复现现场形态：落盘视图 owner 为空、
// 对端视图已记录本机。要求 CONSISTENCY 0 行，且与 SHOW REGION ROUTES 的 node 列同源。
func TestV209ConsistencyUnassignedMatchesShowRegionRoutes(t *testing.T) {
	addrA, rA := v209RouteViewPeer(t, "node-a")
	addrC, rC := v209RouteViewPeer(t, "node-c")
	eng, ex := v209Env(t, "node-b")

	ids := v209RawSplit(t, ex, eng, "cons_raw", 3)
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: addrA},
		v209Peer{id: "node-c", addr: addrC},
	)

	// 对端视图：与现场一致——每条 region 都已记录 owner=node-b（显式老 region 形态）。
	views := make([]sharding.RegionInfo, 0, len(ids))
	for _, rid := range ids {
		views = append(views, v209RouteView(rid, "node-b", 2)...)
	}
	rA.SetRegions(1, views)
	rC.SetRegions(1, views)

	// 展示层：node 列按"未指派 → 本机"渲染，三端因此显示一致。
	for _, rid := range ids {
		if got := ex.regionNode(rid); got != "node-b" {
			t.Fatalf("SHOW REGION ROUTES node 列(%d) = %q, want node-b", rid, got)
		}
	}

	// 核对层必须与展示层同源：不得再出现 expected="-" / actual=node-b 的假差异。
	if rows := v209ConsistencyRows(t, ex); len(rows) != 0 {
		t.Fatalf("CONSISTENCY 差异行 = %d, want 0（旧实现会报 %d 行 owner_mismatch）: %v",
			len(rows), 2*len(ids), rows)
	}
}

// TestV209RouteViewHealAdoptsUnassignedAndPersists 自愈必须把"对端一致认定属本机"的
// 缺省归属补记并落盘，否则展示层的归属永远靠缺省撑着，重启后依旧不同源。
func TestV209RouteViewHealAdoptsUnassignedAndPersists(t *testing.T) {
	addrA, rA := v209RouteViewPeer(t, "node-a")
	addrC, rC := v209RouteViewPeer(t, "node-c")
	eng, ex := v209Env(t, "node-b")

	ids := v209RawSplit(t, ex, eng, "heal_raw", 2)
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: addrA},
		v209Peer{id: "node-c", addr: addrC},
	)
	views := make([]sharding.RegionInfo, 0, len(ids))
	for _, rid := range ids {
		views = append(views, v209RouteView(rid, "node-b", 2)...)
	}
	rA.SetRegions(1, views)
	rC.SetRegions(1, views)

	localBefore := make(map[storage.ID]bool, len(ids))
	for _, rid := range ids {
		rg, _ := ex.router.FindRegion(rid)
		localBefore[rid] = rg.Local
	}
	buf := v209BalLogCapture(t)
	if healed := ex.healRouteViewsFromPeers("unit-adopt"); healed != len(ids) {
		t.Fatalf("归位条数 = %d, want %d（缺省归属必须被补记，日志：%q）", healed, len(ids), buf.String())
	}
	for _, rid := range ids {
		rg, found := ex.router.FindRegion(rid)
		if !found {
			t.Fatalf("FindRegion(%d) 未命中", rid)
		}
		if rg.Node != "node-b" {
			t.Fatalf("region %d owner = %q, want node-b（归位后落盘视图必须显式归属）", rid, rg.Node)
		}
		if rg.RegionEpoch != 3 {
			t.Fatalf("region %d epoch = %d, want 3（权威 epoch2+1）", rid, rg.RegionEpoch)
		}
		if rg.Local != localBefore[rid] {
			t.Fatalf("region %d Local 被改动 = %v, want %v（归位只补 owner，不得改写持有标记）",
				rid, rg.Local, localBefore[rid])
		}
	}
	if lines := v209BalLogLines(buf, "sql: route view heal(unit-adopt): rid="); len(lines) != len(ids) {
		t.Fatalf("归位日志条数 = %d, want %d (%q)", len(lines), len(ids), buf.String())
	}

	// 落盘校验：m:regions 必须已经写成显式归属，而不是留空等展示层兜底。
	tx, err := ex.tm.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	raw, err := tx.Get(metaRegionsKey)
	_ = tx.Rollback()
	if err != nil {
		t.Fatalf("读取 %s: %v", metaRegionsKey, err)
	}
	if len(raw) == 0 {
		t.Fatalf("%s 为空，缺省归属未落盘", metaRegionsKey)
	}
	_, metas, err := loadRegionMeta(func(key []byte) ([]byte, error) { return raw, nil })
	if err != nil {
		t.Fatalf("loadRegionMeta: %v", err)
	}
	byID := make(map[storage.ID]sharding.RegionInfo, len(metas))
	for _, meta := range metas {
		byID[meta.RegionID] = meta
	}
	for _, rid := range ids {
		meta, ok := byID[rid]
		if !ok {
			t.Fatalf("落盘 meta 缺 region %d（已落盘 %d 条）", rid, len(metas))
		}
		if meta.Node != "node-b" {
			t.Fatalf("落盘 meta region %d Node = %q, want node-b", rid, meta.Node)
		}
		if meta.Local != localBefore[rid] {
			t.Fatalf("落盘 meta region %d Local = %v, want %v", rid, meta.Local, localBefore[rid])
		}
	}

	// 归位后展示层与核对层仍然同源（同一份显式归属）。
	if rows := v209ConsistencyRows(t, ex); len(rows) != 0 {
		t.Fatalf("归位后 CONSISTENCY 差异行 = %d, want 0: %v", len(rows), rows)
	}
	// 幂等：各端已一致，再跑一次不得继续改写。
	if healed := ex.healRouteViewsFromPeers("unit-adopt"); healed != 0 {
		t.Fatalf("重复自愈条数 = %d, want 0（幂等）", healed)
	}
}

// TestV209ConsistencyLocalUnassignedClassified 对端认定属其他节点、本机仍为缺省时，
// 必须单独归类 local_unassigned（展示层显示本机、落盘却是空），不得混成 owner_mismatch，
// 也不得由自愈擅自改判归属。
func TestV209ConsistencyLocalUnassignedClassified(t *testing.T) {
	addrA, rA := v209RouteViewPeer(t, "node-a")
	addrC, rC := v209RouteViewPeer(t, "node-c")
	eng, ex := v209Env(t, "node-b")

	ids := v209RawSplit(t, ex, eng, "cons_unassigned", 2)
	v209RegisterNodes(t, ex, "node-b",
		v209Peer{id: "node-a", addr: addrA},
		v209Peer{id: "node-c", addr: addrC},
	)
	moved := ids[0]
	rA.SetRegions(1, append(v209RouteView(moved, "node-a", 2), v209RouteView(ids[1], "node-b", 2)...))
	rC.SetRegions(1, append(v209RouteView(moved, "node-a", 2), v209RouteView(ids[1], "node-b", 2)...))

	rows := v209ConsistencyRows(t, ex)
	if len(rows) != 2 {
		t.Fatalf("差异行 = %d, want 2（仅 %d 一条对端已认领，但对 node-a/node-c 各一行）: %v",
			len(rows), moved, rows)
	}
	for _, row := range rows {
		// 列顺序：region_id / table_id / node / expected_owner / actual_owner / detail
		if row[0] != fmt.Sprintf("%d", moved) {
			t.Fatalf("差异行 region = %q, want %d", row[0], moved)
		}
		if row[2] != "node-b" {
			t.Fatalf("差异行 node = %q, want node-b（本机缺省归属）", row[2])
		}
		if row[3] != "-" {
			t.Fatalf("expected_owner = %q, want -（本机确实未指派，不得伪造成 node-b）", row[3])
		}
		if row[4] != "node-a" {
			t.Fatalf("actual_owner = %q, want node-a", row[4])
		}
		if row[5] != "local_unassigned" {
			t.Fatalf("差异类型 = %q, want local_unassigned（不得混成 owner_mismatch）", row[5])
		}
	}

	// 该条虽被对端认领为 node-a，但本机缺省归属不能被自愈擅自改判（缺的是一致性决策）。
	if healed := ex.healRouteViewsFromPeers("unit-unassigned"); healed != len(ids)-1 {
		t.Fatalf("归位条数 = %d, want %d（只归位对端指向本机的那条）", healed, len(ids)-1)
	}
	rg, _ := ex.router.FindRegion(moved)
	if rg.Node != "" {
		t.Fatalf("region %d owner = %q, want 空（缺省归属不得被远端单方认领）", moved, rg.Node)
	}
}
