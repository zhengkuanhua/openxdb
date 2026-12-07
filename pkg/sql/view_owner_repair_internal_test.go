package sql

// v2.4.0 W16-3 回归：存量视图库归属迁移（repairViewOwner 纯逻辑层）。
//
// 背景：W16-1/W16-2 让视图、物化视图及其依赖按 (库, 名) 寻址，但 v2.4.0 之前
// 写入的目录没有 db 字段，运行期一律按 default 归属——非 default 库里早期创建的
// 视图因此会"漂移"到 default 命名空间。REPAIR VIEW OWNER <db> 提供一次性迁移：
// 只改 DB 为空的存量条目，显式归属的条目不动（幂等）；冲突时整体失败，不留半迁移。
//
// 覆盖点：视图迁移、物化视图与影子表联动迁移、冲突整体失败、空目标拒绝、幂等。

import (
	"strings"
	"testing"
)

// w163View 构造视图元数据；db 为空表示 v2.4.0 之前的存量条目。
func w163View(name, db string) *ViewMeta {
	return &ViewMeta{Name: name, DB: db, Select: &SelectStmt{From: "t"}}
}

// w163MV 构造物化视图元数据（Simple 视图，影子表与自身同名）。
func w163MV(name, db string, shadowID uint64) *MatViewMeta {
	return &MatViewMeta{Name: name, DB: db, Select: &SelectStmt{From: "t"}, ShadowID: shadowID, Simple: true}
}

// w163Table 构造表元数据（影子表以同名表形式存在于 m:tables）。
func w163Table(name, db string, id uint64) *TableMeta {
	return &TableMeta{Name: name, DB: db, ID: id, PK: "id"}
}

// TestW163RepairLegacyViewOwner 存量视图迁移到目标库，归属判定随之切换。
func TestW163RepairLegacyViewOwner(t *testing.T) {
	views := []*ViewMeta{w163View("v", ""), w163View("w", "keepdb")}
	mvs := []*MatViewMeta{}
	tabs := []*TableMeta{}

	nv, nm, ns, err := repairViewOwner(views, mvs, tabs, "shop")
	if err != nil {
		t.Fatalf("repairViewOwner: %v", err)
	}
	if nv != 1 || nm != 0 || ns != 0 {
		t.Fatalf("counts: want (1,0,0), got (%d,%d,%d)", nv, nm, ns)
	}
	if got := viewDBOf(views[0]); got != "shop" {
		t.Fatalf("legacy view owner: want shop, got %q", got)
	}
	// 显式归属的条目不受影响，且不与目标库视图串名。
	if got := viewDBOf(views[1]); got != "keepdb" {
		t.Fatalf("explicit owner must stay: want keepdb, got %q", got)
	}
	if findViewInDB(views, "shop", "w") != nil {
		t.Fatalf("view w must not appear in shop namespace")
	}
	if findViewInDB(views, "shop", "v") == nil {
		t.Fatalf("view v must be addressable in shop namespace")
	}
}

// TestW163RepairLegacyMatViewMigratesShadow 物化视图与影子表一起迁移，避免刷新找错库。
func TestW163RepairLegacyMatViewMigratesShadow(t *testing.T) {
	mvs := []*MatViewMeta{w163MV("mv", "", 42)}
	// 另一库里同名普通表不得被误迁移。
	tabs := []*TableMeta{w163Table("mv", "", 42), w163Table("mv", "otherdb", 43)}

	nv, nm, ns, err := repairViewOwner(nil, mvs, tabs, "shop")
	if err != nil {
		t.Fatalf("repairViewOwner: %v", err)
	}
	if nv != 0 || nm != 1 || ns != 1 {
		t.Fatalf("counts: want (0,1,1), got (%d,%d,%d)", nv, nm, ns)
	}
	if got := mvDBOf(mvs[0]); got != "shop" {
		t.Fatalf("matview owner: want shop, got %q", got)
	}
	if got := findTableInDB(tabs, "shop", "mv"); got == nil || got.ID != 42 {
		t.Fatalf("shadow table must follow matview owner into shop")
	}
	if got := findTableInDB(tabs, "otherdb", "mv"); got == nil || got.ID != 43 {
		t.Fatalf("unrelated same-name table in other db must stay put")
	}
}

// TestW163RepairOwnerConflictFailsWhole 目标库已有同名对象时整体失败且不改动任何条目。
func TestW163RepairOwnerConflictFailsWhole(t *testing.T) {
	cases := []struct {
		name string
		view []*ViewMeta
		mv   []*MatViewMeta
		tabs []*TableMeta
		want string
	}{
		{
			name: "view",
			view: []*ViewMeta{w163View("v", ""), w163View("v", "shop")},
			want: "view v already exists",
		},
		{
			name: "matview",
			mv:   []*MatViewMeta{w163MV("m", "", 7), w163MV("m", "shop", 8)},
			want: "materialized view m already exists",
		},
		{
			name: "table",
			mv:   []*MatViewMeta{w163MV("m", "", 7)},
			tabs: []*TableMeta{w163Table("m", "shop", 9)},
			want: "table m already exists",
		},
	}
	for _, c := range cases {
		if _, _, _, err := repairViewOwner(c.view, c.mv, c.tabs, "shop"); err == nil {
			t.Fatalf("%s: want conflict error, got nil", c.name)
		} else if !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: want error containing %q, got %v", c.name, c.want, err)
		}
		// 失败路径不得修改任何条目。
		for _, v := range c.view {
			if v.DB != "" && v != c.view[len(c.view)-1] {
				t.Fatalf("%s: view %s mutated on failure", c.name, v.Name)
			}
		}
		if c.view != nil && c.view[0].DB != "" {
			t.Fatalf("%s: legacy view must stay unowned after failure", c.name)
		}
		if c.mv != nil && c.mv[0].DB != "" {
			t.Fatalf("%s: legacy matview must stay unowned after failure", c.name)
		}
		if len(c.tabs) > 0 && c.mv != nil {
			for _, tb := range c.tabs {
				if tb.DB == "shop" && tb.ID == 9 {
					continue // 预置的同名表本就属 shop
				}
				if tb.DB != "" {
					t.Fatalf("%s: table %s mutated on failure", c.name, tb.Name)
				}
			}
		}
	}
}

// TestW163RepairOwnerEmptyTarget 目标库名为空直接拒绝。
func TestW163RepairOwnerEmptyTarget(t *testing.T) {
	for _, target := range []string{"", "   "} {
		if _, _, _, err := repairViewOwner([]*ViewMeta{w163View("v", "")}, nil, nil, target); err == nil {
			t.Fatalf("target %q: want error, got nil", target)
		} else if !strings.Contains(err.Error(), "requires a database name") {
			t.Fatalf("target %q: want database-name error, got %v", target, err)
		}
	}
}

// TestW163RepairOwnerIdempotent 迁移后再跑一遍不再有改动（已归属条目全部跳过）。
func TestW163RepairOwnerIdempotent(t *testing.T) {
	views := []*ViewMeta{w163View("v", "")}
	mvs := []*MatViewMeta{w163MV("m", "", 5)}
	tabs := []*TableMeta{w163Table("m", "", 5)}

	if nv, nm, ns, err := repairViewOwner(views, mvs, tabs, "shop"); err != nil || nv != 1 || nm != 1 || ns != 1 {
		t.Fatalf("first repair: got (%d,%d,%d) err=%v", nv, nm, ns, err)
	}
	nv, nm, ns, err := repairViewOwner(views, mvs, tabs, "shop")
	if err != nil {
		t.Fatalf("second repair: %v", err)
	}
	if nv != 0 || nm != 0 || ns != 0 {
		t.Fatalf("second repair must be a no-op: got (%d,%d,%d)", nv, nm, ns)
	}
	// 目标库已存在同名对象，但条目已显式归属，不应误判冲突。
	if _, _, _, err := repairViewOwner(views, mvs, tabs, "shop"); err != nil {
		t.Fatalf("idempotent rerun must not report conflict: %v", err)
	}
}
