package sql_test

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.4.0 W16-2 回归：物化视图依赖项（MatViewMeta.Deps）与基表变更跟踪键
// 按 (库, 表) 记录。
//
// 背景：W16-1 让视图/物化视图目录按库寻址后，Deps 仍存裸表名，dirty 键
// （m:mv_dirty:<裸名>）也只按裸名分片。后果是跨库同名基表共用一份变更集：
// a.t 的一次 INSERT 会把 b.t 的物化视图判定为“依赖侧有新变更”，既产生
// 无意义的刷新，也让增量重算读到错误的行集。本用例锁定改造后的语义：
// 变更集按库隔离、依赖解析按库区分、影子表按物化视图自身所属库定位。

// TestW16MatViewDirtyKeyIsolatedByDB 两库同名基表各自维护变更集。
func TestW16MatViewDirtyKeyIsolatedByDB(t *testing.T) {
	e := newEngine(t)
	sa := w16SetupDB(t, e, "w16ma")
	sb := w16SetupDB(t, e, "w16mb")

	// 两库同名基表，结构一致；物化视图名称全局唯一，故分别命名。
	for _, s := range []*sql.Session{sa, sb} {
		w16Exec(t, e, s, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	}
	w16Exec(t, e, sa, "CREATE MATERIALIZED VIEW mv_a AS SELECT id, v FROM t")
	w16Exec(t, e, sb, "CREATE MATERIALIZED VIEW mv_b AS SELECT id, v FROM t")

	// 基线同步（空表，无变更可重算）。
	if r := w16Exec(t, e, sa, "REFRESH MATERIALIZED VIEW mv_a"); r.AffectedRows != 0 {
		t.Fatalf("baseline refresh mv_a: want 0 affected rows, got %d", r.AffectedRows)
	}
	if r := w16Exec(t, e, sb, "REFRESH MATERIALIZED VIEW mv_b"); r.AffectedRows != 0 {
		t.Fatalf("baseline refresh mv_b: want 0 affected rows, got %d", r.AffectedRows)
	}

	// 仅 w16ma.t 变更：mv_b 必须完全不受影响（改造前裸名键会导致 mv_b 也刷新）。
	w16Exec(t, e, sa, "INSERT INTO t VALUES (1, 10)")
	if r := w16Exec(t, e, sb, "REFRESH MATERIALIZED VIEW mv_b"); r.AffectedRows != 0 {
		t.Fatalf("refresh mv_b after w16ma.t insert: want 0 affected rows (dirty key leaked across DBs), got %d", r.AffectedRows)
	}
	if r := w16Exec(t, e, sa, "REFRESH MATERIALIZED VIEW mv_a"); r.AffectedRows != 1 {
		t.Fatalf("refresh mv_a after w16ma.t insert: want 1 affected row, got %d", r.AffectedRows)
	}
	if rows := mustRows(t, e, "SELECT id, v FROM w16ma.mv_a"); len(rows) != 1 {
		t.Fatalf("mv_a rows: want 1, got %d", len(rows))
	}
	if rows := mustRows(t, e, "SELECT id, v FROM w16mb.mv_b"); len(rows) != 0 {
		t.Fatalf("mv_b rows: want 0 (must not see w16ma.t), got %d", len(rows))
	}

	// 反向：仅 w16mb.t 变更，mv_a 不受影响。
	w16Exec(t, e, sb, "INSERT INTO t VALUES (1, 20)")
	if r := w16Exec(t, e, sa, "REFRESH MATERIALIZED VIEW mv_a"); r.AffectedRows != 0 {
		t.Fatalf("refresh mv_a after w16mb.t insert: want 0 affected rows, got %d", r.AffectedRows)
	}
	if r := w16Exec(t, e, sb, "REFRESH MATERIALIZED VIEW mv_b"); r.AffectedRows != 1 {
		t.Fatalf("refresh mv_b after w16mb.t insert: want 1 affected row, got %d", r.AffectedRows)
	}
	if rows := mustRows(t, e, "SELECT id, v FROM w16mb.mv_b"); len(rows) != 1 || rows[0][1].String() != "20" {
		t.Fatalf("mv_b rows: want [(1,20)], got %v", rows)
	}
}

// TestW16MatViewDepResolvedByQualifiedDB 依赖项按限定库记录：同名基表互不串扰，
// 影子表按物化视图自身所属库定位（换库会话 REFRESH 仍可用）。
func TestW16MatViewDepResolvedByQualifiedDB(t *testing.T) {
	e := newEngine(t)
	sa := w16SetupDB(t, e, "w16sa")
	sb := w16SetupDB(t, e, "w16sb")
	sc := w16SetupDB(t, e, "w16sc")

	for _, s := range []*sql.Session{sa, sb} {
		w16Exec(t, e, s, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	}
	// 物化视图建在 w16sb，显式依赖 w16sa.t：两库同名 t 只应记录限定库那一个。
	w16Exec(t, e, sb, "CREATE MATERIALIZED VIEW mv_q AS SELECT id, v FROM w16sa.t")
	if r := w16Exec(t, e, sb, "REFRESH MATERIALIZED VIEW mv_q"); r.AffectedRows != 0 {
		t.Fatalf("baseline refresh mv_q: want 0 affected rows, got %d", r.AffectedRows)
	}

	// w16sa.t 变更 → 依赖它的 mv_q 走增量（变更集按库命中）。
	w16Exec(t, e, sa, "INSERT INTO t VALUES (1, 100)")
	if r := w16Exec(t, e, sb, "REFRESH MATERIALIZED VIEW mv_q"); r.AffectedRows != 1 {
		t.Fatalf("refresh mv_q in w16sb after w16sa.t insert: want 1 affected row, got %d", r.AffectedRows)
	}

	// 换到第三个库的会话再次刷新：影子表按物化视图所属库（w16sb）定位。
	w16Exec(t, e, sa, "INSERT INTO t VALUES (2, 200)")
	if r := w16Exec(t, e, sc, "REFRESH MATERIALIZED VIEW mv_q"); r.AffectedRows != 1 {
		t.Fatalf("refresh mv_q from w16sc after w16sa.t insert: want 1 affected row, got %d", r.AffectedRows)
	}
	if rows := mustRows(t, e, "SELECT id, v FROM w16sb.mv_q ORDER BY id"); len(rows) != 2 || rows[1][1].String() != "200" {
		t.Fatalf("mv_q rows: want [(1,100) (2,200)], got %v", rows)
	}

	// 仅 w16sb.t 变更（同名但未被依赖）→ mv_q 无新变更，跳过。
	w16Exec(t, e, sb, "INSERT INTO t VALUES (9, 900)")
	if r := w16Exec(t, e, sb, "REFRESH MATERIALIZED VIEW mv_q"); r.AffectedRows != 0 {
		t.Fatalf("refresh mv_q after w16sb.t insert: want 0 affected rows, got %d", r.AffectedRows)
	}
	if rows := mustRows(t, e, "SELECT id FROM w16sb.mv_q"); len(rows) != 2 {
		t.Fatalf("mv_q rows after w16sb.t insert: want 2, got %d", len(rows))
	}
}
