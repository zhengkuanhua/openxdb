package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.6.0 B1 孤儿副本只读探针（SHOW ORPHAN REPLICAS）单测。

// 覆盖 F-B1c：
//  1. 解析：SHOW ORPHAN REPLICAS / SHOW ORPHANS / 带分号版本都落到
//     ShowOrphanReplicasStmt，且不吞后续无关 token；
//  2. 渲染：未装配集群为空集（不报错、不伪造行）；装配后逐条输出、
//     region_id 走字符串列（高位 ID 不失真）、rows<=0 被过滤；
//  3. 执行入口：mgr==nil 与 mgr 非 nil（空账本）都不 panic 且返回空集。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

func TestParseShowOrphanReplicas(t *testing.T) {
	for _, text := range []string{
		"SHOW ORPHAN REPLICAS",
		"SHOW ORPHANS",
		"show orphan replicas;",
	} {
		st, err := Parse(text)
		if err != nil {
			t.Fatalf("%q: parse: %v", text, err)
		}
		if _, ok := st.(*ShowOrphanReplicasStmt); !ok {
			t.Fatalf("%q: expected *ShowOrphanReplicasStmt, got %T", text, st)
		}
	}
}

// TestExecShowOrphanReplicasWithoutCluster 单机（mgr==nil）返回空集，不是错误。
func TestExecShowOrphanReplicasWithoutCluster(t *testing.T) {
	e := &Executor{}
	res, err := e.execShowOrphanReplicas(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res == nil || len(res.Rows) != 0 {
		t.Fatalf("expected empty result without cluster, got %+v", res)
	}
	if len(res.Columns) != 6 {
		t.Fatalf("expected 6 columns, got %v", res.Columns)
	}
	if res.Columns[0] != "node" || res.Columns[1] != "region_id" || res.Columns[2] != "orphan_rows" ||
		res.Columns[3] != "pending_reconcile" || res.Columns[4] != "since" || res.Columns[5] != "reason" {
		t.Fatalf("unexpected column layout: %v", res.Columns)
	}
}

// TestExecShowOrphanReplicasEmptyLedger 装配了集群但账本为空（baseline 正常态）。
func TestExecShowOrphanReplicasEmptyLedger(t *testing.T) {
	e := &Executor{}
	mgr := cluster.NewManager("node-a")
	defer mgr.Stop()
	e.mgr = mgr
	res, err := e.execShowOrphanReplicas(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("expected empty result for clean baseline, got %+v", res.Rows)
	}
}

// TestOrphanReplicaResultRendering 渲染契约：region_id 字符串、rows<=0 过滤。
func TestOrphanReplicaResultRendering(t *testing.T) {
	stats := []cluster.OrphanReplicaInfo{
		{RegionID: "9223372036854776449", Rows: 5, Since: "2026-12-19T02:20:00Z", Reason: "region-push:local-extra"},
		{RegionID: "10", Rows: 0, Since: "2026-12-19T02:20:00Z", Reason: "noop"},
		{RegionID: "30", Rows: 1, Since: "2026-12-19T02:21:00Z", Reason: "orphan-reconcile:pending"},
	}
	res := orphanReplicaResult("node-a", stats)
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 rendered rows (rows>0 only), got %d (%+v)", len(res.Rows), res.Rows)
	}
	row := res.Rows[0]
	if row[0].S != "node-a" {
		t.Fatalf("expected node id node-a, got %q", row[0].S)
	}
	if row[1].S != "9223372036854776449" {
		t.Fatalf("expected region id string encoding, got %q", row[1].S)
	}
	if row[2].I != 5 {
		t.Fatalf("expected orphan_rows 5, got %d", row[2].I)
	}
	if row[3].S != "yes" {
		t.Fatalf("expected pending_reconcile=yes, got %q", row[3].S)
	}
	if row[5].S != "region-push:local-extra" {
		t.Fatalf("expected reason preserved, got %q", row[5].S)
	}
	if res.Rows[1][1].S != "30" {
		t.Fatalf("expected second row region 30, got %q", res.Rows[1][1].S)
	}
}
