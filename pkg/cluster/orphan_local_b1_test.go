package cluster

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.6.0 B1 本机孤儿账本读取入口单测。

// 覆盖 F-B1a/F-B1c 依赖的 Manager 侧本机读取入口：
//  1. 未装配（纯测试 Manager / 单机）时返回 nil，调用方不得据此伪造"无孤儿"；
//  2. Server.SetManager 装配后能读到本机账本，rows<=0 条目被过滤；
//  3. 高位 region ID 经字符串编码往返不失真（9223372036854776449）。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/storage/btree"
)

// TestLocalOrphanSourceUnassembled Manager 未注入 Server 时不得返回伪数据。
func TestLocalOrphanSourceUnassembled(t *testing.T) {
	mgr := NewManager("node-self")
	defer mgr.Stop()
	if got := mgr.LocalOrphanReplicas(); got != nil {
		t.Fatalf("expected nil orphans without source, got %+v", got)
	}
	if got := mgr.LocalOrphanRowCounts(); got != nil {
		t.Fatalf("expected nil row counts without source, got %+v", got)
	}
	// nil Manager 同样不能 panic（SQL 层单机路径 e.mgr == nil 已提前返回，
	// 但防御性保留：直接调用不得崩）。
	var nilMgr *Manager
	if got := nilMgr.LocalOrphanRowCounts(); got != nil {
		t.Fatalf("expected nil row counts from nil manager, got %+v", got)
	}
}

// TestLocalOrphanSourceAssembled SetManager 装配后本机账本可被 Manager 读取。
func TestLocalOrphanSourceAssembled(t *testing.T) {
	srv := NewServer(btree.NewKV(32), "node-c")
	mgr := NewManager("node-c")
	defer mgr.Stop()
	srv.SetManager(mgr)

	// 装配完成为空：空账本 → nil（与"不可读"在上层都等价于不拦截，但语义上
	// 这里确实读到了"没有孤儿"）。
	if got := mgr.LocalOrphanReplicas(); len(got) != 0 {
		t.Fatalf("expected empty ledger, got %+v", got)
	}
	if got := mgr.LocalOrphanRowCounts(); got != nil {
		t.Fatalf("expected nil counts for empty ledger, got %+v", got)
	}

	rid := storage.ID(9223372036854776449)
	srv.recordOrphanReplica(rid, 5, "region-push:local-extra")
	stats := mgr.LocalOrphanReplicas()
	if len(stats) != 1 || stats[0].Rows != 5 {
		t.Fatalf("expected 1 orphan with 5 rows, got %+v", stats)
	}
	counts := mgr.LocalOrphanRowCounts()
	if len(counts) != 1 || counts[rid] != 5 {
		t.Fatalf("expected counts[%d]=5, got %+v", uint64(rid), counts)
	}

	// 清除后立即反映（SQL 层每轮均衡都读快照，不能有缓存滞后）。
	srv.clearOrphanReplica(rid)
	if got := mgr.LocalOrphanRowCounts(); got != nil {
		t.Fatalf("expected nil counts after clear, got %+v", got)
	}

	// 多 region：只统计 rows>0，且按 region 升序稳定。
	srv.recordOrphanReplica(storage.ID(30), 1, "a")
	srv.recordOrphanReplica(storage.ID(10), 3, "b")
	srv.recordOrphanReplica(storage.ID(20), 0, "ignored")
	stats = mgr.LocalOrphanReplicas()
	if len(stats) != 2 {
		t.Fatalf("expected 2 entries (rows>0 only), got %+v", stats)
	}
	if stats[0].RegionID != "10" || stats[1].RegionID != "30" {
		t.Fatalf("expected ascending region order, got %+v", stats)
	}
}
