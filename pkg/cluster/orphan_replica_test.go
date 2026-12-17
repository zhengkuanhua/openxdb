package cluster

// v2.6.0 A-2（baseline F4）：孤儿副本账本与只读探针单测。
//
// 覆盖：登记/刷新/清除语义（rows<=0 不清、clear 幂等）、快照排序与字段、
// 探针协议往返（真实 TCP：一个 server 登记孤儿，另一个 Manager 拉取）。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/storage/btree"
)

// TestOrphanLedgerRecordRefreshClear 账本登记语义：
// 首次登记留 since，重复登记只刷行数与原因；清除后不可再查到。
func TestOrphanLedgerRecordRefreshClear(t *testing.T) {
	s := &Server{SelfID: "node-c"}
	rid := storage.ID(9223372036854776449)

	s.recordOrphanReplica(rid, 2, "region-push:local-extra")
	stats := s.OrphanReplicaStats()
	if len(stats) != 1 || stats[0].Rows != 2 {
		t.Fatalf("expected 1 orphan with 2 rows, got %+v", stats)
	}
	if stats[0].RegionID != "9223372036854776449" {
		t.Fatalf("unexpected region id encoding: %q", stats[0].RegionID)
	}
	if stats[0].Since == "" {
		t.Fatalf("expected since timestamp recorded, got %+v", stats[0])
	}
	first := stats[0].Since

	s.recordOrphanReplica(rid, 5, "orphan-reconcile:pending")
	stats = s.OrphanReplicaStats()
	if len(stats) != 1 || stats[0].Rows != 5 {
		t.Fatalf("expected refresh to update rows to 5, got %+v", stats)
	}
	if stats[0].Since != first {
		t.Fatalf("expected since to stay at first sighting (%s), got %s", first, stats[0].Since)
	}
	if stats[0].Reason != "orphan-reconcile:pending" {
		t.Fatalf("expected reason refresh, got %q", stats[0].Reason)
	}

	// rows<=0 不产生新登记（对账消化由 clearOrphanReplica 负责）。
	s.recordOrphanReplica(storage.ID(1), 0, "noop")
	if len(s.OrphanReplicaStats()) != 1 {
		t.Fatalf("rows<=0 must not create a ledger entry")
	}

	if !s.clearOrphanReplica(rid) {
		t.Fatalf("expected clear to report removal")
	}
	if len(s.OrphanReplicaStats()) != 0 {
		t.Fatalf("expected ledger empty after clear, got %+v", s.OrphanReplicaStats())
	}
	if s.clearOrphanReplica(rid) {
		t.Fatalf("expected second clear to be a no-op (false)")
	}
}

// TestOrphanLedgerStatsSorted 快照按 region 升序，便于日志与跨端比对。
func TestOrphanLedgerStatsSorted(t *testing.T) {
	s := &Server{SelfID: "node-c"}
	s.recordOrphanReplica(storage.ID(30), 1, "a")
	s.recordOrphanReplica(storage.ID(10), 1, "a")
	s.recordOrphanReplica(storage.ID(20), 1, "a")
	stats := s.OrphanReplicaStats()
	if len(stats) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(stats))
	}
	if stats[0].RegionID != "10" || stats[1].RegionID != "20" || stats[2].RegionID != "30" {
		t.Fatalf("expected ascending order, got %+v", stats)
	}
}

// TestOrphanProbeRoundTrip 探针协议：对端登记孤儿后，本机 Manager 能只读拉取。
func TestOrphanProbeRoundTrip(t *testing.T) {
	_, peerMgr, peerSrv := newOrphanProbePeer(t, "node-c")
	defer peerMgr.Stop()
	defer peerSrv.Close()

	rid := storage.ID(9223372036854776449)
	peerSrv.recordOrphanReplica(rid, 2, "region-push:local-extra")

	got, err := peerMgr.FetchOrphanReplicas("node-c")
	if err != nil {
		t.Fatalf("fetch orphan replicas: %v", err)
	}
	if len(got) != 1 || got[0].Rows != 2 || got[0].Reason != "region-push:local-extra" {
		t.Fatalf("unexpected probe result: %+v", got)
	}
}

// newOrphanProbePeer 启动一个进程内 cluster 节点（真实 TCP），并让本机 Manager
// 完成握手注册，使 FetchOrphanReplicas 走真实协议往返。
func newOrphanProbePeer(t *testing.T, id string) (string, *Manager, *Server) {
	t.Helper()
	srv := NewServer(btree.NewKV(32), id)
	addr, err := srv.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatalf("%s ListenAndServe: %v", id, err)
	}
	mgr := NewManager("node-self")
	mgr.RegisterSelf(addr)
	if got, err := mgr.AddNode(addr); err != nil {
		srv.Close()
		t.Fatalf("register peer %s: %v", id, err)
	} else if got != id {
		srv.Close()
		t.Fatalf("handshake returned %q, want %q", got, id)
	}
	return addr, mgr, srv
}
