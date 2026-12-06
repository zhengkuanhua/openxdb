// AIGC-PROVENANCE: v2.3.0 W14-1 回归用例（跨节点范围扫描合并本事务未提交写）
// 说明：本文件为 OpenXDB 自研代码，AI 辅助生成，遵循项目 AIGC 合规头要求。
package sql

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v141KV 构造"编码物理键 → 值"的扫描结果行。
func v141KV(rid storage.ID, inner, val string) storage.KVPair {
	return storage.KVPair{Key: sharding.EncodeRegionKey(rid, []byte(inner)), Value: []byte(val)}
}

// v141Range 构造覆盖整个 region 的扫描区间（与 rowRanges 展开口径一致）。
func v141Range(rid storage.ID) storage.KeyRange {
	return storage.KeyRange{
		Start: sharding.EncodeRegionKey(rid, []byte("a")),
		End:   sharding.EncodeRegionKey(rid, []byte("z")),
	}
}

// v141Find 在结果集中按内层键查找值，返回 (值, 是否存在)。
func v141Find(pairs []storage.KVPair, rid storage.ID, inner string) (string, bool) {
	for _, kv := range pairs {
		gotRID, gotInner := sharding.DecodeRegionKey(kv.Key)
		if gotRID == rid && string(gotInner) == inner {
			return string(kv.Value), true
		}
	}
	return "", false
}

// TestW141MergeBufferedWritesOverridesAndAdds 远端 region 的区间扫描结果只含
// owner 已提交数据；本事务缓冲里的同 key 新值必须覆盖 owner 旧值，缓冲新增的
// key 必须出现在结果集中（否则非 owner 节点事务内 SELECT 读不到自己的写）。
func TestW141MergeBufferedWritesOverridesAndAdds(t *testing.T) {
	e, _ := newWriteRouteEnv(t, "node-b")
	rid := storage.ID(5)

	tx, err := e.tm.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()

	owner := []storage.KVPair{
		v141KV(rid, "b", "old-b"),
		v141KV(rid, "c", "old-c"),
	}
	// 事务内改 b、新增 d（写转发模式下只落本事务缓冲，owner 侧仍是旧值）。
	if err := tx.Put(sharding.EncodeRegionKey(rid, []byte("b")), []byte("new-b")); err != nil {
		t.Fatalf("put b: %v", err)
	}
	if err := tx.Put(sharding.EncodeRegionKey(rid, []byte("d")), []byte("new-d")); err != nil {
		t.Fatalf("put d: %v", err)
	}

	merged := e.mergeBufferedWrites(nil, tx, []storage.KeyRange{v141Range(rid)}, owner)
	if v, ok := v141Find(merged, rid, "b"); !ok || v != "new-b" {
		t.Fatalf("b=%q ok=%v, want new-b", v, ok)
	}
	if v, ok := v141Find(merged, rid, "c"); !ok || v != "old-c" {
		t.Fatalf("c=%q ok=%v, want old-c（未改动行必须保留 owner 值）", v, ok)
	}
	if v, ok := v141Find(merged, rid, "d"); !ok || v != "new-d" {
		t.Fatalf("d=%q ok=%v, want new-d（缓冲新增行必须可见）", v, ok)
	}
	if len(merged) != 3 {
		t.Fatalf("merged 行数=%d, want 3（b/c/d）", len(merged))
	}
}

// TestW141MergeBufferedWritesDropsDeleted 本事务内删除的行必须从结果集中剔除，
// 否则事务内 SELECT 仍会看到 owner 上的旧行（删除不可见）。
func TestW141MergeBufferedWritesDropsDeleted(t *testing.T) {
	e, _ := newWriteRouteEnv(t, "node-b")
	rid := storage.ID(7)

	tx, err := e.tm.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()

	owner := []storage.KVPair{
		v141KV(rid, "b", "old-b"),
		v141KV(rid, "c", "old-c"),
	}
	if err := tx.Delete(sharding.EncodeRegionKey(rid, []byte("c"))); err != nil {
		t.Fatalf("delete c: %v", err)
	}

	merged := e.mergeBufferedWrites(nil, tx, []storage.KeyRange{v141Range(rid)}, owner)
	if _, ok := v141Find(merged, rid, "c"); ok {
		t.Fatalf("已删除行 c 仍出现在合并结果中")
	}
	if v, ok := v141Find(merged, rid, "b"); !ok || v != "old-b" {
		t.Fatalf("b=%q ok=%v, want old-b", v, ok)
	}
	if len(merged) != 1 {
		t.Fatalf("merged 行数=%d, want 1", len(merged))
	}
}

// TestW141MergeBufferedWritesIgnoresOtherRanges 缓冲项落在本次扫描区间之外时
// 不得混入结果（否则跨 region 扫描会把别的 region 的行串进来）。
func TestW141MergeBufferedWritesIgnoresOtherRanges(t *testing.T) {
	e, _ := newWriteRouteEnv(t, "node-b")
	rid := storage.ID(9)
	other := storage.ID(11)

	tx, err := e.tm.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()

	owner := []storage.KVPair{v141KV(rid, "b", "old-b")}
	if err := tx.Put(sharding.EncodeRegionKey(other, []byte("b")), []byte("other-b")); err != nil {
		t.Fatalf("put other.b: %v", err)
	}

	merged := e.mergeBufferedWrites(nil, tx, []storage.KeyRange{v141Range(rid)}, owner)
	if len(merged) != 1 {
		t.Fatalf("merged 行数=%d, want 1（区间外缓冲项必须忽略）", len(merged))
	}
	if _, ok := v141Find(merged, other, "b"); ok {
		t.Fatalf("区间外 region 的缓冲行被误合并")
	}
}

// TestW141MergeBufferedWritesNilTxn 无事务上下文（autocommit 直读）时原样返回，
// 保证既有单机/已提交读路径零回归。
func TestW141MergeBufferedWritesNilTxn(t *testing.T) {
	e, _ := newWriteRouteEnv(t, "node-b")
	rid := storage.ID(3)
	owner := []storage.KVPair{v141KV(rid, "b", "old-b")}

	merged := e.mergeBufferedWrites(nil, nil, []storage.KeyRange{v141Range(rid)}, owner)
	if len(merged) != 1 {
		t.Fatalf("merged 行数=%d, want 1", len(merged))
	}
	if _, _, hit := e.txBufferedLookup(nil, []byte("any")); hit {
		t.Fatalf("txBufferedLookup(nil) 不应命中")
	}
}

// TestW141PendingRemoteLookup 会话级远端写暂存必须优先于远端读：写转发模式下
// 事务内 DML 只落 pendingRemote，本连接事务内读该 key 不得读回旧值。
func TestW141PendingRemoteLookup(t *testing.T) {
	e := &Executor{}
	k := []byte("phy-key-1")
	sess := &Session{pendingRemote: map[string][]kvOp{
		"node-a": {{Key: k, Value: []byte("v1")}},
	}}
	v, isDel, hit := e.pendingRemoteLookup(sess, k)
	if !hit || isDel || string(v) != "v1" {
		t.Fatalf("pendingRemoteLookup = %q,%v,%v want v1,false,true", v, isDel, hit)
	}
	if _, _, hit := e.pendingRemoteLookup(sess, []byte("phy-key-x")); hit {
		t.Fatalf("未写入的 key 不应命中")
	}
	if _, _, hit := e.pendingRemoteLookup(nil, k); hit {
		t.Fatalf("nil session 不应命中")
	}
}

// TestW141PendingRemoteLookupLatestWins 同一 key 多次写以后者为准，删除可覆盖。
func TestW141PendingRemoteLookupLatestWins(t *testing.T) {
	e := &Executor{}
	k := []byte("phy-key-2")
	sess := &Session{pendingRemote: map[string][]kvOp{
		"node-a": {{Key: k, Value: []byte("old")}, {Key: k, Value: []byte("new")}},
		"node-b": {{Key: k, Delete: true}},
	}}
	if v, isDel, hit := e.pendingRemoteLookup(sess, k); !hit || isDel || string(v) != "new" {
		t.Fatalf("同节点后写应胜出，实际 %q,%v,%v", v, isDel, hit)
	}
}

// TestW141PendingRemoteRange 暂存项按区间过滤且按 key 去重。
func TestW141PendingRemoteRange(t *testing.T) {
	e := &Executor{}
	sess := &Session{pendingRemote: map[string][]kvOp{
		"node-a": {
			{Key: []byte("b"), Value: []byte("1")},
			{Key: []byte("c"), Value: []byte("2")},
			{Key: []byte("z"), Value: []byte("3")},
			{Key: []byte("d"), Delete: true},
		},
	}}
	ops := e.pendingRemoteRange(sess, []storage.KeyRange{{Start: []byte("b"), End: []byte("e")}})
	if len(ops) != 3 {
		t.Fatalf("区间 [b,e) 内应得 b/c/d 共 3 项，实际 %d", len(ops))
	}
	for _, op := range ops {
		if string(op.Key) == "z" {
			t.Fatalf("区间外的 key 不应被收集")
		}
		if string(op.Key) == "d" && !op.IsDelete {
			t.Fatalf("删除项应保留 IsDelete")
		}
	}
	if got := e.pendingRemoteRange(nil, []storage.KeyRange{{}}); len(got) != 0 {
		t.Fatalf("nil session 应返回空")
	}
}

// TestW142TakeStagedRemoteOps 校验 autocommit 提交前会取出触发器阶段挂起的
// 远端写并清空暂存（v2.3.0 W14-2：触发器体跨 region 写曾随 T42 复位被丢弃）。
func TestW142TakeStagedRemoteOps(t *testing.T) {
	sess := &Session{pendingRemote: map[string][]kvOp{
		"node-a": {{Key: []byte("k1"), Value: []byte("v1")}},
		"node-b": {{Key: []byte("k2"), Value: []byte("v2")}, {Key: []byte("k3"), Delete: true}},
	}}
	got := takeStagedRemoteOps(sess)
	if len(got) != 3 {
		t.Fatalf("取出的暂存写 = %d want 3", len(got))
	}
	seen := map[string]bool{}
	for _, op := range got {
		seen[string(op.Key)] = true
	}
	for _, k := range []string{"k1", "k2", "k3"} {
		if !seen[k] {
			t.Fatalf("缺少 key %s", k)
		}
	}
	if len(sess.pendingRemote) != 0 {
		t.Fatalf("取走后 pendingRemote 应清空，实际 %d 组", len(sess.pendingRemote))
	}
	if again := takeStagedRemoteOps(sess); len(again) != 0 {
		t.Fatalf("重复取应为空，实际 %d", len(again))
	}
	if nilGot := takeStagedRemoteOps(nil); len(nilGot) != 0 {
		t.Fatalf("nil session 应返回空，实际 %d", len(nilGot))
	}
}
