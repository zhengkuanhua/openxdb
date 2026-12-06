// AIGC-PROVENANCE: v2.3.0 W14-1 回归用例（事务未提交写缓冲视图）
// 说明：本文件为 OpenXDB 自研代码，AI 辅助生成，遵循项目 AIGC 合规头要求。
package txn_test

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// v141Reader 断言事务实现具备 W14-1 的可选缓冲读能力。
func v141Reader(t *testing.T, tx txn.Txn) txn.BufferedReader {
	t.Helper()
	r, ok := tx.(txn.BufferedReader)
	if !ok {
		t.Fatalf("事务实现未提供 BufferedReader 可选能力（W14-1 跨节点读己写依赖）")
	}
	return r
}

// TestW14BufferedLookupSeesUncommittedWrite 单点：未提交 Put 必须可被 BufferedLookup
// 命中且返回最新值——这是非 owner 节点事务内读己写的前置能力。
func TestW14BufferedLookupSeesUncommittedWrite(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()
	r := v141Reader(t, tx)

	if _, _, hit := r.BufferedLookup([]byte("k1")); hit {
		t.Fatalf("空事务 BufferedLookup(k1) 不应命中")
	}
	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("put: %v", err)
	}
	v, del, hit := r.BufferedLookup([]byte("k1"))
	if !hit {
		t.Fatalf("BufferedLookup(k1) 未命中未提交写")
	}
	if del {
		t.Fatalf("BufferedLookup(k1) 误判为删除")
	}
	if string(v) != "v1" {
		t.Fatalf("BufferedLookup(k1)=%q, want v1", v)
	}
}

// TestW14BufferedLookupLatestOpWins 同 key 多次操作按操作时间序取最近一次：
// Put→Put 后写胜、Put→Delete 判删除、Delete→Put 判写入。
func TestW14BufferedLookupLatestOpWins(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()
	r := v141Reader(t, tx)

	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("put v1: %v", err)
	}
	if err := tx.Put([]byte("k1"), []byte("v2")); err != nil {
		t.Fatalf("put v2: %v", err)
	}
	if v, _, _ := r.BufferedLookup([]byte("k1")); string(v) != "v2" {
		t.Fatalf("Put→Put buffered=%q, want v2", v)
	}

	if err := tx.Delete([]byte("k1")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, del, hit := r.BufferedLookup([]byte("k1")); !hit || !del {
		t.Fatalf("Put→Delete buffered hit=%v del=%v, want hit=true del=true", hit, del)
	}

	if err := tx.Put([]byte("k1"), []byte("v3")); err != nil {
		t.Fatalf("put v3: %v", err)
	}
	if v, del, hit := r.BufferedLookup([]byte("k1")); !hit || del || string(v) != "v3" {
		t.Fatalf("Delete→Put buffered=%q del=%v hit=%v, want v3/false/true", v, del, hit)
	}
}

// TestW14BufferedLookupClosedTxnEmpty 事务结束后缓冲视图必须为空：
// 提交后读路径应回到已提交数据（远端 owner / 快照），不得再命中缓冲。
func TestW14BufferedLookupClosedTxnEmpty(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	r := v141Reader(t, tx)
	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, _, hit := r.BufferedLookup([]byte("k1")); hit {
		t.Fatalf("提交后 BufferedLookup(k1) 仍命中缓冲")
	}
	if ops := r.BufferedRange(nil, nil); len(ops) != 0 {
		t.Fatalf("提交后 BufferedRange 返回 %d 项, want 0", len(ops))
	}
}

// TestW14BufferedRangeFiltersAndDedups 范围视图：按 [start,end) 过滤，
// 同一 key 只返回最近一次操作，供跨节点区间扫描合并 read-your-writes。
func TestW14BufferedRangeFiltersAndDedups(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()
	r := v141Reader(t, tx)

	for _, k := range []string{"b", "c", "d"} {
		if err := tx.Put([]byte(k), []byte("v-"+k)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	if err := tx.Delete([]byte("c")); err != nil {
		t.Fatalf("delete c: %v", err)
	}
	if err := tx.Put([]byte("z"), []byte("v-z")); err != nil {
		t.Fatalf("put z: %v", err)
	}

	ops := r.BufferedRange([]byte("b"), []byte("e"))
	if len(ops) != 3 {
		t.Fatalf("BufferedRange[b,e) 返回 %d 项, want 3（b 与 c 与 d，c 去重）", len(ops))
	}
	seen := map[string]txn.BufferedOp{}
	for _, op := range ops {
		seen[string(op.Key)] = op
	}
	if op, ok := seen["b"]; !ok || op.IsDelete || string(op.Value) != "v-b" {
		t.Fatalf("b 项异常: %+v ok=%v", op, ok)
	}
	if op, ok := seen["c"]; !ok || !op.IsDelete {
		t.Fatalf("c 应只返回最近一次操作（删除）: %+v ok=%v", op, ok)
	}

	all := r.BufferedRange(nil, nil)
	if len(all) != 4 {
		t.Fatalf("BufferedRange(nil,nil) 返回 %d 项, want 4（b/c/d/z 去重）", len(all))
	}
}
