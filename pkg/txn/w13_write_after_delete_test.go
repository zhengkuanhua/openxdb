// AIGC-PROVENANCE: v2.2.0 W12-FIX 回归用例（同 key 后写胜出）
// 说明：本文件为 OpenXDB 自研代码，AI 辅助生成，遵循项目 AIGC 合规头要求。
package txn_test

import (
	"errors"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// TestW13PutAfterDeleteWins 事务内先 Delete 后 Put 同一 key，提交后必须可见 Put 的值。
// 回归背景：batch 的 Puts/Deletes 是两张独立列表，底层按「先 Puts 后 Deletes」落盘，
// 若不抵消则 delete 恒胜，UPDATE 维护索引（删旧键 + 重写未变更键）会把索引键整体删掉。
func TestW13PutAfterDeleteWins(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := tx.Delete([]byte("k1")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := e.st.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("st.Get(k1) 后写胜出失败: %v", err)
	}
	if string(got) != "v1" {
		t.Fatalf("k1=%q, want v1", got)
	}
}

// TestW13DeleteAfterPutWins 事务内先 Put 后 Delete 同一 key，提交后必须不可见。
func TestW13DeleteAfterPutWins(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := tx.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := tx.Delete([]byte("k2")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := e.st.Get([]byte("k2")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("st.Get(k2) 期望 ErrNotFound，实际 err=%v", err)
	}
}

// TestW13MixedOverwriteLastWins 多 key 交替覆盖，验证每 key 独立判定「最后操作胜出」，
// 且不影响其他 key 的正常写入（避免抵消逻辑误删相邻条目）。
func TestW13MixedOverwriteLastWins(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	// a: put → delete → put  = v-a2
	// b: delete → put        = v-b
	// c: put → delete        = 不存在
	// d: 单次 put            = v-d
	ops := []struct {
		del bool
		key string
		val string
	}{
		{false, "a", "v-a1"},
		{true, "a", ""},
		{false, "a", "v-a2"},
		{true, "b", ""},
		{false, "b", "v-b"},
		{false, "c", "v-c"},
		{true, "c", ""},
		{false, "d", "v-d"},
	}
	for i, op := range ops {
		if op.del {
			if err := tx.Delete([]byte(op.key)); err != nil {
				t.Fatalf("op#%d delete %s: %v", i, op.key, err)
			}
			continue
		}
		if err := tx.Put([]byte(op.key), []byte(op.val)); err != nil {
			t.Fatalf("op#%d put %s: %v", i, op.key, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	want := map[string]string{"a": "v-a2", "b": "v-b", "d": "v-d"}
	for k, v := range want {
		got, err := e.st.Get([]byte(k))
		if err != nil {
			t.Fatalf("st.Get(%s): %v", k, err)
		}
		if string(got) != v {
			t.Fatalf("%s=%q, want %q", k, got, v)
		}
	}
	if _, err := e.st.Get([]byte("c")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("st.Get(c) 期望 ErrNotFound，实际 err=%v", err)
	}
}

// TestW13PutThenDeleteNetDelete 事务内 Put 后 Delete 同一 key：净效果是删除。
// 语义口径（v2.2.0 W12-FIX）：Delete 只作废先前登记的 Put，自身仍作为一条删除落盘。
// 不能互抵成空批——该 key 的前镜像可能已存在于存储（历史写入/其他事务提交），
// 互抵成空批会让旧值残留（数据错误）。故本用例断言「无残留 Put + 恰一条 Delete」，
// 而不宣称空批；真正的空批短路覆盖见 TestW13EmptyTxnSkipsCommitHook。
func TestW13PutThenDeleteNetDelete(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	mgr := e.mgr
	var hookCalls, seenPuts, seenDeletes int
	var seenKey string
	mgr.SetCommitHook(func(lsn storage.LSN, seq uint64, batch *storage.WriteBatch) error {
		hookCalls++
		seenPuts = len(batch.Puts)
		seenDeletes = len(batch.Deletes)
		if seenDeletes == 1 {
			seenKey = string(batch.Deletes[0])
		}
		return nil
	})

	tx, err := mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := tx.Put([]byte("k3"), []byte("v3")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := tx.Delete([]byte("k3")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if hookCalls != 1 {
		t.Fatalf("净效果删除的事务应恰好触发提交钩子 1 次，实际 %d 次", hookCalls)
	}
	if seenPuts != 0 {
		t.Fatalf("Put 应已被 Delete 作废，提交批次 Put 数=%d，want 0", seenPuts)
	}
	if seenDeletes != 1 || seenKey != "k3" {
		t.Fatalf("提交批次应恰含 1 条 Delete k3，实际 deletes=%d key=%q", seenDeletes, seenKey)
	}
	if _, err := e.st.Get([]byte("k3")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("st.Get(k3) 期望 ErrNotFound，实际 err=%v", err)
	}
}

// TestW13EmptyTxnSkipsCommitHook 真正空批（事务内无任何写入）应走空批短路：
// 不写 WAL、不消耗提交序号、不触发提交钩子。
func TestW13EmptyTxnSkipsCommitHook(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	var hookCalls int
	e.mgr.SetCommitHook(func(lsn storage.LSN, seq uint64, batch *storage.WriteBatch) error {
		hookCalls++
		return nil
	})

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if hookCalls != 0 {
		t.Fatalf("空批事务不应触发提交钩子，实际 %d 次", hookCalls)
	}
}

// TestW13SavepointRewindKeepsLastWins 保存点回滚重建 batch 后，同 key 抵消语义仍成立。
func TestW13SavepointRewindKeepsLastWins(t *testing.T) {
	e := newEnv(t)
	defer e.close()

	tx, err := e.mgr.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	sp, ok := tx.(txn.SavepointTxn)
	if !ok {
		t.Fatalf("txn 未实现 SavepointTxn")
	}
	if err := tx.Put([]byte("k4"), []byte("v4")); err != nil {
		t.Fatalf("put k4: %v", err)
	}
	if err := sp.Savepoint("s1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	// 标记点之后：先删后写，回滚后应回到「仅有 k4=v4」
	if err := tx.Delete([]byte("k4")); err != nil {
		t.Fatalf("delete k4: %v", err)
	}
	if err := tx.Put([]byte("k4"), []byte("v4-new")); err != nil {
		t.Fatalf("put k4 new: %v", err)
	}
	if err := sp.RollbackToSavepoint("s1"); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}
	// 回滚后再做一次「删后写」，验证重建后的 batch 仍支持抵消
	if err := tx.Delete([]byte("k4")); err != nil {
		t.Fatalf("delete k4 again: %v", err)
	}
	if err := tx.Put([]byte("k4"), []byte("v4-after")); err != nil {
		t.Fatalf("put k4 after: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, err := e.st.Get([]byte("k4"))
	if err != nil {
		t.Fatalf("st.Get(k4): %v", err)
	}
	if string(got) != "v4-after" {
		t.Fatalf("k4=%q, want v4-after", got)
	}
}
