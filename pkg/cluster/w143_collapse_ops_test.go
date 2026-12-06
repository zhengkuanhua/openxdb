package cluster

import (
	"errors"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/storage/btree"
)

// batchOf 按 2PC 参与者提交路径的既有规则把 ops 拆成 Puts / Deletes 两张列表。
func batchOf(ops []TxnOp) *storage.WriteBatch {
	b := &storage.WriteBatch{}
	for _, op := range ops {
		if op.Delete {
			b.Deletes = append(b.Deletes, op.Key)
		} else {
			b.Puts = append(b.Puts, storage.KVPair{Key: op.Key, Value: op.Value})
		}
	}
	return b
}

// TestW143CollapseOpsLastWriteWins 同 key 多写折叠后仅保留最后一次操作。
func TestW143CollapseOpsLastWriteWins(t *testing.T) {
	cases := []struct {
		name       string
		ops        []TxnOp
		wantDelete bool
		wantValue  string
	}{
		{
			name:       "delete-then-put-keeps-put",
			ops:        []TxnOp{{Key: []byte("k"), Delete: true}, {Key: []byte("k"), Value: []byte("v")}},
			wantDelete: false,
			wantValue:  "v",
		},
		{
			name:       "put-then-delete-keeps-delete",
			ops:        []TxnOp{{Key: []byte("k"), Value: []byte("v")}, {Key: []byte("k"), Delete: true}},
			wantDelete: true,
		},
		{
			name:       "three-writes-keep-last",
			ops:        []TxnOp{{Key: []byte("k"), Value: []byte("a")}, {Key: []byte("k"), Delete: true}, {Key: []byte("k"), Value: []byte("c")}},
			wantDelete: false,
			wantValue:  "c",
		},
	}
	for _, c := range cases {
		got := collapseOps(c.ops)
		if len(got) != 1 {
			t.Fatalf("%s: want 1 op, got %d", c.name, len(got))
		}
		if got[0].Delete != c.wantDelete {
			t.Fatalf("%s: want delete=%v, got %v", c.name, c.wantDelete, got[0].Delete)
		}
		if !c.wantDelete && string(got[0].Value) != c.wantValue {
			t.Fatalf("%s: want value %q, got %q", c.name, c.wantValue, string(got[0].Value))
		}
	}
}

// TestW143CollapseOpsKeepsDistinctKeys 不同 key 全部保留，且保持首次出现顺序。
func TestW143CollapseOpsKeepsDistinctKeys(t *testing.T) {
	ops := []TxnOp{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Value: []byte("2")},
		{Key: []byte("a"), Delete: true},
		{Key: []byte("c"), Value: []byte("3")},
	}
	got := collapseOps(ops)
	if len(got) != 3 {
		t.Fatalf("want 3 ops, got %d", len(got))
	}
	if string(got[0].Key) != "a" || !got[0].Delete {
		t.Fatalf("want a as delete at index 0, got key=%q delete=%v", string(got[0].Key), got[0].Delete)
	}
	if string(got[1].Key) != "b" || string(got[2].Key) != "c" {
		t.Fatalf("order broken: %q, %q", string(got[1].Key), string(got[2].Key))
	}
}

// TestW143CollapseOpsSingleAndEmpty 单条与空批次零改动。
func TestW143CollapseOpsSingleAndEmpty(t *testing.T) {
	if got := collapseOps(nil); len(got) != 0 {
		t.Fatalf("nil ops: want empty, got %d", len(got))
	}
	one := []TxnOp{{Key: []byte("only"), Value: []byte("v")}}
	got := collapseOps(one)
	if len(got) != 1 || string(got[0].Key) != "only" {
		t.Fatalf("single op changed: %+v", got)
	}
}

// TestW143WriteBatchSameKeyDeleteWins 锁定根因：WriteBatch 未折叠时同 key Delete 恒胜
// （Puts 先落、Deletes 后落），而折叠后索引键得以保留。
func TestW143WriteBatchSameKeyDeleteWins(t *testing.T) {
	// UPDATE 重建同名索引键：旧键删除 + 新键写入，key 完全相同。
	raw := []TxnOp{
		{Key: []byte("idx:alice"), Delete: true},
		{Key: []byte("idx:alice"), Value: []byte{1}},
	}

	rawKV := btree.NewKV(32)
	if err := rawKV.Write(batchOf(raw)); err != nil {
		t.Fatalf("raw write: %v", err)
	}
	if _, err := rawKV.Get([]byte("idx:alice")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("want key removed before collapse, got err=%v", err)
	}

	fixed := btree.NewKV(32)
	if err := fixed.Write(batchOf(collapseOps(raw))); err != nil {
		t.Fatalf("collapsed write: %v", err)
	}
	v, err := fixed.Get([]byte("idx:alice"))
	if err != nil {
		t.Fatalf("want key kept after collapse, got err=%v", err)
	}
	if len(v) != 1 || v[0] != 1 {
		t.Fatalf("want value [1], got %v", v)
	}
}
