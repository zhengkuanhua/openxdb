package replication

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

func cutTestAppend(t *testing.T, s BinlogStore, rid storage.ID, term uint64, keys ...string) []uint64 {
	t.Helper()
	var seqs []uint64
	for _, k := range keys {
		e := &BinlogEntry{RegionID: rid, Term: term, Batch: &storage.WriteBatch{
			Puts: []storage.KVPair{{Key: []byte(k), Value: []byte("v")}},
		}}
		if err := s.Append(e); err != nil {
			t.Fatalf("Append: %v", err)
		}
		seqs = append(seqs, e.Seq)
	}
	return seqs
}

// 全部记录都已提交：截断点等于文件长度，不丢任何字节。
func TestScanCutOffsetAllCommitted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region.binlog")
	s, err := OpenBinlogVersioned(path, BinVersionTerm())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	cutTestAppend(t, s, 1, 2, "a", "b", "c")
	s.Close()
	fi, _ := os.Stat(path)

	cut, total, err := ScanCutOffset(path, func(rid storage.ID, term, seq uint64) bool { return seq <= 3 })
	if err != nil {
		t.Fatalf("ScanCutOffset: %v", err)
	}
	if cut != fi.Size() || total != fi.Size() {
		t.Fatalf("cut,total = %d,%d, want %d,%d", cut, total, fi.Size(), fi.Size())
	}
}

// 水位只覆盖前两条：截断点落在第三条记录起点（严格大于前两条字节数）。
func TestScanCutOffsetStopsAtFirstUncommitted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "region.binlog")
	s, err := OpenBinlogVersioned(path, BinVersionTerm())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	cutTestAppend(t, s, 7, 4, "a")
	after1 := fileSize(t, path)
	cutTestAppend(t, s, 7, 4, "bb")
	after2 := fileSize(t, path)
	cutTestAppend(t, s, 7, 4, "ccc")
	s.Close()

	cut, total, err := ScanCutOffset(path, func(rid storage.ID, term, seq uint64) bool {
		return rid == 7 && term == 4 && seq <= 2
	})
	if err != nil {
		t.Fatalf("ScanCutOffset: %v", err)
	}
	if cut != after2 {
		t.Fatalf("cut = %d, want %d (end of 2nd record)", cut, after2)
	}
	if total <= after2 {
		t.Fatalf("total = %d, want > %d", total, after2)
	}
	if after1 >= after2 {
		t.Fatalf("record size invariant broken: %d >= %d", after1, after2)
	}

	// 物理截断后重开：只剩前两条，seq 从 3 续接。
	if err := TruncateBinlogAt(path, cut); err != nil {
		t.Fatalf("TruncateBinlogAt: %v", err)
	}
	s2, err := OpenBinlogVersioned(path, BinVersionTerm())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	var n int
	if err := s2.ReadFrom(0, func(e *BinlogEntry) error { n++; return nil }); err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if n != 2 {
		t.Fatalf("records after truncate = %d, want 2", n)
	}
	e := &BinlogEntry{RegionID: 7, Term: 4, Batch: &storage.WriteBatch{Puts: []storage.KVPair{{Key: []byte("x"), Value: []byte("v")}}}}
	if err := s2.Append(e); err != nil {
		t.Fatalf("append: %v", err)
	}
	if e.Seq != 3 {
		t.Fatalf("seq after truncate = %d, want 3", e.Seq)
	}
}

// term 更高但 seq 更小的记录（新任期重排号）必须保留：keep 只看 (term,seq) 组合。
func TestScanCutOffsetTermDominates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region.binlog")
	s, err := OpenBinlogVersioned(path, BinVersionTerm())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	cutTestAppend(t, s, 3, 1, "a")
	cutTestAppend(t, s, 3, 1, "b")
	s.Close()
	// 水位 (term=2, seq=1)：term 1 的两条都是旧任期，视为已提交全部保留。
	cut, total, err := ScanCutOffset(path, func(rid storage.ID, term, seq uint64) bool {
		return term < 2 || (term == 2 && seq <= 1)
	})
	if err != nil {
		t.Fatalf("ScanCutOffset: %v", err)
	}
	if cut != total {
		t.Fatalf("cut = %d, want total %d", cut, total)
	}
}

// v1/v2 文件没有 term/seq，返回 ErrBinlogNotTermFormat 且 cut=文件长度（不截断）。
func TestScanCutOffsetNotTermFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v2.binlog")
	s, err := OpenBinlog(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	cutTestAppend(t, s, 2, 0, "a", "b")
	s.Close()
	fi, _ := os.Stat(path)

	cut, total, err := ScanCutOffset(path, func(storage.ID, uint64, uint64) bool { return false })
	if !errors.Is(err, ErrBinlogNotTermFormat) {
		t.Fatalf("err = %v, want ErrBinlogNotTermFormat", err)
	}
	if cut != fi.Size() || total != fi.Size() {
		t.Fatalf("cut,total = %d,%d, want %d", cut, total, fi.Size())
	}
}

// 尾部残缺记录：视为未提交，从该残缺记录起点截断（不整文件报废）。
func TestScanCutOffsetPartialTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region.binlog")
	s, err := OpenBinlogVersioned(path, BinVersionTerm())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	cutTestAppend(t, s, 1, 1, "a")
	good := fileSize(t, path)
	cutTestAppend(t, s, 1, 1, "b")
	s.Close()

	// 砍掉最后 10 字节，制造残缺尾记录。
	if err := os.Truncate(path, fileSize(t, path)-10); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	cut, total, err := ScanCutOffset(path, func(storage.ID, uint64, uint64) bool { return true })
	if err != nil {
		t.Fatalf("ScanCutOffset: %v", err)
	}
	if cut != good {
		t.Fatalf("cut = %d, want %d (start of partial record)", cut, good)
	}
	if total <= cut {
		t.Fatalf("total = %d, want > %d", total, cut)
	}
	if err := TruncateBinlogAt(path, cut); err != nil {
		t.Fatalf("TruncateBinlogAt: %v", err)
	}
	if got := fileSize(t, path); got != good {
		t.Fatalf("size after truncate = %d, want %d", got, good)
	}
}

// 空文件与不存在文件：cut=0、无错误、不创建文件。
func TestScanCutOffsetEmptyOrMissing(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "none.binlog")
	if cut, total, err := ScanCutOffset(missing, func(storage.ID, uint64, uint64) bool { return true }); err != nil || cut != 0 || total != 0 {
		t.Fatalf("missing = (%d,%d,%v)", cut, total, err)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("ScanCutOffset created file: %v", err)
	}
	// 只有文件头没有记录。
	path := filepath.Join(dir, "empty.binlog")
	s, err := OpenBinlogVersioned(path, BinVersionTerm())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	s.Close()
	cut, total, err := ScanCutOffset(path, func(storage.ID, uint64, uint64) bool { return false })
	if err != nil || cut != total {
		t.Fatalf("header-only = (%d,%d,%v)", cut, total, err)
	}
}

// 截断点非法（0 或 >= 文件长度）时 TruncateBinlogAt 不动文件。
func TestTruncateBinlogAtNoop(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region.binlog")
	s, err := OpenBinlogVersioned(path, BinVersionTerm())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	cutTestAppend(t, s, 1, 1, "a")
	s.Close()
	size := fileSize(t, path)
	if err := TruncateBinlogAt(path, 0); err != nil {
		t.Fatalf("truncate 0: %v", err)
	}
	if err := TruncateBinlogAt(path, size); err != nil {
		t.Fatalf("truncate size: %v", err)
	}
	if got := fileSize(t, path); got != size {
		t.Fatalf("size = %d, want %d", got, size)
	}
}

// 头部 magic 破坏：按损坏处理（不静默当空文件）。
func TestScanCutOffsetBadMagic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.binlog")
	raw := make([]byte, 64)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, _, err := ScanCutOffset(path, func(storage.ID, uint64, uint64) bool { return true }); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return fi.Size()
}
