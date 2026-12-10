package replication

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// v3 往返：term/seq/region 与 body 全字段一致。
func TestBinlogV3RoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region.binlog")
	s, err := OpenBinlogVersioned(path, binVersionTerm)
	if err != nil {
		t.Fatalf("OpenBinlogVersioned: %v", err)
	}
	for i := uint64(1); i <= 3; i++ {
		if err := s.Append(&BinlogEntry{
			RegionID: storage.ID(7),
			Term:     5,
			Batch: &storage.WriteBatch{
				Puts:    []storage.KVPair{{Key: []byte{'k', byte('0' + i)}, Value: []byte{'v', byte('0' + i)}}},
				Deletes: [][]byte{[]byte{'d', byte('0' + i)}},
			},
		}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 重开：文件头为 v3，逐条读回校验。
	s2, err := OpenBinlog(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	var got []*BinlogEntry
	if err := s2.ReadFrom(1, func(e *BinlogEntry) error { got = append(got, e); return nil }); err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d records, want 3", len(got))
	}
	for i, e := range got {
		want := uint64(i + 1)
		if e.LSN != storage.LSN(want) {
			t.Fatalf("rec%d LSN = %d, want %d", i, e.LSN, want)
		}
		if e.Seq != want {
			t.Fatalf("rec%d Seq = %d, want %d", i, e.Seq, want)
		}
		if e.Term != 5 {
			t.Fatalf("rec%d Term = %d, want 5", i, e.Term)
		}
		if e.RegionID != storage.ID(7) {
			t.Fatalf("rec%d RegionID = %d, want 7", i, e.RegionID)
		}
		if len(e.Batch.Puts) != 1 || string(e.Batch.Puts[0].Key) != string([]byte{'k', byte('1' + i)}) {
			t.Fatalf("rec%d puts = %+v", i, e.Batch.Puts)
		}
		if len(e.Batch.Deletes) != 1 {
			t.Fatalf("rec%d deletes = %+v", i, e.Batch.Deletes)
		}
	}
}

// seq 由 store 在锁内分配：Append 不传 Seq 时从 1 单调递增，重开后继续续接。
func TestBinlogV3SeqAutoAssignAndResume(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region.binlog")
	s, err := OpenBinlogVersioned(path, binVersionTerm)
	if err != nil {
		t.Fatalf("OpenBinlogVersioned: %v", err)
	}
	bs := s.(*binlogStore)
	for i := 1; i <= 2; i++ {
		e := &BinlogEntry{Term: 9, Batch: &storage.WriteBatch{Puts: []storage.KVPair{{Key: []byte("k"), Value: []byte("v")}}}}
		if err := s.Append(e); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if e.Seq != uint64(i) {
			t.Fatalf("Append%d Seq = %d, want %d", i, e.Seq, i)
		}
	}
	if term, seq := bs.LastTermSeq(); term != 9 || seq != 2 {
		t.Fatalf("LastTermSeq = (%d,%d), want (9,2)", term, seq)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2, err := OpenBinlogVersioned(path, binVersionTerm)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	if term, seq := s2.(*binlogStore).LastTermSeq(); term != 9 || seq != 2 {
		t.Fatalf("reopen LastTermSeq = (%d,%d), want (9,2)", term, seq)
	}
	e := &BinlogEntry{Term: 10, Batch: &storage.WriteBatch{Puts: []storage.KVPair{{Key: []byte("k"), Value: []byte("v")}}}}
	if err := s2.Append(e); err != nil {
		t.Fatalf("Append after reopen: %v", err)
	}
	if e.Seq != 3 {
		t.Fatalf("Seq after reopen = %d, want 3", e.Seq)
	}
}

// 已有 v2 文件即便以 OpenBinlogVersioned(..., v3) 打开也不改格式、不写坏：
// 文件头保持 v2，新记录按 v2 布局写入，Term/Seq 恒 0，RegionID 保留。
func TestBinlogV2FileStaysV2(t *testing.T) {
	path := filepath.Join(t.TempDir(), "region.binlog")
	s, err := OpenBinlog(path)
	if err != nil {
		t.Fatalf("OpenBinlog: %v", err)
	}
	if err := s.Append(&BinlogEntry{RegionID: storage.ID(3), Batch: &storage.WriteBatch{
		Puts: []storage.KVPair{{Key: []byte("k1"), Value: []byte("v1")}},
	}}); err != nil {
		t.Fatalf("Append v2: %v", err)
	}
	s.Close()

	s2, err := OpenBinlogVersioned(path, binVersionTerm)
	if err != nil {
		t.Fatalf("reopen as v3-requested: %v", err)
	}
	if err := s2.Append(&BinlogEntry{RegionID: storage.ID(4), Term: 8, Seq: 8, Batch: &storage.WriteBatch{
		Puts: []storage.KVPair{{Key: []byte("k2"), Value: []byte("v2")}},
	}}); err != nil {
		t.Fatalf("Append on v2 file: %v", err)
	}
	s2.Close()

	h, err := os.Open(path)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	defer h.Close()
	head := make([]byte, binHeaderSize)
	if _, err := h.Read(head); err != nil {
		t.Fatalf("read header: %v", err)
	}
	if ver := uint16(head[len(binMagic)])<<8 | uint16(head[len(binMagic)+1]); ver != binVersionRegion {
		t.Fatalf("file header ver = %d, want %d (v2)", ver, binVersionRegion)
	}

	// 用 v2 严格解码：两条都必须是 49B 头，Term/Seq 恒 0。
	if _, err := h.Seek(int64(binHeaderSize), 0); err != nil {
		t.Fatalf("seek: %v", err)
	}
	for i := 1; i <= 2; i++ {
		e, err := decodeBinRecordVerOpt(h, binVersionRegion, false)
		if err != nil {
			t.Fatalf("decode v2 rec%d: %v", i, err)
		}
		if e.Term != 0 || e.Seq != 0 {
			t.Fatalf("v2 rec%d Term/Seq = (%d,%d), want (0,0)", i, e.Term, e.Seq)
		}
		if e.RegionID != storage.ID(i+2) {
			t.Fatalf("v2 rec%d RegionID = %d, want %d", i, e.RegionID, i+2)
		}
	}
}

// v1 旧文件（无 region）在新读取端仍可读：RegionID/Term/Seq 全零。
func TestBinlogV1FileReadCompat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.binlog")
	rec, err := encodeBinRecordVer(&BinlogEntry{
		LSN:     storage.LSN(1),
		Batch:   &storage.WriteBatch{Puts: []storage.KVPair{{Key: []byte("k"), Value: []byte("v")}}},
		RegionID: storage.ID(9),
		Term:     7,
		Seq:      7,
	}, binVersion)
	if err != nil {
		t.Fatalf("encode v1: %v", err)
	}
	hdr := make([]byte, binHeaderSize)
	copy(hdr, binMagic)
	hdr[len(binMagic)] = 0
	hdr[len(binMagic)+1] = binVersion
	if err := os.WriteFile(path, append(hdr, rec...), 0o644); err != nil {
		t.Fatalf("write v1 file: %v", err)
	}

	s, err := OpenBinlog(path)
	if err != nil {
		t.Fatalf("OpenBinlog v1: %v", err)
	}
	defer s.Close()
	var got *BinlogEntry
	if err := s.ReadFrom(0, func(e *BinlogEntry) error { got = e; return nil }); err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if got == nil {
		t.Fatal("no record read back")
	}
	if got.RegionID != 0 || got.Term != 0 || got.Seq != 0 {
		t.Fatalf("v1 record = region %d term %d seq %d, want all 0", got.RegionID, got.Term, got.Seq)
	}
	if term, seq := s.(*binlogStore).LastTermSeq(); term != 0 || seq != 0 {
		t.Fatalf("v1 LastTermSeq = (%d,%d), want (0,0)", term, seq)
	}
	// v1 文件追加仍按 v1 布局（不因新代码升级格式）。
	if err := s.Append(&BinlogEntry{Batch: &storage.WriteBatch{Puts: []storage.KVPair{{Key: []byte("k2"), Value: []byte("v2")}}}}); err != nil {
		t.Fatalf("Append on v1 file: %v", err)
	}
}

// 版本判定：接受 1/2/3，拒绝其余；新建文件只接受 v2/v3。
func TestBinlogVersionGuards(t *testing.T) {
	for _, v := range []uint16{binVersion, binVersionRegion, binVersionTerm} {
		if got, ok := binVerSupported(v); !ok || got != v {
			t.Fatalf("binVerSupported(%d) = (%d,%v), want (%d,true)", v, got, ok, v)
		}
	}
	for _, v := range []uint16{0, 4, 99} {
		if _, ok := binVerSupported(v); ok {
			t.Fatalf("binVerSupported(%d) accepted, want rejected", v)
		}
	}
	path := filepath.Join(t.TempDir(), "x.binlog")
	if _, err := OpenBinlogVersioned(path, binVersion); err == nil {
		t.Fatal("OpenBinlogVersioned(v1) accepted, want error")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("rejected open must not create file, stat err = %v", err)
	}
}

// 清晰错误：文件头写入非法版本时按损坏处理。
func TestBinlogCorruptVersionHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.binlog")
	hdr := make([]byte, binHeaderSize)
	copy(hdr, binMagic)
	hdr[len(binMagic)+1] = 9
	if err := os.WriteFile(path, hdr, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := OpenBinlog(path); err != ErrCorrupt {
		t.Fatalf("OpenBinlog bad header err = %v, want ErrCorrupt", err)
	}
}
