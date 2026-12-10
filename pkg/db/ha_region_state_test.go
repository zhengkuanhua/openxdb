package db

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/replication"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

func openRegionStateTestDB(t *testing.T) *DB {
	t.Helper()
	dir := t.TempDir()
	if err := Init(dir); err != nil {
		t.Fatalf("Init: %v", err)
	}
	d, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

// 水位文件编解码往返 + 损坏检测。
func TestRegionCommitRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), RegionCommitFile)
	marks := RegionCommitMarks{
		storage.ID(1): {Term: 3, Seq: 7},
		storage.ID(9): {Term: 1, Seq: 1},
	}
	if err := SaveRegionCommit(path, marks); err != nil {
		t.Fatalf("SaveRegionCommit: %v", err)
	}
	got, present, err := LoadRegionCommit(path)
	if err != nil {
		t.Fatalf("LoadRegionCommit: %v", err)
	}
	if !present {
		t.Fatal("present = false, want true")
	}
	if len(got) != 2 || got[storage.ID(1)] != marks[storage.ID(1)] || got[storage.ID(9)] != marks[storage.ID(9)] {
		t.Fatalf("marks = %+v, want %+v", got, marks)
	}
	// tmp 文件必须已被 rename 掉。
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("stale tmp file left: %v", err)
	}

	// crc 篡改 → 明确报错，不返回半截水位。
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, _, err := LoadRegionCommit(path); err == nil {
		t.Fatal("corrupt crc accepted, want error")
	}

	// 文件不存在 → present=false 且不报错（off 档零回归路径）。
	missing := filepath.Join(t.TempDir(), "nope")
	if _, present, err := LoadRegionCommit(missing); err != nil || present {
		t.Fatalf("missing file = (present=%v, err=%v), want (false, nil)", present, err)
	}
}

// 水位只允许单调推进：同 term 比 seq，term 大则覆盖，回退/相等幂等忽略。
func TestAdvanceRegionCommitMonotonic(t *testing.T) {
	d := openRegionStateTestDB(t)
	rid := storage.ID(5)
	if err := d.AdvanceRegionCommit(rid, 2, 5); err != nil {
		t.Fatalf("advance: %v", err)
	}
	if err := d.AdvanceRegionCommit(rid, 2, 3); err != nil {
		t.Fatalf("advance back: %v", err)
	}
	m, ok, err := d.RegionCommitMark(rid)
	if err != nil || !ok {
		t.Fatalf("mark = (%+v,%v,%v)", m, ok, err)
	}
	if m.Term != 2 || m.Seq != 5 {
		t.Fatalf("mark after rollback attempt = %+v, want {2 5}", m)
	}
	if err := d.AdvanceRegionCommit(rid, 3, 1); err != nil {
		t.Fatalf("advance new term: %v", err)
	}
	if m, _, _ := d.RegionCommitMark(rid); m.Term != 3 || m.Seq != 1 {
		t.Fatalf("mark after new term = %+v, want {3 1}", m)
	}
	// 落盘可被重新加载。
	marks, present, err := LoadRegionCommit(d.regionCommitPath())
	if err != nil || !present {
		t.Fatalf("reload = (%v,%v)", present, err)
	}
	if marks[rid].Term != 3 || marks[rid].Seq != 1 {
		t.Fatalf("reloaded mark = %+v, want {3 1}", marks[rid])
	}
}

// v2 binlog（未开 quorum）：无 term/seq 语义，恢复期不得截断、不得要求水位文件。
func TestRecoverRegionBinlogSkipsV2(t *testing.T) {
	d := openRegionStateTestDB(t)
	path := filepath.Join(d.Dir, RegionBinlogFile)
	s, err := replication.OpenBinlog(path)
	if err != nil {
		t.Fatalf("OpenBinlog: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := s.Append(&replication.BinlogEntry{RegionID: storage.ID(1), Batch: &storage.WriteBatch{
			Puts: []storage.KVPair{{Key: []byte{'k', byte('a' + i)}, Value: []byte("v")}},
		}}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	s.Close()
	before, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}

	dropped, err := d.recoverRegionBinlog()
	if err != nil {
		t.Fatalf("recoverRegionBinlog: %v", err)
	}
	if dropped != 0 {
		t.Fatalf("dropped = %d, want 0", dropped)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if before.Size() != after.Size() {
		t.Fatalf("v2 binlog truncated: %d -> %d", before.Size(), after.Size())
	}
	if _, err := os.Stat(d.regionCommitPath()); !os.IsNotExist(err) {
		t.Fatalf("region.commit created on v2 path: %v", err)
	}
}

// v3 binlog 但水位缺失：拒绝启动，且不擅自截断（宁可让运维介入）。
func TestRecoverRegionBinlogRejectsV3WithoutWatermark(t *testing.T) {
	d := openRegionStateTestDB(t)
	path := filepath.Join(d.Dir, RegionBinlogFile)
	s, err := replication.OpenBinlogVersioned(path, replication.BinVersionTerm())
	if err != nil {
		t.Fatalf("OpenBinlogVersioned: %v", err)
	}
	if err := s.Append(&replication.BinlogEntry{RegionID: storage.ID(1), Term: 1, Batch: &storage.WriteBatch{
		Puts: []storage.KVPair{{Key: []byte("k"), Value: []byte("v")}},
	}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	s.Close()
	before, _ := os.Stat(path)

	if _, err := d.recoverRegionBinlog(); !errors.Is(err, ErrRegionCommitMissing) {
		t.Fatalf("err = %v, want ErrRegionCommitMissing", err)
	}
	after, _ := os.Stat(path)
	if before.Size() != after.Size() {
		t.Fatalf("v3 binlog truncated without watermark: %d -> %d", before.Size(), after.Size())
	}
}

// v3 + 水位存在：seq 超过水位的尾记录被截断，重开后 seq 续接正确。
func TestRecoverRegionBinlogTruncatesUncommitted(t *testing.T) {
	d := openRegionStateTestDB(t)
	path := filepath.Join(d.Dir, RegionBinlogFile)
	s, err := replication.OpenBinlogVersioned(path, replication.BinVersionTerm())
	if err != nil {
		t.Fatalf("OpenBinlogVersioned: %v", err)
	}
	rid := storage.ID(5)
	var seqs []uint64
	for i := 0; i < 3; i++ {
		e := &replication.BinlogEntry{RegionID: rid, Term: 2, Batch: &storage.WriteBatch{
			Puts: []storage.KVPair{{Key: []byte{'k', byte('a' + i)}, Value: []byte("v")}},
		}}
		if err := s.Append(e); err != nil {
			t.Fatalf("Append: %v", err)
		}
		seqs = append(seqs, e.Seq)
	}
	s.Close()
	if seqs[2] != 3 {
		t.Fatalf("seq allocation = %v, want 1,2,3", seqs)
	}
	before, _ := os.Stat(path)

	// 水位停在 (2,2)：第三条未提交，必须被截断。
	if err := SaveRegionCommit(d.regionCommitPath(), RegionCommitMarks{rid: {Term: 2, Seq: 2}}); err != nil {
		t.Fatalf("SaveRegionCommit: %v", err)
	}
	dropped, err := d.recoverRegionBinlog()
	if err != nil {
		t.Fatalf("recoverRegionBinlog: %v", err)
	}
	if dropped <= 0 {
		t.Fatalf("dropped = %d, want > 0", dropped)
	}
	after, _ := os.Stat(path)
	if after.Size() >= before.Size() {
		t.Fatalf("binlog not truncated: %d -> %d", before.Size(), after.Size())
	}

	// 重开：只剩已提交的两条，seq 从 3 续接（不重复、不跳号）。
	s2, err := replication.OpenBinlogVersioned(path, replication.BinVersionTerm())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	var got []uint64
	if err := s2.ReadFrom(0, func(e *replication.BinlogEntry) error {
		got = append(got, e.Seq)
		return nil
	}); err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("seqs after truncate = %v, want [1 2]", got)
	}
	e := &replication.BinlogEntry{RegionID: rid, Term: 3, Batch: &storage.WriteBatch{
		Puts: []storage.KVPair{{Key: []byte("k9"), Value: []byte("v")}},
	}}
	if err := s2.Append(e); err != nil {
		t.Fatalf("Append after truncate: %v", err)
	}
	if e.Seq != 3 {
		t.Fatalf("seq after truncate = %d, want 3", e.Seq)
	}
	s2.Close()

	// 水位不会被截断流程私自推进。
	marks, _, err := LoadRegionCommit(d.regionCommitPath())
	if err != nil {
		t.Fatalf("reload marks: %v", err)
	}
	if marks[rid].Seq != 2 {
		t.Fatalf("watermark changed by recovery = %+v, want {2 2}", marks[rid])
	}
}

// 边角：水位文件里的 count 与文件长度不符时按损坏处理。
func TestRegionCommitBadShape(t *testing.T) {
	path := filepath.Join(t.TempDir(), RegionCommitFile)
	buf := make([]byte, 16)
	copy(buf[:8], regionCommitMagic)
	binary.BigEndian.PutUint16(buf[8:10], regionCommitVersion)
	binary.BigEndian.PutUint32(buf[12:16], 3) // 声称 3 段，实际 0 段
	buf = append(buf, 0, 0, 0, 0)
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, present, err := LoadRegionCommit(path); err == nil || !present {
		t.Fatalf("bad shape accepted: present=%v err=%v", present, err)
	}
}
