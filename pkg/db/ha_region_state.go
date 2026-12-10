package db

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"

	"github.com/zhengkuanhua/openxdb/pkg/replication"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// RegionCommitFile 集群轨提交水位文件名（与 region.binlog 同目录）。
// 仅在 ha_commit_quorum != off 时存在；off 时不得创建该文件。
const RegionCommitFile = "region.commit"

const (
	// regionCommitMagic 水位文件魔法字（8B）。
	regionCommitMagic = "OXDBRCMT"
	// regionCommitVersion 当前水位文件格式版本。
	regionCommitVersion uint16 = 1
	// regionCommitHeadSize magic(8) + version(2) + reserved(2) + count(4) = 16B。
	regionCommitHeadSize = 16
	// regionCommitSegSize 单 region 段：regionID(8) + term(8) + seq(8) = 24B。
	regionCommitSegSize = 24
)

// ErrRegionCommitMissing binlog 已是 v3（含 term/seq），但提交水位文件缺失。
// 无法区分"已提交"与"未提交尾"，按红线不做静默推断：拒绝启动，交运维处置。
var ErrRegionCommitMissing = errors.New("db: region.commit missing while region.binlog is v3 (refuse to start, manual intervention required)")

// RegionCommit 单 region 的提交水位：(term, seq) 完全匹配即视为已提交。
// term 参与比较是为了防止 owner 轮换后旧任期的 seq 被误判为已提交。
type RegionCommit struct {
	Term uint64
	Seq  uint64
}

// RegionCommitMarks regionID -> 提交水位。
type RegionCommitMarks map[storage.ID]RegionCommit

// regionCommitPath 水位文件绝对路径。
func (d *DB) regionCommitPath() string {
	return filepath.Join(d.Dir, RegionCommitFile)
}

// LoadRegionCommit 读取水位文件。
// present=false 表示文件不存在（未开启 quorum 或从未提交过），调用方据此区分
// "off 走原逻辑"与"v3 缺水位 → 拒绝启动"。
func LoadRegionCommit(path string) (RegionCommitMarks, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return RegionCommitMarks{}, false, nil
		}
		return nil, false, err
	}
	if len(data) < regionCommitHeadSize+4 {
		return nil, true, fmt.Errorf("db: region.commit truncated (%d bytes)", len(data))
	}
	if string(data[:8]) != regionCommitMagic {
		return nil, true, errors.New("db: region.commit bad magic")
	}
	if ver := binary.BigEndian.Uint16(data[8:10]); ver != regionCommitVersion {
		return nil, true, fmt.Errorf("db: region.commit unsupported version %d", ver)
	}
	count := int(binary.BigEndian.Uint32(data[12:16]))
	if count < 0 || regionCommitHeadSize+count*regionCommitSegSize+4 != len(data) {
		return nil, true, fmt.Errorf("db: region.commit size mismatch (count=%d len=%d)", count, len(data))
	}
	want := crc32.ChecksumIEEE(data[:len(data)-4])
	if got := binary.BigEndian.Uint32(data[len(data)-4:]); got != want {
		return nil, true, errors.New("db: region.commit crc mismatch")
	}
	marks := make(RegionCommitMarks, count)
	off := regionCommitHeadSize
	for i := 0; i < count; i++ {
		rid := storage.ID(binary.BigEndian.Uint64(data[off : off+8]))
		term := binary.BigEndian.Uint64(data[off+8 : off+16])
		seq := binary.BigEndian.Uint64(data[off+16 : off+24])
		marks[rid] = RegionCommit{Term: term, Seq: seq}
		off += regionCommitSegSize
	}
	return marks, true, nil
}

// SaveRegionCommit 原子写入水位文件：tmp → fsync → rename。
// 先 rename 再 fsync 目录在 Windows 上不可用，这里以 rename 的原子替换为准。
func SaveRegionCommit(path string, marks RegionCommitMarks) error {
	ids := make([]storage.ID, 0, len(marks))
	for id := range marks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	buf := make([]byte, regionCommitHeadSize, regionCommitHeadSize+len(ids)*regionCommitSegSize+4)
	copy(buf[:8], regionCommitMagic)
	binary.BigEndian.PutUint16(buf[8:10], regionCommitVersion)
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(ids)))
	for _, id := range ids {
		m := marks[id]
		seg := make([]byte, regionCommitSegSize)
		binary.BigEndian.PutUint64(seg[0:8], uint64(id))
		binary.BigEndian.PutUint64(seg[8:16], m.Term)
		binary.BigEndian.PutUint64(seg[16:24], m.Seq)
		buf = append(buf, seg...)
	}
	crc := make([]byte, 4)
	binary.BigEndian.PutUint32(crc, crc32.ChecksumIEEE(buf))
	buf = append(buf, crc...)

	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// AdvanceRegionCommit 单调推进某 region 的提交水位并落盘。
// 新水位必须严格大于旧水位（term 优先，term 相同比 seq），否则视为回退并拒绝，
// 防止并发/乱序回执把已提交水位改小。
func (d *DB) AdvanceRegionCommit(regionID storage.ID, term, seq uint64) error {
	d.regionCommitMu.Lock()
	defer d.regionCommitMu.Unlock()
	if d.regionCommit == nil {
		marks, present, err := LoadRegionCommit(d.regionCommitPath())
		if err != nil {
			return err
		}
		_ = present
		d.regionCommit = marks
	}
	cur, ok := d.regionCommit[regionID]
	if ok && !regionCommitAfter(term, seq, cur.Term, cur.Seq) {
		return nil // 回退或相等：幂等忽略
	}
	d.regionCommit[regionID] = RegionCommit{Term: term, Seq: seq}
	return SaveRegionCommit(d.regionCommitPath(), d.regionCommit)
}

// RegionCommitMark 读取某 region 的内存提交水位。
func (d *DB) RegionCommitMark(regionID storage.ID) (RegionCommit, bool, error) {
	d.regionCommitMu.Lock()
	defer d.regionCommitMu.Unlock()
	if d.regionCommit == nil {
		marks, present, err := LoadRegionCommit(d.regionCommitPath())
		if err != nil {
			return RegionCommit{}, false, err
		}
		d.regionCommit = marks
		if !present {
			return RegionCommit{}, false, nil
		}
	}
	m, ok := d.regionCommit[regionID]
	return m, ok, nil
}

// regionCommitAfter 判断 (aTerm,aSeq) 是否严格晚于 (bTerm,bSeq)。
func regionCommitAfter(aTerm, aSeq, bTerm, bSeq uint64) bool {
	if aTerm != bTerm {
		return aTerm > bTerm
	}
	return aSeq > bSeq
}

// recoverRegionBinlog 启动期未提交尾截断。
//
// 调用时机：quorum 开启、region.binlog 已按 v3 打开之前（S5 接写路径时接线）。
// 行为：
//   - binlog 不存在或为空 → 无需处理；
//   - binlog 是 v1/v2 → 无 term/seq 语义，不截断（原逻辑，零回归）；
//   - binlog 是 v3 且水位缺失 → 返回 ErrRegionCommitMissing（拒绝启动）；
//   - 水位存在 → 截断第一条"水位未覆盖"的记录及其后全部字节。
//
// 返回被丢弃的字节数（0 表示无截断）。
func (d *DB) recoverRegionBinlog() (int64, error) {
	binPath := filepath.Join(d.Dir, RegionBinlogFile)
	fi, err := os.Stat(binPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	if fi.Size() == 0 {
		return 0, nil
	}
	d.regionCommitMu.Lock()
	marks, present, err := LoadRegionCommit(d.regionCommitPath())
	if err != nil {
		d.regionCommitMu.Unlock()
		return 0, err
	}
	d.regionCommit = marks
	d.regionCommitMu.Unlock()
	if !present {
		_, total, scanErr := replication.ScanCutOffset(binPath, func(storage.ID, uint64, uint64) bool { return true })
		if errors.Is(scanErr, replication.ErrBinlogNotTermFormat) {
			return 0, nil
		}
		if scanErr != nil {
			return 0, scanErr
		}
		_ = total
		return 0, ErrRegionCommitMissing
	}
	keep := func(regionID storage.ID, term, seq uint64) bool {
		if regionID == 0 {
			return true // v1 兼容条目：无 per-region 坐标，按已提交保留，绝不误删
		}
		m, ok := marks[regionID]
		if !ok {
			return false
		}
		if term != m.Term {
			return term < m.Term // 旧任期的记录已被新任期水位覆盖，视为已提交
		}
		return seq <= m.Seq
	}
	cut, total, err := replication.ScanCutOffset(binPath, keep)
	if err != nil {
		if errors.Is(err, replication.ErrBinlogNotTermFormat) {
			return 0, nil
		}
		return 0, err
	}
	if cut >= total {
		return 0, nil
	}
	if err := replication.TruncateBinlogAt(binPath, cut); err != nil {
		return 0, err
	}
	return total - cut, nil
}
