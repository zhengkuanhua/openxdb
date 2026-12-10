package replication

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// BinlogFileVersion 读取 binlog 文件头的版本号（0 = 文件不存在或为空）。
// 供 db 层在启用 ha_commit_quorum 前校验"既有日志是否已是 v3"，
// 避免把无 term/seq 的旧记录当成可确认位点。
func BinlogFileVersion(path string) (uint16, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()
	hdr := make([]byte, binHeaderSize)
	if _, err := io.ReadFull(f, hdr); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, nil
		}
		return 0, err
	}
	if string(hdr[:len(binMagic)]) != binMagic {
		return 0, ErrCorrupt
	}
	return binary.BigEndian.Uint16(hdr[len(binMagic):]), nil
}

// ErrBinlogNotTermFormat binlog 不是 v3（不含 term/seq），不存在"未提交尾"概念。
// 调用方拿到该错误应视为"无需截断"，而不是故障（v1/v2 文件走原逻辑）。
var ErrBinlogNotTermFormat = errors.New("replication: binlog is not v3 (no term/seq)")

// ScanCutOffset 顺序扫描 binlog，返回「应当截断到的字节偏移」。
//
// 语义：keep 返回 true 表示该记录已提交（可保留）。第一条 keep==false 的记录
// 起点即为截断点，其后全部字节（含该记录）被丢弃；全部记录已提交时返回文件长度。
// 尾部不完整/损坏的记录一律视为未提交，从该记录起点截断。
// v1/v2 文件返回 ErrBinlogNotTermFormat 与文件长度（调用方据此跳过截断）。
//
// 该函数只读，不修改文件；真正的 f.Truncate 由调用方在拿到偏移后执行。
func ScanCutOffset(path string, keep func(regionID storage.ID, term, seq uint64) bool) (cut int64, total int64, err error) {
	if keep == nil {
		return 0, 0, errors.New("replication: nil keep func")
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return 0, 0, err
	}
	if fi.Size() == 0 {
		return 0, 0, nil
	}
	total = fi.Size()
	h := make([]byte, binHeaderSize)
	if _, err := io.ReadFull(f, h); err != nil {
		return 0, total, ErrCorrupt
	}
	if string(h[:len(binMagic)]) != binMagic {
		return 0, total, ErrCorrupt
	}
	ver, ok := binVerSupported(binary.BigEndian.Uint16(h[len(binMagic):]))
	if !ok {
		return 0, total, ErrCorrupt
	}
	if ver != binVersionTerm {
		return total, total, ErrBinlogNotTermFormat
	}
	off := int64(binHeaderSize)
	for {
		pos := off
		e, err := decodeBinRecordVerOpt(f, ver, true)
		if err == io.EOF {
			return total, total, nil
		}
		if err != nil {
			// 尾部残缺/损坏：不可能是已提交记录（提交水位只会落在完整记录上），
			// 从该记录起点截断，与 tolerateTail 读取语义一致。
			return pos, total, nil
		}
		if !keep(e.RegionID, e.Term, e.Seq) {
			return pos, total, nil
		}
		cur, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			return 0, total, err
		}
		off = cur
	}
}

// BinVersionTerm 供其他包使用：P2 在 ha_commit_quorum != off 时按该版本新建 binlog。
func BinVersionTerm() uint16 { return binVersionTerm }

// BinVersionRegion 供其他包使用：当前默认（M2 复制 / 未开 quorum）的 binlog 版本。
func BinVersionRegion() uint16 { return binVersionRegion }

// TruncateBinlogAt 把 binlog 截断到指定偏移并 fsync。
// cut<=0 或 cut>=文件长度时不执行截断（返回 0,nil）。
// 记录被丢弃的条数由 ScanCutOffset 的调用方自行统计（本函数只做物理截断）。
func TruncateBinlogAt(path string, cut int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if cut <= 0 || cut >= fi.Size() {
		return nil
	}
	if err := f.Truncate(cut); err != nil {
		return fmt.Errorf("replication: truncate binlog: %w", err)
	}
	return f.Sync()
}
