package replication

// v1.20.0 C4：持续复制 region 化 —— binlog 侧 region 维度（写侧）。
//
// 本文件只做"判别"：从一个待落盘的 WriteBatch 中推导出它所属的 region。
// 目的：让 binlog 条目携带 region 维度，供影子副本按 region 拉取增量。
//
// 兼容语义（DEV_PLAN §4 红线 3）：
//   - 单 region 批次（绝大多数 DML 提交）：RegionID = 该 region；
//   - 跨 region / 混合元数据的批次（2PC 参与者提交、DDL、SPLIT 等）：
//     RegionID = 0，表示"整批"，由下游按物理键前缀自行裁剪，旧条目同样
//     RegionID = 0，二者语义一致，因此新 follower 读旧文件无需特殊分支。
//
// 为什么不做"按 region 拆成多条条目"：拆分会改变既有链路的条目数量，与
// §4 红线 5（既有测试断言不得修改）冲突；且复制帧仍保持整批回放语义，
// region 维度只在落盘条目与 region 增量读取上生效。

import (
	"encoding/binary"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// rowKeyPrefixChar 行键 / 索引键的首字节（与 storage.EncodeRowKey 的 't' 一致）。
const rowKeyPrefixChar = 't'

// RegionOfBatch 推导批次所属 region。
//
// 返回 0 表示该批次不能归属到单一 region（跨 region 或含非 region 物理键），
// 调用方按"整批"处理；返回非 0 表示批次内全部物理键都属于同一 region。
// 空批次返回 0（无归属，保持旧语义）。
func RegionOfBatch(batch *storage.WriteBatch) storage.ID {
	if batch == nil {
		return 0
	}
	var rid storage.ID
	seen := false
	for _, p := range batch.Puts {
		r, ok := regionOfKey(p.Key)
		if !ok {
			return 0
		}
		if !seen {
			rid, seen = r, true
			continue
		}
		if r != rid {
			return 0
		}
	}
	for _, k := range batch.Deletes {
		r, ok := regionOfKey(k)
		if !ok {
			return 0
		}
		if !seen {
			rid, seen = r, true
			continue
		}
		if r != rid {
			return 0
		}
	}
	if !seen {
		return 0
	}
	return rid
}

// ImplicitRegionOfBatch 推导"未切分表（隐式 region）"批次所属的 region。
//
// 背景：普通用户表的行键 / 索引键不带 'r' 前缀（EncodeRowKey / EncodeIndexKey
// 均为 't' + tableID + ...），RegionOfBatch 对这类批次只能返回 0，导致
// 多数派提交确认（P2）在普通表写路径上被静默跳过、region 增量复制也只推进
// 位点而不落数据。本函数按表目录口径把这类批次归属到该表的隐式 region
// （implicitRegionID(tableID) = tableID | 1<<63，与 sharding.ImplicitRegionID 一致）。
//
// 判定口径（真机实测修正）：
//   - 行键 / 索引键（'t' + tableID + ...）参与判定，且解析出的 tableID 必须相同；
//   - 元数据键（m:*，如 catalog / 位点 / 统计计数）不属任何 region，直接忽略——
//     真实 INSERT 提交批次里常与行键同批落盘，早期版本把它们当成"混合批次"
//     一律返回 0，导致普通表写入仍然走不进确认链（真机日志
//     "region unresolved for batch (mixed tables or metadata keys)" 即此）；
//   - 混入显式 region 键（'r' 前缀，切分表）时仍返回 0：既有 RegionOfBatch
//     已能判别这类批次，走到本函数说明是跨口径混合，不做推断；
//   - 批次内没有任何行键 → 返回 0；跨多个 tableID → 返回 0（整批语义）。
//
// 空批次返回 0。
func ImplicitRegionOfBatch(batch *storage.WriteBatch) storage.ID {
	if batch == nil {
		return 0
	}
	var tid storage.ID
	seen, crossRegion := false, false
	visit := func(k []byte) {
		if t, ok := TableIDOfRowKey(k); ok {
			if !seen {
				tid, seen = t, true
				return
			}
			if t != tid {
				crossRegion = true
			}
			return
		}
		if len(k) > 0 && k[0] == 'r' {
			crossRegion = true
		}
	}
	for _, p := range batch.Puts {
		visit(p.Key)
	}
	for _, k := range batch.Deletes {
		visit(k)
	}
	if !seen || crossRegion {
		return 0
	}
	return sharding.ImplicitRegionID(tid)
}

// TableIDOfRowKey 从 't' + tableID(8B 大端) + ... 形式的物理键解析表号。
// 非行键 / 索引键（含 'r' 前缀的 region 键、'm' 前缀的元数据键）返回 ok=false。
// 供 pkg/db 的隐式 region 归属判定复用，避免键格式在两处各写一份。
func TableIDOfRowKey(k []byte) (storage.ID, bool) {
	const rowKeyHeaderLen = 1 + 8
	if len(k) < rowKeyHeaderLen {
		return 0, false
	}
	if k[0] != rowKeyPrefixChar {
		return 0, false
	}
	return storage.ID(binary.BigEndian.Uint64(k[1:rowKeyHeaderLen])), true
}

// regionOfKey 解析物理键的 region 前缀；非 region 键返回 ok=false。
func regionOfKey(k []byte) (storage.ID, bool) {
	if len(k) < sharding.RegionKeyPrefixLen {
		return 0, false
	}
	if k[0] != 'r' {
		return 0, false
	}
	rid, _ := sharding.DecodeRegionKey(k)
	return rid, true
}
