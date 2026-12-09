// v2.5.0 W18-5：DROP TABLE 残留键全前缀清扫。
//
// 缺陷背景（真机 192.168.100.203 v1.14 复测）：DROP TABLE 后同名重建的表
// 读到旧行，报 `corrupted row` 或 `duplicate primary key`；在 202/203 上
// 反复出现，只有清空数据目录才消失。定位为 DROP TABLE 的删除覆盖不足：
//
//	① 分布式下只由协调者本地清扫：其他节点（region owner）上的行键/索引键
//	   原样保留——ApplyRemoteDDL 的 DDLOpDrop 只改目录（m:tables）并清路由，
//	   从不删除数据键，所以"删表"在集群里并不等于"删数据"；
//	② 本节点只按 rowRanges 展开的区间删：区间来自 region 元数据的
//	   StartKey/EndKey。region 发生迁移、分裂后被迁空的节点、隐式整表归属
//	   变更等场景下，实际键可能落在与元数据区间不一致的 region 前缀下，
//	   按区间扫就漏删。
//
// 表 ID 自 v2.2.0 W12 起由持久水位（m:tableseq）单调分配、不随 DROP 回退，
// 因此正常路径下"新表复用旧 ID 读到旧行"不再发生；但历史残留（ID 复用年代
// 留下的键）会固化成损坏数据，且 ① 会让每一轮复测都重新制造污染。
//
// 本文件的清扫口径：按 tableID 的全部内层前缀（s{tid} 行键、i{tid} 索引键）
// 在**每个已知 region 前缀**下扫描删除，覆盖"元数据区间之外"的落键；远端节点
// 在应用 DDLOpDrop 时执行同一清扫，让删表在集群范围内真正删净数据。
package sql

import (
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// purgeTableResidue 删除 tableID 的全部行键与索引键（跨全部已知 region 前缀）。
//
// 返回删除的行键数量（AffectedRows 语义）；索引键一并删除但不计入该返回值。
// 调用方须已在写事务内：删除与目录变更同事务提交，保证"表消失"与"数据消失"
// 原子生效。
func (e *Executor) purgeTableResidue(tx txn.Txn, tableID uint64) (int, error) {
	rids := e.residueRegionPrefixes(tableID)
	rowStart := EncodeTableKey(tableID, nil)
	rowEnd := EncodeTableKey(tableID+1, nil)
	idxStart := EncodeIndexKeyHead(tableID, 0)
	idxEnd := EncodeIndexKeyHead(tableID+1, 0)
	plans := []struct {
		start []byte
		end   []byte
		isRow bool
	}{
		{rowStart, rowEnd, true},
		{idxStart, idxEnd, false},
	}
	rows := 0
	for _, rid := range rids {
		for _, plan := range plans {
			pairs, err := tx.Scan(storage.KeyRange{
				Start: sharding.EncodeRegionKey(rid, plan.start),
				End:   sharding.EncodeRegionKey(rid, plan.end),
			}, 0)
			if err != nil {
				return rows, err
			}
			for _, kv := range pairs {
				if err := tx.Delete(kv.Key); err != nil {
					return rows, err
				}
				if plan.isRow {
					rows++
				}
			}
		}
	}
	return rows, nil
}

// residueRegionPrefixes 收集清扫需要覆盖的 region 前缀：
//   - 表自身 regions（显式分片或隐式整表，RegionsOf 的口径）；
//   - 隐式整表 region（表目录尚在但路由未登记时的兜底）；
//   - 本节点 router 视图里的全部已知 region——残留键可能落在"曾经持有该表
//     数据的其他 region"前缀下（迁 region / 归属变更），只靠表自身 regions 删不净。
func (e *Executor) residueRegionPrefixes(tableID uint64) []storage.ID {
	if e.router == nil {
		return []storage.ID{sharding.ImplicitRegionID(storage.ID(tableID))}
	}
	seen := make(map[storage.ID]struct{})
	out := make([]storage.ID, 0, 8)
	add := func(rid storage.ID) {
		if _, ok := seen[rid]; ok {
			return
		}
		seen[rid] = struct{}{}
		out = append(out, rid)
	}
	for _, rg := range e.router.RegionsOf(storage.ID(tableID)) {
		add(rg.RegionID)
	}
	add(sharding.ImplicitRegionID(storage.ID(tableID)))
	for _, rg := range e.router.AllRegions() {
		add(rg.RegionID)
	}
	return out
}
