package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.6.0 B1 孤儿副本只读探针（SHOW ORPHAN REPLICAS）。

// v2.6.0 B1（F-B1c 可观测）：SHOW ORPHAN REPLICAS / SHOW ORPHANS。
//
// 为什么需要它：孤儿副本登记（cluster.orphan_replica.go）此前只有内部日志
// （orphan_replica region=... rows=... reason=region-push:local-extra）和节点间
// GET_ORPHAN_REPLICAS 私用探针，运维侧无法自查，验收脚本也没有判据。20261219
// 六轮 R7-5 baseline 里"客户端写成功但三机都读不到"的现象，正是靠翻 node 日志
// 里的这行才定位到（rows 5→17 持续存在），耗时且易漏。
//
// 本探针只读本机账本（不拨号、不改任何状态），输出列：
//
//	node        本机节点 ID（便于三机汇总时区分来源）
//	region_id   目标 region（十进制字符串，避免 int64 在弱类型客户端丢精度）
//	orphan_rows 本机存在、推送未覆盖的行数（>0 即"数据只在本机"）
//	pending_reconcile 恒为 yes：该行尚未并回权威副本，禁止据此把 owner 判给缺行方
//	since       首次登记时间（RFC3339，UTC）
//	reason      登记来源（如 region-push:local-extra）
//
// 判据口径：baseline（集群稳定、无写入）下任一节点返回非空结果即视为
// 数据面风险（客户端可能拿到"写成功但读不到"），验收脚本据此 FAIL。

import (
	"log"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

func (e *Executor) execShowOrphanReplicas(sess *Session) (*Result, error) {
	_ = sess
	if e.mgr == nil {
		// 单机/未装配集群：不存在孤儿副本概念，返回空集（不是错误）。
		return orphanReplicaResult("", nil), nil
	}
	self := e.mgr.SelfID
	res := orphanReplicaResult(self, e.mgr.LocalOrphanReplicas())
	if len(res.Rows) > 0 {
		log.Printf("sql: WARN SHOW ORPHAN REPLICAS: node %q holds %d orphan replica entr(ies) pending reconcile",
			self, len(res.Rows))
	}
	return res, nil
}

// orphanReplicaResult 把本机孤儿账本快照渲染成结果集（纯函数，便于单测）。
// self 为空表示未装配集群（按"无孤儿"输出空集）；rows<=0 条目一律过滤。
func orphanReplicaResult(self string, stats []cluster.OrphanReplicaInfo) *Result {
	res := &Result{
		Columns:  []string{"node", "region_id", "orphan_rows", "pending_reconcile", "since", "reason"},
		ColTypes: []string{"TEXT", "TEXT", "INT", "TEXT", "TEXT", "TEXT"},
		Rows:     make([][]Value, 0, len(stats)),
	}
	for _, o := range stats {
		if o.Rows <= 0 {
			continue
		}
		res.Rows = append(res.Rows, []Value{
			StrVal(self),
			// region id 用字符串列：9223372036854776449 这类高位 ID 在
			// 弱类型客户端（JS/部分 MySQL 驱动）按 float 解析会丢精度，
			// 与 cluster.OrphanReplicaInfo.RegionID 的既有编码保持一致。
			StrVal(o.RegionID),
			IntVal(int64(o.Rows)),
			StrVal("yes"),
			StrVal(o.Since),
			StrVal(o.Reason),
		})
	}
	return res
}
