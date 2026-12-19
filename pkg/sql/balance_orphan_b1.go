package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.6.0 B1 孤儿副本止血过滤（F-B1a）。

// v2.6.0 B1（F-B1a，最小止血）：均衡轮里"本机持有孤儿行的 region 不迁 owner"。
//
// 背景（20261219 六轮 R7-5 baseline 现场）：客户端拿到写成功，随后三机
// `select count(*),max(id) from p3ctl.t1` 恒为 `1125 1030003`，成功写 ID 三机全 0 行；
// node-a 上持续存在
//
//	orphan_replica region=9223372036854776449 rows=5→17 reason=region-push:local-extra
//
// 即"这批行只在本机、推送未覆盖"。孤儿登记一旦存在，把 owner 迁到缺行节点就等于让
// 这批行永久不可见（写成功但读不到 = RPO≠0）。
//
// 本函数只做单向保守止血：有孤儿登记就不主动搬 owner（人工 BALANCE 同样生效，与迁移
// 冷却只在自动路径过滤不同）。真正的并回由后续 F-B1b 收敛消费者负责；账本未装配时
// held 为 nil，直接原样放行（不发明"无孤儿"结论）。

import (
	"log"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// filterOrphanHeldRegions 从候选迁移集中剔除"本机持有孤儿行"的 region。
// 返回保留集与被拦截条数（用于观测：orphanBlocked>0 时 skip 原因改为
// orphan-local-rows，避免把止血误读成"均衡无事可做"）。
func filterOrphanHeldRegions(local []regionLoad, held map[storage.ID]int) ([]regionLoad, int) {
	if len(held) == 0 || len(local) == 0 {
		return local, 0
	}
	kept := make([]regionLoad, 0, len(local))
	blocked := 0
	for _, it := range local {
		if rows, ok := held[it.rg.RegionID]; ok && rows > 0 {
			blocked++
			log.Printf("sql: balance SKIP migrate region %d: local orphan_replica rows=%d (pending reconcile; refuse to move owner to a node missing these rows)",
				it.rg.RegionID, rows)
			continue
		}
		kept = append(kept, it)
	}
	return kept, blocked
}
