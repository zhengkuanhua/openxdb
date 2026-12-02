package sql

// v2.1.2 D1-R-2 库目录入向补齐（inbound catalog pull）。
//
// 背景（D1-R-1 之后的第二个残留缺口）：
// D1 / D1-R-1 的库目录收敛全是**出向**的——掌握权威目录的一方把库推给对端
// （HandleNodeUp 追赶、周期 AlignCatalogOnce、SyncDatabaseCatalogToNode）。
// 出向通道无法覆盖三种"只有本节点自己知道"的缺口：
//  1. 对端不跑周期对齐（老版本节点 / OPENXDB_CATALOG_ALIGN_INTERVAL=0 的部署），
//     没有任何节点会为本节点触发一次推送；
//  2. 对端已把本节点判 DOWN（心跳超时窗口内），推给 DOWN 节点只落 pending，
//     pending 重放又依赖本节点先回 UP，缺口被拉长到下一次 DOWN→UP；
//  3. 单节点集群语义之外的"孤立副本"场景：本节点目录缺失，但对端目录正确，
//     此时只有本节点主动去要，才能在一轮内自愈。
//
// 本文件补的就是这条入向通道：CATALOG_PULL 向在线对端索取库目录快照，
// 本地只做 create 补齐。语义边界与出向通道严格对齐，不扩大：
//   - 只补本地缺失的库，不删除本地多出来的库（删除仍走 DDL 广播 / D1-R-1 墓碑）；
//   - 幂等：本地已存在的库直接跳过，不产生写放大；
//   - 墓碑优先：拉到的库若被本地墓碑判死（建库时刻不晚于本地删除时刻）则拒绝落库，
//     并复用 D1-R-1 的回推通道让对端收敛到"无此库"，避免"拉取"变成复活后门；
//   - 单机（mgr == nil / 无远端节点）零触发；
//   - 拉取失败只记观测值，不阻断对齐主流程（对端可能是未装配快照回调的老版本）。

import (
	"log"
	"sync/atomic"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// CatalogSnapshot Engine 层转发（db.StartCluster 用它装配 cluster.Server 的
// CATALOG_PULL 快照回调）。
func (e *Engine) CatalogSnapshot() ([]cluster.CatalogDBEntry, error) {
	return e.ex.CatalogSnapshot()
}

// CatalogSnapshot 返回本机库目录快照（库名 + 建库时刻），供对端 CATALOG_PULL 拉取。
//
// 快照口径与 SHOW DATABASES 一致：不含 default、不含墓碑（墓碑是"本机认为已删除"的
// 负向状态，跨节点搬运会把删除意图二次扩散，因此只留由拉取方用**本地**墓碑裁决）。
func (e *Executor) CatalogSnapshot() ([]cluster.CatalogDBEntry, error) {
	if e.tm == nil {
		return nil, nil
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	dbs, err := loadDatabases(tx.Get)
	if err != nil {
		return nil, err
	}
	created, err := loadDBCreatedAt(tx.Get)
	if err != nil {
		return nil, err
	}
	out := make([]cluster.CatalogDBEntry, 0, len(dbs))
	for _, name := range dbs {
		if name == "" || name == defaultDB {
			continue
		}
		out = append(out, cluster.CatalogDBEntry{Name: name, DBCreatedAt: created[name]})
	}
	return out, nil
}

// PullDatabaseCatalogFromNode 从目标节点拉取库目录并补齐本地缺失库（v2.1.2 D1-R-2）。
// 返回本次新增入库的库条目数；失败返回错误且不产生任何本地写入。
func (e *Executor) PullDatabaseCatalogFromNode(nodeID string) (int, error) {
	added, _, err := e.pullDatabaseCatalogFromNode(nodeID)
	return added, err
}

// pullDatabaseCatalogFromNode 是主体实现，额外返回被本地墓碑拒绝的条目数
// （被拒条目已回推 drop 给源节点，作为观测值供诊断使用）。
func (e *Executor) pullDatabaseCatalogFromNode(nodeID string) (int, int, error) {
	return e.pullDatabaseCatalogFromNodeWithDigest(nodeID, e.localCatalogDigest())
}

// pullDatabaseCatalogFromNodeWithDigest 与 pullDatabaseCatalogFromNode 相同，
// 但复用调用方已算好的本端库目录摘要——一轮 tick 只读一次快照即可覆盖全部对端，
// 避免"节点数 × 快照事务"的重复读（v2.1.2 D1-R-2）。
func (e *Executor) pullDatabaseCatalogFromNodeWithDigest(nodeID, localDigest string) (int, int, error) {
	if nodeID == "" || nodeID == e.selfID {
		return 0, 0, nil
	}
	e.mu.Lock()
	mgr := e.mgr
	e.mu.Unlock()
	if mgr == nil || !mgr.HasRemoteNodes() {
		return 0, 0, nil
	}
	if mgr.IsDown(nodeID) {
		return 0, 0, nil
	}
	// 网络拉取不持 e.mu：出向路径在网络调用期间持锁是为了保证 pending 顺序，
	// 入向没有 pending 语义，持锁反而会长时间阻塞 DDL 广播与心跳侧的对齐调用。
	//
	// v2.1.2 D1-R-2 摘要比对前置：先算本端库目录摘要随请求一起发出，对端比对
	// 一致则只回"摘要命中"，不回任何条目——稳定态因此不传输全量目录、不产生写入。
	// 本端快照不可用（tm 未装配 / 读失败）时摘要退化为空串，对端按原全量语义回，
	// 即"摘要不可用不阻断补齐"，只是失去这一轮的传输优化。
	entries, _, digestMatch, err := mgr.FetchCatalogWithDigest(nodeID, localDigest)
	atomic.AddInt64(&e.pullFetches, 1)
	if err != nil {
		return 0, 0, err
	}
	if digestMatch {
		// 两端库名集合已无差异：零条目、零写入、零墓碑裁决。
		atomic.AddInt64(&e.pullDigestHits, 1)
		return 0, 0, nil
	}
	atomic.AddInt64(&e.pullEntries, int64(len(entries)))
	if len(entries) == 0 {
		return 0, 0, nil
	}
	return e.applyPulledDatabaseCatalog(nodeID, entries)
}

// localCatalogDigest 返回本端库目录摘要（口径见 cluster.CatalogDigest）。
// 快照不可用时返回空串，表示"本端不提供摘要"，对端按原全量语义回执。
func (e *Executor) localCatalogDigest() string {
	snap, err := e.CatalogSnapshot()
	if err != nil {
		return ""
	}
	return cluster.CatalogDigest(snap)
}

// applyPulledDatabaseCatalog 把远端库目录快照合并进本地目录（单事务，原子）。
//
// 合并规则：本地缺失才追加；本地已有（含本节点自己刚建的）一律不动；
// 被本地墓碑判死的条目跳过并回推 drop。全部条目都无需落库时不开写事务。
func (e *Executor) applyPulledDatabaseCatalog(source string, entries []cluster.CatalogDBEntry) (int, int, error) {
	tx, err := e.tm.Begin()
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	dbs, err := loadDatabases(tx.Get)
	if err != nil {
		return 0, 0, err
	}
	tombs, err := loadTombstones(tx.Get)
	if err != nil {
		return 0, 0, err
	}
	added := 0
	var addedNames []string
	type rejectedDB struct {
		name      string
		droppedAt int64
		createdAt int64
	}
	var rejected []rejectedDB
	for _, en := range entries {
		if en.Name == "" || en.Name == defaultDB {
			continue
		}
		if err := normalizeDBName(en.Name); err != nil {
			continue
		}
		if findDatabase(dbs, en.Name) {
			continue
		}
		if tomb, blocked := tombstoneBlocks(tombs, en.Name, en.DBCreatedAt); blocked {
			rejected = append(rejected, rejectedDB{name: en.Name, droppedAt: tomb.DroppedAt, createdAt: en.DBCreatedAt})
			continue
		}
		dbs = append(dbs, en.Name)
		// 建库时刻随目录条目一起落地：后续本节点出向补齐 / 入向拉取再次裁决时，
		// 这条记录就是"本节点认为该库多新"的依据，缺失会退化成 createdAt=0（比任何墓碑都旧）。
		if en.DBCreatedAt > 0 {
			if err := touchDBCreatedAt(tx, en.Name, en.DBCreatedAt); err != nil {
				return 0, 0, err
			}
		}
		added++
		addedNames = append(addedNames, en.Name)
	}
	if added > 0 {
		raw, err := saveDatabases(dbs)
		if err != nil {
			return 0, 0, err
		}
		if err := tx.Put(dbKey, raw); err != nil {
			return 0, 0, err
		}
		if err := tx.Commit(); err != nil {
			return 0, 0, err
		}
		// 只在真正回填落库后打印：这是"本节点曾长期缺库、现已自愈"的唯一可观测信号。
		log.Printf("sql: d1-r-2 pull backfills databases db=%v source=%s", addedNames, source)
	}
	// 墓碑裁决的回推放在提交之后：让"拒绝"只影响对端收敛，不影响本地是否落库。
	for _, r := range rejected {
		log.Printf("sql: d1-r-2 pull rejects stale db=%s source=%s dropped_at=%d created_at=%d",
			r.name, source, r.droppedAt, r.createdAt)
		e.rejectDatabaseRevival(r.name, source, r.droppedAt, r.createdAt)
	}
	return added, len(rejected), nil
}
