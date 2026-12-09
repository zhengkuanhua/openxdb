package sql

// T34 跨节点 DDL 元数据广播：协调者侧广播 + 节点侧 apply + pending 重放。
//
// 设计（详见 docs/T34_m20_cross_node_ddl.md）：
//   - 协调者在 DDL 本地提交成功后调用 broadcastDDL：把表目录变更（按表粒度
//     upsert/delete）推送到全部在线注册节点；单机（mgr==nil / 无远端节点）零触发；
//   - 推送失败/节点离线：请求记入 pending（内存 + 落盘 m:ddl:pending），DDL
//     仍返回成功（本地已提交为权威，目录收敛为最终一致）；下次广播前/显式
//     ReplayPendingDDL 时按序重放；
//   - 节点侧 ApplyRemoteDDL 按 TableID upsert/delete 幂等收敛，与 binlog
//     复制重放通道（commitHook 全量 batch 含 metaKey）并发安全。

import (
	"encoding/json"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// pendingDDLKey 落盘的待重放 DDL 广播列表键。
var pendingDDLKey = []byte("m:ddl:pending")

// ddlIDSeq 广播 ID 序号（进程内递增，配合时间戳生成唯一 ID）。
var ddlIDSeq int64

// newDDLID 生成广播 ID：ddl-<unixnano>-<seq>。
func newDDLID() string {
	seq := atomic.AddInt64(&ddlIDSeq, 1)
	return fmt.Sprintf("ddl-%d-%d", time.Now().UnixNano(), seq)
}

// pendingDDL 待重放条目：目标节点 + 广播请求。
type pendingDDL struct {
	NodeID string             `json:"node_id"`
	Req    cluster.DDLPushReq `json:"req"`
}

// ApplyRemoteDDL 节点侧应用远端 DDL 目录变更（T34）。
// 幂等：TableID 由 nextTableID 单调分配不复用，按 ID upsert/delete 重复应用安全；
// 目标节点无该表时直接追加，保证后续 ASSIGN REGION 时目录已就绪。
func (e *Executor) ApplyRemoteDDL(req cluster.DDLPushReq) error {
	// v2.1.0 D1：库目录（database catalog）DDL 与表目录 DDL 共用同一 DDL_PUSH 帧，
	// 在 apply 入口按 Op 分流——库级操作只改 m:databases，不触碰表目录
	// （DROP DATABASE 的级联删表由协调者逐表广播 DDLOpDrop，保持两条轨的收敛顺序一致）。
	if req.Op == cluster.DDLOpCreateDatabase || req.Op == cluster.DDLOpDropDatabase {
		return e.applyRemoteDatabaseDDL(req)
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	tabs, err := loadTables(tx.Get)
	if err != nil {
		return err
	}
	idx := -1
	for i, t := range tabs {
		if t.ID == req.TableID {
			idx = i
			break
		}
	}
	switch req.Op {
	case cluster.DDLOpDrop:
		// v2.5.0 W18-5：远端应用删表时同步删净该表数据键。
		// 历史实现只改目录（m:tables）并清路由，region owner 上的行键/索引键
		// 原样残留——"删表"在集群里不等于"删数据"，同名重建后会读到旧行并报
		// corrupted row / duplicate primary key。清扫失败不阻断目录收敛：目录
		// 不同步的破坏面远大于残留键，残留留给下一次 DROP 或人工清理。
		if _, perr := e.purgeTableResidue(tx, req.TableID); perr != nil {
			log.Printf("sql: ddl drop purge residue failed id=%d: %v", req.TableID, perr)
		}
		if idx >= 0 {
			tabs = append(tabs[:idx], tabs[idx+1:]...)
		}
	case cluster.DDLOpCreate, cluster.DDLOpAlter:
		var meta TableMeta
		if err := json.Unmarshal(req.Meta, &meta); err != nil {
			return fmt.Errorf("ddl broadcast: bad meta for %s: %w", req.Op, err)
		}
		if idx >= 0 {
			tabs[idx] = &meta
		} else {
			tabs = append(tabs, &meta)
		}
	default:
		return fmt.Errorf("ddl broadcast: unknown op %q", req.Op)
	}
	raw, err := saveTables(tabs)
	if err != nil {
		return err
	}
	if err := tx.Put(metaKey, raw); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	// v2.0.4：删表后清理该表全部路由条目（含隐式归属）。
	// 建表/改表不在 DDL 路径登记隐式归属：整表归属由权威路由视图同步通道派生下发
	// （见 implicit_route.go），DDL 路径新增写事务实测会改变建表/切分/副本维护时序。
	if req.Op == cluster.DDLOpDrop {
		e.forgetTableRoutes(req.TableID)
	}
	return nil
}

// broadcastDDL 协调者侧：DDL 本地提交成功后把目录变更广播到在线节点。
// 调用方须在 DDL autocommit 提交成功后调用（显式事务内 DDL 不广播，见文档限制）。
func (e *Executor) broadcastDDL(op string, meta *TableMeta, dropID uint64, dropName string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return
	}
	// 先收敛历史失败项，再广播新变更（保持节点按序收敛）
	e.replayPendingDDLLocked()
	var req cluster.DDLPushReq
	switch op {
	case cluster.DDLOpCreate, cluster.DDLOpAlter:
		raw, err := json.Marshal(meta)
		if err != nil {
			return
		}
		req = cluster.DDLPushReq{DDLID: newDDLID(), Op: op, TableID: meta.ID, Name: meta.Name, Meta: raw}
	case cluster.DDLOpDrop:
		req = cluster.DDLPushReq{DDLID: newDDLID(), Op: op, TableID: dropID, Name: dropName}
	default:
		return
	}
	e.pushDDLToNodesLocked(req)
}

// pushDDLToNodesLocked 把同一条 DDL 广播请求推送到全部在线远端节点。
// 离线或推送失败的节点记入 pending（落盘 m:ddl:pending），待节点回 UP 或下次广播前重放。
// 调用方须已持有 e.mu。
func (e *Executor) pushDDLToNodesLocked(req cluster.DDLPushReq) {
	for _, n := range e.mgr.ListNodes() {
		if n.ID == e.selfID {
			continue
		}
		if e.mgr.IsDown(n.ID) {
			e.recordPendingDDLLocked(pendingDDL{NodeID: n.ID, Req: req})
			continue
		}
		if err := e.mgr.PushDDL(n.ID, req); err != nil {
			e.recordPendingDDLLocked(pendingDDL{NodeID: n.ID, Req: req})
		}
	}
}

// broadcastDatabaseDDL 协调者侧：库目录（CREATE/DROP DATABASE）本地提交成功后广播
// （v2.1.0 D1 缺陷修复）。
//
// 缺陷背景（H3 三机复验 D1）：表目录 m:tables 经 T34 广播全网共享，库目录 m:databases
// 却只落本节点，导致"在 201 建的库在 202/203 不存在"，从其他入口访问即报
// `table not exists`——同一集群出现语义割裂。修复口径：把库目录一并纳入全局 catalog
// 的 DDL 广播/复制轨，与表级 DDL 同构：
//   - 单机（mgr==nil / 无远端节点）零触发，单机行为零回归；
//   - 先收敛历史 pending 再广播新变更，保证节点按序收敛；
//   - 离线 / 推送失败节点登记 pending，节点回 UP 时由 HandleNodeUp 触发重放追赶。
//
// 调用方须在库 DDL autocommit 提交成功后调用（显式事务内不广播，与表级 DDL 约束一致）。
func (e *Executor) broadcastDatabaseDDL(op, name string) {
	if op != cluster.DDLOpCreateDatabase && op != cluster.DDLOpDropDatabase {
		return
	}
	if name == "" || name == defaultDB {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return
	}
	e.replayPendingDDLLocked()
	req := cluster.DDLPushReq{DDLID: newDDLID(), Op: op, Name: name, Source: e.selfID}
	if op == cluster.DDLOpCreateDatabase {
		// v2.1.2 D1-R-1：create 携带建库时刻，供接收端与本地墓碑对照判新旧；
		// drop 不需要（接收端按到达时刻落墓碑）。
		req.DBCreatedAt = e.dbCreatedAtOf(name)
	}
	e.pushDDLToNodesLocked(req)
}

// dbCreatedAtOf 读取某库的建库时刻（0 = 未知 / 升级前创建的老库）。
//
// 调用方若已持有 e.mu 可直接调用（本方法只开只读事务，不再取 e.mu）。
func (e *Executor) dbCreatedAtOf(name string) int64 {
	if name == "" || name == defaultDB {
		return 0
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return 0
	}
	defer tx.Rollback()
	created, err := loadDBCreatedAt(tx.Get)
	if err != nil {
		return 0
	}
	return created[name]
}

// applyRemoteDatabaseDDL 节点侧应用远端库目录变更（v2.1.0 D1）。
//
// 幂等：create 按库名追加（已存在则空操作）、drop 按库名移除（不存在则空操作），
// 重复应用安全；只做增量收敛，不会删除本节点其它库。default 恒存在：
// 远端 create default 视为空操作，远端 drop default 直接拒绝。
func (e *Executor) applyRemoteDatabaseDDL(req cluster.DDLPushReq) error {
	if err := normalizeDBName(req.Name); err != nil {
		return fmt.Errorf("ddl broadcast: bad database name for %s: %w", req.Op, err)
	}
	if req.Name == defaultDB {
		if req.Op == cluster.DDLOpDropDatabase {
			return fmt.Errorf("ddl broadcast: cannot drop default database")
		}
		return nil
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	dbs, err := loadDatabases(tx.Get)
	if err != nil {
		return err
	}
	has := findDatabase(dbs, req.Name)
	if req.Op == cluster.DDLOpCreateDatabase {
		// v2.1.2 D1-R-1：墓碑优先于 create。落后节点（离线期错过 DROP DATABASE）
		// 把本地残留的过期库目录条目当权威推回来时，这里的墓碑裁决是最后一道闸：
		// 建库时刻不晚于本地删除时刻 -> 拒绝 apply（不复活），并回推 drop 让源节点收敛。
		tombs, terr := loadTombstones(tx.Get)
		if terr != nil {
			return terr
		}
		if tomb, blocked := tombstoneBlocks(tombs, req.Name, req.DBCreatedAt); blocked {
			_ = tx.Rollback()
			e.rejectDatabaseRevival(req.Name, req.Source, tomb.DroppedAt, req.DBCreatedAt)
			return nil
		}
		if has {
			return nil
		}
		dbs = append(dbs, req.Name)
		// 删除后重建的同名库：清掉本地旧墓碑，避免它继续判死后续 create。
		if err := clearDBTombstone(tx, req.Name); err != nil {
			return err
		}
		if req.DBCreatedAt > 0 {
			if err := touchDBCreatedAt(tx, req.Name, req.DBCreatedAt); err != nil {
				return err
			}
		}
	} else {
		// v2.1.2 D1-R-1：远端 drop 同样落墓碑（即使本地已无该库），
		// 使本节点此后也不会把该库再推回来。
		if err := writeDBTombstone(tx, req.Name, time.Now().UnixNano(), req.Source); err != nil {
			return err
		}
		if !has {
			raw, err := saveDatabases(dbs)
			if err != nil {
				return err
			}
			if err := tx.Put(dbKey, raw); err != nil {
				return err
			}
			return tx.Commit()
		}
		kept := make([]string, 0, len(dbs))
		for _, d := range dbs {
			if d != req.Name {
				kept = append(kept, d)
			}
		}
		dbs = kept
	}
	raw, err := saveDatabases(dbs)
	if err != nil {
		return err
	}
	if err := tx.Put(dbKey, raw); err != nil {
		return err
	}
	return tx.Commit()
}

// rejectDatabaseRevival 拒绝一次"已删库被推回"，并回推 drop_database 给发起节点（v2.1.2 D1-R-1）。
//
// 用同步短连接回推而不是异步 goroutine：一条被拒 create 最多引发一条 drop，
// 而 drop 的 apply 不再产生回推，因此不会成环；同步实现让"被拒节点删掉自己的
// 过期目录条目"在本次 DDL_PUSH 返回前完成，回归用例无需额外等待窗口。
// 源节点未知（老版本载荷无 Source）或源就是自己时只拒绝不回推。
func (e *Executor) rejectDatabaseRevival(name, source string, droppedAt, createdAt int64) {
	// 真机取证需要：被墓碑拒绝的每一次 stale create 都留痕（库名、来源节点、
	// 删除时刻与建库时刻），否则只能靠"最终是否收敛"间接判断裁决是否生效。
	log.Printf("sql: d1-r-1 tombstone rejects stale create db=%s source=%s dropped_at=%d created_at=%d",
		name, source, droppedAt, createdAt)
	if name == "" || name == defaultDB || source == "" || source == e.selfID {
		return
	}
	e.mu.Lock()
	mgr := e.mgr
	e.mu.Unlock()
	if mgr == nil || mgr.IsDown(source) {
		return
	}
	if err := mgr.PushDDL(source, cluster.DDLPushReq{
		DDLID:  newDDLID(),
		Op:     cluster.DDLOpDropDatabase,
		Name:   name,
		Source: e.selfID,
	}); err != nil {
		log.Printf("sql: d1-r-1 push drop-back failed db=%s source=%s: %v", name, source, err)
	}
}

// SyncDatabaseCatalogToNode 把本机库目录中目标节点缺失的库补齐到该节点（v2.1.0 D1）。
//
// 用途：节点离线期或加入时间晚于建库时，增量广播无法覆盖的历史库由本方法单向补齐
// （逐库 create 推送；不删除目标节点的其它库）。推送失败与离线节点的请求记入 pending，
// 与库级 DDL 共享同一重放队列。返回首个错误供调用方记录日志——离线期追赶属尽力而为，
// 不阻断节点上线主流程。
func (e *Executor) SyncDatabaseCatalogToNode(nodeID string) error {
	_, err := e.syncDatabaseCatalogToNode(nodeID)
	return err
}

// syncDatabaseCatalogToNode 是 SyncDatabaseCatalogToNode 的主体实现，
// 额外返回本次成功推送到目标节点的库条目数（v2.1.1 D1-R 周期对齐的观测量）。
func (e *Executor) syncDatabaseCatalogToNode(nodeID string) (int, error) {
	if nodeID == "" || nodeID == e.selfID {
		return 0, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return 0, nil
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return 0, err
	}
	dbs, err := loadDatabases(tx.Get)
	if err != nil {
		tx.Rollback()
		return 0, err
	}
	// v2.1.2 D1-R-1：补齐路径必须同时看墓碑与建库时刻，否则"落后节点把过期
	// 目录条目当权威推回"的路径仍然存在（真机 D1-R-1 复现的正是这一条）。
	tombs, err := loadTombstones(tx.Get)
	if err != nil {
		tx.Rollback()
		return 0, err
	}
	created, err := loadDBCreatedAt(tx.Get)
	if err != nil {
		tx.Rollback()
		return 0, err
	}
	tx.Rollback()
	pushed := 0
	var firstErr error
	for _, name := range dbs {
		if name == defaultDB {
			continue
		}
		if _, blocked := tombstoneBlocks(tombs, name, created[name]); blocked {
			// 本机墓碑判死：该库在本机已删除，绝不推 create；反向给对端补一条 drop，
			// 让对端也收敛到"无此库"（对端若本来就没有，apply 侧是幂等空操作）。
			req := cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpDropDatabase, Name: name, Source: e.selfID}
			if e.mgr.IsDown(nodeID) {
				e.recordPendingDDLLocked(pendingDDL{NodeID: nodeID, Req: req})
				continue
			}
			if err := e.mgr.PushDDL(nodeID, req); err != nil {
				e.recordPendingDDLLocked(pendingDDL{NodeID: nodeID, Req: req})
				if firstErr == nil {
					firstErr = err
				}
			}
			continue
		}
		req := cluster.DDLPushReq{
			DDLID:       newDDLID(),
			Op:          cluster.DDLOpCreateDatabase,
			Name:        name,
			Source:      e.selfID,
			DBCreatedAt: created[name],
		}
		if e.mgr.IsDown(nodeID) {
			e.recordPendingDDLLocked(pendingDDL{NodeID: nodeID, Req: req})
			if firstErr == nil {
				firstErr = fmt.Errorf("ddl broadcast: node %s is down", nodeID)
			}
			continue
		}
		if err := e.mgr.PushDDL(nodeID, req); err != nil {
			e.recordPendingDDLLocked(pendingDDL{NodeID: nodeID, Req: req})
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		pushed++
	}
	return pushed, firstErr
}

// ReplayPendingDDL 重放所有待同步的 DDL 广播（启动/运维/测试调用）。
// 返回重放后仍剩余待同步条数（0 = 全部收敛）。
func (e *Executor) ReplayPendingDDL() (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.replayPendingDDLLocked()
}

// replayPendingDDLLocked 按记录顺序重放 pending 列表；目标离线保留待下次。
// 调用方须已持有 e.mu。
func (e *Executor) replayPendingDDLLocked() (int, error) {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return 0, nil
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return 0, err
	}
	raw, err := tx.Get(pendingDDLKey)
	if err != nil {
		tx.Rollback()
		if err == storage.ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	tx.Rollback()
	if len(raw) == 0 {
		return 0, nil
	}
	var list []pendingDDL
	if err := json.Unmarshal(raw, &list); err != nil {
		return len(list), err
	}
	var kept []pendingDDL
	for _, p := range list {
		if p.NodeID == e.selfID || e.mgr.IsDown(p.NodeID) {
			kept = append(kept, p)
			continue
		}
		if err := e.mgr.PushDDL(p.NodeID, p.Req); err != nil {
			kept = append(kept, p)
		}
	}
	if len(kept) == len(list) {
		return len(kept), nil
	}
	if err := e.savePendingDDLLocked(kept); err != nil {
		return len(kept), err
	}
	return len(kept), nil
}

// recordPendingDDLLocked 把失败广播追加到 pending 列表（内存由调用方持有 e.mu 保护；
// 落盘独立事务）。
func (e *Executor) recordPendingDDLLocked(p pendingDDL) {
	list, err := e.loadPendingDDLLocked()
	if err != nil {
		return
	}
	list = append(list, p)
	_ = e.savePendingDDLLocked(list)
}

// loadPendingDDLLocked 读取当前 pending 列表（调用方须已持有 e.mu）。
func (e *Executor) loadPendingDDLLocked() ([]pendingDDL, error) {
	tx, err := e.tm.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	raw, err := tx.Get(pendingDDLKey)
	if err != nil {
		if err == storage.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var list []pendingDDL
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, err
	}
	return list, nil
}

// savePendingDDLLocked 覆写 pending 列表（独立事务；调用方须已持有 e.mu）。
func (e *Executor) savePendingDDLLocked(list []pendingDDL) error {
	tx, err := e.tm.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if len(list) == 0 {
		if err := tx.Delete(pendingDDLKey); err != nil {
			return err
		}
	} else {
		raw, err := json.Marshal(list)
		if err != nil {
			return err
		}
		if err := tx.Put(pendingDDLKey, raw); err != nil {
			return err
		}
	}
	return tx.Commit()
}
