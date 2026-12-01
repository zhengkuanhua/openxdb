package sql

// v2.1.2 D1-R-1 数据库删除墓碑（deletion tombstone）。
//
// 背景（KNOWN_LIMITATIONS §3.13）：v2.1.1 的周期 catalog 对齐只做 create 补齐，
// 对齐方向是"把自己目录里有的库推给对端"。落后节点（短重启回来、离线期错过了
// DROP DATABASE 广播）本地目录里仍保留已被删除的库，它一旦起 aligner，就会把
// 这些"过期目录条目"当作权威单向推给健康节点，使已删库在三端复活。
//
// 本文件的做法（DEV_PLAN_v2.1.2 D1-R-1 方案 A）：
//   - DROP DATABASE 本地提交时，在同一事务内写一条墓碑（库名 → 删除时刻/删除节点），
//     "删了库没写墓碑"与"写了墓碑没删库"都不会出现；
//   - 墓碑优先于库目录条目：apply 侧收到 create_database 时，若本地墓碑的删除时刻
//     不早于该 create 携带的建库时刻，拒绝 apply（不复活）并回推一条 drop_database
//     给发起节点，让落后节点自己收敛；
//   - 推送侧（周期对齐 / 增量补齐）同样先查墓碑：带墓碑的库一律不推 create；
//   - 墓碑不进入 SHOW DATABASES 口径，对用户不可见；
//   - 重建同名库（CREATE DATABASE 成功）会在同一事务内清掉本地墓碑，并把新的建库
//     时刻写入 m:db_created_at，使"删除后重建"能正常传播到持有旧墓碑的节点；
//   - 墓碑按 TTL（默认 24h）回收，回收在周期对齐的每个 tick 内顺带完成。
//
// 时间语义：全部使用本机 unixnano。跨节点比较是"删除时刻 vs 建库时刻"的单调对照，
// 只要求物理时钟大致同步（小时级误差远小于 24h TTL），不追求严格全序。

import (
	"encoding/json"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// DefaultDBTombstoneTTL 墓碑保留时长。
//
// 取值权衡：墓碑要覆盖最坏的"落后节点回来推 create"时间窗——节点离线、重启、
// 排障后重新上线通常以小时计。24h 足以覆盖运维窗口，同时避免墓碑无限累积
// （墓碑唯一键是库名，数量上界 = 历史被删库名数）。
const DefaultDBTombstoneTTL = 24 * time.Hour

var (
	// dbTombstoneKey 墓碑表键：库名 → dbTombstone。
	dbTombstoneKey = []byte("m:db_tombstones")
	// dbCreatedAtKey 库创建时刻表键：库名 → unixnano（用于与墓碑对照判新旧）。
	//
	// 与 m:databases 分开存放而不是升级后者结构：库目录的 []string 形态被
	// SHOW DATABASES / USE / 表归属校验多条路径直接消费，改成结构体会牵动一大片
	// 稳定逻辑；创建时刻只是墓碑裁决的辅助信息，缺失（升级前创建的老库）时
	// 视为 0，即"比任何墓碑都旧"，由墓碑优先拒绝——这正是 D1-R-1 需要的保守方向。
	dbCreatedAtKey = []byte("m:db_created_at")
)

// dbTombstone 一条库删除墓碑。
type dbTombstone struct {
	Name      string `json:"name"`
	DroppedAt int64  `json:"dropped_at"` // 删除时刻（unixnano）
	Node      string `json:"node,omitempty"`
}

// loadTombstones 读取墓碑表（无墓碑时返回空 map，不做 nil 判断负担）。
func loadTombstones(get func(key []byte) ([]byte, error)) (map[string]dbTombstone, error) {
	raw, err := get(dbTombstoneKey)
	if err != nil {
		if err == storage.ErrNotFound {
			return map[string]dbTombstone{}, nil
		}
		return nil, err
	}
	if len(raw) == 0 {
		return map[string]dbTombstone{}, nil
	}
	var m map[string]dbTombstone
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, &SQLError{Msg: "corrupted database tombstones"}
	}
	if m == nil {
		m = map[string]dbTombstone{}
	}
	return m, nil
}

// saveTombstones 序列化墓碑表（encoding/json 对 map 键排序，落盘确定性）。
func saveTombstones(m map[string]dbTombstone) ([]byte, error) {
	return json.Marshal(m)
}

// tombstoneBlocks 判断某次建库是否被本地墓碑拒绝。
//
// createdAt 为 0 表示来源节点没有该库的建库时刻（v2.1.2 之前创建的库），
// 按"比任何墓碑都旧"处理，一律拒绝——这恰好覆盖真机复现的 victim 场景。
func tombstoneBlocks(m map[string]dbTombstone, name string, createdAt int64) (dbTombstone, bool) {
	t, ok := m[name]
	if !ok {
		return dbTombstone{}, false
	}
	if createdAt > t.DroppedAt {
		return t, false // 删除之后重建的同名库，允许通过
	}
	return t, true
}

// loadDBCreatedAt 读取库创建时刻表。
func loadDBCreatedAt(get func(key []byte) ([]byte, error)) (map[string]int64, error) {
	raw, err := get(dbCreatedAtKey)
	if err != nil {
		if err == storage.ErrNotFound {
			return map[string]int64{}, nil
		}
		return nil, err
	}
	if len(raw) == 0 {
		return map[string]int64{}, nil
	}
	var m map[string]int64
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, &SQLError{Msg: "corrupted database created-at catalog"}
	}
	if m == nil {
		m = map[string]int64{}
	}
	return m, nil
}

// saveDBCreatedAt 序列化库创建时刻表。
func saveDBCreatedAt(m map[string]int64) ([]byte, error) {
	return json.Marshal(m)
}

// writeDBTombstone 在给定事务内登记一条删除墓碑（与库目录删除同事务，原子）。
func writeDBTombstone(tx txnWriter, name string, at int64, node string) error {
	if name == "" || name == defaultDB {
		return nil
	}
	tombs, err := loadTombstones(tx.Get)
	if err != nil {
		return err
	}
	tombs[name] = dbTombstone{Name: name, DroppedAt: at, Node: node}
	raw, err := saveTombstones(tombs)
	if err != nil {
		return err
	}
	return tx.Put(dbTombstoneKey, raw)
}

// clearDBTombstone 在给定事务内清除库墓碑（删除后重建同名库时调用）。
func clearDBTombstone(tx txnWriter, name string) error {
	tombs, err := loadTombstones(tx.Get)
	if err != nil {
		return err
	}
	if _, ok := tombs[name]; !ok {
		return nil
	}
	delete(tombs, name)
	raw, err := saveTombstones(tombs)
	if err != nil {
		return err
	}
	return tx.Put(dbTombstoneKey, raw)
}

// touchDBCreatedAt 在给定事务内记录/刷新库建库时刻。
func touchDBCreatedAt(tx txnWriter, name string, at int64) error {
	if name == "" || name == defaultDB {
		return nil
	}
	created, err := loadDBCreatedAt(tx.Get)
	if err != nil {
		return err
	}
	created[name] = at
	raw, err := saveDBCreatedAt(created)
	if err != nil {
		return err
	}
	return tx.Put(dbCreatedAtKey, raw)
}

// txnWriter 是墓碑读写所需的最小事务面（*txn.Txn 直接满足）。
type txnWriter interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
}

// DBTombstones 返回当前墓碑快照（诊断/测试用）。
func (e *Executor) DBTombstones() (map[string]dbTombstone, error) {
	if e.tm == nil {
		return map[string]dbTombstone{}, nil
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	return loadTombstones(tx.Get)
}

// DBTombstoneCount 返回当前墓碑条数（测试/观测用）。
func (e *Executor) DBTombstoneCount() int {
	tombs, err := e.DBTombstones()
	if err != nil {
		return 0
	}
	return len(tombs)
}

// PruneDBTombstones 回收过期墓碑（now 之前 ttl 之外的条目），返回回收条数。
//
// 回收条件只有 TTL 一项：墓碑同时用于"阻止落后节点推 create"和"自我防复活"，
// 提前回收会让 TTL 窗口内重启的落后节点重新具备复活能力，因此宁可多留不早删。
func (e *Executor) PruneDBTombstones(ttl time.Duration, now time.Time) (int, error) {
	if e.tm == nil {
		return 0, nil
	}
	if ttl <= 0 {
		ttl = DefaultDBTombstoneTTL
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	tombs, err := loadTombstones(tx.Get)
	if err != nil {
		return 0, err
	}
	if len(tombs) == 0 {
		return 0, nil
	}
	cutoff := now.Add(-ttl).UnixNano()
	removed := 0
	for name, t := range tombs {
		if t.DroppedAt <= cutoff {
			delete(tombs, name)
			removed++
		}
	}
	if removed == 0 {
		return 0, nil
	}
	raw, err := saveTombstones(tombs)
	if err != nil {
		return 0, err
	}
	if err := tx.Put(dbTombstoneKey, raw); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return removed, nil
}
