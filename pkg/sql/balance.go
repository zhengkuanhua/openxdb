package sql

// M7：Region 自动分裂 / 负载均衡 / 在线迁移（Split & Balance）。
//
// 设计要点：
//   - 自动分裂：写路径（execInsert/execUpdate/execDelete）提交后累计表写计数，
//     水位达到阈值一半时做真实行数检查，本地 region 行数超过阈值则沿数据中点
//     一分为二（边界复用 EncodeRegionKey 语义，StartKey 含 / EndKey 排他）；
//     分裂在同一事务内完成「存量数据重路由 + 路由表替换 + 元数据落盘」，路由与
//     副本同步更新；与 M3 手动 SplitTable 兼容（SPLIT REGION 语句按数据中点分裂，
//     显式边界仍走 SplitTable）。
//   - 负载均衡：手动 BALANCE 或周期自动触发，统计本节点本地 region 行数负载，
//     当本节点 region 数显著多于最闲存活节点时，把最大 region 在线迁移过去。
//     节点 down 场景由 M6 failover 负责（不在此重复处理）。
//   - 在线迁移：迁移过程源节点路由不变、读写不中断；扫描 + REGION_PUSH 装载
//     目标节点（数据与权威路由视图原子落盘）后，才切换本节点路由归属并落盘。
//     迁移完成后的读写经路由转发到目标节点。

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// ---- 自动分裂配置与写路径触发 ----

// setAutoSplit 配置自动分裂：enabled 开启、rowThreshold 为本地 region 行数阈值。
// 关闭时清空写计数水位。
func (e *Executor) setAutoSplit(enabled bool, rowThreshold int64) {
	e.splitMu.Lock()
	defer e.splitMu.Unlock()
	e.splitCfg.enabled = enabled
	e.splitCfg.rowThreshold = rowThreshold
	if !enabled {
		e.splitAcc = map[uint64]int64{}
	}
}

// maybeAutoSplit 写提交后的自动分裂入口（execInsert/execUpdate/execDelete 尾部调用）。
// 显式会话事务内不触发（分裂是独立事务，避免与用户事务交叠——调用点已在 autocommit
// 分支之外，显式事务路径同样经过此处；为保证不破坏显式事务语义，这里用水位+扫描
// 的轻量检查，分裂本身开新事务，与用户事务互不干扰）。
func (e *Executor) maybeAutoSplit(meta *TableMeta) error {
	if meta == nil {
		return nil
	}
	e.splitMu.Lock()
	if !e.splitCfg.enabled || e.splitCfg.rowThreshold <= 0 {
		e.splitMu.Unlock()
		return nil
	}
	acc := e.splitAcc[uint64(meta.ID)] + 1
	if acc < e.splitCfg.rowThreshold/2 {
		e.splitAcc[uint64(meta.ID)] = acc
		e.splitMu.Unlock()
		return nil
	}
	e.splitAcc[uint64(meta.ID)] = 0
	e.splitMu.Unlock()
	return e.checkAutoSplit(meta)
}

// checkAutoSplit 检查表各本地 region 行数，第一个超阈值即分裂（单次分裂一个，
// 下一轮写/水位再触发继续分裂，避免单语句内递归爆栈与长事务）。
func (e *Executor) checkAutoSplit(meta *TableMeta) error {
	for _, rg := range e.regionsOf(meta) {
		if !e.regionLocal(rg.RegionID) {
			continue
		}
		n, err := e.countRegionRows(meta, rg)
		if err != nil {
			return err
		}
		if n >= e.splitCfg.rowThreshold {
			// v2.0.8 Q2：splitRegion 返回是否真正分裂；自动分裂路径忽略该标记。
			_, serr := e.splitRegion(meta, rg)
			return serr
		}
	}
	return nil
}

// countRegionRows 统计 region 内行键数量（innerKey 前缀 's'；索引键 'i' 不计入）。
func (e *Executor) countRegionRows(meta *TableMeta, rg sharding.RegionInfo) (int64, error) {
	tx, err := e.tm.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		// 开放上界：下一 region 前缀覆盖全部 r{rid} 物理键
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	pairs, err := e.scanMerged(tx, []storage.KeyRange{{Start: start, End: end}})
	if err != nil {
		return 0, err
	}
	var n int64
	for _, kv := range pairs {
		inner := innerOf(kv.Key)
		if len(inner) > 0 && inner[0] == 's' {
			n++
		}
	}
	return n, nil
}

// ---- 分裂 ----

// splitRegion 将单个本地 region 沿数据中点一分为二：
// 边界 = 行键排序中点（EncodeRegionKey 边界语义：r1.EndKey=boundary 排他，
// r2.StartKey=boundary 包含），数据、索引键在同一事务内重路由到两个子 region，
// 路由表替换与 m:regions 落盘同事务原子完成；副本（Node/Local）继承原 region。
//
// v2.0.8 Q2：返回 (split, err)。split=false 表示 region 内有效行不足两行、
// 无法求中点因而未产生任何新 region（元数据与路由均未改动，属"未分裂"而非
// "分裂成功"）；调用方据此构造 AffectedRows，避免把空 region 的 SPLIT 误报成功。
func (e *Executor) splitRegion(meta *TableMeta, rg sharding.RegionInfo) (bool, error) {
	if !e.regionLocal(rg.RegionID) {
		return false, &SQLError{Msg: fmt.Sprintf("region %d not local", rg.RegionID)}
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	pairs, err := e.scanMerged(tx, []storage.KeyRange{{Start: start, End: end}})
	if err != nil {
		return false, err
	}
	var innerKeys [][]byte
	for _, kv := range pairs {
		inner := innerOf(kv.Key)
		if len(inner) > 0 && inner[0] == 's' {
			innerKeys = append(innerKeys, inner)
		}
	}
	if len(innerKeys) < 2 {
		// 不足两行不分裂（保持单 region）：v2.0.8 Q2 语义化为"未分裂"。
		return false, nil
	}
	sort.Slice(innerKeys, func(i, j int) bool { return bytes.Compare(innerKeys[i], innerKeys[j]) < 0 })
	boundary := innerKeys[len(innerKeys)/2]
	// 构造表级新 region 列表（显式 ID 从 seq 水位继续分配）
	seq, all := e.router.Dump()
	// 水位可能被历史隐式 ID 污染（≥1<<63）：分配前先收敛回显式 ID 区间，否则下面
	// 造出的"显式" region ID 恰好等于某张表 tableID|1<<63 的隐式 ID，两张表共用
	// 同一物理键前缀 'r'+regionID，重路由后读路径按区间扫描立即串台；同时该 ID 会
	// 被 IsImplicitRegionID 误判为隐式，水位不再推进，每次分裂复用同一批撞号 ID。
	seq = sharding.SanitizeRegionSeq(seq, all)
	if seq+2 >= sharding.ExplicitRegionIDLimit {
		return false, &SQLError{Msg: "explicit region id space exhausted"}
	}
	var newRs []sharding.RegionInfo
	replaced := false
	for _, r := range all {
		if r.TableID != storage.ID(meta.ID) {
			continue
		}
		if r.RegionID == rg.RegionID {
			seq++
			r1 := sharding.RegionInfo{
				RegionID: storage.ID(seq), TableID: storage.ID(meta.ID),
				StartKey: rg.StartKey, EndKey: boundary,
				State: sharding.StateActive, Local: rg.Local, Explicit: true, Node: rg.Node,
			}
			seq++
			r2 := sharding.RegionInfo{
				RegionID: storage.ID(seq), TableID: storage.ID(meta.ID),
				StartKey: boundary, EndKey: rg.EndKey,
				State: sharding.StateActive, Local: rg.Local, Explicit: true, Node: rg.Node,
			}
			newRs = append(newRs, r1, r2)
			replaced = true
		} else {
			newRs = append(newRs, r)
		}
	}
	if !replaced {
		// 隐式单 region（表未显式分片）：整表替换为两个显式 region
		seq++
		r1 := sharding.RegionInfo{
			RegionID: storage.ID(seq), TableID: storage.ID(meta.ID),
			StartKey: nil, EndKey: boundary,
			State: sharding.StateActive, Local: true, Explicit: true,
		}
		seq++
		r2 := sharding.RegionInfo{
			RegionID: storage.ID(seq), TableID: storage.ID(meta.ID),
			StartKey: boundary, EndKey: nil,
			State: sharding.StateActive, Local: true, Explicit: true,
		}
		newRs = append(newRs, r1, r2)
	}
	// 存量数据重路由 + 更新路由表 + 落盘（与 SplitTable 同事务语义）
	if err := e.remapTable(tx, meta, newRs); err != nil {
		return false, err
	}
	e.router.ReplaceRegions(storage.ID(meta.ID), newRs, seq)
	raw, err := saveRegionMeta(e)
	if err != nil {
		return false, err
	}
	if err := tx.Put(metaRegionsKey, raw); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	// 路由变更全网广播：SPLIT 产生的新 region 划分向所有已注册节点增量同步，
	// 并删除旧 region 路由，避免各节点视图不一致导致路由错乱；
	// 仅广播本次新增的两个 region 条目，避免全量视图扩散残留漂移。
	newID1 := storage.ID(seq - 1)
	newID2 := storage.ID(seq)
	var changed []sharding.RegionInfo
	for _, r := range newRs {
		if r.RegionID == newID1 || r.RegionID == newID2 {
			changed = append(changed, r)
		}
	}
	if err := e.broadcastRegionView(changed, []storage.ID{rg.RegionID}); err != nil {
		return false, err
	}
	return true, nil
}

// execSplitRegion SPLIT REGION <regionID>：手动分裂入口（沿数据中点）。
func (e *Executor) execSplitRegion(sess *Session, s *SplitRegionStmt) (*Result, error) {
	rid := storage.ID(s.RegionID)
	rg, ok := e.router.FindRegion(rid)
	if !ok {
		rg, ok = e.implicitRegion(rid)
		if !ok {
			return nil, &SQLError{Msg: fmt.Sprintf("region not found: %d", s.RegionID)}
		}
	}
	if !e.regionLocal(rg.RegionID) {
		return nil, &SQLError{Msg: "region not local"}
	}
	meta := e.tableMetaByID(rg.TableID)
	if meta == nil {
		return nil, &SQLError{Msg: "table not found"}
	}
	split, err := e.splitRegion(meta, rg)
	if err != nil {
		return nil, err
	}
	// v2.0.8 Q2：空 region / 有效行不足两行时分裂不成立，返回 AffectedRows=0
	//（"未分裂"），不再无条件返回 1 掩盖静默失败。
	if !split {
		return &Result{AffectedRows: 0}, nil
	}
	return &Result{AffectedRows: 1}, nil
}

// execDropRegion DROP REGION <regionID> [FORCE]：回收孤儿 region 的路由与归属记录。
//
// v2.0.8 Q3：孤儿 region（如 9223372036854775825 这类隐式 ID 表已无存活副本）此前
// 既无法通过 SPLIT/BALANCE/ASSIGN 收敛，也没有任何语句能清掉它的路由或归属，
// failover 冷却窗口到期后反复重试、日志持续刷屏。本语句提供显式回收入口。
//
// 安全边界（只摘元数据，绝不删数据）：
//  1. 只删除路由条目 / 隐式归属映射，并广播到全网，物理键空间原样保留；
//  2. 未经 FORCE 时，若本节点该 region 键空间仍有行数据则拒绝执行，防止把在用
//     region 的路由摘掉导致数据"看不见"；
//  3. 仅 root 可执行（authz 与本语句同一登记表），幂等：region 不存在时报错而非静默。
func (e *Executor) execDropRegion(sess *Session, s *DropRegionStmt) (*Result, error) {
	rid := storage.ID(s.RegionID)
	rg, ok := e.router.FindRegion(rid)
	implicit := false
	if !ok {
		irg, iok := e.implicitRegion(rid)
		if !iok {
			return nil, &SQLError{Msg: fmt.Sprintf("region not found: %d", s.RegionID)}
		}
		rg, implicit = irg, true
	}
	// 在用数据保护：本节点仍有行时不轻易摘路由（隐式 region 同理）。
	rows, err := e.countRegionRows(e.tableMetaByID(rg.TableID), rg)
	if err != nil {
		return nil, err
	}
	// 默认 dry-run（高危命令的第一道闸）：只回显将影响的对象与动作，不改任何状态。
	// 运维确认无误后再以 DROP REGION <id> EXECUTE [FORCE] 二次提交。
	if !s.Execute {
		action := "would drop routing (data kept)"
		if rows > 0 && !s.Force {
			action = "refused: region still holds local rows, add FORCE to drop routing anyway"
		}
		log.Printf("sql: DROP REGION dry-run region=%d (table=%d implicit=%v rows=%d force=%v) action=%s",
			s.RegionID, rg.TableID, implicit, rows, s.Force, action)
		return &Result{
			Columns: []string{"dry_run", "region_id", "table_id", "implicit", "live_rows", "force", "action"},
			Rows: [][]Value{{
				StrVal("1"),
				StrVal(strconv.FormatUint(s.RegionID, 10)),
				StrVal(strconv.FormatInt(int64(rg.TableID), 10)),
				StrVal(boolValStr(implicit)),
				StrVal(strconv.FormatInt(rows, 10)),
				StrVal(boolValStr(s.Force)),
				StrVal(action),
			}},
		}, nil
	}
	if rows > 0 && !s.Force {
		return nil, &SQLError{Msg: fmt.Sprintf(
			"region %d still holds %d rows locally; use DROP REGION %d FORCE EXECUTE to drop routing only (data is kept)",
			s.RegionID, rows, s.RegionID)}
	}
	// 清除该 region 的 no-live-copy 限频状态，避免回收后残留抑制计数。
	e.clearNoLiveCopyLog(rid)
	e.clearB1Pending(rid)
	if implicit {
		e.router.ForgetImplicitRegion(rg.TableID)
	} else {
		if err := e.router.DeleteRegion(rid); err != nil {
			return nil, err
		}
	}
	if err := e.persistRegions(); err != nil {
		return nil, err
	}
	// 全网广播删除：各节点同步摘掉该 region 视图，避免残留视图继续参与路由决策。
	if err := e.broadcastRegionView(nil, []storage.ID{rid}); err != nil {
		return nil, err
	}
	log.Printf("sql: dropped region %d routing (table=%d implicit=%v rows=%d force=%v, data kept)",
		s.RegionID, rg.TableID, implicit, rows, s.Force)
	return &Result{AffectedRows: 1}, nil
}

// splitRegionByID Engine 手动触发入口（函数式，兼容旧手动 SPLIT）。
func (e *Executor) splitRegionByID(regionID uint64) error {
	rid := storage.ID(regionID)
	rg, ok := e.router.FindRegion(rid)
	if !ok {
		rg, ok = e.implicitRegion(rid)
		if !ok {
			return &SQLError{Msg: fmt.Sprintf("region not found: %d", regionID)}
		}
	}
	if !e.regionLocal(rg.RegionID) {
		return &SQLError{Msg: "region not local"}
	}
	meta := e.tableMetaByID(rg.TableID)
	if meta == nil {
		return &SQLError{Msg: "table not found"}
	}
	_, err := e.splitRegion(meta, rg)
	return err
}

// tableMetaByID 按表 ID 查表元数据。
func (e *Executor) tableMetaByID(tid storage.ID) *TableMeta {
	tx, err := e.tm.Begin()
	if err != nil {
		return nil
	}
	defer tx.Rollback()
	tabs, err := loadTables(tx.Get)
	if err != nil {
		return nil
	}
	for _, tb := range tabs {
		if storage.ID(tb.ID) == tid {
			return tb
		}
	}
	return nil
}

// ---- 负载均衡 ----

// regionLoad 单个 region 的负载信息。
type regionLoad struct {
	rg   sharding.RegionInfo
	rows int64
}

// balanceMaxMigrationsPerRun 单条 BALANCE 在一次执行内允许的最大迁移条数（v2.0.9 Q4）。
//
// 取值推导（最坏情况迁移数的闭式解，v2.0.9 二轮修正）：
//   - 设本节点独占 N 个 region、集群有 M 个存活节点。收敛判据是各节点持有数极差
//     <= balanceConvergedSpread(=1)，由于只有本节点持有可迁条目，本节点最终必须降到
//     与其它节点相差不超过 1，即不高于 ⌈N/M⌉；
//   - 每迁出 1 条，本节点减 1、某个远端加 1，本节点与全局最小值之差最多只减 1，
//     故必须迁出的条数存在硬下界：k(N, M) = N - ⌈N/M⌉；
//   - 目标选择为「持有数最少的存活节点、并列取候选顺序（节点 ID 升序）靠前者」时，
//     远端被依次交替填高，实际迁移数等于该下界；若完全交替填谷，最多再多 1 条。
//     三节点复现场景：N=14、M=3 -> k = 14 - ⌈14/3⌉ = 14 - 5 = 9（交替填谷 10），
//     即 14/0/0 的偏斜一条 BALANCE 就要迁 9~10 条才摊平；
//   - 上限的可覆盖范围（M=3）：k(N,3) = N - ⌈N/3⌉ <= 上限，取 32 等价于 N <= 48，
//     即单节点持有至多 48 个 region 的偏斜能在一条 BALANCE 内彻底收敛。旧值 8 只
//     覆盖 N <= 12，连 14/0/0 这个真实复现场景都迁不完（必须靠第二条 BALANCE 收尾），
//     与"一条 BALANCE 应当把偏斜摊平"的语义不符，这是本次上调的直接原因；
//   - 上限的下界约束：单次迁移 = 全量 region 扫描 + REGION_PUSH（数据与路由同批次
//     落盘）+ 路由切换落盘 + 增量广播，是跨节点往返的毫秒~百毫秒级操作。32 条把单条
//     BALANCE 的最坏耗时限制在数十次跨节点往返（秒级），仍在客户端超时之内，也不会
//     长时间独占 balanceMu 阻塞自动均衡 tick 与并发 BALANCE；
//   - 超出上限不丢偏斜：每轮都把本节点降到 ⌈N'/M⌉ 附近，偏斜单调递减（不会来回搬），
//     剩余部分由下一条 BALANCE 或自动均衡下一 tick 继续收敛。
const balanceMaxMigrationsPerRun = 32

// balanceConvergedSpread 收敛阈值：各节点 region 数极差不超过该值即视为已摊平。
// 取 1 沿用 BALANCE 既有语义（「本节点 region 数 > 最闲节点 + 1 才迁移」），即容忍
// 节点间 1 个 region 的粒度差；更细的按行数加权与迁移历史单调性属于后续版本范畴。
const balanceConvergedSpread = 1

// errBalanceTargetsUnreachable 本轮所有远端候选均不可达、本地偏斜无处可迁。
//
// 语义定位（v2.0.9 R2 F1-b）：这是"本轮无工可做"的信号，不是"整轮中止"。
// 自动均衡循环按它累计失败轮数并指数退避；各 region 的迁移尝试在前面的循环里
// 已按候选粒度逐个跳过（存活候选照常摊平），不会因某个目标不可达而连带停摆。
var errBalanceTargetsUnreachable = errors.New("sql: balance: all candidate targets unreachable")

// execBalance BALANCE：手动触发一次负载均衡。
func (e *Executor) execBalance(sess *Session, s *BalanceStmt) (*Result, error) {
	// 集群启用判据：管理器存在且注册了至少一个远端节点。
	// 单机模式（db.Open 默认创建 Manager 但无远端节点）视作未启用，拒绝执行。
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return nil, &SQLError{Msg: "cluster not enabled"}
	}
	// v2.0.9 B2（P2b）：人工 BALANCE 属显式运维指令，不受迁移冷却限制，
	// 保证"人工可强制收敛"的既有语义不回归。
	n, err := e.balanceRun(true)
	if err != nil {
		// 中途失败：Result 仍携带已完成的迁移条数（AffectedRows），同时返回错误让
		// 客户端明确本轮未收敛；收敛打点已在 balanceOnce 内汇总（reason=migrate-error）。
		return &Result{AffectedRows: n}, err
	}
	return &Result{AffectedRows: n}, nil
}

// v2.0.9 B2（P2a）自动均衡装配默认值与循环控制参数。
const (
	// DefaultAutoBalanceInterval 集群模式自动均衡的默认周期（3s）。
	// v2.0.9 B2 结论：默认开启，运维可用 SET auto_balance=off 一键回到
	// v2.0.8 的"仅手动 BALANCE"行为。
	DefaultAutoBalanceInterval = 3 * time.Second
	// balanceLoopMaxBackoff 单轮失败指数退避的上限（避免目标长期不可达时刷屏）。
	balanceLoopMaxBackoff = 60 * time.Second
	// balanceEventDebounce 事件触发到实际执行均衡的延迟：等 HandleNodeUp /
	// FailoverDownNode 尾部的路由广播落定后再判负载，避免刚搬完就判偏斜。
	balanceEventDebounce = 300 * time.Millisecond
	// balanceEventThrottle 事件触发节流窗口：窗口内的多次事件（如批量回迁、
	// 多节点同时回 UP）合并成一轮均衡。
	balanceEventThrottle = 3 * time.Second
)

// setAutoBalance 配置自动均衡：enabled 开启后按 interval 周期执行 balanceOnce。
// 重复开启幂等；关闭时停止循环等待退出。
//
// v2.0.9 B2：关闭时同时把期望状态记为 off（原子位），事件触发路径据此短路，
// 关闭后行为与本版本之前（仅手动 BALANCE）完全一致；等待循环退出前先释放
// balanceMu，避免与正在执行的 balanceOnce（持同一把锁）的循环互等。
func (e *Executor) setAutoBalance(enabled bool, interval time.Duration) {
	if enabled && interval <= 0 {
		interval = DefaultAutoBalanceInterval
	}
	e.balanceMu.Lock()
	atomic.StoreInt32(&e.balanceEnabled, boolToInt32(enabled))
	// 周期始终记录（含关闭状态下的 SET auto_balance_interval），
	// 保证"先调周期、后开开关"也能按新周期生效。
	if interval > 0 {
		e.balanceInterval = interval
	}
	if enabled && e.balanceStop == nil {
		stop := make(chan struct{})
		done := make(chan struct{})
		e.balanceStop = stop
		e.balanceDone = done
		e.balanceFailures = 0
		e.balanceMu.Unlock()
		go e.balanceLoop(interval, stop, done)
		// v2.6.0 A-6：归属视图自愈独立成循环，与自动均衡共享开关但**不共享 balanceMu**。
		// 均衡轮的锁只保护本地迁移元数据，跨节点 RPC（视图拉取/广播/请求重分配）一律
		// 挪到锁外，避免对端不响应时把 SQL 路径一起堵死。
		go e.routeViewHealLoop(stop)
		return
	}
	stop, done := e.balanceStop, e.balanceDone
	if !enabled {
		e.balanceStop = nil
		e.balanceDone = nil
	}
	e.balanceMu.Unlock()
	if !enabled && stop != nil {
		close(stop)
		<-done
	}
}

// boolToInt32 布尔转原子标志位取值。
func boolToInt32(b bool) int32 {
	if b {
		return 1
	}
	return 0
}

// configureAutoBalance 应用一次显式自动均衡配置（SET auto_balance /
// SET auto_balance_interval / Engine.SetAutoBalance 共用）。
//
// explicit 为 true 时标记"已被显式配置"，此后生产默认装配（enableDefaultAutoBalance）
// 不再覆盖该节点上的设置——包括显式 off（真机上想彻底关掉自动均衡的运维诉求）。
func (e *Executor) configureAutoBalance(enabled bool, interval time.Duration, explicit bool) {
	if interval <= 0 {
		interval = DefaultAutoBalanceInterval
	}
	if explicit {
		e.balanceMu.Lock()
		e.balanceCfgExplicit = true
		e.balanceMu.Unlock()
	}
	e.setAutoBalance(enabled, interval)
}

// enableDefaultAutoBalance 生产装配默认开启（v2.0.9 B2 P2a，db.StartCluster 调用）。
//
// 仅对"未被显式配置过、且循环尚未运行"的节点生效：persisted.json / SET 显式写过
// auto_balance 的节点尊重其配置，不会被默认值覆盖。单机模式不装配（无 mgr 时空转）。
func (e *Executor) enableDefaultAutoBalance(interval time.Duration) {
	if interval <= 0 {
		interval = DefaultAutoBalanceInterval
	}
	e.balanceMu.Lock()
	skip := e.balanceCfgExplicit || e.balanceStop != nil
	e.balanceMu.Unlock()
	if skip {
		return
	}
	e.setAutoBalance(true, interval)
	log.Printf("sql: auto balance assembled by default (interval=%s), disable with SET auto_balance=off",
		interval)
}

// autoBalanceEnabled 返回自动均衡是否处于开启状态（含生产默认装配结果）。
// 原子读，不阻塞事件触发路径（无需与长耗时均衡轮次排队）。
func (e *Executor) autoBalanceEnabled() bool {
	return atomic.LoadInt32(&e.balanceEnabled) == 1
}

// autoBalanceInterval 返回自动均衡当前生效的周期（未开启时返回默认周期）。
func (e *Executor) autoBalanceInterval() time.Duration {
	e.balanceMu.Lock()
	defer e.balanceMu.Unlock()
	if e.balanceInterval <= 0 {
		return DefaultAutoBalanceInterval
	}
	return e.balanceInterval
}

// AutoBalanceStatus 返回自动均衡当前状态（是否开启 + 生效周期），供 db 层装配校验、
// 运维自检与回归用例断言使用（v2.0.9 B2）。开启状态为原子读，周期取锁读，均不阻塞
// 长耗时的均衡轮次。
func (e *Executor) AutoBalanceStatus() (bool, time.Duration) {
	return e.autoBalanceEnabled(), e.autoBalanceInterval()
}

// stopAutoBalance 停止自动均衡循环（db.Close 装配）。
func (e *Executor) stopAutoBalance() {
	e.setAutoBalance(false, 0)
}

// balanceLoop 自动均衡周期循环。
//
// v2.0.9 B2：单轮失败不再静默 continue——打 WARN（含连续失败轮数、已迁移条数、
// 下一次重试间隔与错误链），并按指数退避（上限 balanceLoopMaxBackoff）重试，
// 成功后回到基准周期并打一条恢复日志；失败不影响循环存活。
func (e *Executor) balanceLoop(interval time.Duration, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	if interval <= 0 {
		interval = DefaultAutoBalanceInterval
	}
	wait := interval
	failures := 0
	for {
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-stop:
			t.Stop()
			return
		}
		if e.mgr == nil {
			wait = interval
			continue
		}
		migrated, err := e.balanceOnce()
		if err != nil {
			failures++
			wait = balanceLoopBackoff(interval, failures)
			e.noteBalanceFailures(failures)
			log.Printf("sql: WARN balance loop round failed (failures=%d migrated=%d retry_in=%s): %v",
				failures, migrated, wait, err)
			continue
		}
		if failures > 0 {
			log.Printf("sql: balance loop recovered after %d failed round(s), interval=%s",
				failures, interval)
			failures = 0
			e.noteBalanceFailures(0)
		}
		wait = interval
	}
}

// balanceLoopBackoff 计算第 failures 次连续失败后的重试间隔：基准周期起按 2 倍
// 递增，封顶 balanceLoopMaxBackoff。failures<=1 时返回基准周期。
func balanceLoopBackoff(base time.Duration, failures int) time.Duration {
	if base <= 0 {
		base = DefaultAutoBalanceInterval
	}
	if failures <= 1 {
		return base
	}
	d := base
	for i := 1; i < failures; i++ {
		d *= 2
		if d >= balanceLoopMaxBackoff {
			return balanceLoopMaxBackoff
		}
	}
	return d
}

// noteBalanceFailures 记录连续失败轮数（0 表示恢复；测试观测用）。
func (e *Executor) noteBalanceFailures(n int) {
	e.balanceMu.Lock()
	e.balanceFailures = n
	e.balanceMu.Unlock()
}

// balanceFailuresCount 返回当前连续失败轮数（测试观测用）。
func (e *Executor) balanceFailuresCount() int {
	e.balanceMu.Lock()
	defer e.balanceMu.Unlock()
	return e.balanceFailures
}

// autoBalanceTrigs 返回事件触发均衡的累计次数（测试观测用）。
func (e *Executor) autoBalanceTrigs() int64 {
	return atomic.LoadInt64(&e.balanceTrigs)
}

// triggerAutoBalance 事件驱动触发一次均衡（v2.0.9 B2 P2a）。
//
// 背景：FailoverDownNode 的重指派与 HandleNodeUp 的回迁都会把 region 整批搬到
// 一侧，而 balanceOnce 是"推式"的（只从本节点视角迁出超额），因此在补齐触发点
// 之前布局只能靠人工 BALANCE 自愈。
//
// 语义：
//  1. 未装配集群（mgr==nil）或自动均衡未开启时直接返回——显式关闭后与本版本之前
//     的行为完全一致（不触发任何迁移）；
//  2. 异步执行，不阻塞 HandleNodeUp / FailoverDownNode 调用方（两者持 failoverMu，
//     且已在各自的收尾路径上）；
//  3. 去抖 balanceEventDebounce（等路由落定）+ 节流 balanceEventThrottle（窗口内
//     多次事件合并为一轮），避免回迁刚结束就开搬形成来回搬。
func (e *Executor) triggerAutoBalance(reason string) {
	if e.mgr == nil || !e.autoBalanceEnabled() {
		return
	}
	now := time.Now()
	e.balanceTrigMu.Lock()
	if !e.balanceTrigAt.IsZero() && now.Sub(e.balanceTrigAt) < balanceEventThrottle {
		e.balanceTrigMu.Unlock()
		return
	}
	e.balanceTrigAt = now
	e.balanceTrigMu.Unlock()

	atomic.AddInt64(&e.balanceTrigs, 1)

	go func() {
		time.Sleep(balanceEventDebounce)
		if e.mgr == nil || !e.autoBalanceEnabled() {
			return
		}
		migrated, err := e.balanceOnce()
		if err != nil {
			log.Printf("sql: WARN balance triggered by %s failed (migrated=%d): %v",
				reason, migrated, err)
			return
		}
		log.Printf("sql: balance triggered by %s done: migrated=%d", reason, migrated)
	}()
}

// balanceOnce 执行一轮均衡：把本节点多出的 region 逐个迁往最闲存活节点，直到
// 各节点 region 数极差 <= balanceConvergedSpread 或本轮迁移数达到
// balanceMaxMigrationsPerRun 上限。返回本轮实际完成的迁移条数（0 表示无需迁移）。
//
// v2.0.9 Q4 修复点：
//  1. 一轮内持续迁移：v2.0.8 及之前每次调用只迁 1 个 region 就返回，客户端必须反复
//     执行 BALANCE 才可能摊平，自动均衡也只在每个 tick 迁 1 个，极差下降极慢；
//  2. 判据与目标选择统一改用 balanceRegionCounts 的真实持有数口径（含隐式整表
//     region）：旧实现本节点用 localRegionLoad 条数（含隐式 region）、远端用
//     regionCountOnNode（只数显式路由），两侧口径不一致，判据恒偏向「本节点更多」，
//     出现「每轮都在迁移但极差不见收敛／迁移条数与实际变化不一致」；
//  3. 迁移中途失败的处理分两类（v2.0.9 R2 F1-b ③）：目标节点不可达时跳过该
//     候选、继续用其余存活候选均衡本轮剩余 region（不整轮中止，避免一个失联
//     节点把后续 region 的均衡全部挡住）；其余真实失败（数据/路由/持久化）
//     仍立即中止并返回已完成的迁移条数（不吞错）；
//  4. 若本轮所有远端候选都不可达（无任何可达目标），返回 errBalanceTargetsUnreachable：
//     这是「本轮无工可做」的信号，供自动循环累计失败并退避，区别于上面的"整轮中止"。
//
// v2.0.9 B2（P2b）：自动路径（tick / 事件触发）额外受迁移冷却约束，见 balanceRun。
func (e *Executor) balanceOnce() (int, error) {
	return e.balanceRun(false)
}

// balanceRun 执行一轮均衡。
//
// manual=true 表示人工 BALANCE（显式运维指令）：不做迁移冷却过滤，人工可强制收敛；
// manual=false 为自动路径（tick / 节点回 UP / 宕机重指派触发）：同一 region 在
// balanceMigrationCooldownWindow 内最多被迁移 balanceMigrationCooldownLimit 次，
// 超出后本轮不再选它，用于抑制"回迁→均衡→再回迁"的来回搬抖动。
func (e *Executor) balanceRun(manual bool) (int, error) {
	e.balanceMu.Lock()
	defer e.balanceMu.Unlock()
	// 已执行均衡轮数（测试观测用）：自动循环与手动 BALANCE 都计入，
	// 用于断言"自动均衡是否真的在跑 / 关闭后是否完全停跑"。
	atomic.AddInt64(&e.balanceOnceN, 1)
	if e.mgr == nil {
		return 0, nil
	}
	// v2.6.0 R6（接管标记对账）：原主已回 UP、但重启节点启动即见 UP 从而收不到
	// DOWN→UP 转换事件时，SourceOwner 接管标记会永久残留并让本地读被
	// PARTIAL_READ 一直拦截（20261213 真机 E 组）。这里按均衡轮（3s）异步对账，
	// 冷却窗口内同一原主只补触发一次 HandleNodeUp（内部即回迁 + 权威视图覆盖）。
	// 异步执行：HandleNodeUp 含路由推送与带睡眠的重试，不能压在本轮均衡里。
	go e.reconcileTakeoverOwners()
	// v2.6.0 R7-1（孤儿 region 归属自愈）：failover/迁移把 owner 置空后，该 region
	// 会从权威视图消失、数据却仍在持有者本地；p1Epoch 里的高 ownership epoch 快照
	// 使 regionOwnerFence 判定"本地视图陈旧"并永久拒写（20261213 真机 t1 不可写：
	// reassigned to unknown ... local route view epoch ... is stale），而权威广播又把
	// owner 补记成本机 → 对端转发过来的写也被本机拒掉。这里按均衡轮把"本机物理持有
	// 的孤儿"补记落盘（owner=本机、纪元推进到当前集群纪元），并异步重推权威视图，
	// 使本地 router 与广播视图同源、fence 判定可收敛。
	if n := e.healOrphanRegionOwners("balance-round"); n > 0 {
		go func() {
			if _, err := e.broadcastAuthoritativeRouteView("orphan-adopt"); err != nil {
				log.Printf("sql: orphan region adopt: authoritative broadcast failed: %v", err)
			}
		}()
	}
	// v2.6.0 A-5（20261217 baseline 遗留：202 与 201/203 的 owner 视图分歧 60s 不收敛）：
	// 视图自愈此前只挂在"收敛态"与"未收敛但本机无超额"两个分支上，位于
	// localRegionLoad/len(local) 之后。若本机因数据面异常（现场 202 有大量
	// "region ... has no live copy"）导致 localRegionLoad 报错、或本地 region 计数为 0，
	// 均衡轮会在打点前就 return，自愈永不执行 → 对端视图与本地 owner 长期不一致，
	// 且日志上完全看不出（202 现场 0 条 route view heal 记录）。
	// v2.6.0 A-6 追加：自愈必须与 balanceMu 解耦——它内部是跨节点 RPC，放在这里会让
	// 一次慢拉取长期独占 balanceMu（20261217 真机 SQL 全线卡死）。现改为由
	// balanceLoop 的独立自愈 tick 驱动（不持 balanceMu），见 startRouteViewHealLoop。
	var candidates []string
	for _, n := range e.mgr.ListNodes() {
		if n.ID == e.selfID {
			continue
		}
		if e.mgr.IsDown(n.ID) {
			continue
		}
		candidates = append(candidates, n.ID)
	}
	if len(candidates) == 0 {
		return 0, nil
	}
	local, err := e.localRegionLoad()
	if err != nil {
		return 0, err
	}
	if len(local) == 0 {
		return 0, nil
	}
	// 迁移顺序固定为行数降序：先削最重的 region；删除已迁条目后剩余顺序不变。
	sort.Slice(local, func(i, j int) bool { return local[i].rows > local[j].rows })
	// v2.0.9 B2（P2b）：迁移冷却过滤。同一 region 在冷却窗口内已迁移达到上限时
	// 本轮跳过（自动路径生效），否则「回迁 → 均衡搬走 → 再回迁」会形成无限来回搬。
	skipped := 0
	if !manual {
		now := time.Now()
		ready := local[:0]
		for _, it := range local {
			if e.regionMigrationAllowedLocked(it.rg.RegionID, now) {
				ready = append(ready, it)
				continue
			}
			skipped++
		}
		local = ready
		if skipped > 0 {
			log.Printf("sql: balance skip %d region(s) in migration cooldown (window=%s limit=%d)",
				skipped, balanceMigrationCooldownWindow, balanceMigrationCooldownLimit)
		}
	}
	// v2.6.0 B1（F-B1a，最小止血）：本机对该 region 登记了孤儿副本时，禁止把它的
	// owner 迁给缺行节点。
	//
	// 背景（20261219 六轮 R7-5 baseline 现场）：客户端拿到写成功，随后三机
	// `select count(*),max(id) from p3ctl.t1` 恒为 `1125 1030003`，成功写 ID 三机
	// 全 0 行；node-a 上持续存在
	//   orphan_replica region=9223372036854776449 rows=5→17 reason=region-push:local-extra
	// 即"这批行只在本机、推送未覆盖"。孤儿登记一旦存在，把 owner 迁到缺行节点
	// 就等于让这批行永久不可见（写成功但读不到 = RPO≠0）。
	//
	// 这里只做单向保守止血：有孤儿登记就不主动搬 owner（人工 BALANCE 同样生效，
	// 与迁移冷却只在自动路径过滤不同）；真正的并回由后续 F-B1b 收敛消费者负责。
	// 账本未装配（Manager 无 Server 注入）时 LocalOrphanRowCounts 返回 nil，不拦截。
	orphanBlocked := 0
	if held := e.mgr.LocalOrphanRowCounts(); len(held) > 0 {
		// v2.6.0 B1（收敛，最小）：本机已是该 region 的 owner 时，本机行即权威，
		// 早期 region-push 记下的 local-extra 属于过期账，必须清掉——否则 F-B1a
		// 会永久拦住该 region 的归属迁移（现场 20261219 16:58：node-a 持有
		// region 9223372036854776449 的 17 行孤儿登记，而路由已指向 node-a 自己，
		// balance 每轮 SKIP 一次、永不收敛）。清除后该 region 恢复正常迁移资格。
		held = e.clearStaleOrphanOwnedSelf(held)
		if len(held) > 0 {
			local, orphanBlocked = filterOrphanHeldRegions(local, held)
		}
	}
	// v2.0.9 R2 F2-b：计数只计活节点（与上面 candidates 的存活口径一致），
	// DOWN 节点名下的 region 单列为 pending（待回迁），不参与极差与收敛判定。
	counts, pendingFailover := e.balanceCountsLive()
	obs := e.balanceObs(counts, pendingFailover)
	migrated := 0
	// v2.0.9 R2 F1-b（③）：本轮已判定「不可达」的候选节点集合。
	//
	// 旧实现只要迁移任一 region 失败就带错误整轮返回，于是某个节点宕机/失联后，
	// 第一簇 region 撞上它就把整轮均衡终结——后续 region 在本轮全部得不到迁移，
	// 偏斜只能靠下一 tick 再撞一次，表现为「spread 降一次就停摆」（P5 R2 现场
	// 17→9 后长时间不动）。改为按候选粒度跳过：不可达节点移出本轮候选池，
	// 其余 region 继续用存活候选均衡，直到收敛或达上限。
	unreachable := make(map[string]bool, len(candidates))
	// 已落定迁移在提交后失败（如增量广播打到旁路失联节点）的计数与末条错误，
	// 本轮回工时统一打点：这类失败不影响真实进度，也不得算成目标不可达。
	landedErrs := 0
	var lastLandedErr error
	defer func() {
		if landedErrs > 0 {
			log.Printf("sql: balance %d region(s) landed with post-commit sync error (round continues): %v",
				landedErrs, lastLandedErr)
		}
	}()
	for migrated < balanceMaxMigrationsPerRun {
		live := candidates
		if len(unreachable) > 0 {
			live = make([]string, 0, len(candidates))
			for _, c := range candidates {
				if !unreachable[c] {
					live = append(live, c)
				}
			}
		}
		if len(live) == 0 {
			// 全部远端候选本轮均不可达：没有可迁目标，本地偏斜无法消解。
			//
			// 这里返回 errBalanceTargetsUnreachable 而非 nil，是为保留 P2a 的失败可见性：
			// 自动均衡循环据此累计失败轮数并按指数退避拉开重试间隔（否则每 tick 都会
			// 重新扫描+拨号失败空转，日志与 CPU 一起被拖垮）。注意这与 F1-b ③ 不矛盾：
			// ③ 禁止的是"首个候选不可达就整轮中止、把后面 region 的均衡全挡住"，
			// 而此处已无任何存活候选，本轮确实无工可做。
			e.logBalanceRound(counts, counts[e.selfID], 0, "skip-all-targets-unreachable", obs)
			e.logBalanceSummary(migrated, counts, "target-unreachable", obs)
			return migrated, errBalanceTargetsUnreachable
		}
		// 目标 = 存活且本轮可达的候选中持有 region 数最少的节点（第一簇不做跨节点
		// 行数查询，用真实 region 持有数近似负载；并列时取候选顺序第一个，稳定可复现）。
		target, minRegions := pickBalanceTarget(live, counts)
		localCount := counts[e.selfID]
		if localCount <= minRegions+balanceConvergedSpread {
			// v2.0.9 R2 F3+（自愈）：旧实现只看"本机 vs 最轻对端"，只要本机不是
			// 最重节点（现场 16/14/13，本机 14、最轻 13）就判定无事可做，并把
			// reason 硬编码为 converged——而 converged 字段按**全局活节点极差**
			// 计算，于是同一行出现 `converged=false spread=3 ... reason=converged
			// migrated=0 action=skip-no-spread` 的自相矛盾，且该分支不落任何动作，
			// 视图差异与偏斜永久残留。
			//
			// 现在收敛以全局极差为准：真正收敛才允许输出 reason=converged（并按
			// 节流做一次视图自愈兜底）；未收敛而本机无超额可迁时，必须强制动作
			// ——重同步（多端归属按权威值收敛 + 权威视图全量广播）并请求最重节点
			// 立即重分配，严禁静默 skip 后自称收敛。
			_, _, spread, _ := balanceCountSpan(counts, e.selfID)
			if spread <= balanceConvergedSpread {
				e.logBalanceRound(counts, localCount, minRegions, "skip-no-spread", obs)
				e.logBalanceSummary(migrated, counts, "converged", obs)
				// v2.6.0 A-6：收敛态自愈交由独立自愈 tick（不持 balanceMu）执行。
				return migrated, nil
			}
			heavy := heaviestNodeID(counts)
			e.logBalanceRound(counts, localCount, minRegions, "resync-request-rebalance:"+heavy, obs)
			e.logBalanceSummary(migrated, counts, "peer-imbalance-resync", obs)
			e.resyncAndRequestRebalance(heavy, "balance-peer-imbalance")
			return migrated, nil
		}
		if len(local) == 0 {
			// 计数口径判定仍有偏斜，但本地已无可迁条目（归属/元数据刚被外部改写，
			// 或剩余条目全部处于迁移冷却窗口）：不空转，打点退出，剩余偏斜交下一条
			// BALANCE 或下一 tick 处理。
			action, reason := "skip-no-local-candidate", "no-local-candidate"
			if skipped > 0 {
				action, reason = "skip-migration-cooldown", "migration-cooldown"
			}
			// v2.6.0 B1（F-B1c 可观测）：孤儿止血导致的"无候选"必须与冷却/真空区分，
			// 否则日志上看起来像"均衡无事可做"，掩盖丢数据风险。
			if orphanBlocked > 0 {
				action, reason = fmt.Sprintf("skip-orphan-local-rows:%d", orphanBlocked), "orphan-local-rows"
			}
			e.logBalanceRound(counts, localCount, minRegions, action, obs)
			e.logBalanceSummary(migrated, counts, reason, obs)
			return migrated, nil
		}
		cur := local[0]
		e.logBalanceRound(counts, localCount, minRegions,
			fmt.Sprintf("migrate-region:%d->%s", cur.rg.RegionID, target), obs)
		if merr := e.migrateRegion(cur.rg, target); merr != nil {
			// 迁移可能在路由切换之后才失败（如增量广播时对端不可达）：以路由实际归属
			// 判断该条是否已落定，保证返回的已迁移条数与真实进度一致。
			landed := false
			if now, ok := e.router.FindRegion(cur.rg.RegionID); ok && now.Node == target {
				landed = true
				migrated++
				counts[e.selfID]--
				counts[target]++
				// v2.0.9 B2（P2b）：已落定的迁移同样计入冷却历史。
				e.noteRegionMigrationLocked(cur.rg.RegionID, time.Now())
				local = local[1:]
			}
			// F1-b ③ 归因收紧：只有「目标端交互阶段（REGION_PUSH）」的失败才可能
			// 代表目标节点不可达。提交后的增量广播打到旁路失联节点、写盘失败等
			// 都属于非目标原因，一旦按目标不可达处理，就会把存活候选逐轮摘掉，
			// 均衡反而更早停摆（P5 R2 的"降一次就停"翻版）。
			if isMigrateTargetUnreachable(merr) {
				// 该候选后续必然继续失败：移出本轮候选池后继续均衡其余 region
				// （landed 时本地条目已消耗，未 landed 时保留条目由存活候选重试），
				// 不得整轮中止。打点按节点限频（F1-b ②），避免每 tick 刷一条。
				e.logNodeUnreachableRateLimited("balance-migrate", target, cur.rg.RegionID, merr)
				unreachable[target] = true
				continue
			}
			if landed {
				// 迁移已在目标端生效（路由已切换），失败发生在落地之后（如广播）：
				// 真实进度已推进，不得整轮中止把后续 region 的均衡全部挡住。
				landedErrs++
				lastLandedErr = merr
				continue
			}
			// 未落定的非不可达失败（数据/路由/持久化）：沿用既有语义——记录已落定
			// 条目后立即中止并返回错误，不吞错、不继续尝试其余 region。
			e.logBalanceSummary(migrated, counts, "migrate-error", obs)
			return migrated, merr
		}
		migrated++
		counts[e.selfID]--
		counts[target]++
		// v2.0.9 B2（P2b）：登记迁移历史（冷却窗口判据）。
		e.noteRegionMigrationLocked(cur.rg.RegionID, time.Now())
		local = local[1:]
	}
	// 达到单轮迁移上限：剩余偏斜由下一条 BALANCE / 下一 tick 继续（单调递减，不回摆）。
	// v2.0.9 R2 F3+：reason 必须与 converged 字段口径一致——本轮已搬到上限但全局极差
	// 仍超阈值时不能自我表述为"正常结束的 max-migrations"，否则现场仍会看到
	// converged=false 却 reason 看起来正常的组合；此时顺带做一次视图自愈兜底。
	if _, _, spread, _ := balanceCountSpan(counts, e.selfID); spread > balanceConvergedSpread {
		e.logBalanceSummary(migrated, counts, "max-migrations-not-converged", obs)
		// v2.6.0 A-6：自愈交由独立自愈 tick（不持 balanceMu）执行。
	} else {
		e.logBalanceSummary(migrated, counts, "max-migrations", obs)
	}
	return migrated, nil
}

// v2.0.9 B2（P2b）迁移冷却参数：同一 region 在 window 内最多被自动均衡迁移 limit 次。
//
// 取值依据（真机验收 R2）：重启回迁会把 region 搬回原主，均衡若立刻再搬走，会出现
// 「回迁 → 均衡 → 再回迁」无限抖动。5 分钟内允许 2 次（1 次纠偏 + 1 次容错），第 3
// 次起在窗口内直接跳过，窗口过后（迁移历史自然过期）恢复可迁。
const (
	balanceMigrationCooldownWindow = 5 * time.Minute
	balanceMigrationCooldownLimit  = 2
)

// noteRegionMigrationLocked 登记一次 region 迁移（调用方需持有 balanceMu）。
func (e *Executor) noteRegionMigrationLocked(rid storage.ID, at time.Time) {
	if e.balanceHist == nil {
		e.balanceHist = make(map[storage.ID][]time.Time)
	}
	e.balanceHist[rid] = append(e.balanceHist[rid], at)
}

// recentMigrationsLocked 返回 region 在冷却窗口内的迁移时间点（顺带裁剪过期记录，
// 避免历史无限增长）。调用方需持有 balanceMu。
func (e *Executor) recentMigrationsLocked(rid storage.ID, now time.Time) []time.Time {
	h := e.balanceHist[rid]
	if len(h) == 0 {
		return nil
	}
	cut := now.Add(-balanceMigrationCooldownWindow)
	keep := make([]time.Time, 0, len(h))
	for _, t := range h {
		if t.After(cut) {
			keep = append(keep, t)
		}
	}
	if len(keep) == 0 {
		delete(e.balanceHist, rid)
		return nil
	}
	e.balanceHist[rid] = keep
	return keep
}

// regionMigrationAllowedLocked 判断 region 是否仍可作为自动均衡的迁移候选：
// 冷却窗口内已迁移次数 < balanceMigrationCooldownLimit 才允许。调用方需持有 balanceMu。
func (e *Executor) regionMigrationAllowedLocked(rid storage.ID, now time.Time) bool {
	return len(e.recentMigrationsLocked(rid, now)) < balanceMigrationCooldownLimit
}

// regionMigrationCount 返回 region 在冷却窗口内的迁移次数（测试观测用）。
func (e *Executor) regionMigrationCount(rid storage.ID) int {
	e.balanceMu.Lock()
	defer e.balanceMu.Unlock()
	return len(e.recentMigrationsLocked(rid, time.Now()))
}

// balanceCountSpan 计算一组节点 region 计数的统一统计口径（v2.0.9 P3 / 缺陷 B3）。
//
// 返回值全部只由 counts 推导，与调用点无关：
//   - min/max：全部计数节点 region 数的最小值与最大值；
//   - spread ：全局极差 max-min（**唯一**是 spread 的语义，两处打点一致）；
//   - localGap：本节点 region 数与最小值的差（本节点相对最闲节点超出的量）。
//
// v2.0.8 及之前两处打点都叫 spread 但语义不同（round 是本节点-最闲节点，summary
// 是全节点极差），运维按同一字段名读数会误判收敛，故抽出本函数统一口径。
func balanceCountSpan(counts map[string]int, selfID string) (minCount, maxCount, spread, localGap int) {
	if len(counts) == 0 {
		return 0, 0, 0, 0
	}
	first := true
	for _, c := range counts {
		if first {
			minCount, maxCount, first = c, c, false
			continue
		}
		if c < minCount {
			minCount = c
		}
		if c > maxCount {
			maxCount = c
		}
	}
	spread = maxCount - minCount
	localGap = counts[selfID] - minCount
	return minCount, maxCount, spread, localGap
}

// logBalanceRound v2.0.8 Q4 打点（v2.0.9 P3 统一字段口径）：输出一轮均衡的收敛度快照。
//
// 字段含义（与 logBalanceSummary 完全同义）：
//   - local：本节点 region 数；
//   - min/max：全部计数节点 region 数的最小值 / 最大值；
//   - spread：**全局极差** max-min（不再表示"本节点-最闲节点"）；
//   - local_gap：本节点与候选最闲节点之差 local-minRegions，即本轮是否继续迁移的判据；
//   - converged：全局极差是否已收敛（spread <= balanceConvergedSpread）；
//   - local_converged：本节点判据是否已满足（local_gap <= balanceConvergedSpread）；
//   - alive_nodes：参与统计的活节点数（F2-b：counts 已剔除 DOWN 节点）；
//   - down：被剔除的 DOWN 节点列表（F2-b，无则输出 "-"）；
//   - pending_failover：DOWN 节点名下待回迁的 region 总数（F2-b 单列，不计入极差）；
//   - action：本轮动作；nodes：各活节点 region 数。
//
// 打点只读路由视图，不改变均衡判定与迁移行为。
func (e *Executor) logBalanceRound(counts map[string]int, localCount, minRegions int, action string, obs ...balanceLiveObs) {
	// 节点按名字排序，保证同一拓扑下日志可比对。
	names := make([]string, 0, len(counts))
	for n := range counts {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	for i, n := range names {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, "%s=%d", n, counts[n])
	}
	o := normalizeBalanceObs(counts, obs)
	minCount, maxCount, spread, _ := balanceCountSpan(counts, e.selfID)
	localGap := localCount - minRegions
	log.Printf("sql: balance round: local=%d min=%d max=%d local_gap=%d spread=%d converged=%v local_converged=%v alive_nodes=%d down=%s pending_failover=%d action=%s nodes={%s}",
		localCount, minCount, maxCount, localGap, spread,
		spread <= balanceConvergedSpread, localGap <= balanceConvergedSpread,
		o.alive, o.downText(), o.pendingTotal(), action, b.String())
}

// balanceRegionCounts 统计各节点真实持有的 region 数（v2.0.9 Q4 口径统一）。
//
// 显式 region 与隐式整表 region 都要计，且本节点与远端节点用同一口径：
//  1. 路由视图中的 region 按 Node 归属计数，Node=="" 视作本节点（与 regionLocal
//     同语义：未指派的 region 由本节点持有）；
//  2. 隐式整表 region（tableID|1<<63）不落盘、不在 AllRegions 内，单独补计：
//     归属优先取路由视图已学到的映射（Router.implicit，键为 tableID），未学到时
//     退回 implicitRouteOwner() 的确定性派生规则（节点 ID 字典序最小者），
//     与 implicitRoutesForViewSync 的声明口径一致；
//  3. 已切分表（本地有显式分片条目）不再有隐式整表 region，跳过，避免重复计数。
func (e *Executor) balanceRegionCounts() map[string]int {
	counts := map[string]int{}
	seenExplicit := map[storage.ID]bool{}
	for _, rg := range e.router.AllRegions() {
		owner := rg.Node
		if owner == "" {
			owner = e.selfID
		}
		counts[owner]++
		seenExplicit[rg.RegionID] = true
	}
	countImplicit := func(tid storage.ID, owner string) {
		if owner == "" {
			owner = e.selfID
		}
		counts[owner]++
	}
	learned := e.router.ImplicitRegions()
	for tid, owner := range learned {
		if seenExplicit[sharding.ImplicitRegionID(tid)] {
			continue
		}
		// 已切分表：隐式整表 region 被显式分片条目取代，学到的旧归属不再计入，
		// 否则一条 SPLIT 后会被重复计成 N+1 个 region。
		if e.router.HasStoredRegions(tid) {
			continue
		}
		countImplicit(tid, owner)
	}
	if e.tm == nil {
		return counts
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return counts
	}
	defer tx.Rollback()
	tabs, err := loadTables(tx.Get)
	if err != nil {
		return counts
	}
	defaultOwner := e.implicitRouteOwner()
	for _, tb := range tabs {
		if tb == nil || tb.ID == 0 {
			continue
		}
		tid := storage.ID(tb.ID)
		// 已切分表：隐式整表 region 已不存在，以显式分片条目为准。
		if e.router.HasStoredRegions(tid) {
			continue
		}
		if _, ok := learned[tid]; ok {
			continue // 已在上面按学到的归属计过
		}
		countImplicit(tid, defaultOwner)
	}
	return counts
}

// pickBalanceTarget 从存活远端候选中选出 region 数最少的节点，返回该节点与本轮最闲
// 节点的 region 数。并列时取候选顺序靠前者（candidates 来自 ListNodes 的 ID 排序），
// 保证同一拓扑下目标选择稳定可复现。
func pickBalanceTarget(candidates []string, counts map[string]int) (string, int) {
	target := candidates[0]
	minRegions := counts[target]
	for _, c := range candidates[1:] {
		if cnt := counts[c]; cnt < minRegions {
			minRegions = cnt
			target = c
		}
	}
	return target, minRegions
}

// logBalanceSummary v2.0.9 Q4：汇总一条 BALANCE 的实际迁移条数与终止原因。
//
// v2.0.9 P3 起字段口径与 logBalanceRound 完全一致：migrated=本轮实际完成的迁移数；
// min/max=全部计数节点 region 数的最小 / 最大值；spread=**全局极差** max-min；
// local_gap=本节点与最小值之差；converged=spread <= balanceConvergedSpread。
// reason 取值：converged（已收敛）/ max-migrations（达单轮上限）/
// migrate-error（真实迁移失败中止）/ no-local-candidate（无可迁条目）/
// migration-cooldown（剩余条目全在冷却窗口）/ target-unreachable（本轮候选
// 全部不可达，按 F1-b ③ 跳过退出）。
// 与 logBalanceRound 一样只读内存计数，不改变均衡判定与迁移行为。
func (e *Executor) logBalanceSummary(migrated int, counts map[string]int, reason string, obs ...balanceLiveObs) {
	names := make([]string, 0, len(counts))
	for n := range counts {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	for i, n := range names {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, "%s=%d", n, counts[n])
	}
	o := normalizeBalanceObs(counts, obs)
	minCount, maxCount, spread, localGap := balanceCountSpan(counts, e.selfID)
	log.Printf("sql: balance summary: migrated=%d limit=%d min=%d max=%d local_gap=%d spread=%d converged=%v alive_nodes=%d down=%s pending_failover=%d reason=%s nodes={%s}",
		migrated, balanceMaxMigrationsPerRun, minCount, maxCount, localGap, spread,
		spread <= balanceConvergedSpread, o.alive, o.downText(), o.pendingTotal(), reason, b.String())
}

// regionCountOnNode 归属 nodeID 的真实持有 region 数（与 balanceOnce 判据同口径，
// 含隐式整表 region）；保留该入口供打点与观测复用。
func (e *Executor) regionCountOnNode(nodeID string) int {
	return e.balanceRegionCounts()[nodeID]
}

// balanceLiveObs 一轮均衡的活节点观测（v2.0.9 R2 F2-b 打点载体）。
//
// 口径：counts 只含活节点；DOWN 节点名下的 region 归入 pending（待回迁）单列，
// 不参与 min/max/spread 计算。这样一个"不参与迁移的节点"既不会把极差撑大
// （均衡白跑），也不会把极差压小（假收敛）。
type balanceLiveObs struct {
	alive   int            // 参与统计的活节点数
	down    []string       // 被剔除的 DOWN 节点（升序）
	pending map[string]int // DOWN 节点名下的 region 数（待回迁，单列）
}

// downText 渲染 DOWN 节点列表（无则 "-"，避免日志出现空字段）。
func (o balanceLiveObs) downText() string {
	if len(o.down) == 0 {
		return "-"
	}
	return strings.Join(o.down, ",")
}

// pendingTotal 待回迁 region 总数。
func (o balanceLiveObs) pendingTotal() int {
	total := 0
	for _, n := range o.pending {
		total += n
	}
	return total
}

// normalizeBalanceObs 补齐调用方未显式传入的观测：alive 缺省取 len(counts)，
// pending 缺省为空表（兼容不经过 balanceRun 直接调打点函数的单元用例）。
func normalizeBalanceObs(counts map[string]int, obs []balanceLiveObs) balanceLiveObs {
	o := balanceLiveObs{}
	if len(obs) > 0 {
		o = obs[0]
	}
	if o.alive <= 0 {
		o.alive = len(counts)
	}
	if o.pending == nil {
		o.pending = map[string]int{}
	}
	return o
}

// balanceCountsLive v2.0.9 R2 F2-b：均衡计数只计活节点。
//
// 背景（D4.5 §11 R2 FAIL）：DOWN 节点名下的 region 已无人负责，但旧口径仍按其
// 陈旧归属计入 counts，极差 max-min 因此被一个"不参与迁移的节点"支配：
//   - DOWN 节点计数偏高 → 极差永远降不下来，均衡每轮空跑（假不收敛）；
//   - DOWN 节点计数偏低（region 已被重指派搬空）→ 极差被压小，判据提前收敛
//     （假收敛），真实偏斜被掩盖、不再纠偏。
//
// 现在 counts 与维护候选（candidates）的存活口径保持一致，只含活节点；DOWN 节点
// 名下的 region 单列为 pending（待回迁），仅用于打点与观测，不进入极差与收敛判定。
func (e *Executor) balanceCountsLive() (counts map[string]int, pending map[string]int) {
	raw := e.balanceRegionCounts()
	counts = map[string]int{}
	pending = map[string]int{}
	alive := map[string]bool{}
	if e.mgr != nil {
		for _, n := range e.mgr.ListNodes() {
			if e.mgr.IsDown(n.ID) {
				continue
			}
			alive[n.ID] = true
		}
	}
	// 注册表为空（单机语义）时退化为全量计数，行为与旧口径一致。
	filter := len(alive) > 0
	for owner, cnt := range raw {
		if !filter || owner == e.selfID || alive[owner] {
			counts[owner] = cnt
			continue
		}
		pending[owner] = cnt
	}
	if filter {
		// 活节点即使当前 0 个 region 也必须有条目：极差的 min 只能由活节点决定，
		// 否则"没 region 就不出现"会抬高 min、掩盖真实偏斜。
		for id := range alive {
			if _, ok := counts[id]; !ok {
				counts[id] = 0
			}
		}
		if _, ok := counts[e.selfID]; !ok {
			counts[e.selfID] = 0
		}
	}
	return counts, pending
}

// balanceObs 组装本轮打点用的活节点观测（counts/pending 来自 balanceCountsLive）。
func (e *Executor) balanceObs(counts map[string]int, pending map[string]int) balanceLiveObs {
	o := balanceLiveObs{alive: len(counts), pending: pending}
	if o.pending == nil {
		o.pending = map[string]int{}
	}
	if e.mgr != nil {
		for _, n := range e.mgr.ListNodes() {
			if e.mgr.IsDown(n.ID) {
				o.down = append(o.down, n.ID)
			}
		}
	}
	sort.Strings(o.down)
	return o
}

// localRegionLoad 收集本节点持有的全部本地 region 负载（显式路由 + 各表隐式单 region）。
//
// v2.0.9 P1（B1）修复点：两段候选按 regionID 统一去重。
// 隐式整表 region（tableID|1<<63）被 UpsertRegion 登记进路由视图后，RegionsOf 仍按
// len==1 && !Explicit 返回同 ID 的隐式条目，于是显式段（遍历 AllRegions）与隐式段
// （遍历表目录）各自 append 一次，产生两条同 regionID 的候选。首条迁出后，路由已切到
// 目标节点，重复副本仍留在候选切片里，migrateRegion 的 regionLocal 复核失败并返回
// "region not local"，使整轮 BALANCE 以错误中止（已迁移条数虽正确返回，但客户端拿到
// 报错，且本轮剩余偏斜不再处理）。去重后同 region 只参与一次迁移决策。
//
// 去重顺序：显式段在前，故同 ID 优先保留路由视图里的条目（带 Node/StartKey/State），
// 隐式段合成的条目（StartKey/EndKey 为 nil、Node 恒为空）被丢弃。
func (e *Executor) localRegionLoad() ([]regionLoad, error) {
	var out []regionLoad
	// candidates 记录两段产出的候选总条数（去重前），用于打点区分「候选数」与「唯一数」。
	candidates := 0
	seen := make(map[storage.ID]bool)
	for _, rg := range e.router.AllRegions() {
		if !e.regionLocal(rg.RegionID) {
			continue
		}
		meta := e.tableMetaByID(rg.TableID)
		if meta == nil {
			continue
		}
		candidates++
		if seen[rg.RegionID] {
			continue
		}
		n, err := e.countRegionRows(meta, rg)
		if err != nil {
			return nil, err
		}
		seen[rg.RegionID] = true
		out = append(out, regionLoad{rg: rg, rows: n})
	}
	// 未显式分片表的隐式单 region（不落盘，AllRegions 不含）
	tx, err := e.tm.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	tabs, err := loadTables(tx.Get)
	if err != nil {
		return nil, err
	}
	for _, tb := range tabs {
		rs := e.regionsOf(tb)
		if len(rs) == 1 && !rs[0].Explicit {
			rid := storage.ID(uint64(tb.ID) | (uint64(1) << 63))
			// 隐式 region 迁至远端后其路由仍登记在本节点路由表（Node 为远端节点），
			// 需与显式段一致按归属过滤；否则会被当作本地负载参与迁移选主，
			// 迁移时触发 "region not local" 并使整轮 BALANCE 失败。
			if !e.regionLocal(rid) {
				continue
			}
			rg, ok := e.implicitRegion(rid)
			if !ok {
				continue
			}
			candidates++
			// 该 rid 已由显式段收录（隐式 ID 已被 UpsertRegion 登记进路由视图）：
			// 丢弃此处合成的重复候选，避免同一 region 被迁两次导致整轮中止。
			if seen[rid] {
				continue
			}
			n, err := e.countRegionRows(tb, rg)
			if err != nil {
				return nil, err
			}
			seen[rid] = true
			out = append(out, regionLoad{rg: rg, rows: n})
		}
	}
	if candidates > 0 {
		// 打点：候选总数 vs 去重后唯一数。二者不一致即为 B1 的重复候选现场，
		// deduped>0 说明显式段与隐式段命中了同一 regionID。
		log.Printf("sql: balance local candidates: candidates=%d unique=%d deduped=%d",
			candidates, len(out), candidates-len(out))
	}
	return out, nil
}

// ---- 在线迁移 ----

// migrateRegion 将本地 region 在线迁移到目标节点：
//  1. 扫描 region 全量物理数据（期间路由未切换，读写仍走本节点，服务不中断）；
//  2. REGION_PUSH 装载目标节点（数据 + 权威路由视图在同一 WriteBatch 原子落盘）；
//  3. 迁移完成后切换本节点路由归属并落盘（后续读写按路由转发目标节点）。
//
// 源节点数据保留（作为备份副本），符合"迁移过程保持服务"语义；
// 目标节点 down 由 M6 failover 的重指派路径处理，不在此判断。
func (e *Executor) migrateRegion(rg sharding.RegionInfo, target string) error {
	// 集群启用判据同上：未注册任何远端节点时视作单机模式，拒绝在线迁移。
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return &SQLError{Msg: "cluster not enabled"}
	}
	if !e.regionLocal(rg.RegionID) {
		return &SQLError{Msg: "region not local"}
	}
	if _, ok := e.mgr.GetNode(target); !ok {
		return &SQLError{Msg: "node not registered: " + target}
	}
	// 隐式 region 先显式化注册（与 execAssignRegion 一致，否则 SetRegionNode 无法定位）
	if _, ok := e.router.FindRegion(rg.RegionID); !ok {
		if err := e.router.UpsertRegion(rg); err != nil {
			return err
		}
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
	end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
	if rg.EndKey == nil {
		end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
	}
	pairs, err := e.scanMerged(tx, []storage.KeyRange{{Start: start, End: end}})
	if err != nil {
		return err
	}
	rows := make([]cluster.QueryRow, 0, len(pairs))
	for _, kv := range pairs {
		rows = append(rows, cluster.QueryRow{Key: kv.Key, Value: kv.Value})
	}
	// 源节点权威路由视图：本地持有（Node==""）的 region 补记为本节点；
	// 被迁移 region 在视图中归属目标节点（供目标节点学习完整视图）。
	regions := e.router.AllRegions()
	for i := range regions {
		if regions[i].RegionID == rg.RegionID {
			regions[i].Node = target
			regions[i].Local = false
		} else if regions[i].Node == "" {
			// 仅本地真正持有数据的 region 补记为本节点；未持有者保持未指派，
			// 避免 Node=="" 但数据在别处的 region 被无条件补记污染为本地归属。
			holds, err := e.regionHoldsLocal(regions[i])
			if err != nil {
				return err
			}
			if holds {
				regions[i].Node = e.selfID
				regions[i].Local = false
			}
		}
	}
	rgView := rg
	rgView.Node = target
	rgView.Local = false
	if _, ok := e.router.FindRegion(rg.RegionID); !ok {
		regions = append(regions, rgView)
	}
	// 装载目标节点（迁移期间源节点路由不变，读写不中断）
	if err := e.mgr.PushRegion(target, rg, rows, regions, e.selfID); err != nil {
		return &errMigrateTargetError{target: target, rid: rg.RegionID, cause: err}
	}
	// 迁移完成：切换路由归属并落盘（后续读写转发目标节点）
	if err := e.router.SetRegionNode(rg.RegionID, target); err != nil {
		return err
	}
	if err := e.persistRegions(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	// 路由变更全网广播：仅同步本次迁移条目，避免全量视图扩散残留漂移。
	if err := e.broadcastRegionView([]sharding.RegionInfo{rgView}, nil); err != nil {
		// 增量广播失败不改变落定结果（归属已落盘），但需保留错误供上层统计。
		log.Printf("sql: migrate region %d incremental broadcast failed: %v", rg.RegionID, err)
	}
	// v2.0.9 R2 F3（P10）：落定后再做一次全量覆盖式权威归属广播。
	// 增量条目只能修正可达对端；迁移期间不可达、视图留陈旧 owner 的对端必须
	// 靠全量权威视图覆盖（接收端 convergeRouteView），否则复活后仍按旧归属
	// 转发读写。不可达对端登记待补推，不阻断本次迁移落定。
	_, _ = e.broadcastAuthoritativeRouteView(fmt.Sprintf("migrate-region:%d->%s", rg.RegionID, target))
	return nil
}

// pushAllRegionsToNode 全量对齐推送（v1.7.0 回迁降级兜底）：
// 把本节点全部 region 当前行 REGION_PUSH 推送到目标节点，目标节点 applyPush
// 在单一 WriteBatch 内覆盖写本地 + 学路由 + 落盘 m:regions（幂等，可重复执行）。
// 与 migrateRegion 同源（扫描→组装→推送），但**不切换路由归属、不广播**：
// 源节点保持权威视图，目标节点经 applyPush 学习后本地持全部 region。
// 任一 region 推送失败（如目标不可达）立即返回错误，调用方据此判定对齐失败。
func (e *Executor) pushAllRegionsToNode(target string) error {
	return e.pushRegionsToNode(target, true)
}

// pushRegionsToNode 全量推送实现（D4.4 修复：区分归属声明语义）。
// claim=true：ASSIGN/回迁兜底语义——目标节点经 applyPush 成为全部 region 的 owner；
// claim=false：副本对齐语义——只推送本节点持有（Node=="" 且物理持有，或 Node==selfID）
// 的 region，并按 e.selfID 声明权威归属，接收端据 ClaimOwner=false 保持该归属
// （local=false），不把他人 region 误判为本地。
// 后者用于节点回 UP / 新节点加入的 join 路由同步，避免把第三方 region 判成本地
// 形成孤立读视图（D4.4 GAP A/C 根因）。
func (e *Executor) pushRegionsToNode(target string, claim bool) error {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return &SQLError{Msg: "cluster not enabled"}
	}
	if _, ok := e.mgr.GetNode(target); !ok {
		return &SQLError{Msg: "node not registered: " + target}
	}
	// 收集全部 region：显式路由 + 各表隐式单 region（未落盘，AllRegions 不含）。
	regions := make([]sharding.RegionInfo, 0, 16)
	regions = append(regions, e.router.AllRegions()...)
	seen := make(map[storage.ID]bool, len(regions))
	for _, rg := range regions {
		seen[rg.RegionID] = true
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
	for _, tb := range tabs {
		rs := e.regionsOf(tb)
		if len(rs) == 1 && !rs[0].Explicit {
			rid := storage.ID(uint64(tb.ID) | (uint64(1) << 63))
			rg, ok := e.implicitRegion(rid)
			if ok && !seen[rg.RegionID] {
				regions = append(regions, rg)
				seen[rg.RegionID] = true
			}
		}
	}
	// 权威路由视图：本地持有（Node==""）补记为本节点，供目标节点学习其余 region 归属。
	routes := e.router.AllRegions()
	for i := range routes {
		if routes[i].Node == "" {
			holds, err := e.regionHoldsLocal(routes[i])
			if err != nil {
				return err
			}
			if holds {
				routes[i].Node = e.selfID
				routes[i].Local = false
			}
		}
	}
	for _, rg := range regions {
		// 副本对齐语义（claim=false）：只推送本节点持有或归属本节点的 region，
		// 归属第三方的 region 不进数据推送队列（其归属随 routes 一并下发）。
		if !claim && rg.Node != "" && rg.Node != e.selfID {
			continue
		}
		start := sharding.EncodeRegionKey(rg.RegionID, rg.StartKey)
		end := sharding.EncodeRegionKey(rg.RegionID, rg.EndKey)
		if rg.EndKey == nil {
			end = sharding.EncodeRegionKey(rg.RegionID+1, nil)
		}
		pairs, err := e.scanMerged(tx, []storage.KeyRange{{Start: start, End: end}})
		if err != nil {
			return err
		}
		rows := make([]cluster.QueryRow, 0, len(pairs))
		for _, kv := range pairs {
			rows = append(rows, cluster.QueryRow{Key: kv.Key, Value: kv.Value})
		}
		// 本次推送 region 的归属声明：claim 语义归目标节点；副本语义归本节点（源）。
		rgView := rg
		if claim {
			rgView.Node = target
		} else {
			rgView.Node = e.selfID
		}
		rgView.Local = false
		pushRoutes := make([]sharding.RegionInfo, 0, len(routes)+1)
		appended := false
		for _, rt := range routes {
			if rt.RegionID == rg.RegionID {
				pushRoutes = append(pushRoutes, rgView)
				appended = true
			} else {
				pushRoutes = append(pushRoutes, rt)
			}
		}
		if !appended {
			pushRoutes = append(pushRoutes, rgView)
		}
		if claim {
			if err := e.mgr.PushRegion(target, rg, rows, pushRoutes, e.selfID); err != nil {
				return err
			}
			continue
		}
		// 副本语义：接收端按 rgView.Node（本节点）保持权威归属，local=false。
		if err := e.mgr.PushRegionReplica(target, rgView, rows, pushRoutes, e.selfID); err != nil {
			return err
		}
	}
	return nil
}

// PushRouteViewToNode 把本节点权威 region 归属视图（纯路由，不带数据行）同步给
// target 节点（D4.4 修复：重启节点主动刷新视图的服务端实现）。
// 视图构造与 pushRegionsToNode 一致：本地持有（Node==""）补记 selfID，
// 其余保持权威归属；接收端经 applyRouteSync 覆盖学习陈旧归属，
// 从而消除"重启节点凭旧 m:regions 误判 local=true"的孤立读视图。
func (e *Executor) PushRouteViewToNode(target string) error {
	if e.mgr == nil || !e.mgr.HasRemoteNodes() {
		return &SQLError{Msg: "cluster not enabled"}
	}
	if target == "" || target == e.selfID {
		return &SQLError{Msg: "invalid route sync target: " + target}
	}
	if _, ok := e.mgr.GetNode(target); !ok {
		return &SQLError{Msg: "node not registered: " + target}
	}
	routes := e.router.AllRegions()
	for i := range routes {
		if routes[i].Node == "" {
			holds, err := e.regionHoldsLocal(routes[i])
			if err != nil {
				return err
			}
			if holds {
				routes[i].Node = e.selfID
				routes[i].Local = false
			}
		}
	}
	// v2.0.4：权威视图里一并下发隐式整表 region 归属，使重启后的纯转发节点
	// 也能学到"未切分表归谁"（此前它只会按"整表归本机"推断，从而永久拒绝写入）。
	return e.mgr.SyncRouteViewToEpochWithImplicit(target, routes, e.implicitRoutesForViewSync(), e.selfID, e.clusterTermForRouteSync())
}

// clusterTermForRouteSync 权威路由视图同步携带的集群纪元（P9）：取本机已知
// 最大集群纪元，使接收端（重启节点）能按该 term 确认/收回归属；0 表示本机
// 无纪元信息（epoch 未启用/从未 failover），接收端只学归属不推进纪元。
func (e *Executor) clusterTermForRouteSync() uint64 {
	if e.epochSrc == nil {
		return 0
	}
	return e.epochSrc.Epoch()
}
