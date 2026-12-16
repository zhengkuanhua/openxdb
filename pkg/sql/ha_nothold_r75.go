package sql

// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.6.0 R7-5
// failover "not held" 候选退避与观测收敛。
//
// 问题（20261213 22:05 真机三机隔离复跑，quorum off + fence_hardening on）：
// 网络隔离期，集群每个存活节点都会周期性地对"原主 down 的 region"发起重指派
// 扫描。部分 region 的真实副本只存在于被隔离节点上，存活节点逐个候选校验
// 时必然得到 regionHoldsLocal 失败（notheld）。当前实现对该情形：
//  1. 每轮扫描、每个候选都真实发起一次持有校验（RPC 或键空间扫描）；
//  2. 每次都无条件打一行 log.Printf（skip candidate ... not held by candidate）。
// 三机实测隔离期 notheld 条数为 52/16/52，纯噪声占满日志，且这些尝试在
// "副本不在存活节点"这一物理事实不变的前提下不可能成功——重复尝试只消耗
// RPC 与日志带宽，不产生任何收敛收益。
//
// 本文件的收敛策略（开关 ha_failover_nothold_backoff，默认 off 零回归）：
//  1. 退避：同一 (region, 候选) 未持有后按 1s→2s→4s→8s 指数退避，退避期内
//     直接跳过该候选（不再发起持有校验、不打日志）；退避到期后重新尝试，
//     保证"节点恢复/副本迁回/路由变化"后仍能在 8s 内重新发现可用候选；
//  2. 日志：同一 (region, 候选) 每 60s 至多打一条明细，中间被抑制的次数
//     以 suppressed=N 汇总在放行的那条日志里，条数可观测、信息不丢失；
//  3. 清理：某 region 一旦成功接管（failover 成功）或归属 epoch 前进，立刻
//     清掉该 region 的全部退避条目，避免误伤刚恢复的候选。
//
// 约束：本文件只影响"候选尝试节奏与日志量"，不参与任何归属裁决——是否可
// 重指派、取什么 epoch、推给哪个节点，仍由 failoverRegionP1Plan 与 quorum
// 决定；退避期内若所有候选都被跳过，行为与"全部候选 notheld"一致（返回
// no live data copy），不会把错误误报成成功。

import (
	"fmt"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

const (
	// notholdBackoffBase 首次未持有后的退避基线。
	// 取 1s：与心跳/扫描周期同量级，既能立刻吸收同一轮内的重复尝试，
	// 又不会把"刚恢复的候选"压太久。
	notholdBackoffBase = time.Second
	// notholdBackoffMax 退避上限。取 8s：隔离期扫描周期通常为秒级，8s 足以
	// 把 notheld 尝试量压到个位数级别；同时保证节点恢复后最迟 8s 内重新
	// 发起一次校验，不影响 RTO。
	notholdBackoffMax = 8 * time.Second
	// notholdLogInterval 同一 (region, 候选) 明细日志的最小间隔。
	// 取 60s：与 scripts/ha_inject 的观测窗口一致，隔离 1 分钟只留 1 条。
	notholdLogInterval = 60 * time.Second
	// notholdMaxEntries 退避表容量上限，防止大量 region × 候选组合无界增长。
	notholdMaxEntries = 4096
)

// notholdNow 退避/日志计时的时间源，仅测试替换，生产恒为 time.Now。
var notholdNow = time.Now

// notholdKey 退避表键：region + 候选节点。
type notholdKey struct {
	rid    storage.ID
	target string
}

// notholdEntry 单 (region, 候选) 的退避与日志状态。
type notholdEntry struct {
	// attempts 连续未持有次数（成功后由 notholdClearRegion 清零）。
	attempts int
	// nextAt 退避到期时间，未到期前跳过该候选。
	nextAt time.Time
	// lastLog 上次打印明细日志的时间（零值 = 从未打印）。
	lastLog time.Time
	// suppressed 自上次打印以来被抑制的日志条数。
	suppressed int
}

// notholdBackoffDelay 连续未持有次数 → 退避时长（1s / 2s / 4s / 8s 封顶）。
func notholdBackoffDelay(attempts int) time.Duration {
	d := notholdBackoffBase
	for i := 1; i < attempts; i++ {
		if d >= notholdBackoffMax {
			break
		}
		d *= 2
	}
	if d > notholdBackoffMax {
		d = notholdBackoffMax
	}
	return d
}

// SetFailoverNotholdBackoff 装配 notheld 退避开关（默认 off；关闭时同时
// 清空退避表，保证回退到历史行为不留残余状态）。
func (e *Executor) SetFailoverNotholdBackoff(on bool) {
	e.notholdMu.Lock()
	e.notholdOn = on
	if !on {
		e.notholdMap = nil
	}
	e.notholdMu.Unlock()
}

// FailoverNotholdBackoffEnabled 报告 notheld 退避开关是否生效。
func (e *Executor) FailoverNotholdBackoffEnabled() bool {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	return e.notholdOn
}

// notholdSkip 判定该候选是否处于退避期（true = 本轮跳过，不发起持有校验）。
// 开关关闭恒 false，保持历史行为。
func (e *Executor) notholdSkip(rid storage.ID, target string) bool {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	if !e.notholdOn || len(e.notholdMap) == 0 {
		return false
	}
	ent, ok := e.notholdMap[notholdKey{rid: rid, target: target}]
	if !ok {
		return false
	}
	return notholdNow().Before(ent.nextAt)
}

// notholdRecord 记录一次"候选未持有 region"，返回：
//   - logNow：本次是否需要打印明细日志（首次 或 距上次明细已超过
//     notholdLogInterval）；开关关闭时恒 true（历史行为：每次都打）；
//   - suppressed：自上次打印以来被抑制的日志条数，用于在放行日志里汇总。
func (e *Executor) notholdRecord(rid storage.ID, target string) (bool, int) {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	if !e.notholdOn {
		return true, 0
	}
	now := notholdNow()
	k := notholdKey{rid: rid, target: target}
	ent, ok := e.notholdMap[k]
	if !ok {
		if len(e.notholdMap) >= notholdMaxEntries {
			e.pruneNotholdLocked(now)
			if len(e.notholdMap) >= notholdMaxEntries {
				// 表已满且无过期条目可回收：退化为历史行为（照旧尝试并打日志），
				// 不因为观测层容量问题阻断 failover。
				return true, 0
			}
		}
		ent = &notholdEntry{}
		if e.notholdMap == nil {
			e.notholdMap = make(map[notholdKey]*notholdEntry, 8)
		}
		e.notholdMap[k] = ent
	}
	ent.attempts++
	ent.nextAt = now.Add(notholdBackoffDelay(ent.attempts))
	if ent.lastLog.IsZero() || now.Sub(ent.lastLog) >= notholdLogInterval {
		sup := ent.suppressed
		ent.suppressed = 0
		ent.lastLog = now
		return true, sup
	}
	ent.suppressed++
	e.notholdSuppressed++
	return false, 0
}

// pruneNotholdLocked 回收过期条目：退避已到期且超过日志间隔未再出现的条目
// 不再有观测价值（调用方持有 notholdMu）。
func (e *Executor) pruneNotholdLocked(now time.Time) {
	for k, ent := range e.notholdMap {
		if now.After(ent.nextAt) && now.Sub(ent.lastLog) >= notholdLogInterval {
			delete(e.notholdMap, k)
		}
	}
}

// notholdClearRegion 清掉某 region 的全部退避条目（该 region 已成功接管，
// 或归属 epoch 前进，旧的"未持有"结论不再可信）。
func (e *Executor) notholdClearRegion(rid storage.ID) {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	if len(e.notholdMap) == 0 {
		return
	}
	for k := range e.notholdMap {
		if k.rid == rid {
			delete(e.notholdMap, k)
		}
	}
}

// notholdClearTarget 清掉某候选节点的全部退避条目（节点 UP / 恢复可达后，
// 需要立刻允许重新尝试它，不能沿用隔离期的退避结论）。
func (e *Executor) notholdClearTarget(target string) {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	if len(e.notholdMap) == 0 {
		return
	}
	for k := range e.notholdMap {
		if k.target == target {
			delete(e.notholdMap, k)
		}
	}
}

// NotholdSuppressedCount 累计被抑制的 notheld 明细日志条数（观测口径：
// 真实 notheld 尝试数 = 放行日志数 + 本计数）。
func (e *Executor) NotholdSuppressedCount() uint64 {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	return e.notholdSuppressed
}

// NotholdBackoffSize 当前退避表中的条目数（运维诊断用）。
func (e *Executor) NotholdBackoffSize() int {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	return len(e.notholdMap)
}

// ResetNotholdBackoff 清空退避表与抑制计数（测试与租户级复位用）。
func (e *Executor) ResetNotholdBackoff() {
	e.notholdMu.Lock()
	defer e.notholdMu.Unlock()
	e.notholdMap = nil
	e.notholdSuppressed = 0
}

// notholdSkipLog 组装 notheld 跳过日志：有抑制量时追加汇总段，使排查既能
// 看到真实原因与抑制规模，又不被刷屏。
func notholdSkipLog(target string, rid storage.ID, err error, suppressed int) string {
	if suppressed > 0 {
		return fmt.Sprintf("sql: failover skip candidate %s for region %d: %v (suppressed %d similar skips in last %s)",
			target, rid, err, suppressed, notholdLogInterval)
	}
	return fmt.Sprintf("sql: failover skip candidate %s for region %d: %v", target, rid, err)
}

// haFailoverNotholdBackoffSpec 注册 ha_failover_nothold_backoff 开关。
func haFailoverNotholdBackoffSpec() *configSpec {
	return &configSpec{
		key: "ha_failover_nothold_backoff",
		desc: "v2.6.0 R7-5 failover 候选退避：候选未持有目标 region 时按 1s→8s 指数退避，" +
			"退避期内跳过重复尝试，明细日志按 60s 汇总（默认 off 零回归）",
		def: "off",
		apply: func(e *Executor, v string) error {
			on, err := haParseBool(v)
			if err != nil {
				return &SQLError{Msg: "invalid value for ha_failover_nothold_backoff: " + v + " (expected on/off)"}
			}
			e.SetFailoverNotholdBackoff(on)
			return nil
		},
		read: func(e *Executor) string {
			return boolValStr(e.FailoverNotholdBackoffEnabled())
		},
	}
}

func init() {
	ensureHAConfigSpecs()
	configSpecs = append(configSpecs, haFailoverNotholdBackoffSpec())
}
