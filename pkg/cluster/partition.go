package cluster

import (
	"sync"
	"sync/atomic"
	"time"
)

// P2 HA 分区检测与视图 version（docs/HA_BRAIN_SPLIT_DESIGN.md §5 P2）：
//   - PartitionStatus：统计注册表节点总数与可达节点数，按多数派（N/2+1）
//     判定本节点是否处于分区少数派（分区内禁止升主/重指派，降级只读）；
//   - ViewVersion：本节点已知最大"视图 version"，大者胜语义更新——分区
//     恢复后按 version 收敛，陈旧分区的低 version 视图不得覆盖新鲜视图；
//   - CheckPartitionRecovery：检测"少数派 → 多数派"状态转换，触发恢复
//     回调（上层据此执行路由收敛/合并）。
//
// 探活默认走真实 PING/PONG（Probe）；测试可通过 SetProber 注入桩函数
// 隔离网络依赖。

// PartitionStatus 分区检测结果快照。
type PartitionStatus struct {
	Total      int  // 注册表节点总数（含本节点）
	Reachable  int  // 可达节点数（本节点恒 1 + 远端探活通过数）
	Quorum     int  // 多数派阈值 N/2+1
	MajorityOK bool // 是否满足多数派（Reachable >= Quorum）
}

// SetProber 注入节点探活函数（测试/特殊部署用；nil = 默认真实 PING/PONG）。
func (m *Manager) SetProber(fn func(id string) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prober = fn
}

// partitionProbeTimeout 分区采样阶段单节点探活的整体上限。
//
// v2.6.0 A-7（真机 20261218 A-6 复验暴露）：写授权热路径读快照，快照过期时
// 会由调用者同步采样一次分区状态。原实现每个远端节点用 dialTimeout(3s) 串行
// 探活：三节点少数派节点两个对端都不可达 → 2×3s≈6.7s，多数派节点一个对端
// 不可达 → 3.5s，直接把"少数派写应快速失败(<1s)"和"多数派后续写<2s"两条
// 判据打穿。分区判定只需区分"对端是否可达"这一粗粒度结论，给 3s 级的耐心
// 没有收益，因此采样专用上限收到 800ms，并改为并行探活，三节点最坏收敛
// 也从 6s 降到 800ms 量级。
const partitionProbeTimeout = 800 * time.Millisecond

// PartitionStatus 统计可达节点数并判定多数派（分区检测）。
// 快照注册表后释放锁再探活，避免探活期间阻塞心跳/注册写路径。
// 远端探活并行执行（各 800ms 上限），注入 prober 时保持串行以维持测试确定性。
func (m *Manager) PartitionStatus() PartitionStatus {
	m.mu.RLock()
	total := len(m.nodes)
	ids := make([]string, 0, total)
	for id := range m.nodes {
		ids = append(ids, id)
	}
	fn := m.prober
	m.mu.RUnlock()

	reachable := 1 // 本节点恒可达
	remotes := make([]string, 0, total)
	for _, id := range ids {
		if id == m.SelfID {
			continue
		}
		remotes = append(remotes, id)
	}
	if fn != nil {
		// 注入桩（测试/特殊部署）：保持串行调用语义，避免桩函数被并发调用。
		for _, id := range remotes {
			if fn(id) {
				reachable++
			}
		}
	} else if len(remotes) > 0 {
		var up int32
		var wg sync.WaitGroup
		wg.Add(len(remotes))
		for _, id := range remotes {
			go func(nid string) {
				defer wg.Done()
				if m.probeWithTimeout(nid, partitionProbeTimeout) {
					atomic.AddInt32(&up, 1)
				}
			}(id)
		}
		wg.Wait()
		reachable += int(up)
	}
	quorum := total/2 + 1
	return PartitionStatus{
		Total:      total,
		Reachable:  reachable,
		Quorum:     quorum,
		MajorityOK: reachable >= quorum,
	}
}

// MajorityOK 快捷分区检测：是否满足多数派（N/2+1）可正常升主/重指派。
func (m *Manager) MajorityOK() bool {
	return m.PartitionStatus().MajorityOK
}

// ViewVersion 返回本节点已知最大视图 version（分区恢复收敛基准）。
func (m *Manager) ViewVersion() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.viewVersion
}

// TakeViewVersion 以大者胜语义更新视图 version，返回更新后的当前值。
// 分区恢复/路由收敛后调用：陈旧分区的低 version 视图不得覆盖新鲜视图。
func (m *Manager) TakeViewVersion(e uint64) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e > m.viewVersion {
		m.viewVersion = e
	}
	return m.viewVersion
}

// SetOnPartitionRecovered 注册"从少数派恢复到多数派"回调（version = 恢复
// 时本节点已知最大视图 version）。仅 CheckPartitionRecovery 检测到状态
// 转换时触发一次；重复注册覆盖旧回调。
func (m *Manager) SetOnPartitionRecovered(fn func(version uint64)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onRecover = fn
}

// CheckPartitionRecovery 检测本节点是否刚从少数派（分区内）恢复到多数派：
// 仅当上次检查为不满足多数派、本次满足时触发恢复回调并返回 true；
// 未进入过分区 / 一直满足多数派返回 false。可由心跳循环或上层定期调用。
func (m *Manager) CheckPartitionRecovery() bool {
	// C5：分区 watcher 的每次检查同时刷新写授权快照（心跳采样口径）。
	ps := m.RefreshPartitionSnapshot()

	m.mu.Lock()
	defer m.mu.Unlock()
	nowOK := ps.MajorityOK
	was := m.wasMinority
	m.wasMinority = !nowOK
	if nowOK && was {
		if m.onRecover != nil {
			go m.onRecover(m.viewVersion)
		}
		return true
	}
	return false
}
