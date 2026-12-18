package cluster

import "time"

// v1.20.0 C5：分区状态快照（集群轨写授权统一的数据面）。
//
// 背景（v1.20.0 C2 §2.1 取舍）：PartitionStatus 对每个远端节点逐次真实探活
// （Probe 同步 PING），无缓存、无失败短路。若把它直接挂到逐语句写热路径，
// P95 写延迟会与远端 PING RTT 强绑定，单节点抖动即可引发批量误拒。
//
// C5 的口径：把"分区判定"与"探活采样"解耦——
//   - 采样：分区 watcher（db.startPartitionWatch，1s 周期）经
//     CheckPartitionRecovery → RefreshPartitionSnapshot 持续刷新快照；
//   - 判定：写热路径读快照（O(1)、无 IO），快照过期时按 stale-while-refresh
//     语义处理——最多一个调用者做真实采样，其余立即用旧快照返回，不阻塞。

// PartitionSnapshotTTL 快照在写授权判定中的最长有效时效。
// 超过后触发一次后台刷新（stale-while-refresh），刷新期间沿用旧快照。
const PartitionSnapshotTTL = 2 * time.Second

// RefreshPartitionSnapshot 真实采样一次分区状态并刷新缓存快照。
// 返回本次采样结果。探活在 m.mu 之外进行（见 PartitionStatus），
// 期间不阻塞心跳/注册写路径。
func (m *Manager) RefreshPartitionSnapshot() PartitionStatus {
	// v2.6.0 A-7：刷新开始即置 busy，使写路径在 watcher 采样期间走
	// stale-while-refresh 沿用旧快照。原实现只在 PartitionMinority 内部置
	// busy，watcher 直接调本函数时 busy 恒为 false，写路径看到"快照过期且
	// 无人刷新"就会自己再采一次样，stale 保护形同虚设（真机 20261218 实测
	// 单条写被拖到 3.5s/6.7s）。
	m.snapMu.Lock()
	m.snapBusy = true
	m.snapMu.Unlock()

	ps := m.PartitionStatus()

	m.snapMu.Lock()
	m.snap = ps
	m.snapAt = time.Now()
	m.snapBusy = false
	m.snapMu.Unlock()

	return ps
}

// PartitionSnapshot 返回最近一次采样快照。ok=false 表示本进程尚未采样过。
func (m *Manager) PartitionSnapshot() (PartitionStatus, bool) {
	m.snapMu.Lock()
	defer m.snapMu.Unlock()
	if m.snapAt.IsZero() {
		return PartitionStatus{}, false
	}
	return m.snap, true
}

// partitionSnapshotHardStale 快照的绝对过期上限。
// 超过该上限（watcher 长时间未跑，例如 goroutine 卡死）才允许写路径做一次
// 同步兜底采样，避免陈旧结论永久生效；正常 stale（2s~30s）一律沿用旧快照。
const partitionSnapshotHardStale = 30 * time.Second

// PartitionMinority 写授权热路径判定：本节点是否处于分区少数派。
//
// 四级口径（v2.6.0 A-7 修订）：
//  1. 快照新鲜（未超过 maxAge）→ 直接返回快照结论，零 IO；
//  2. 快照过期但未超 hardStale → **仍沿用旧快照返回**，不阻塞写路径
//     （v2.6.0 A-7 核心修复：原实现在"过期且 busy=false"时由调用者同步
//     采样，而 watcher 刷新从不置 busy，导致写热路径频繁真实探活）；
//  3. 快照过期且超 hardStale，或从未采样 → 由一个调用者做同步兜底采样
//     （探活本身已按 partitionProbeTimeout 并行收敛，最坏 800ms）；
//  4. 从未采样但有刷新者 → known=false，调用方放行，保持零回归。
func (m *Manager) PartitionMinority(maxAge time.Duration) (minority bool, known bool) {
	if maxAge <= 0 {
		maxAge = PartitionSnapshotTTL
	}

	m.snapMu.Lock()
	ps, at, has := m.snap, m.snapAt, !m.snapAt.IsZero()
	age := time.Duration(0)
	if has {
		age = time.Since(at)
	}
	fresh := has && age <= maxAge
	hardStale := has && age > partitionSnapshotHardStale
	busy := m.snapBusy
	claim := (hardStale || !has) && !busy
	if claim {
		m.snapBusy = true
	}
	m.snapMu.Unlock()

	if fresh {
		return !ps.MajorityOK, true
	}
	if has && !hardStale {
		// 过期但未超硬上限：沿用旧快照，写路径零 IO。
		return !ps.MajorityOK, true
	}
	if has && busy {
		// 已超硬上限但别人正在刷新：沿用旧快照，不排队等采样。
		return !ps.MajorityOK, true
	}
	if !has && busy {
		// 无任何快照且别人正在采样：放行，避免启动期误拒。
		return false, false
	}

	ps = m.PartitionStatus()

	m.snapMu.Lock()
	m.snap = ps
	m.snapAt = time.Now()
	m.snapBusy = false
	m.snapMu.Unlock()

	return !ps.MajorityOK, true
}

// PartitionSnapshotAge 返回距上次采样的时长；从未采样返回 -1。
// 供 SHOW / 诊断口径使用。
func (m *Manager) PartitionSnapshotAge() time.Duration {
	m.snapMu.Lock()
	defer m.snapMu.Unlock()
	if m.snapAt.IsZero() {
		return -1
	}
	return time.Since(m.snapAt)
}
