package sql

// v2.1.1 D1-R 周期性 catalog 全局对齐。
//
// 背景（KNOWN_LIMITATIONS / v2.1.0 D1 修复的残留缺口）：
// D1 修复后，节点离线期与"加入晚于建库"两种场景都能靠 HandleNodeUp 追赶补齐库目录；
// 但 HandleNodeUp 只在心跳判定 DOWN→UP 首次转换时触发。节点**短重启**（停机时长小于
// 心跳超时、未产生 DOWN 事件）回来时，其它节点从未观察到它离线，因此不会为它触发
// 一次追赶——该节点上就会长期缺失历史库目录，直到下一次真正的 DOWN→UP 或人工介入。
//
// 本文件的做法：每个节点按固定间隔做一次"尽力而为"的全局对齐——先重放积压的 DDL
// 广播，再向每个在线对端出向补齐（本端有、对端缺的库），最后向同一批对端入向拉取
// （v2.1.2 D1-R-2：本端缺、对端有的库）。它不依赖任何节点状态变化事件，因此短重启
// 场景由"其余健康节点"在下一个 tick 内自然覆盖（各自把库推给回来的节点）；反过来，
// "只有本节点缺库、对端都把本节点判 DOWN 或对端不跑对齐"的场景由入向拉取在**本节点
// 自己**的 tick 内自愈——运维直觉"哪台缺就调哪台"因此成立。
//
// 语义边界（与 D1 保持一致，不扩大）：
//   - 只做 create 补齐，不做删除对齐——远端多出来的库不会被本节点抹掉；
//   - 幂等：对端已存在的库在 apply 侧空操作，不产生写放大；
//   - 入向拉取带摘要比对前置（v2.1.2 D1-R-2）：两端库名集合一致时对端只回摘要命中、
//     不回全量目录，稳定态因此不产生全量条目传输、不产生写入、无错误；
//   - 单机（mgr == nil 或无远端节点）零触发、零 pending；
//   - 失败不阻断主流程，失败条目落 pending 由下一轮 tick 重试；入向失败不影响出向。

import (
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultCatalogAlignInterval 周期库目录对齐默认间隔（v2.1.1 D1-R）。
//
// 取值权衡：库目录条目数极少（通常 1~5 个），单轮成本是"每对端 N 次短连接推送 +
// 对端幂等空操作"，量级远小于心跳本身；60s 足以把短重启造成的可见性缺口压缩到
// 一分钟内，又不会在数百节点规模下放大 RPC 压力。
const DefaultCatalogAlignInterval = 60 * time.Second

// CatalogAlignIntervalEnv 覆盖周期对齐间隔的环境变量（单位：秒，0 表示关闭）。
const CatalogAlignIntervalEnv = "OPENXDB_CATALOG_ALIGN_INTERVAL"

// CatalogAlignIntervalFromEnv 返回生效的周期对齐间隔；0 表示关闭周期对齐。
//
// 未设置或非法值回落到 DefaultCatalogAlignInterval；0 显式关闭（用于需要完全静态
// catalog 的部署，以及"只想靠事件驱动"的回归场景）。
func CatalogAlignIntervalFromEnv() time.Duration {
	raw := os.Getenv(CatalogAlignIntervalEnv)
	if raw == "" {
		return DefaultCatalogAlignInterval
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return DefaultCatalogAlignInterval
	}
	if n == 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

// catalogAlignStats 周期对齐的最近一次观测值（供测试与运维诊断读取）。
type catalogAlignStats struct {
	runs       int64
	lastRun    time.Time
	lastNodes  int
	lastPushes int
	lastErr    error
}

// catalogAligner 驱动周期对齐的后台循环。
type catalogAligner struct {
	e        *Executor
	interval time.Duration
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once

	mu    sync.Mutex
	stats catalogAlignStats
}

// StartCatalogAlign 启动周期库目录对齐，返回实际生效的间隔。
//
// interval <= 0 表示不启动（关闭），重复调用幂等：已启动时保留首个间隔，仅返回当前值。
func (e *Executor) StartCatalogAlign(interval time.Duration) time.Duration {
	if interval <= 0 {
		return 0
	}
	e.mu.Lock()
	if e.aligner != nil {
		cur := e.aligner.interval
		e.mu.Unlock()
		return cur
	}
	a := &catalogAligner{
		e:        e,
		interval: interval,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	e.aligner = a
	e.mu.Unlock()
	go a.loop()
	return interval
}

// StopCatalogAlign 停止周期对齐并等待循环退出；未启动时为空操作。
func (e *Executor) StopCatalogAlign() {
	e.mu.Lock()
	a := e.aligner
	e.aligner = nil
	e.mu.Unlock()
	if a == nil {
		return
	}
	a.stopOnce.Do(func() { close(a.stopCh) })
	<-a.doneCh
}

// CatalogAlignRuns 返回周期对齐已执行的轮次（测试用于校验后台循环真的在跑/已停）。
func (e *Executor) CatalogAlignRuns() int64 {
	e.mu.Lock()
	a := e.aligner
	e.mu.Unlock()
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stats.runs
}

// CatalogAlignLast 返回最近一轮对齐的观测值（节点数、推送条目数、错误）。
func (e *Executor) CatalogAlignLast() (nodes int, pushes int, err error) {
	e.mu.Lock()
	a := e.aligner
	e.mu.Unlock()
	if a == nil {
		return 0, 0, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stats.lastNodes, a.stats.lastPushes, a.stats.lastErr
}

func (a *catalogAligner) loop() {
	// v2.1.2 D1-R-1 补充：启动（或运行期首次拉起 aligner）先立即对齐一轮，
	// 不等首个 ticker 周期。真机复验发现：短重启节点从进程起来到首个 tick 之间
	// （最长一个间隔，默认 60s）既不会主动把"本地残留的已删库"推出去被拒绝，
	// 也不会收到回推的 drop，这段窗口里已删库对连到该节点的客户端仍然可见。
	// 首帧对齐把这段窗口压到"进程就绪后立刻一轮"，与 D1-R-2 入向拉取互补。
	a.tick()
	tk := time.NewTicker(a.interval)
	defer tk.Stop()
	defer close(a.doneCh)
	for {
		select {
		case <-a.stopCh:
			return
		case <-tk.C:
			a.tick()
		}
	}
}

func (a *catalogAligner) tick() {
	nodes, pushes, err := a.e.AlignCatalogOnce()
	a.mu.Lock()
	a.stats.runs++
	a.stats.lastRun = time.Now()
	a.stats.lastNodes = nodes
	a.stats.lastPushes = pushes
	a.stats.lastErr = err
	a.mu.Unlock()
}

// CatalogAlignPulls 返回最近一轮 AlignCatalogOnce 的入向拉取观测值
// （从对端回填的库条数、被本地墓碑拒绝的条数）。v2.1.2 D1-R-2 新增。
func (e *Executor) CatalogAlignPulls() (added int, rejects int) {
	return int(atomic.LoadInt64(&e.pullAdded)), int(atomic.LoadInt64(&e.pullRejects))
}

// CatalogAlignPullTraffic 返回入向拉取的**累计**流量观测（v2.1.2 D1-R-2）：
// fetches 为发起的 CATALOG_PULL 次数，digestHits 为其中"摘要一致、未回传条目"
// 的次数，entries 为对端实际回传的库条目总数。
//
// 稳定态判据：多轮 tick 之间 entries 零增长、digestHits 与 fetches 同步增长，
// 即每轮只做一次摘要比对而不搬运全量目录。
func (e *Executor) CatalogAlignPullTraffic() (fetches int, digestHits int, entries int) {
	return int(atomic.LoadInt64(&e.pullFetches)),
		int(atomic.LoadInt64(&e.pullDigestHits)),
		int(atomic.LoadInt64(&e.pullEntries))
}

// AlignCatalogOnce 执行一轮全局对齐：重放积压 DDL，先向每个在线远端节点出向补齐
// 库目录（D1-R），再把"只有本节点缺"的库从对端入向拉取回来（D1-R-2）。
//
// 顺序按排期 §4 固定为"先出向、再入向"：
//   - 出向先行，保证本轮内本地已知的库先推出去（对端缺库时本节点是供方）；
//   - 入向在后，本端缺库在本轮末自愈，且不会把"刚拉回来的库"在同一轮又推回去
//     造成一次多余往返；
//   - 两条通道在同一轮内共享同一批在线节点，不额外增加 tick 次数。
//
// 返回本轮触及的在线远端节点数与成功推送的库条目数；首个错误一并返回，但不会中断
// 对其它节点的处理（尽力而为，失败条目已落 pending 等下一轮）。
//
// 入向拉取失败不并入返回错误（出向语义保持不变）：对端可能是未装配快照回调的老版本
// 节点，拉取能力缺失属于降级而非对齐失败，出向通道仍然覆盖；同理，入向失败也绝不
// 阻断下一节点的出向补齐。拉取观测值见 CatalogAlignPulls / CatalogAlignPullTraffic。
func (e *Executor) AlignCatalogOnce() (int, int, error) {
	e.mu.Lock()
	mgr := e.mgr
	e.mu.Unlock()
	if mgr == nil || !mgr.HasRemoteNodes() {
		return 0, 0, nil
	}
	// 先收敛积压广播：短重启节点回来前积压的 create 在这里落地，
	// 避免等到下一轮才被重放。
	if _, err := e.ReplayPendingDDL(); err != nil {
		return 0, 0, fmt.Errorf("catalog align: replay pending ddl: %w", err)
	}
	// v2.1.2 D1-R-1：顺带回收过期墓碑（默认 24h）。失败不阻断对齐——墓碑多留一轮
	// 只让裁决更保守，不影响正确性。
	_, _ = e.PruneDBTombstones(DefaultDBTombstoneTTL, time.Now())
	nodesTouched, pushes := 0, 0
	pulled, pullRejects := 0, 0
	// 本端库目录摘要每轮只算一次：入向拉取对每个对端都用同一份摘要做前置比对，
	// 避免"节点数 × 快照事务"的重复读（v2.1.2 D1-R-2）。
	localDigest := e.localCatalogDigest()
	var firstErr error
	for _, n := range mgr.ListNodes() {
		if n.ID == "" || n.ID == e.selfID || mgr.IsDown(n.ID) {
			continue
		}
		nodesTouched++
		// ① 出向补齐（D1-R）：把本地掌握、对端缺失的库推过去。
		c, err := e.syncDatabaseCatalogToNode(n.ID)
		pushes += c
		if err != nil && firstErr == nil {
			firstErr = err
		}
		// ② 入向补齐（D1-R-2）：把"只有本节点缺"的库从对端要回来。
		// 拉取失败只降级（对端可能未装配快照回调 / 老版本不识别摘要），
		// 不并入出向错误语义，也不影响本循环后续节点的出向补齐。
		added, rejects, _ := e.pullDatabaseCatalogFromNodeWithDigest(n.ID, localDigest)
		pulled += added
		pullRejects += rejects
	}
	atomic.StoreInt64(&e.pullAdded, int64(pulled))
	atomic.StoreInt64(&e.pullRejects, int64(pullRejects))
	return nodesTouched, pushes, firstErr
}
