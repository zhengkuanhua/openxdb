package db

// v2.6.0 P3：选举强化（ha_election_*）在 db 层的接线。
//
// 对应 docs/ARCH_20261210_v2.6.0_P0一致性协议立项.md §5.4 / §6 的 P3 条目：
//   - ha_election_prevote：发起竞选前先做预投票，已知 leader 租约仍有效时不抢主，
//     避免分区恢复后无谓轮换（预投票只读，不推进 term、不落盘）；
//   - ha_election_priority：投票时按节点优先级裁决，data-complete 节点优先成为 owner
//     （优先级只影响"是否授予票"，不改多数派门槛）；
//   - ha_owner_lease_self_demote：owner lease 过期即主动自降只读（被动改主动）；
//   - ha_fence_hardening：fencing 从"收到更高 term 才降级"强化为
//     "观察到更高 term 即推进栅栏水位、旧 term 令牌立刻失效"。
//
// 四个开关**默认全关**，且互相独立。全关时本文件不改变任何既有语义：
// 不装配状态机就不报错、不开看门狗、不读优先级、CanWrite 仍是 P1 判定。
//
// 红线：不新增帧号、不改 SQL 语法、不触碰 P2 提交确认链与写路径（写路径只在
// P4 翻默认值时消费 CheckFence）。

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// errElectionSpecUnknown 无法识别的开关名（拼错开关名按开处理会造成事故，故显式报错）。
var errElectionSpecUnknown = errors.New("db: unknown election flag")

// ElectionFlags P3 选举强化的四个开关（db 层入参形态，便于配置文件/命令行拼装）。
type ElectionFlags struct {
	PreVote         bool
	Priority        bool
	LeaseSelfDemote bool
	FenceHardening  bool
}

// DefaultElectionFlags 全关：与 v2.6.0-rc.1 的 P1 语义逐字一致。
func DefaultElectionFlags() ElectionFlags { return ElectionFlags{} }

// Enabled 至少一个开关打开。
func (f ElectionFlags) Enabled() bool {
	return f.PreVote || f.Priority || f.LeaseSelfDemote || f.FenceHardening
}

// Options 转成 cluster 层的开关结构。
func (f ElectionFlags) Options() cluster.ElectionOptions {
	return cluster.ElectionOptions{
		PreVote:         f.PreVote,
		Priority:        f.Priority,
		LeaseSelfDemote: f.LeaseSelfDemote,
		FenceHardening:  f.FenceHardening,
	}
}

// String 便于日志与 KNOWN_LIMITATIONS 现场核对。
func (f ElectionFlags) String() string {
	return fmt.Sprintf("prevote=%t priority=%t lease_self_demote=%t fence_hardening=%t",
		f.PreVote, f.Priority, f.LeaseSelfDemote, f.FenceHardening)
}

// flagAliases 开关名别名表：配置里写 ha_election_prevote/prevote 都认。
var electionFlagAliases = map[string]string{
	"prevote":                    "prevote",
	"ha_election_prevote":        "prevote",
	"priority":                   "priority",
	"ha_election_priority":       "priority",
	"lease_self_demote":          "lease_self_demote",
	"ha_owner_lease_self_demote": "lease_self_demote",
	"owner_lease_self_demote":    "lease_self_demote",
	"fence_hardening":            "fence_hardening",
	"ha_fence_hardening":         "fence_hardening",
	"fencing":                    "fence_hardening",
}

// ParseElectionFlags 解析形如 "prevote=on,priority=off,fence_hardening=on" 的开关串。
//
// 空串返回全关（默认形态）。未给出的开关保持关闭；值只接受 on/off/true/false/1/0，
// 开关名或取值不可识别时返回错误——宁可直接拒绝启动，也不猜测调用方意图。
func ParseElectionFlags(spec string) (ElectionFlags, error) {
	flags := DefaultElectionFlags()
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return flags, nil
	}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return flags, fmt.Errorf("%w: %q (expected name=on|off)", errElectionSpecUnknown, part)
		}
		name := strings.ToLower(strings.TrimSpace(kv[0]))
		canon, ok := electionFlagAliases[name]
		if !ok {
			return flags, fmt.Errorf("%w: %q", errElectionSpecUnknown, name)
		}
		on, err := parseOnOff(strings.ToLower(strings.TrimSpace(kv[1])))
		if err != nil {
			return flags, fmt.Errorf("db: election flag %q: %w", name, err)
		}
		switch canon {
		case "prevote":
			flags.PreVote = on
		case "priority":
			flags.Priority = on
		case "lease_self_demote":
			flags.LeaseSelfDemote = on
		case "fence_hardening":
			flags.FenceHardening = on
		}
	}
	return flags, nil
}

// parseOnOff 只认明确取值，避免 "yes"/"1 " 之类被误判。
func parseOnOff(v string) (bool, error) {
	switch v {
	case "on", "true", "1":
		return true, nil
	case "off", "false", "0":
		return false, nil
	}
	if b, err := strconv.ParseBool(v); err == nil {
		return b, nil
	}
	return false, fmt.Errorf("invalid value %q (expected on/off)", v)
}

// electionCluster 取已装配的集群服务（未启动集群返回 nil）。
// 这是 P3 开关的"集群是否已装配"判定口径，与 SetCommitQuorum 一致。
func (d *DB) electionCluster() *cluster.Server {
	if d == nil {
		return nil
	}
	return d.ClusterSrv
}

// electionConsensus 取已装配的选举状态机（未装配返回 nil）。
func (d *DB) electionConsensus() *cluster.ConsensusState {
	if d == nil || d.ClusterSrv == nil {
		return nil
	}
	return d.ClusterSrv.Consensus()
}

// SetElectionHardening 按开关串装配 P3 选举强化（ha_election_*）。
//
// 空串或全关时等价于关闭：只把开关写回集群侧并清掉角色外的 P3 副作用
// （看门狗与回调由调用方负责停止），不要求集群已启动。
// 至少一个开关打开时要求已启动集群（StartCluster），否则返回明确错误——
// 不做静默降级，避免"开关开了但没生效"。
func (d *DB) SetElectionHardening(spec string) error {
	flags, err := ParseElectionFlags(spec)
	if err != nil {
		return err
	}
	return d.SetElectionFlags(flags)
}

// SetElectionFlags 以结构体形式装配开关（测试与程序化调用入口）。
//
// 与逐键 SetElectionFlag 的区别：本方法按"整串覆盖"语义执行，调用方未给出的
// 开关一律视为关闭（对应 ha_election_hardening 这类一次性装配串）。
func (d *DB) SetElectionFlags(flags ElectionFlags) error {
	return d.applyElectionFlags(flags)
}

// ElectionHardening 返回选举状态机上的 P3 开关；状态机未装配（P1/P2 形态）时
// 返回全关 + false。集群已起但状态机缺位时，开关由 cluster.Server 挂起，
// 需读 ElectionFlagValues 才能看到"配置上已打开"。
func (d *DB) ElectionHardening() (cluster.ElectionOptions, bool) {
	cs := d.electionConsensus()
	if cs == nil {
		return cluster.DefaultElectionOptions(), false
	}
	return cs.ElectionOptions(), true
}

// electionFlagCanon 把配置键名（含别名）映射为规范名，未识别返回错误。
func electionFlagCanon(name string) (string, error) {
	canon, ok := electionFlagAliases[strings.ToLower(strings.TrimSpace(name))]
	if !ok {
		return "", fmt.Errorf("%w: %q", errElectionSpecUnknown, name)
	}
	return canon, nil
}

// ElectionFlagValues 返回当前生效的 P3 开关快照。
// 取值优先级：已装配状态机（以状态机实际选项为准）> db 层记录值 > cluster 侧挂起值 > 全关。
func (d *DB) ElectionFlagValues() ElectionFlags {
	if cs := d.electionConsensus(); cs != nil {
		opts := cs.ElectionOptions()
		return ElectionFlags{
			PreVote:         opts.PreVote,
			Priority:        opts.Priority,
			LeaseSelfDemote: opts.LeaseSelfDemote,
			FenceHardening:  opts.FenceHardening,
		}
	}
	d.electionMu.Lock()
	pending := d.electionPending
	d.electionMu.Unlock()
	if pending != nil {
		return *pending
	}
	if srv := d.electionCluster(); srv != nil {
		if opts, ok := srv.PendingElectionOptions(); ok {
			return ElectionFlags{
				PreVote:         opts.PreVote,
				Priority:        opts.Priority,
				LeaseSelfDemote: opts.LeaseSelfDemote,
				FenceHardening:  opts.FenceHardening,
			}
		}
	}
	return DefaultElectionFlags()
}

// ElectionFlagEnabled 报告单个 P3 开关当前是否生效（键名支持别名；未识别恒 false）。
//
// 供 SQL 层 config spec 的 read 函数回显 SHOW CONFIG 使用。
func (d *DB) ElectionFlagEnabled(name string) bool {
	canon, err := electionFlagCanon(name)
	if err != nil {
		return false
	}
	flags := d.ElectionFlagValues()
	switch canon {
	case "prevote":
		return flags.PreVote
	case "priority":
		return flags.Priority
	case "lease_self_demote":
		return flags.LeaseSelfDemote
	case "fence_hardening":
		return flags.FenceHardening
	}
	return false
}

// FenceHardeningEnabled 返回 ha_fence_hardening 的生效值（v2.6.0 R2）。
//
// 与 ElectionFlagEnabled("ha_fence_hardening") 的区别：本方法只读原子快照，
// 不查状态机、不取锁，供 SQL 层写热路径（clusterFenceEnabled /
// partitionWriteFenceOn）作为配置真值兜底；两者取或，任一为真即生效。
func (d *DB) FenceHardeningEnabled() bool {
	return d.electionFenceHardening.Load()
}

// SetElectionFlag 单键切换 P3 开关（其余三个键保持现值）。
//
// 逐键而非整串切换的原因：SET ha_election_prevote=on 不应把已开启的
// ha_fence_hardening 连带关掉——一个 config key 只管一件事。
func (d *DB) SetElectionFlag(name string, on bool) error {
	canon, err := electionFlagCanon(name)
	if err != nil {
		return err
	}
	flags := d.ElectionFlagValues()
	switch canon {
	case "prevote":
		flags.PreVote = on
	case "priority":
		flags.Priority = on
	case "lease_self_demote":
		flags.LeaseSelfDemote = on
	case "fence_hardening":
		flags.FenceHardening = on
	}
	return d.applyElectionFlags(flags)
}

// applyElectionFlags 把开关应用到集群侧，并同步看门狗生命周期。
//
// 装配判定口径与 ha_commit_quorum 一致：以 ClusterSrv 非 nil 为"集群已装配"。
// 状态机（cluster.ConsensusState）缺位不算未装配——P3 之前的生产形态本来就没有
// 状态机，此时开关记录在 db 层并由 cluster.Server 挂起，待 SetConsensus 时补应用，
// 保证 SET 成功即真正生效、不静默丢弃。
func (d *DB) applyElectionFlags(flags ElectionFlags) error {
	// v2.6.0 R2：不论集群是否已装配，先把 ha_fence_hardening 的生效值落到
	// 原子快照。SQL 写入口据此在 ha_quorum_enabled=off 时也能快速拒写，
	// 不依赖 ElectionFlagSetter 的装配分支是否走过。
	d.electionFenceHardening.Store(flags.FenceHardening)
	srv := d.electionCluster()
	if srv == nil {
		d.electionMu.Lock()
		startup := d.electionStartup
		if startup || !flags.Enabled() {
			d.setElectionPendingLocked(flags)
			d.electionMu.Unlock()
			return nil
		}
		d.electionMu.Unlock()
		return errors.New("db: ha_election_* requires cluster HA configuration (start cluster first)")
	}
	d.electionMu.Lock()
	d.setElectionPendingLocked(flags)
	d.electionMu.Unlock()
	// 下发到 cluster.Server：状态机已装配则立即生效，否则登记挂起值。
	srv.SetElectionOptions(flags.Options())
	if cs := srv.Consensus(); cs != nil && !flags.Priority {
		// 优先级关闭时回降级档，避免残留 data-complete 优先级影响后续裁决。
		cs.SetPriority(cluster.PriorityDegraded)
	}
	d.syncElectionWatchdog(flags.LeaseSelfDemote)
	return nil
}

// setElectionPendingLocked 记录最近一次下发的开关（调用方持 electionMu）。
// 全关时清空，避免残留开启值。
func (d *DB) setElectionPendingLocked(flags ElectionFlags) {
	if flags.Enabled() {
		f := flags
		d.electionPending = &f
		return
	}
	d.electionPending = nil
}

// syncElectionWatchdog 按 ha_owner_lease_self_demote 当前值启停租约看门狗。
//
// 关闭态不启动任何 goroutine（零行为变化）；重复开启幂等。
// 状态机缺位时无从谈起租约过期（P1/P2 形态无 lease），不启动看门狗；
// 开关值仍记录在案，待 SetConsensus 装配后由下次应用生效。
func (d *DB) syncElectionWatchdog(on bool) {
	d.electionMu.Lock()
	stop := d.electionStop
	d.electionMu.Unlock()
	if !on {
		if stop != nil {
			stop()
			d.electionMu.Lock()
			d.electionStop = nil
			d.electionMu.Unlock()
		}
		return
	}
	if stop != nil {
		return
	}
	cs := d.electionConsensus()
	if cs == nil {
		return
	}
	stop = cs.StartLeaseWatchdog(make(chan struct{}))
	if stop == nil {
		return
	}
	d.electionMu.Lock()
	d.electionStop = stop
	d.electionMu.Unlock()
}

// beginElectionStartup 标记进入启动期配置加载（db.Open 在 LoadPersistedConfig 前调用）。
func (d *DB) beginElectionStartup() {
	d.electionMu.Lock()
	d.electionStartup = true
	d.electionMu.Unlock()
}

// endElectionStartup 标记启动期配置加载结束（db.Open 在 LoadPersistedConfig 后调用）。
func (d *DB) endElectionStartup() {
	d.electionMu.Lock()
	d.electionStartup = false
	d.electionMu.Unlock()
}

// applyPendingElectionFlags 把启动期挂起的开关补应用到刚装配好的状态机。
//
// 由 StartCluster 在 d.ClusterSrv 装配完成后调用：保证 persisted.json 里
// ha_election_*=on 的节点重启后真实生效（而不是开机即失败或静默降级）。
func (d *DB) applyPendingElectionFlags() error {
	d.electionMu.Lock()
	pending := d.electionPending
	d.electionMu.Unlock()
	if pending == nil {
		return nil
	}
	return d.applyElectionFlags(*pending)
}

// stopElectionWatchdog 停止租约看门狗（Close 调用，幂等）。
func (d *DB) stopElectionWatchdog() {
	d.syncElectionWatchdog(false)
}

// SetNodeDataComplete 声明本节点数据是否已追平（优先级裁决的事实来源）。
//
// P3 阶段"数据是否完整"由调用方声明（追赶完成/落后），尚未做自动判定；
// data-complete 节点在 ha_election_priority 开启时优先获得选票。
func (d *DB) SetNodeDataComplete(complete bool) error {
	cs := d.electionConsensus()
	if cs == nil {
		return errors.New("db: SetNodeDataComplete requires cluster HA configuration with consensus state")
	}
	if complete {
		cs.SetPriority(cluster.PriorityDataComplete)
		return nil
	}
	cs.SetPriority(cluster.PriorityDegraded)
	return nil
}

// StartElectionLeaseWatchdog 启动 owner lease 看门狗（ha_owner_lease_self_demote）。
//
// 开关未开时返回 (nil, nil)：调用方无需判断即可 defer。返回的 stop 函数把
// 看门狗停掉（可重复调用）。
func (d *DB) StartElectionLeaseWatchdog() (func(), error) {
	cs := d.electionConsensus()
	if cs == nil {
		return nil, errors.New("db: lease watchdog requires cluster HA configuration with consensus state")
	}
	if !cs.ElectionOptions().LeaseSelfDemote {
		return nil, nil
	}
	return cs.StartLeaseWatchdog(make(chan struct{})), nil
}

// CheckFence 写权判定入口（P3 只提供判定，写路径在 P4 翻默认值时接入）。
//
// FenceHardening 关闭时退化为 P1 判定（是 owner 且租约有效即可写），
// 开启时额外要求 fencing 令牌匹配且未被更高 term 抬高水位。
func (d *DB) CheckFence(epoch uint64) error {
	cs := d.electionConsensus()
	if cs == nil {
		return errors.New("db: CheckFence requires cluster HA configuration with consensus state")
	}
	return cs.CheckFence(epoch)
}
