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

// electionConsensus 取已装配的选举状态机（未装配返回 nil）。
func (d *DB) electionConsensus() *cluster.ConsensusState {
	if d == nil || d.ClusterSrv == nil {
		return nil
	}
	return d.ClusterSrv.Consensus()
}

// SetElectionHardening 按开关串装配 P3 选举强化（ha_election_*）。
//
// 空串或全关时等价于关闭：只把开关写回状态机并清掉角色外的 P3 副作用
// （看门狗与回调由调用方负责停止），不要求集群已启动。
// 至少一个开关打开时要求已启动集群并装配了选举状态机，否则返回明确错误——
// 不做静默降级，避免"开关开了但没生效"。
func (d *DB) SetElectionHardening(spec string) error {
	flags, err := ParseElectionFlags(spec)
	if err != nil {
		return err
	}
	return d.SetElectionFlags(flags)
}

// SetElectionFlags 以结构体形式装配开关（测试与程序化调用入口）。
func (d *DB) SetElectionFlags(flags ElectionFlags) error {
	if !flags.Enabled() {
		// 全关：未装配状态机时直接成功（P1/P2 部署形态本来就可能没有状态机）。
		if cs := d.electionConsensus(); cs != nil {
			cs.SetElectionOptions(flags.Options())
			cs.SetPriority(cluster.PriorityDegraded)
		}
		return nil
	}
	cs := d.electionConsensus()
	if cs == nil {
		return errors.New("db: ha_election_* requires cluster HA configuration with consensus state (start cluster first)")
	}
	cs.SetElectionOptions(flags.Options())
	return nil
}

// ElectionHardening 返回当前生效的 P3 开关；未装配状态机时返回全关 + false。
func (d *DB) ElectionHardening() (cluster.ElectionOptions, bool) {
	cs := d.electionConsensus()
	if cs == nil {
		return cluster.DefaultElectionOptions(), false
	}
	return cs.ElectionOptions(), true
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
