package sql

// v2.6.0 P3：选举强化四开关的 SQL/config 层接线。
//
// 四个键互相独立，均为 on/off 开关，默认全 off（零行为变化）：
//   - ha_election_prevote          PreVote：选举前预投票，避免分区/落后节点
//     靠抬 term 打断健康 leader（只读探测，不改他人 term）；
//   - ha_election_priority         节点优先级：优先让 data-complete 节点当选；
//   - ha_owner_lease_self_demote   owner lease 过期立即主动自降只读（替代
//     被动 fencing，把双主窗口压到租约时长以内）；
//   - ha_fence_hardening           fencing 强化：晋升签发 fencing 令牌，
//     陈旧 owner 的写入被令牌校验拒绝。
//
// 与 ha_commit_quorum 的关系：后者管"提交何时算成功"（P2），本组键管
// "谁能当 owner、owner 失效后多快失效"（P3）。两者独立可单独开启。
//
// 接口分离说明：不复用 CommitQuorumSetter / HAConfigSetter，避免既有
// fake/桩实现被强制新增方法（与 ReplicaSwitch、ReplicationModeSetter 一致）。
// 逐键（而非整串）切换的收益：SET ha_election_prevote=on 不会把其余三个
// 已开启的开关连带清掉，符合"一个 config key 只管一件事"的语义。

import "fmt"

// ElectionHardeningSetter P3 选举强化开关的热切换接口（由 db.DB 实现并注入）。
type ElectionHardeningSetter interface {
	// SetElectionFlag 单键切换（name 为注册键名，如 ha_election_prevote），
	// 其余三个键保持现值。集群/共识状态机未装配时返回明确错误。
	SetElectionFlag(name string, on bool) error
	// ElectionFlagEnabled 报告单键当前是否生效（未装配时恒 false）。
	ElectionFlagEnabled(name string) bool
}

// SetElectionHardeningSetter 装配 P3 选举强化开关控制器（db.Open 调用；nil = 不启用）。
func (e *Executor) SetElectionHardeningSetter(s ElectionHardeningSetter) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.electionHardening = s
}

// ElectionFlagEnabled 报告指定 P3 开关是否生效（未装配恒 false）。
func (e *Executor) ElectionFlagEnabled(key string) bool {
	e.mu.Lock()
	s := e.electionHardening
	e.mu.Unlock()
	if s == nil {
		return false
	}
	return s.ElectionFlagEnabled(key)
}

// applyHaElectionFlag 解析并转发单个 P3 选举强化开关。
func applyHaElectionFlag(e *Executor, key, v string) error {
	e.mu.Lock()
	s := e.electionHardening
	e.mu.Unlock()
	if s == nil {
		return &SQLError{Msg: key + " requires cluster HA configuration (start cluster first)"}
	}
	on, err := haParseBool(v)
	if err != nil {
		return &SQLError{Msg: "invalid value for " + key + ": " + v + " (expected on/off)"}
	}
	if err := s.SetElectionFlag(key, on); err != nil {
		return &SQLError{Msg: fmt.Sprintf("%s=%s rejected: %v", key, v, err)}
	}
	return nil
}

// haElectionFlagSpec 一个 P3 开关的注册参数。
type haElectionFlagSpec struct {
	key  string
	desc string
}

// haElectionFlagSpecs SHOW CONFIG 的输出顺序即本切片顺序。
var haElectionFlagSpecs = []haElectionFlagSpec{
	{
		key: "ha_election_prevote",
		desc: "v2.6.0 P3 PreVote：选举前先做只读预投票，集群仍有健康 leader 时抑制" +
			"分区/落后节点抬 term 打断（默认 off 零回归）；需先启动集群",
	},
	{
		key: "ha_election_priority",
		desc: "v2.6.0 P3 节点优先级：投票裁决按优先级裁决，data-complete 节点优先当选，" +
			"降级节点优先级回退（默认 off 零回归）；需先启动集群",
	},
	{
		key: "ha_owner_lease_self_demote",
		desc: "v2.6.0 P3 owner lease 主动自降级：租约过期即自降只读（不再等写请求触发" +
			"惰性降级），双主窗口压到租约时长内（默认 off 零回归）；需先启动集群",
	},
	{
		key: "ha_fence_hardening",
		desc: "v2.6.0 P3 fencing 强化：晋升时签发 fencing 令牌，陈旧 owner 的写入被令牌" +
			"校验拒绝（默认 off 零回归）；需先启动集群",
	},
}

func initHAElectionSpecs() {
	for _, fs := range haElectionFlagSpecs {
		key := fs.key
		configSpecs = append(configSpecs,
			&configSpec{
				key:  key,
				desc: fs.desc,
				def:  "off",
				apply: func(e *Executor, v string) error {
					return applyHaElectionFlag(e, key, v)
				},
				read: func(e *Executor) string {
					return boolValStr(e.ElectionFlagEnabled(key))
				},
			},
		)
	}
}

var haElectionSpecsInited = false

func ensureHAElectionSpecs() {
	if haElectionSpecsInited {
		return
	}
	haElectionSpecsInited = true
	initHAElectionSpecs()
}

func init() {
	ensureHAElectionSpecs()
}
