package sql

// v2.6.0 P2：多数派提交确认开关 ha_commit_quorum。
//
// 语义：事务提交写完 binlog 后（锁外），等待"副本已应用 (term, seq)"达到
// 多数派 n/2+1 才向客户端返回成功；超时返回 COMMIT_QUORUM_TIMEOUT。
// 目标是把提交点从"owner 落盘"推进到"多数派已持久化"，实现 RPO=0。
//
// 与既有 ha_quorum_enabled 的区别：
//   - ha_quorum_enabled 管的是"升主仲裁"（谁能成为 owner）；
//   - ha_commit_quorum 管的是"提交确认"（一次提交何时算成功）。
// 两者独立，可单独开启；本开关默认 off，既有单机/集群路径零回归。
//
// 接口分离说明：不复用 HAConfigSetter，避免既有 fake/桩实现被强制新增方法
// （与 ReplicaSwitch、ReplicationModeSetter 的处理方式一致）。

import "fmt"

// CommitQuorumSetter 多数派提交确认开关的热切换接口（由 db.DB 实现并注入）。
type CommitQuorumSetter interface {
	// SetCommitQuorum 开启/关闭多数派提交确认。开启时若已存在 v2 region
	// binlog 会返回错误（v2 记录无 term/seq，无法作为确认坐标）。
	SetCommitQuorum(on bool) error
	// CommitQuorumEnabled 报告当前是否生效。
	CommitQuorumEnabled() bool
}

// SetCommitQuorumSetter 装配多数派提交确认开关控制器（db.Open 调用；nil = 不启用）。
func (e *Executor) SetCommitQuorumSetter(cq CommitQuorumSetter) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.commitQuorum = cq
}

// CommitQuorum 报告多数派提交确认是否开启（未装配恒 false）。
func (e *Executor) CommitQuorum() bool {
	e.mu.Lock()
	cq := e.commitQuorum
	e.mu.Unlock()
	if cq == nil {
		return false
	}
	return cq.CommitQuorumEnabled()
}

// applyHaCommitQuorum 解析并转发 ha_commit_quorum。
func applyHaCommitQuorum(e *Executor, v string) error {
	e.mu.Lock()
	cq := e.commitQuorum
	e.mu.Unlock()
	if cq == nil {
		return &SQLError{Msg: "ha_commit_quorum requires cluster HA configuration (start cluster first)"}
	}
	on, err := haParseBool(v)
	if err != nil {
		return &SQLError{Msg: "invalid value for ha_commit_quorum: " + v + " (expected on/off)"}
	}
	if err := cq.SetCommitQuorum(on); err != nil {
		// 例如既有 region.binlog 是 v2：把它原样透出，提示需重建 region 日志。
		return &SQLError{Msg: fmt.Sprintf("ha_commit_quorum=%s rejected: %v", v, err)}
	}
	return nil
}

func initHACommitQuorumSpec() {
	configSpecs = append(configSpecs,
		&configSpec{
			key: "ha_commit_quorum",
			desc: "v2.6.0 P2 多数派提交确认：提交写完 binlog 后等待副本已应用位点达多数派" +
				"n/2+1 才返回成功，超时回 COMMIT_QUORUM_TIMEOUT（默认 off 零回归）；" +
				"要求 region binlog 为 v3（含 term/seq），需先启动集群",
			def: "off",
			apply: func(e *Executor, v string) error {
				return applyHaCommitQuorum(e, v)
			},
			read: func(e *Executor) string {
				return boolValStr(e.CommitQuorum())
			},
		},
	)
}

var haCommitQuorumInited = false

func ensureHACommitQuorumSpec() {
	if haCommitQuorumInited {
		return
	}
	haCommitQuorumInited = true
	initHACommitQuorumSpec()
}

func init() {
	ensureHACommitQuorumSpec()
}
