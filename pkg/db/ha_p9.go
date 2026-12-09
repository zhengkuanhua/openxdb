package db

// P9（D4.5 Phase 9 / 候选 B）：NEW-1 与 T3 同源的集群轨归属纪元收口。
//
// 缺陷（D4.5 §6 / Phase7 复测）：写路径的 masterEpoch 只由复制轨
// （StartReplication / PromoteToMaster）推进。纯集群轨（no replication）没有
// 升主动作，masterEpoch 恒 0，AllowWrite 的 masterEpoch>0 判定永不成立 →
//   - T3：分区期少数派节点（旧主）写入不受 epoch fencing 约束；
//   - NEW-1：节点重启装载旧 m:regions 视图后仍认为自己是 owner（local=true），
//     陈旧写覆盖多数派新 owner 已确认的数据。
//
// 修复（集群轨归属纪元 cluster term，与 clusterEpoch 同源单调）：
//  1. 授予：节点经 failover 接管（REGION_PUSH ClaimOwner）或权威全量路由视图
//     确认本机持有 region 时，记 clusterOwnTerm=term，并把已知纪元 clusterTerm
//     推到该 term——集群轨由此获得可比较的"授权纪元"。
//  2. 收回：权威全量视图（Authoritative=true）显示本机不再持有任何 region 时，
//     置 clusterOwned=false（归属在更高纪元被取代）。
//  3. 持久化：clusterTerm / clusterOwnTerm / clusterOwned 落盘 cluster_term.meta。
//     重启装载后若此前仍持有归属，先置 clusterPend=true：归属待权威视图确认，
//     确认前 AllowWrite 拒绝写入（ErrOwnershipPending）。
//  4. 拦截：AllowWrite 在 clusterOwnTerm>0 时按"待确认"与"已收回"两种状态拒绝
//     写入（ErrOwnershipPending / ErrFenced），陈旧主与重启旧视图由此无法写入。
//
// 与既有能力的关系：本文件不修改 DB.AllowWrite 的复制轨分支（masterEpoch /
// epoch 判定原样保留），不修改 T3 的多数派 fencing（sql.clusterFenceCheck）与
// 0303c13 的 region 视图未确认栅栏（sql.regionOwnerFence），只在其上补齐
// 集群轨归属纪元这一缺失环节。

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// ErrOwnershipPending 重启后归属尚未被权威路由视图确认，拒绝写入。
// 语义区别于 ErrFenced 的"已被更高纪元取代"：这是"归属状态未知，先拒写直到
// 确认"，用于封住 NEW-1 的"重启后按旧视图抢先写"窗口。
var ErrOwnershipPending = fmt.Errorf("%w: region ownership unconfirmed after restart", ErrFenced)

// ErrRegionViewMissing v2.0.3：目标 region 在本机路由视图中缺失（本机无法
// 判定其归属）。语义独立于 ErrFenced：这里既不是"归属被更高纪元收回"，也
// 不是"重启待确认"，而是"本机视图不全，需要先补齐路由视图再转发"。
//
// 缺陷背景（v2.0.2 真机复验）：node-c 的 cluster_term.meta 持久化为旧纪元
// owned=0（clusterNonOwner && clusterOwnTerm>0），本地路由视图又缺新建表的
// region 条目，写路径一路退到节点级 clusterOwnershipFenceLocked，把"视图缺失"
// 误报成 "cluster ownership revoked"——错误归因指向归属，实际是视图同步问题，
// 且该错误不可通过重新授权修复。
var ErrRegionViewMissing = fmt.Errorf("db: target region missing from local route view")

// clusterOwnershipFenceLocked 集群轨归属 fencing（调用方须持有 epochMu）。
//   - 重启后归属待权威视图确认（clusterPend）：拒绝，避免按旧视图抢先写——
//     该分支不要求 clusterOwnTerm>0，因为"从未经过 failover 授权、但本地视图
//     仍持有 region"的重启节点正是 NEW-1 的陈旧主（Phase7 实测 A 重启后
//     owner=A/local=true 仍可写）；
//   - 从未获得过归属纪元（clusterOwnTerm==0）：放行（单机/从未持归属的节点零回归）；
//   - 归属已被权威视图收回（!clusterOwned）：拒绝，本节点为陈旧主。
func (d *DB) clusterOwnershipFenceLocked() error {
	if d.clusterPend {
		d.conflictCount++ // 数据冲突标记：重启未确认期写尝试被拒
		return fmt.Errorf("%w: cluster term %d, awaiting authoritative route view", ErrOwnershipPending, d.clusterOwnTerm)
	}
	if d.clusterOwnTerm == 0 {
		return nil
	}
	if !d.clusterOwned {
		d.conflictCount++ // 数据冲突标记：陈旧主写尝试被 fence
		return fmt.Errorf("%w: cluster ownership revoked at term %d (known term %d)", ErrFenced, d.clusterOwnTerm, d.clusterTerm)
	}
	return nil
}

// SetLocalRegionOwner 装配"本机是否为写目标 region 当前 owner"判定（
// db.StartCluster 调用，装配 SQL 侧按路由视图裁决的实现）；传 nil 表示无法
// 判定归属，归属 fence 退回节点级判定（v1.20.x 行为，零回归）。
//
// v1.21.0 NEW-3：归属 fence 下沉 region 粒度。节点级 clusterOwned 只回答
// "本节点在集群里是否仍持有任一 region 归属"，非 owner 节点（历史误授后被
// 权威视图收回，如真机 node-c）用它拦写会把"目标 region 归属其它节点、本机
// 仅做 2PC 转发"的写一并拦死，且重启后依旧（cluster_term.meta 持久化
// owned=0），形成永久 fence。
func (d *DB) SetLocalRegionOwner(fn func(rid uint64) (owned, known bool)) {
	d.regionOwnerMu.Lock()
	defer d.regionOwnerMu.Unlock()
	d.localRegionOwner = fn
}

// clusterOwnershipFenceRegion 集群轨归属 fencing（region 粒度，NEW-3）。
//
// 判定口径：
//   - 归属可判定且目标 region 属于其它节点（known && !owned）→ 放行：该类写
//     不在本机落盘，由 SQL 层 region 级栅栏（regionOwnerFence / 写路由强制）
//     与分区少数派 fence（clusterFenceCheck）负责，本机节点级归属状态与之无关；
//   - 归属可判定且目标 region 属于本机（owned）→ 按节点级归属一致性/纪元校验
//     （clusterOwnershipFenceLocked，保持 P9 契约：授予可写、权威收回后 ErrFenced、
//     重启待确认 ErrOwnershipPending）；
//   - 归属不可判定（未装配判定器 / region 未指派 / owner 不在注册表 / 隐式单
//     region）→ 沿用节点级判定，保守拒写，避免口径放宽后出现静默本地写。
func (d *DB) clusterOwnershipFenceRegion(rid uint64) error {
	if fn := d.localRegionOwnerFn(); fn != nil {
		owned, known := fn(rid)
		if known && !owned {
			return nil
		}
		// v2.0.6：归属已确认属本机 → region 粒度事实成立，不再套用节点级
		// "是否仍持有任一 region"（clusterOwned）判定。
		//
		// 缺陷背景（真机 192.168.100.201 v1.14 复测）：该节点被自动平衡迁空全部
		// 显式 region 后成为纯转发节点（权限收回，clusterOwnTerm>0 且
		// clusterOwned=false）。运行期新建表的隐式整表 region（rid=tableID|1<<63）
		// 归属由确定性规则判给该节点并经权威视图下发（SQL 侧已判定
		// owned=true/known=true），但这里先前一律落回 clusterOwnershipFenceLocked
		// 的"归属已收回"分支，写请求被 ErrFenced 拒绝，该表在全集群不可写。
		//
		// 收口口径：region 归属本机时只保留重启待确认（clusterPend，ErrOwnershipPending）
		// 这一层拦截，其余交给复制轨判定（copyTrackWriteFenceLocked）；
		// "归属已被收回"只描述"本机不再持有任何显式 region"，与"本机正是该
		// 隐式整表 region 的 owner"并不矛盾，不能据此拒写自己的 region。
		// 陈旧主防护未被削弱：显式 region 被权威视图收回后 routeDecision 不再
		// 返回 routeLocalOwned，owned 即为 false，仍按下方节点级判定拒写。
		if known && owned {
			// 仅隐式整表 region（rid = tableID|1<<63）适用本放行：
			// "本机不再持有任何显式 region"（clusterOwned=false）与该表归属本机
			// 并不矛盾——语义边界由 sharding.IsImplicitRegionID 限定。
			// 显式 region 的归属被权威视图收回后仍按节点级判定拒写（零回归，
			// 见 TestNew3OwnedRegionRevokedStillFenced / TestV2020NonOwnerStillFencedForLocalRegion）。
			if sharding.IsImplicitRegionID(storage.ID(rid)) {
				if d.clusterPend {
					d.conflictCount++
					return fmt.Errorf("%w: cluster term %d, awaiting authoritative route view",
						ErrOwnershipPending, d.clusterOwnTerm)
				}
				return d.copyTrackWriteFenceLocked()
			}
		}
		// v2.0.3 转发短路：本机为纯转发节点（集群轨曾授予归属后被权威视图收回，
		// 持久化 owned=0）且本机路由视图缺该 region 条目时，归属不可判定。
		// 该节点不可能是该 region 的陈旧主（它从未在本机持有该 region 数据），
		// 因此不能落回节点级 revoked 判定——那会把"视图缺失"误报成
		// "cluster ownership revoked"，误导排障且无法靠重新授权解除。
		// 这里返回独立的 ErrRegionViewMissing（仍拒本地写，绝不静默落盘），
		// 由 SQL 层据此触发路由视图补齐后转发给真实 owner。
		if !known && d.forwardOnlyLocked() {
			return fmt.Errorf("%w: region %d unknown on this forward-only node (cluster term %d, known term %d)",
				ErrRegionViewMissing, rid, d.clusterOwnTerm, d.clusterTerm)
		}
	}
	return d.clusterOwnershipFenceLocked()
}

// forwardOnlyLocked 本机是否为"纯转发节点"（调用方须持有 epochMu）。
//
// 定义与 v2.0.2 写 fence 豁免条件严格一致：集群轨曾授予过归属（clusterOwnTerm>0）、
// 当前已被权威视图收回（!clusterOwned）、且运行期标记 clusterNonOwner 已置位，
// 并且不处于重启待确认窗口（clusterPend）。这类节点（真机 node-c）不持有任何
// region，写请求全部靠转发给真实 owner 完成。
func (d *DB) forwardOnlyLocked() bool {
	v := d.clusterNonOwner && d.clusterOwnTerm > 0 && !d.clusterOwned && !d.clusterPend
	// v2.0.4：同步无锁镜像，供 ForwardOnlyNode 在 epochMu 被本 goroutine 复用时读取。
	d.forwardOnlyMirror.Store(v)
	return v
}

// ForwardOnlyNode 对外暴露"本机是否为纯转发节点"判定（实现方为 db.DB）。
//
// v2.0.3：SQL 写路由需要据此区分"显式 region 但本地视图缺条目"——普通节点
// 缺条目按旧行为保守处理（零回归），纯转发节点缺条目则必须判定为归属未知
// （不可本地写），并触发一次权威路由视图补齐后按远端归属转发。
// v2.0.4：本方法会在写路径内部被重入调用（SQL routeDecision 判隐式 region 归属时，
// 上层 regionOwnershipFence → AllowWriteRegion 已持有 epochMu），此时直接 Lock 会自死锁。
// 因此改为：能取到锁则以最新状态计算并刷新镜像；取不到锁说明状态正由当前调用链持有，
// 直接返回最近一次镜像值（宁可退回保守判定，也不阻塞写路径）。
func (d *DB) ForwardOnlyNode() bool {
	if !d.epochMu.TryLock() {
		return d.forwardOnlyMirror.Load()
	}
	v := d.forwardOnlyLocked()
	d.epochMu.Unlock()
	return v
}

// localRegionOwnerFn 取当前装配的 region 归属判定器（未装配返回 nil）。
func (d *DB) localRegionOwnerFn() func(rid uint64) (owned, known bool) {
	d.regionOwnerMu.RLock()
	defer d.regionOwnerMu.RUnlock()
	return d.localRegionOwner
}

// loadClusterTermMeta 装载 cluster_term.meta（Open 时调用，紧接 loadEpochMeta）。
// 文件缺失 = 从未获得集群轨归属（零回归）；内容损坏按零值处理（不阻断启动）。
func (d *DB) loadClusterTermMeta() {
	if d.clusterTermFilePath == "" {
		return
	}
	b, err := os.ReadFile(d.clusterTermFilePath)
	if err != nil {
		return
	}
	var term, own uint64
	var owned, pending int
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) != 2 {
			continue
		}
		v, perr := strconv.ParseUint(fields[1], 10, 64)
		if perr != nil {
			continue
		}
		switch fields[0] {
		case "term":
			term = v
		case "own":
			own = v
		case "owned":
			owned = int(v)
		case "pending":
			pending = int(v)
		}
	}
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	d.clusterTerm = term
	d.clusterOwnTerm = own
	d.clusterOwned = owned == 1
	// 重启前仍持有归属：先按"待确认"处理，等权威路由视图确认（NEW-1 关键）。
	// 上一次运行已确认收回的（owned=0 且 own>0）保持收回，重启后仍拒绝写入。
	d.clusterPend = d.clusterOwned || pending == 1
	// v2.0.3 启动即识别纯转发节点：落盘的 owned=0 且 own>0 就是"集群轨曾授予
	// 归属、后被权威视图收回"的持久化结果，语义与 NoteOwnershipView 收到
	// authoritative && !selfOwns 完全一致。此前只能等权威视图帧到达才置位
	// clusterNonOwner——真机 node-c 重启后权威视图未到达（本地也无该 region
	// 路由），标记一直为 false，节点级 revoked 判定把"视图缺失"误报成
	// "cluster ownership revoked"，且永远无法靠重新授权解除。
	if !d.clusterOwned && d.clusterOwnTerm > 0 {
		d.clusterNonOwner = true
	}
	if own > d.epoch {
		d.persistEpochLocked(own) // 归属纪元与已知最大 epoch 同源单调，取并集
	}
	// v2.0.4：启动装载直接改字段（不经过 forwardOnlyLocked），此处补刷无锁镜像，
	// 保证重启后首帧权威视图到达前，SQL 侧读到的纯转发判定即为最新值。
	d.forwardOnlyMirror.Store(d.clusterNonOwner && d.clusterOwnTerm > 0 && !d.clusterOwned && !d.clusterPend)
}

// persistClusterTermLocked 落盘集群轨归属纪元状态（尽力而为；调用方须持有
// epochMu）。失败仅影响重启后的 fencing 下限，不阻断运行期判定。
func (d *DB) persistClusterTermLocked() {
	if d.clusterTermFilePath == "" {
		return
	}
	body := fmt.Sprintf("term %d\nown %d\nowned %d\npending %d\n",
		d.clusterTerm, d.clusterOwnTerm, boolToInt(d.clusterOwned), boolToInt(d.clusterPend))
	if err := os.WriteFile(d.clusterTermFilePath, []byte(body), 0o644); err != nil {
		log.Printf("db: persist cluster term meta failed: %v", err)
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// NoteOwnershipView 集群轨归属纪元推进入口。
//
// 由 cluster.Server 在应用完路由视图/数据装载消息后回调（db.StartCluster 经
// SetOwnershipNotify 装配），承载 failover 接管、重启刷新、增量广播三类路径。
//   - term：消息携带的集群纪元（0 = 源端无纪元信息，只学归属不推进纪元）；
//   - selfOwns：本次应用后本节点是否仍持有任一 region 归属；
//   - authoritative：是否为权威全量视图——只有此类视图才能据"本机不再持有
//     任何 region"判定归属被收回（增量广播只含本次变更条目，不得据此收回，
//     否则会误 fence 仍持有其它 region 的节点）。
//
// 语义：
//   - term 单调推进（取并集，回退的陈旧消息不降低已知纪元）；
//   - 授予：selfOwns 时 clusterOwnTerm 取 max(term, 现值)，clusterOwned=true，
//     并解除重启后的"待确认"状态；
//   - 收回：authoritative && !selfOwns && 此前持有 → clusterOwned=false，
//     写路径随即被 ErrFenced 拒绝（陈旧主/重启旧视图不能再写）；
//   - 任何在线归属消息都会解除"待确认"，避免重启后永久只读。
func (d *DB) NoteOwnershipView(term uint64, selfOwns, authoritative bool) {
	d.epochMu.Lock()
	if term > d.clusterTerm {
		d.clusterTerm = term
	}
	prevPend := d.clusterPend
	d.clusterPend = false
	var granted, revoked bool
	if selfOwns {
		grant := term
		if grant < d.clusterOwnTerm {
			grant = d.clusterOwnTerm // 归属纪元不回退（更大 term 的消息可前进）
		}
		if grant != d.clusterOwnTerm || !d.clusterOwned {
			granted = true
		}
		d.clusterOwnTerm = grant
		d.clusterOwned = true
		d.clusterNonOwner = false
		if grant > d.epoch {
			d.persistEpochLocked(grant)
		}
	} else if authoritative {
		if d.clusterOwned {
			d.clusterOwned = false
			revoked = true
		}
		// v2.0.2：权威视图确认本机不持有任何 region（含"从未持有"的纯转发节点，
		// 如真机 node-c）。复制轨只读降级/陈旧主判定此后不再适用（见
		// copyTrackWriteFenceLocked）；本机落盘仍受 region 粒度归属 fence 约束。
		d.clusterNonOwner = true
	}
	d.persistClusterTermLocked()
	ownTerm, known := d.clusterOwnTerm, d.clusterTerm
	d.epochMu.Unlock()

	if prevPend {
		log.Printf("db: cluster term %d: ownership confirmed by route view (self_owns=%v)", known, selfOwns)
	}
	if granted {
		log.Printf("db: cluster term %d: region ownership granted to local node (own_term=%d)", known, ownTerm)
	}
	if revoked {
		log.Printf("db: cluster term %d: local ownership revoked (own_term=%d) -> write path fenced", known, ownTerm)
	}
}

// noteRestartOwnershipView 重启装载后判定归属是否处于"待权威视图确认"（在
// StartCluster 装配完路由视图后调用）。
//
// NEW-1 陈旧主的直接成因：节点重启后沿用磁盘上的旧 m:regions 快照（owner=本机、
// local=true），在没有任何权威视图确认的情况下继续接受写入，覆盖多数派新
// owner 已确认的数据。因此只要满足下列任一条件即置 clusterPend：
//   - 磁盘记录"重启前仍持有归属"（见 loadClusterTermMeta）；
//   - 本地路由视图显示本机仍持有 region，且集群里存在其它节点（另有权威源）。
//
// 单节点集群（peerCount==0）本地视图即最终视图，不置 pending（零回归）。
func (d *DB) noteRestartOwnershipView(selfOwns bool, peerCount int) {
	d.epochMu.Lock()
	should := (d.clusterOwned && d.clusterOwnTerm > 0) || (selfOwns && peerCount > 0)
	if should && !d.clusterPend {
		d.clusterPend = true
		d.persistClusterTermLocked()
		log.Printf("db: cluster order: restart ownership pending authoritative view (self_owns=%v peers=%d own_term=%d)",
			selfOwns, peerCount, d.clusterOwnTerm)
	}
	d.epochMu.Unlock()
}

// ConfirmOwnershipLocal 单节点/无权威源场景下确认本机归属（解除"待确认"）。
//
// 重启节点在无从拉取权威视图时（单节点集群），本地视图即最终视图，不能永久
// 停留在"待确认"导致只读。由 db.refreshRouteViewFromPeers 的单节点分支调用。
func (d *DB) ConfirmOwnershipLocal() {
	d.epochMu.Lock()
	was := d.clusterPend
	d.clusterPend = false
	own := d.clusterOwnTerm
	if was {
		d.persistClusterTermLocked()
	}
	d.epochMu.Unlock()
	if was {
		log.Printf("db: cluster order: no peer to confirm ownership, accept local view (own_term=%d)", own)
	}
}

// ClusterTerm 返回本节点已知最新集群轨归属纪元（0 = 无纪元信息）。
func (d *DB) ClusterTerm() uint64 {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.clusterTerm
}

// ClusterOwnTerm 返回本节点获授权持有归属的纪元（0 = 从未授权）。
func (d *DB) ClusterOwnTerm() uint64 {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.clusterOwnTerm
}

// ClusterOwned 返回本节点当前是否仍持有集群轨 region 归属。
func (d *DB) ClusterOwned() bool {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.clusterOwned
}

// OwnershipPending 返回重启后归属是否仍待权威视图确认。
func (d *DB) OwnershipPending() bool {
	d.epochMu.Lock()
	defer d.epochMu.Unlock()
	return d.clusterPend
}
