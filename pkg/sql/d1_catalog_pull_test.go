package sql

// v2.1.2 D1-R-2 入向库目录补齐验收用例。
//
// 背景：D1 / D1-R-1 的目录收敛全是**出向**的（权威方把库推给对端）。
// 以下三种缺口出向覆盖不到，只能由落后节点主动索取：
//  1. 对端未跑周期对齐（老版本 / OPENXDB_CATALOG_ALIGN_INTERVAL=0 / 对端未注册本节点）；
//  2. 对端已把本节点判 DOWN，推送只落 pending，缺口被拖到下一次 DOWN→UP；
//  3. 本节点目录缺失而对端正确，没有第三方会替本节点发起推送。
//
// 覆盖点：
//  1. TestD1R2CatalogSnapshotShape：CATALOG_PULL 回执口径（含建库时刻、排除 default）；
//  2. TestD1R2PullFillsLocalGap：本节点缺失库由一轮 AlignCatalogOnce 入向补齐，且重复轮幂等；
//  3. TestD1R2PullRejectsStaleDatabase：本地墓碑优先，拉取不得绕过 D1-R-1 复活防护，
//     并向源节点回推 drop 使其收敛；
//  4. TestD1R2PullSingleNodeNoop：单机 / 自身 / 空节点 ID 零触发。

import (
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// TestD1R2CatalogSnapshotShape 校验快照口径：排除 default、带建库时刻。
func TestD1R2CatalogSnapshotShape(t *testing.T) {
	n := newD1Node(t, "node-a")
	d1Exec(t, n.e, n.e.NewSession(), "CREATE DATABASE d1r2_shape")

	snap, err := n.e.CatalogSnapshot()
	if err != nil {
		t.Fatalf("CatalogSnapshot: %v", err)
	}
	if len(snap) != 1 || snap[0].Name != "d1r2_shape" {
		t.Fatalf("CatalogSnapshot: want exactly [d1r2_shape] (default 不参与拉取), got %+v", snap)
	}
	// 建库时刻必须随目录条目落地，否则拉取方无法与墓碑裁决（会退化成"比任何墓碑都旧"）。
	if snap[0].DBCreatedAt <= 0 {
		t.Fatalf("CatalogSnapshot: want DBCreatedAt > 0 (D1-R-1 建库时刻), got %d", snap[0].DBCreatedAt)
	}
}

// TestD1R2PullFillsLocalGap 入向拉取补齐"只有本节点缺"的库。
//
// 构造关键点：库只在 B 侧建，且 B 未注册 A（B 的出向广播无对端、不会落 pending），
// 因此 A 不可能靠出向通道被动拿到该库——这正是 D1-R-2 要覆盖的缺口形态。
func TestD1R2PullFillsLocalGap(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	d1Join(t, a, b)

	// B 侧独立建库（B 无远端节点，广播空转）。
	d1Exec(t, b.e, b.e.NewSession(), "CREATE DATABASE d1r2_gap")
	if d1HasDatabase(t, a.e, "d1r2_gap") {
		t.Fatalf("precondition: A 不应已有 d1r2_gap, got %v", d1Databases(t, a.e))
	}

	nodes, pushes, err := a.e.AlignCatalogOnce()
	if err != nil {
		t.Fatalf("AlignCatalogOnce: %v", err)
	}
	if nodes != 1 {
		t.Fatalf("AlignCatalogOnce: want 1 触及节点, got %d", nodes)
	}
	// 顺序断言（排期 §4 "与出向共用同一轮，先出向再入向"）：首轮 A 侧只有 default、
	// 无库可推，因此出向推送必须为 0；若实现仍是"先入向后出向"，本库会先被拉回来
	// 再在同一轮被推出去，pushes 会是 1。pushes==0 即证明出向先于入向执行。
	if pushes != 0 {
		t.Fatalf("AlignCatalogOnce: want 出向推送 0（本轮 A 无库可推，证明出向先于入向）, got %d", pushes)
	}
	added, rejects := a.e.CatalogAlignPulls()
	if added != 1 || rejects != 0 {
		t.Fatalf("CatalogAlignPulls: want added=1 rejects=0, got added=%d rejects=%d", added, rejects)
	}
	// 入向补齐后该库在 A 侧可用（不只是 SHOW DATABASES 可见）。
	if !d1HasDatabase(t, a.e, "d1r2_gap") {
		t.Fatalf("A SHOW DATABASES: 入向拉取未补齐 d1r2_gap, got %v", d1Databases(t, a.e))
	}
	d1Exec(t, a.e, a.e.NewSession(), "USE d1r2_gap")

	// 幂等：第二轮不应重复回填，也不应把本地已有库再写一遍。
	// 第二轮 A 已持有该库，出向确实会推一次（对端已存在 → apply 侧空操作），
	// 恰好反向印证首轮 pushes==0 是顺序造成的而不是推送通道失效。
	nodes2, pushes2, err := a.e.AlignCatalogOnce()
	if err != nil {
		t.Fatalf("AlignCatalogOnce (2nd): %v", err)
	}
	if nodes2 != 1 || pushes2 < 1 {
		t.Fatalf("AlignCatalogOnce (2nd): want nodes=1 pushes>=1（出向通道生效）, got nodes=%d pushes=%d", nodes2, pushes2)
	}
	if added2, rejects2 := a.e.CatalogAlignPulls(); added2 != 0 || rejects2 != 0 {
		t.Fatalf("CatalogAlignPulls (2nd): want added=0 rejects=0, got added=%d rejects=%d", added2, rejects2)
	}
}

// TestD1R2PullRejectsStaleDatabase 本地墓碑优先：拉取不得成为复活后门。
func TestD1R2PullRejectsStaleDatabase(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	d1Join(t, a, b)

	// B 侧仍有该库（B 未注册 A，删除前的广播到不了 A）。
	d1Exec(t, b.e, b.e.NewSession(), "CREATE DATABASE d1r2_ghost")

	// A 侧留下本地墓碑：模拟"该库在 A 已被删除"的历史。远端 drop 即使本地无库
	// 也会落墓碑（D1-R-1 语义），这里直接复用该入口构造裁决前置状态。
	if err := a.e.ApplyRemoteDDL(cluster.DDLPushReq{
		DDLID: newDDLID(), Op: cluster.DDLOpDropDatabase, Name: "d1r2_ghost", Source: b.id,
	}); err != nil {
		t.Fatalf("apply remote drop (落墓碑): %v", err)
	}
	if d1HasDatabase(t, a.e, "d1r2_ghost") {
		t.Fatalf("precondition: A 不应有 d1r2_ghost, got %v", d1Databases(t, a.e))
	}

	if _, _, err := a.e.AlignCatalogOnce(); err != nil {
		t.Fatalf("AlignCatalogOnce: %v", err)
	}
	added, rejects := a.e.CatalogAlignPulls()
	if added != 0 || rejects != 1 {
		t.Fatalf("CatalogAlignPulls: want added=0 rejects=1（墓碑裁决拒绝落库）, got added=%d rejects=%d", added, rejects)
	}
	if d1HasDatabase(t, a.e, "d1r2_ghost") {
		t.Fatalf("A SHOW DATABASES: 墓碑被入向拉取绕过，已删库复活；got %v", d1Databases(t, a.e))
	}
	// 拒绝同时回推 drop 给源节点，让"仍持有该库的一方"收敛（D1-R-1 回推通道复用）。
	if d1HasDatabase(t, b.e, "d1r2_ghost") {
		t.Fatalf("B SHOW DATABASES: 期望回推 drop 后收敛，got %v", d1Databases(t, b.e))
	}
}

// TestD1R2StableStateNoFullPull 稳定态：三端库目录无差异时，一轮 tick 不得产生
// 全量条目传输、不得产生写入、不得报错（排期 §4 验收基准 2）。
//
// 观测口径（CatalogAlignPullTraffic）：
//   - entries（对端实际回传的库条目总数）零增长 → 没有搬运全量目录，摘要比对前置生效；
//   - digestHits 随 fetches 同步增长 → 每轮仍做了一次轻量摘要比对（而不是不拉取）；
//   - added/rejects 为 0 且无错误 → 没有事务写入，也没有墓碑裁决。
//
// 同时断言"写入零增长"的强口径：稳定态前后 CatalogSnapshot 内容与建库时刻逐一相等。
func TestD1R2StableStateNoFullPull(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	c := newD1Node(t, "node-c")
	d1Join(t, a, b)
	d1Join(t, a, c)

	// 先构造出三端一致的目录：A 建两个库，靠出向把 B/C 补齐；再各自跑一轮对齐
	// 让三端都进入"库名集合一致"的稳定态。
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r2_stable_1")
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r2_stable_2")
	for _, n := range []*d1Node{a, b, c} {
		if _, _, err := n.e.AlignCatalogOnce(); err != nil {
			t.Fatalf("AlignCatalogOnce (%s): %v", n.id, err)
		}
	}
	for _, n := range []*d1Node{a, b, c} {
		if got := len(d1Databases(t, n.e)); got != 3 { // default + 2
			t.Fatalf("precondition (%s): want 3 个库(default+2), got %v", n.id, d1Databases(t, n.e))
		}
	}
	snapBefore, err := a.e.CatalogSnapshot()
	if err != nil {
		t.Fatalf("CatalogSnapshot (before): %v", err)
	}

	// 稳定态基线：记录累计流量观测，再跑若干轮 tick 取差值。
	fetch0, hit0, entry0 := a.e.CatalogAlignPullTraffic()
	const rounds = 3
	for i := 0; i < rounds; i++ {
		nodes, _, err := a.e.AlignCatalogOnce()
		if err != nil {
			t.Fatalf("AlignCatalogOnce 稳定态第 %d 轮: want nil error, got %v", i+1, err)
		}
		if nodes != 2 {
			t.Fatalf("AlignCatalogOnce 稳定态第 %d 轮: want 2 触及节点, got %d", i+1, nodes)
		}
		added, rejects := a.e.CatalogAlignPulls()
		if added != 0 || rejects != 0 {
			t.Fatalf("稳定态第 %d 轮: CatalogAlignPulls want 0/0（无写入、无墓碑裁决）, got %d/%d",
				i+1, added, rejects)
		}
	}
	fetch1, hit1, entry1 := a.e.CatalogAlignPullTraffic()
	// 每轮每个对端一次摘要比对：2 个对端 × rounds 轮。
	if got, want := fetch1-fetch0, 2*rounds; got != want {
		t.Fatalf("稳定态: want 每轮每对端一次摘要比对（%d 次）, got %d", want, got)
	}
	if hit1-hit0 != fetch1-fetch0 {
		t.Fatalf("稳定态: want 全部拉取都摘要命中（digestHits %d → %d）, got 命中 %d 次",
			hit0, hit1, hit1-hit0)
	}
	// 核心断言：稳定态零全量条目传输。
	if entry1-entry0 != 0 {
		t.Fatalf("稳定态: want 对端回传库条目 0 增长（不得搬运全量目录）, got %d", entry1-entry0)
	}
	// 写入零增长的强口径：目录与建库时刻逐一未变。
	snapAfter, err := a.e.CatalogSnapshot()
	if err != nil {
		t.Fatalf("CatalogSnapshot (after): %v", err)
	}
	if len(snapAfter) != len(snapBefore) {
		t.Fatalf("稳定态: 目录条目数被改变 before=%d after=%d", len(snapBefore), len(snapAfter))
	}
	for i := range snapBefore {
		if snapBefore[i] != snapAfter[i] {
			t.Fatalf("稳定态: 目录条目被改写 before=%+v after=%+v", snapBefore[i], snapAfter[i])
		}
	}
}

// TestD1R2PullFailureDoesNotBlockOutbound 拉取失败不阻塞出向补齐（排期 §4 验收基准 3）。
//
// 构造：B 侧不装配 CATALOG_PULL 快照回调（等价于老版本节点 / 快照读取失败），
// 使 A→B 的入向拉取必然失败；同时 A 持有 B 缺失的库，要求同轮的出向补齐照常完成。
func TestD1R2PullFailureDoesNotBlockOutbound(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")

	// 先建库、后建链：建库时 A 还没有远端节点，广播空转，B 因此天然缺该库
	// ——出向补齐存在真实缺口，不是"推一遍幂等空操作"的假验证。
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1r2_outbound")
	d1Join(t, a, b)
	if d1HasDatabase(t, b.e, "d1r2_outbound") {
		t.Fatalf("precondition: B 不应已有 d1r2_outbound, got %v", d1Databases(t, b.e))
	}
	// B 撤回快照回调：CATALOG_PULL 回执 Err，A 侧拉取必然失败。
	b.srv.SetCatalogSnapshot(nil)

	// 直接调用入向路径：必须返回错误且零写入，不能 panic 也不能部分落库。
	added, err := a.e.PullDatabaseCatalogFromNode(b.id)
	if err == nil {
		t.Fatalf("PullDatabaseCatalogFromNode: want 拉取失败错误（对端未装配快照）, got nil (added=%d)", added)
	}
	if added != 0 {
		t.Fatalf("PullDatabaseCatalogFromNode 失败路径: want 0 条目落库, got %d", added)
	}

	// 同一轮对齐：入向失败被降级忽略，出向必须照常把库推给 B，且整体不返回错误
	// （出向路径自身成功，因此 AlignCatalogOnce 的错误必须为 nil——入向失败不得上升
	// 为对齐错误，否则会让运维看到假故障）。
	nodes, pushes, err := a.e.AlignCatalogOnce()
	if err != nil {
		t.Fatalf("AlignCatalogOnce: want nil error（入向失败只降级）, got %v", err)
	}
	if nodes != 1 || pushes < 1 {
		t.Fatalf("AlignCatalogOnce: want nodes=1 pushes>=1（入向失败未阻塞出向）, got nodes=%d pushes=%d", nodes, pushes)
	}
	if !d1HasDatabase(t, b.e, "d1r2_outbound") {
		t.Fatalf("B SHOW DATABASES: 出向补齐被入向失败阻塞, got %v", d1Databases(t, b.e))
	}
	if added2, rejects2 := a.e.CatalogAlignPulls(); added2 != 0 || rejects2 != 0 {
		t.Fatalf("CatalogAlignPulls: want 0/0（拉取失败无写入）, got %d/%d", added2, rejects2)
	}
	// 拉取失败也计入了流量观测，便于运维定位"对端不支持拉取"。
	if fetches, _, _ := a.e.CatalogAlignPullTraffic(); fetches < 1 {
		t.Fatalf("CatalogAlignPullTraffic: want 失败已计入 fetches, got %d", fetches)
	}
}

// TestD1R2PullSingleNodeNoop 单机 / 自身 / 空 ID 入向拉取零触发。
func TestD1R2PullSingleNodeNoop(t *testing.T) {
	a := newD1Node(t, "node-a")
	for _, id := range []string{"", "node-a", "node-absent"} {
		added, err := a.e.PullDatabaseCatalogFromNode(id)
		if err != nil {
			t.Fatalf("PullDatabaseCatalogFromNode(%q): want nil error, got %v", id, err)
		}
		if added != 0 {
			t.Fatalf("PullDatabaseCatalogFromNode(%q): want 0, got %d", id, added)
		}
	}
	if added, rejects := a.e.CatalogAlignPulls(); added != 0 || rejects != 0 {
		t.Fatalf("CatalogAlignPulls (单机未跑对齐): want 0/0, got %d/%d", added, rejects)
	}
}
