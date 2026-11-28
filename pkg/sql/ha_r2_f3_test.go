package sql

// v2.0.9 R2 F3 回归（P10）：迁移/重指派落定后，向全对端做**全量覆盖式**权威归属
// 广播，把迁移期间不可达、视图仍留陈旧 owner 的对端覆盖为落定后的归属；同时新增
// `SHOW REGION ROUTES CONSISTENCY` 做跨节点归属视图比对（一致时 0 行差异）。
//
// 覆盖面的由来（D4.5 §11 R2 FAIL）：P5 三机复验中迁移/重指派落定后只做增量广播
// （broadcastRegionViewEpoch，仅含本次变更条目），对"迁移期间不可达 → 重启后仍按
// 旧视图路由"的对端没有任何纠偏入口，陈旧 owner 会长期残留并导致读路径打到错误
// owner；且全仓缺少一个能直接观测"各节点归属视图是否一致"的语句，问题只能靠人工
// dumpregions 比对发现。
//
// 本文件用例：
//   - TestR2F3AuthoritativeOwnerBroadcast：陈旧端 owner 被覆盖；覆盖只同步路由，
//     对端副本条数不变；对端不可达时登记待补推，恢复后补推成功并清除登记；
//   - TestR2F3ConsistencyStmt：归属视图一致时 CONSISTENCY 输出 0 行；注入 1 条
//     陈旧 owner 后可检出（owner_mismatch）。
//
// 代码路径：r2f3Setup -> r2f3InjectStaleOwner -> broadcastAuthoritativeRouteView /
// flushPendingRouteView -> execShowRegionRoutesConsistency

import (
	"fmt"
	"strings"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// r2f3Setup 复用 F2-a 基线并做一次真实重指派：node-b 宕机后整批 region 由存活
// 节点接管，落定后权威视图全部指向 node-a（本机）。node-c 仍持有全部副本行，
// 用于验证"权威广播只同步路由、不动副本数据"。
func r2f3Setup(t *testing.T) (*Engine, *Executor, []uint64) {
	t.Helper()
	addrB := v209StartNode(t, "node-b")
	addrC := v209StartNode(t, "node-c")
	eng, ex := v209EnvWithSelfNode(t, "node-a",
		v209Peer{"node-b", addrB}, v209Peer{"node-c", addrC})

	v209CreateSplit(t, eng, "users", 50, []int64{10, 20, 30, 40})
	ids := r2f1ExplicitRegionIDs(t, eng, "users")
	if len(ids) != 5 {
		t.Fatalf("显式 region 数 = %d，期望 5", len(ids))
	}
	for _, rid := range ids {
		v209MustExec(t, eng, fmt.Sprintf("ASSIGN REGION %d TO NODE 'node-b'", rid))
	}
	// node-c 持有全部副本行（数据侧），用于"副本条数不变"断言。
	rs, err := eng.ListRegions("users")
	if err != nil {
		t.Fatalf("ListRegions(users): %v", err)
	}
	for _, r := range rs {
		if !r.Explicit {
			continue
		}
		rows, err := ex.b1ScanRegion("node-a", r)
		if err != nil {
			t.Fatalf("扫描本机 region %d 副本: %v", r.RegionID, err)
		}
		if len(rows) == 0 {
			t.Fatalf("region %d 在本机无副本行，无法构造多副本基线", r.RegionID)
		}
		if err := ex.mgr.PushRegionReplica("node-c", r, rows, nil, "node-a"); err != nil {
			t.Fatalf("PushRegionReplica(node-c, region=%d): %v", r.RegionID, err)
		}
	}
	return eng, ex, ids
}

// r2f3OwnerOn 读取指定节点当前归属视图中该 region 的 owner。
func r2f3OwnerOn(t *testing.T, ex *Executor, nodeID string, rid uint64) (string, bool) {
	t.Helper()
	routes, err := ex.mgr.FetchRouteView(nodeID)
	if err != nil {
		t.Fatalf("FetchRouteView(%s): %v", nodeID, err)
	}
	for _, rg := range routes {
		if uint64(rg.RegionID) == rid {
			return rg.Node, true
		}
	}
	return "", false
}

// r2f3InjectStaleOwner 把对端归属视图灌成"陈旧状态"：以本机权威全量视图为基础，
// 仅把指定 region 的 owner 改回 staleOwner，再以权威同步下发。
//
// 为何不用"把对端判 DOWN 后不广播"制造陈旧：增量广播对宕机节点仍会尝试推送，
// 陈旧状态不可靠；这里直接构造"对端视图 owner 停留在旧归属"的确定性现场，
// 这正是 F3 要覆盖的故障态（迁移期间不可达 → 恢复后视图陈旧）。
func r2f3InjectStaleOwner(t *testing.T, ex *Executor, nodeID string, rid uint64, staleOwner string) {
	t.Helper()
	routes, err := ex.authoritativeRouteView()
	if err != nil {
		t.Fatalf("authoritativeRouteView: %v", err)
	}
	hit := false
	for i := range routes {
		if uint64(routes[i].RegionID) == rid {
			routes[i].Node = staleOwner
			hit = true
		}
	}
	if !hit {
		t.Fatalf("权威视图中不存在 region %d，无法注入陈旧 owner", rid)
	}
	if err := ex.mgr.SyncRouteViewToEpochWithImplicit(nodeID, routes, nil, ex.selfID, ex.clusterTermForRouteSync()); err != nil {
		t.Fatalf("注入陈旧归属视图到 %s: %v", nodeID, err)
	}
	if owner, ok := r2f3OwnerOn(t, ex, nodeID, rid); !ok || owner != staleOwner {
		t.Fatalf("注入后 %s 上 region %d 的 owner = (%q, %v)，期望 %q", nodeID, rid, owner, ok, staleOwner)
	}
}

// r2f3Row 是 `SHOW REGION ROUTES CONSISTENCY` 的一行差异输出。
type r2f3Row struct {
	regionID uint64
	node     string
	expected string
	actual   string
	detail   string
}

// r2f3ConsistencyRows 执行 `SHOW REGION ROUTES CONSISTENCY` 并解析差异行。
func r2f3ConsistencyRows(t *testing.T, eng *Engine) []r2f3Row {
	t.Helper()
	res := v209MustExec(t, eng, "SHOW REGION ROUTES CONSISTENCY")
	if len(res.Columns) != 6 {
		t.Fatalf("CONSISTENCY 列数 = %d，期望 6（region_id/table_id/node/expected_owner/actual_owner/detail）", len(res.Columns))
	}
	out := make([]r2f3Row, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) != 6 {
			t.Fatalf("CONSISTENCY 行宽 = %d，期望 6", len(row))
		}
		out = append(out, r2f3Row{
			regionID: uint64(row[0].I),
			node:     row[2].S,
			expected: row[3].S,
			actual:   row[4].S,
			detail:   row[5].S,
		})
	}
	return out
}

// r2f3RowsFor 过滤出指定 region 的差异行。
func r2f3RowsFor(rows []r2f3Row, rid uint64) []r2f3Row {
	out := make([]r2f3Row, 0, len(rows))
	for _, r := range rows {
		if r.regionID == rid {
			out = append(out, r)
		}
	}
	return out
}

// r2f3RowsOnNode 过滤出针对指定节点的差异行。
func r2f3RowsOnNode(rows []r2f3Row, nodeID string) []r2f3Row {
	out := make([]r2f3Row, 0, len(rows))
	for _, r := range rows {
		if r.node == nodeID {
			out = append(out, r)
		}
	}
	return out
}

// r2f3RegionRowCount 统计指定 region 在指定节点上的物理行数（副本条数）。
func r2f3RegionRowCount(t *testing.T, ex *Executor, nodeID string, rg sharding.RegionInfo) int {
	t.Helper()
	rows, err := ex.b1ScanRegion(nodeID, rg)
	if err != nil {
		t.Fatalf("扫描 %s 上 region %d 行: %v", nodeID, rg.RegionID, err)
	}
	return len(rows)
}

// TestR2F3AuthoritativeOwnerBroadcast F3 验收：落定后全量覆盖式广播把陈旧端
// owner 覆盖为权威归属；广播只同步路由，对端副本条数不变；对端不可达时登记
// 待补推，恢复后补推成功并清除登记。
func TestR2F3AuthoritativeOwnerBroadcast(t *testing.T) {
	eng, ex, ids := r2f3Setup(t)
	src := &v209EpochSource{}
	ex.SetEpochSource(src)

	// 一轮真实重指派：node-b 宕机，整批 region 由存活节点接管（数据随之落定）。
	r2f1MarkDown(t, ex, "node-b")
	moved, err := ex.FailoverDownNode("node-b")
	if err != nil {
		t.Fatalf("FailoverDownNode(node-b): %v", err)
	}
	if moved == 0 {
		t.Fatalf("node-b 宕机后必须发生重指派，实际 moved=0")
	}
	rid := ids[0]
	rg, ok := ex.router.FindRegion(storage.ID(rid))
	if !ok {
		t.Fatalf("重指派后路由表中找不到 region %d", rid)
	}
	authoritative := rg.Node
	if authoritative == "" || authoritative == "node-b" {
		t.Fatalf("region %d 重指派后归属 = %q，期望存活节点", rid, authoritative)
	}

	// ---- 场景 1：陈旧端 owner 被覆盖，且副本条数不变 ----
	r2f3InjectStaleOwner(t, ex, "node-c", rid, "node-b")
	beforeRows := r2f3RegionRowCount(t, ex, "node-c", rg)

	pushed, err := ex.broadcastAuthoritativeRouteView("test-f3-stale-overwrite")
	if err != nil {
		t.Fatalf("broadcastAuthoritativeRouteView: %v", err)
	}
	if pushed == 0 {
		t.Fatalf("权威归属广播成功对端数 = 0，期望至少 1（node-c 在线）")
	}
	if owner, ok := r2f3OwnerOn(t, ex, "node-c", rid); !ok || owner != authoritative {
		t.Fatalf("陈旧端 node-c 上 region %d 的 owner = (%q, %v)，期望被覆盖为权威归属 %q",
			rid, owner, ok, authoritative)
	}
	afterRows := r2f3RegionRowCount(t, ex, "node-c", rg)
	if beforeRows != afterRows {
		t.Fatalf("权威归属广播不应改变对端副本条数：广播前 %d 行，广播后 %d 行", beforeRows, afterRows)
	}
	if afterRows == 0 {
		t.Fatalf("node-c 上 region %d 副本行数为 0，副本条数不变断言失去意义", rid)
	}

	// ---- 场景 2：对端不可达 → 登记待补推；恢复后补推成功 ----
	r2f3InjectStaleOwner(t, ex, "node-c", rid, "node-b")
	r2f1MarkDown(t, ex, "node-c")
	if _, err := ex.broadcastAuthoritativeRouteView("test-f3-peer-down"); err != nil {
		t.Fatalf("对端不可达时广播不应返回错误（仅登记待补推），实际: %v", err)
	}
	if !ex.routeViewPendingNode("node-c") {
		t.Fatalf("对端不可达时必须登记待补推，实际 RouteViewPendingNodes=%v", ex.RouteViewPendingNodes())
	}
	// 读不到视图不得被伪装成"一致"：CONSISTENCY 必须把该节点单列为 node_unreachable。
	rows := r2f3RowsOnNode(r2f3ConsistencyRows(t, eng), "node-c")
	if len(rows) != 1 || !strings.HasPrefix(rows[0].detail, "node_unreachable") {
		t.Fatalf("不可达节点在 CONSISTENCY 中应单列 1 行 node_unreachable，实际 %+v", rows)
	}

	// 节点恢复：补推后陈旧 owner 被覆盖、登记清除。
	r2f2MarkAllUp(t, ex)
	if err := ex.flushPendingRouteView("node-c"); err != nil {
		t.Fatalf("flushPendingRouteView(node-c): %v", err)
	}
	if ex.routeViewPendingNode("node-c") {
		t.Fatalf("补推成功后待补推登记必须清除，实际 RouteViewPendingNodes=%v", ex.RouteViewPendingNodes())
	}
	if owner, ok := r2f3OwnerOn(t, ex, "node-c", rid); !ok || owner != authoritative {
		t.Fatalf("补推后 node-c 上 region %d 的 owner = (%q, %v)，期望 %q", rid, owner, ok, authoritative)
	}
	// 补推同样只同步路由：副本条数仍不变。
	if got := r2f3RegionRowCount(t, ex, "node-c", rg); got != beforeRows {
		t.Fatalf("补推不应改变对端副本条数：期望 %d 行，实际 %d 行", beforeRows, got)
	}

	// 补推后归属视图一致：CONSISTENCY 无差异行。
	if rows := r2f3ConsistencyRows(t, eng); len(rows) != 0 {
		t.Fatalf("补推后归属视图应完全一致，CONSISTENCY 差异行 = %d（%+v）", len(rows), rows)
	}
}

// TestR2F3ConsistencyStmt F3 验收：SHOW REGION ROUTES CONSISTENCY 在归属视图
// 一致时输出 0 行；注入 1 条陈旧 owner 后可检出 owner_mismatch。
func TestR2F3ConsistencyStmt(t *testing.T) {
	eng, ex, ids := r2f3Setup(t)
	ex.SetEpochSource(&v209EpochSource{})

	r2f1MarkDown(t, ex, "node-b")
	if _, err := ex.FailoverDownNode("node-b"); err != nil {
		t.Fatalf("FailoverDownNode(node-b): %v", err)
	}
	// 三端可达后才做基线：CONSISTENCY 只比对可达节点的归属视图，宕机节点
	// 单独以 node_unreachable 呈现（见 TestR2F3AuthoritativeOwnerBroadcast），
	// 故这里先让 node-b 回 UP，避免基线被不可达行污染。
	r2f2MarkAllUp(t, ex)
	// 落定后的全量广播：三端视图收敛到权威归属。
	if _, err := ex.broadcastAuthoritativeRouteView("test-f3-consistency-baseline"); err != nil {
		t.Fatalf("broadcastAuthoritativeRouteView: %v", err)
	}

	// 一致态：0 差异行。
	if rows := r2f3ConsistencyRows(t, eng); len(rows) != 0 {
		t.Fatalf("归属视图一致时 CONSISTENCY 差异行应为 0，实际 %d（%+v）", len(rows), rows)
	}

	// 注入 1 条陈旧 owner：必须恰好检出 1 行 owner_mismatch，且指向该 region。
	rid := ids[0]
	rg, ok := ex.router.FindRegion(storage.ID(rid))
	if !ok {
		t.Fatalf("路由表中找不到 region %d", rid)
	}
	r2f3InjectStaleOwner(t, ex, "node-c", rid, "node-b")
	rows := r2f3ConsistencyRows(t, eng)
	if len(rows) != 1 {
		t.Fatalf("注入 1 条陈旧 owner 后差异行 = %d，期望 1（%+v）", len(rows), rows)
	}
	got := rows[0]
	if got.regionID != rid || got.node != "node-c" || got.detail != "owner_mismatch" {
		t.Fatalf("差异行 = %+v，期望 region=%d node=node-c detail=owner_mismatch", got, rid)
	}
	if got.expected != rg.Node || got.actual != "node-b" {
		t.Fatalf("差异行 owner 列 = (expected=%q, actual=%q)，期望 (%q, node-b)", got.expected, got.actual, rg.Node)
	}

	// 权威广播纠偏后重新归零：CONSISTENCY 与修复动作形成闭环。
	if _, err := ex.broadcastAuthoritativeRouteView("test-f3-consistency-heal"); err != nil {
		t.Fatalf("纠偏广播: %v", err)
	}
	if rows := r2f3ConsistencyRows(t, eng); len(rows) != 0 {
		t.Fatalf("纠偏后差异行应为 0，实际 %d（%+v）", len(rows), rows)
	}
}

// 编译期断言：F3 观测入口在 Executor 上可用（防止后续重构悄悄摘掉观测能力）。
var _ = func(ex *Executor) []string { return ex.RouteViewPendingNodes() }

// 编译期断言：cluster.StateDown 参与不可达判定（广播跳过依据）。
var _ = cluster.StateDown
