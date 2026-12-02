package sql

// v2.1.0 D1 缺陷修复验收用例：database 库目录跨节点同步。
//
// 缺陷背景（REPORT_20261130_v2.1.0_H7H3H6_真机复验.md）：
//   D1 database 元数据未跨节点同步——在 201 建的库在 202/203 不存在，
//   从 202/203 入口访问报 `table not exists`；表现为"表 catalog 全局共享、
//   库目录却各节点独立"的语义割裂。
//
// 修复口径：库目录 m:databases 纳入全局 catalog 的 DDL 广播/复制轨，
// 复用 DDL_PUSH 帧以独立 Op（create_database / drop_database）与表级 DDL 区分，
// 离线期变更记 pending，节点回 UP 由 HandleNodeUp 重放并补齐历史库。
//
// 覆盖点：
//  1. TestD1CreateDatabaseBroadcastToPeer：A 建库后 B 可见（SHOW DATABASES），
//     且 B 上 USE 该库、建表、写入、查询全链路可用（不只是目录可见）；
//  2. TestD1DropDatabaseBroadcastToPeer：A 删库后 B 目录同步移除，库内表随
//     级联 DROP 广播一并消失，B 上访问回到 `database not exists`；
//  3. TestD1ApplyRemoteDatabaseDDLIdempotent：节点侧 apply 幂等（重复 create /
//     drop 不存在库为空操作）、default 拒绝 drop、非法库名拒绝；
//  4. TestD1OfflinePeerPendingThenReplay：对端离线时 create 落 pending 且不丢，
//     节点回 UP 经 HandleNodeUp 追赶后对端可见；
//  5. TestD1SyncDatabaseCatalogToNodeBackfill：后加入节点（加入晚于建库）由
//     SyncDatabaseCatalogToNode 一次性补齐历史库；
//  6. TestD1SingleNodeZeroRegression：单机（mgr==nil）零触发零回归，不产生
//     pending 键。

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/storage/btree"
	"github.com/zhengkuanhua/openxdb/pkg/txn"
	"github.com/zhengkuanhua/openxdb/pkg/wal"
)

// d1Node D1 用例节点：真实 btree + WAL + TxnManager + 执行器 + 集群 Server，
// 使库目录走真实事务提交与真实 DDL_PUSH 短连接，不依赖桩件。
type d1Node struct {
	id   string
	e    *Executor
	st   storage.Storage
	srv  *cluster.Server
	mgr  *cluster.Manager
	addr string
}

// newD1Node 起一个进程内节点（可只注册自身，等价单机）。
func newD1Node(t *testing.T, id string) *d1Node {
	t.Helper()
	st := btree.NewKV(32)
	w, err := wal.Open(filepath.Join(testDir(t), "wal-"+id+".log"))
	if err != nil {
		t.Fatalf("%s wal.Open: %v", id, err)
	}
	t.Cleanup(func() { _ = w.Close() })
	tm, err := txn.New(st, w)
	if err != nil {
		t.Fatalf("%s txn.New: %v", id, err)
	}
	e := NewExecutor(tm)
	e.selfID = id
	srv := cluster.NewServer(st, id)
	srv.SetDDLApply(e.ApplyRemoteDDL)
	// v2.1.2 D1-R-2：装配库目录快照回调，使本节点可被对端 CATALOG_PULL 拉取。
	srv.SetCatalogSnapshot(e.CatalogSnapshot)
	addr, err := srv.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatalf("%s ListenAndServe: %v", id, err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	mgr := cluster.NewManager(id)
	mgr.RegisterSelf(addr)
	e.SetCluster(mgr, id)
	return &d1Node{id: id, e: e, st: st, srv: srv, mgr: mgr, addr: addr}
}

// d1Exec 按语句原文执行，返回结果；失败即终止用例。
func d1Exec(t *testing.T, e *Executor, sess *Session, text string) *Result {
	t.Helper()
	ast, err := Parse(text)
	if err != nil {
		t.Fatalf("Parse(%q): %v", text, err)
	}
	res, err := e.ExecuteTextAsSession(ast, text, SuperUser, sess)
	if err != nil {
		t.Fatalf("Execute(%q): %v", text, err)
	}
	return res
}

// d1ExecErr 断言执行报错且错误文本包含 wantSub。
func d1ExecErr(t *testing.T, e *Executor, sess *Session, text, wantSub string) {
	t.Helper()
	ast, err := Parse(text)
	if err != nil {
		t.Fatalf("Parse(%q): %v", text, err)
	}
	_, err = e.ExecuteTextAsSession(ast, text, SuperUser, sess)
	if err == nil {
		t.Fatalf("Execute(%q): want error containing %q, got nil", text, wantSub)
	}
	if !strings.Contains(err.Error(), wantSub) {
		t.Fatalf("Execute(%q): want error containing %q, got %v", text, wantSub, err)
	}
}

// d1Databases 返回节点上 SHOW DATABASES 的库名序列。
func d1Databases(t *testing.T, e *Executor) []string {
	t.Helper()
	res := d1Exec(t, e, e.NewSession(), "SHOW DATABASES")
	out := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		out = append(out, row[0].S)
	}
	return out
}

// d1HasDatabase 判断节点库目录是否包含指定库。
func d1HasDatabase(t *testing.T, e *Executor, name string) bool {
	t.Helper()
	for _, d := range d1Databases(t, e) {
		if d == name {
			return true
		}
	}
	return false
}

// d1PendingCount 读取协调者持久化的待重放 DDL 广播条数（无 pending 时返回 0）。
func d1PendingCount(t *testing.T, st storage.Storage) int {
	t.Helper()
	raw, err := st.Get(pendingDDLKey)
	if err != nil {
		if err == storage.ErrNotFound {
			return 0
		}
		t.Fatalf("get pending ddl: %v", err)
	}
	if len(raw) == 0 {
		return 0
	}
	var list []pendingDDL
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatalf("decode pending ddl: %v", err)
	}
	return len(list)
}

// d1Join A 握手加入 B（返回对端节点 ID）。
func d1Join(t *testing.T, a, b *d1Node) string {
	t.Helper()
	id, err := a.mgr.AddNode(b.addr)
	if err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	if id != b.id {
		t.Fatalf("AddNode: want peer id %q, got %q", b.id, id)
	}
	if !a.mgr.HasRemoteNodes() {
		t.Fatalf("HasRemoteNodes: want true after AddNode")
	}
	return id
}

// TestD1CreateDatabaseBroadcastToPeer A 建库后，B 上库目录可见且该库可正常使用。
func TestD1CreateDatabaseBroadcastToPeer(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	d1Join(t, a, b)

	sessA := a.e.NewSession()
	d1Exec(t, a.e, sessA, "CREATE DATABASE d1_shop")

	// A 侧：目录登记。
	if !d1HasDatabase(t, a.e, "d1_shop") {
		t.Fatalf("A SHOW DATABASES: want d1_shop, got %v", d1Databases(t, a.e))
	}
	// B 侧：D1 修复前此处缺失（202/203 上不存在的库目录）。
	if !d1HasDatabase(t, b.e, "d1_shop") {
		t.Fatalf("B SHOW DATABASES: want d1_shop (D1 not fixed), got %v", d1Databases(t, b.e))
	}

	// A 在新建库内建表：表目录随 T34 广播到 B（既有轨道）。
	// v2.1.2 MDB-003：表元数据按 (db, name) 隔离后，表须建在目标库内才归属该库，
	// 故先切库再建表（修复前按名全局可见，未切库也能在 B 的 d1_shop 下查到）。
	d1Exec(t, a.e, sessA, "USE d1_shop")
	d1Exec(t, a.e, sessA, "CREATE TABLE items (id INT, name TEXT, PRIMARY KEY (id))")
	d1Exec(t, a.e, sessA, "INSERT INTO items (id, name) VALUES (1, 'pen'), (2, 'book')")

	// B 侧完整可用性（复验报告中 202/203 报 table not exists 的原始场景）：
	// D1 修复前 USE 即报 database not exists；修复后 USE 成功且表可读写。
	sessB := b.e.NewSession()
	d1Exec(t, b.e, sessB, "USE d1_shop")
	if sessB.CurrentDB != "d1_shop" {
		t.Fatalf("B USE: want CurrentDB d1_shop, got %q", sessB.CurrentDB)
	}
	// 元数据口径（D1 范围）：表目录随 T34 全局共享，B 上查询该表不再报
	// `table not exists`。注意数据行落点由 region 归属/副本决定（本用例未注入
	// router，属 D3 跨节点数据分布范围），故此处只断言元数据可见、语句可执行。
	d1Exec(t, b.e, sessB, "SELECT id FROM items")
	d1Exec(t, b.e, b.e.NewSession(), "SELECT id FROM d1_shop.items")

	// B 在该库内自建表并读写：库目录同步后该库在 B 侧可独立承载新表。
	d1Exec(t, b.e, sessB, "CREATE TABLE b_orders (id INT, PRIMARY KEY (id))")
	d1Exec(t, b.e, sessB, "INSERT INTO b_orders (id) VALUES (9)")
	if got := len(d1Exec(t, b.e, sessB, "SELECT id FROM b_orders").Rows); got != 1 {
		t.Fatalf("B SELECT b_orders: want 1 row, got %d", got)
	}
}

// TestD1DropDatabaseBroadcastToPeer A 删库后 B 目录同步移除，库内表随级联
// DROP 广播一并消失，B 上访问回到 database not exists。
func TestD1DropDatabaseBroadcastToPeer(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	d1Join(t, a, b)

	sessA := a.e.NewSession()
	d1Exec(t, a.e, sessA, "CREATE DATABASE d1_tmp")
	d1Exec(t, a.e, sessA, "USE d1_tmp")
	d1Exec(t, a.e, sessA, "CREATE TABLE t1 (id INT, PRIMARY KEY (id))")
	d1Exec(t, a.e, sessA, "INSERT INTO t1 (id) VALUES (7)")

	if !d1HasDatabase(t, b.e, "d1_tmp") {
		t.Fatalf("B SHOW DATABASES: want d1_tmp before drop, got %v", d1Databases(t, b.e))
	}
	d1Exec(t, a.e, sessA, "DROP DATABASE d1_tmp")

	if d1HasDatabase(t, b.e, "d1_tmp") {
		t.Fatalf("B SHOW DATABASES: want d1_tmp removed after drop, got %v", d1Databases(t, b.e))
	}
	// 级联表 DROP 已广播：B 上该库的表目录条目应同步消失，访问口径回到库不存在。
	d1ExecErr(t, b.e, b.e.NewSession(), "USE d1_tmp", "database not exists")
	d1ExecErr(t, b.e, b.e.NewSession(), "SELECT id FROM d1_tmp.t1", "database not exists")
}

// TestD1ApplyRemoteDatabaseDDLIdempotent 节点侧 apply 的幂等与边界：
// 重复 create / drop 不存在库为空操作、default 拒绝 drop、非法库名拒绝。
func TestD1ApplyRemoteDatabaseDDLIdempotent(t *testing.T) {
	b := newD1Node(t, "node-b")
	req := cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpCreateDatabase, Name: "d1_idem"}

	if err := b.e.ApplyRemoteDDL(req); err != nil {
		t.Fatalf("apply create #1: %v", err)
	}
	if err := b.e.ApplyRemoteDDL(req); err != nil {
		t.Fatalf("apply create #2 (idempotent): %v", err)
	}
	dbs := d1Databases(t, b.e)
	if got := len(dbs); got != 2 {
		t.Fatalf("SHOW DATABASES after repeated create: want 2 rows, got %v", dbs)
	}

	drop := cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpDropDatabase, Name: "d1_idem"}
	if err := b.e.ApplyRemoteDDL(drop); err != nil {
		t.Fatalf("apply drop: %v", err)
	}
	// 重复 drop（目标已不存在）为空操作，不报错。
	if err := b.e.ApplyRemoteDDL(drop); err != nil {
		t.Fatalf("apply drop #2 (idempotent): %v", err)
	}
	if d1HasDatabase(t, b.e, "d1_idem") {
		t.Fatalf("SHOW DATABASES: want d1_idem removed, got %v", d1Databases(t, b.e))
	}

	// default 恒存在：远端 create default 空操作，远端 drop default 拒绝。
	if err := b.e.ApplyRemoteDDL(cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpCreateDatabase, Name: defaultDB}); err != nil {
		t.Fatalf("apply create default: want no error, got %v", err)
	}
	if err := b.e.ApplyRemoteDDL(cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpDropDatabase, Name: defaultDB}); err == nil {
		t.Fatalf("apply drop default: want error, got nil")
	}
	// 非法库名（含点号）拒绝，避免污染目录。
	if err := b.e.ApplyRemoteDDL(cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpCreateDatabase, Name: "bad.name"}); err == nil {
		t.Fatalf("apply create bad name: want error, got nil")
	}
}

// TestD1OfflinePeerPendingThenReplay 对端离线时建库落 pending，节点回 UP 后
// 经 HandleNodeUp 追赶，对端库目录收敛到一致。
func TestD1OfflinePeerPendingThenReplay(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	peer := d1Join(t, a, b)

	// 模拟对端离线：MarkDown 后 IsDown 为真，广播走 pending 分支。
	a.mgr.MarkDown(peer)
	if !a.mgr.IsDown(peer) {
		t.Fatalf("IsDown(%s): want true after MarkDown", peer)
	}
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1_off")

	if d1PendingCount(t, a.st) == 0 {
		t.Fatalf("pending ddl: want >=1 entry for offline peer, got 0")
	}
	if d1HasDatabase(t, b.e, "d1_off") {
		t.Fatalf("B SHOW DATABASES: want d1_off absent while peer offline, got %v", d1Databases(t, b.e))
	}

	// 节点回 UP：HandleNodeUp 先重放 pending，再按本机目录补齐。
	a.mgr.MarkHeartbeat(peer, time.Now().Unix())
	if a.mgr.IsDown(peer) {
		t.Fatalf("IsDown(%s): want false after MarkHeartbeat", peer)
	}
	if _, err := a.e.HandleNodeUp(peer); err != nil {
		t.Fatalf("HandleNodeUp(%s): %v", peer, err)
	}
	if !d1HasDatabase(t, b.e, "d1_off") {
		t.Fatalf("B SHOW DATABASES: want d1_off after node up catch-up, got %v", d1Databases(t, b.e))
	}
	if n := d1PendingCount(t, a.st); n != 0 {
		t.Fatalf("pending ddl: want 0 after catch-up, got %d", n)
	}

	// 追赶后的库可正常使用。
	sessB := b.e.NewSession()
	d1Exec(t, b.e, sessB, "USE d1_off")
	d1Exec(t, b.e, sessB, "CREATE TABLE t2 (id INT, PRIMARY KEY (id))")
	d1Exec(t, b.e, sessB, "INSERT INTO t2 (id) VALUES (3)")
	if got := len(d1Exec(t, b.e, sessB, "SELECT id FROM t2").Rows); got != 1 {
		t.Fatalf("B SELECT t2: want 1 row, got %d", got)
	}
}

// TestD1SyncDatabaseCatalogToNodeBackfill 节点加入晚于建库（广播时无远端节点）
// 时，由 SyncDatabaseCatalogToNode 一次性补齐历史库。
func TestD1SyncDatabaseCatalogToNodeBackfill(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")

	// 建库时 A 尚无远端节点：广播零触发，B 不可能知道这些库。
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1_legacy")
	d1Exec(t, a.e, a.e.NewSession(), "CREATE DATABASE d1_legacy2")
	if n := d1PendingCount(t, a.st); n != 0 {
		t.Fatalf("pending ddl: want 0 without remote peers, got %d", n)
	}

	peer := d1Join(t, a, b)
	if err := a.e.SyncDatabaseCatalogToNode(peer); err != nil {
		t.Fatalf("SyncDatabaseCatalogToNode(%s): %v", peer, err)
	}
	for _, want := range []string{"d1_legacy", "d1_legacy2"} {
		if !d1HasDatabase(t, b.e, want) {
			t.Fatalf("B SHOW DATABASES: want %s after backfill, got %v", want, d1Databases(t, b.e))
		}
	}
	// 自身与空 ID 为安全空操作。
	if err := a.e.SyncDatabaseCatalogToNode(""); err != nil {
		t.Fatalf("SyncDatabaseCatalogToNode(\"\"): want nil, got %v", err)
	}
	if err := a.e.SyncDatabaseCatalogToNode(a.id); err != nil {
		t.Fatalf("SyncDatabaseCatalogToNode(self): want nil, got %v", err)
	}
}

// TestD1SingleNodeZeroRegression 单机（未装配集群）零回归：库 DDL 正常执行，
// 且不产生任何 pending 广播键。
func TestD1SingleNodeZeroRegression(t *testing.T) {
	st := btree.NewKV(32)
	w, err := wal.Open(filepath.Join(testDir(t), "wal-single.log"))
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	tm, err := txn.New(st, w)
	if err != nil {
		t.Fatalf("txn.New: %v", err)
	}
	e := NewExecutor(tm) // 不 SetCluster：单机口径 mgr==nil

	sess := e.NewSession()
	d1Exec(t, e, sess, "CREATE DATABASE d1_solo")
	if !d1HasDatabase(t, e, "d1_solo") {
		t.Fatalf("SHOW DATABASES: want d1_solo, got %v", d1Databases(t, e))
	}
	if n := d1PendingCount(t, st); n != 0 {
		t.Fatalf("pending ddl: want 0 in single-node mode, got %d", n)
	}
	d1Exec(t, e, sess, "DROP DATABASE d1_solo")
	if d1HasDatabase(t, e, "d1_solo") {
		t.Fatalf("SHOW DATABASES: want d1_solo removed, got %v", d1Databases(t, e))
	}
	if n := d1PendingCount(t, st); n != 0 {
		t.Fatalf("pending ddl: want 0 after drop in single-node mode, got %d", n)
	}
}
