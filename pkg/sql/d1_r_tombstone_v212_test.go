package sql

// v2.1.2 D1-R-1 回归：库删除墓碑（deletion tombstone）。
//
// 覆盖四条防线：
//  1. DROP DATABASE 在同事务内写墓碑，且墓碑不进入 SHOW DATABASES 口径；
//  2. 落后节点把过期库目录条目推回时，墓碑优先拒绝 apply（不复活）；
//  3. 拒绝时回推 drop 给发起节点，使落后节点自身收敛；
//  4. 墓碑按时长（TTL）回收，删除后重建的同名库不被旧墓碑判死。

import (
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/cluster"
)

// TestV212DropWritesTombstone DROP DATABASE 落墓碑，且墓碑对用户不可见。
func TestV212DropWritesTombstone(t *testing.T) {
	a := newD1Node(t, "node-a")
	sess := a.e.NewSession()
	d1Exec(t, a.e, sess, "CREATE DATABASE tomb_t1")
	if got := a.e.DBTombstoneCount(); got != 0 {
		t.Fatalf("tombstone count after create: want 0, got %d", got)
	}
	d1Exec(t, a.e, sess, "DROP DATABASE tomb_t1")
	tombs, err := a.e.DBTombstones()
	if err != nil {
		t.Fatalf("DBTombstones: %v", err)
	}
	tmb, ok := tombs["tomb_t1"]
	if !ok {
		t.Fatalf("tombstone: want entry for tomb_t1, got %v", tombs)
	}
	if tmb.DroppedAt <= 0 {
		t.Fatalf("tombstone: want dropped_at > 0, got %d", tmb.DroppedAt)
	}
	if tmb.Node != "node-a" {
		t.Fatalf("tombstone: want node node-a, got %q", tmb.Node)
	}
	// 墓碑只是裁决依据，不得进入用户可见的库列表。
	if d1HasDatabase(t, a.e, "tomb_t1") {
		t.Fatalf("SHOW DATABASES: want tomb_t1 absent, got %v", d1Databases(t, a.e))
	}
}

// TestV212StaleCreateRejectedByTombstone 墓碑优先于 create：过期目录条目被拒，删除后重建放行。
func TestV212StaleCreateRejectedByTombstone(t *testing.T) {
	a := newD1Node(t, "node-a")
	sess := a.e.NewSession()
	d1Exec(t, a.e, sess, "CREATE DATABASE rev_t1")
	d1Exec(t, a.e, sess, "DROP DATABASE rev_t1")

	// 等价 "落后节点把本地残留目录条目推回"：不带建库时刻（老载荷）。
	stale := cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpCreateDatabase, Name: "rev_t1"}
	if err := a.e.ApplyRemoteDDL(stale); err != nil {
		t.Fatalf("apply stale create: want no error (拒绝但不报错), got %v", err)
	}
	if d1HasDatabase(t, a.e, "rev_t1") {
		t.Fatalf("SHOW DATABASES: want rev_t1 still absent (no resurrection), got %v", d1Databases(t, a.e))
	}

	// 删除之后重建：建库时刻晚于墓碑 -> 允许通过，并清掉本地旧墓碑。
	fresh := cluster.DDLPushReq{
		DDLID:       newDDLID(),
		Op:          cluster.DDLOpCreateDatabase,
		Name:        "rev_t1",
		DBCreatedAt: time.Now().Add(time.Minute).UnixNano(),
		Source:      "node-x",
	}
	if err := a.e.ApplyRemoteDDL(fresh); err != nil {
		t.Fatalf("apply fresh create: %v", err)
	}
	if !d1HasDatabase(t, a.e, "rev_t1") {
		t.Fatalf("SHOW DATABASES: want rev_t1 back (重建晚于删除), got %v", d1Databases(t, a.e))
	}
	tombs, err := a.e.DBTombstones()
	if err != nil {
		t.Fatalf("DBTombstones: %v", err)
	}
	if _, ok := tombs["rev_t1"]; ok {
		t.Fatalf("tombstone: want rev_t1 cleared after rebuild, got %v", tombs)
	}
}

// TestV212RemoteDropWritesTombstone 远端 drop 也落墓碑（本节点此后不会把该库推回来）。
func TestV212RemoteDropWritesTombstone(t *testing.T) {
	a := newD1Node(t, "node-a")
	create := cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpCreateDatabase, Name: "rev_t2", Source: "node-x"}
	if err := a.e.ApplyRemoteDDL(create); err != nil {
		t.Fatalf("apply remote create: %v", err)
	}
	if !d1HasDatabase(t, a.e, "rev_t2") {
		t.Fatalf("SHOW DATABASES: want rev_t2 after remote create, got %v", d1Databases(t, a.e))
	}
	drop := cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpDropDatabase, Name: "rev_t2", Source: "node-x"}
	if err := a.e.ApplyRemoteDDL(drop); err != nil {
		t.Fatalf("apply remote drop: %v", err)
	}
	if d1HasDatabase(t, a.e, "rev_t2") {
		t.Fatalf("SHOW DATABASES: want rev_t2 absent, got %v", d1Databases(t, a.e))
	}
	tombs, err := a.e.DBTombstones()
	if err != nil {
		t.Fatalf("DBTombstones: %v", err)
	}
	if _, ok := tombs["rev_t2"]; !ok {
		t.Fatalf("tombstone: want entry written by remote drop, got %v", tombs)
	}
}

// TestV212StaleNodeCannotRevive @ 真机 D1-R-1 场景的进程内等价：
// 落后节点 C 停摆期间错过了 DROP DATABASE，回来后它的周期对齐把本地残留的
// victim 推给健康节点 A；A 用墓碑拒绝，并回推 drop 让 C 自己也删掉过期条目。
func TestV212StaleNodeCannotRevive(t *testing.T) {
	// C 是"即将落后的"节点：真机上它在删除之前就由广播持有 victim，因此本地记录到的
	// 建库时刻早于删除时刻。测试必须先让 C 建库，否则语义上等价于"删除后重建同名库"，
	// 本来就该放行（见 TestV212StaleCreateRejectedByTombstone）。
	c := newD1Node(t, "node-c")
	sessC := c.e.NewSession()
	d1Exec(t, c.e, sessC, "CREATE DATABASE victim")

	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	d1Join(t, a, b)
	// A 建库并级联删库：B 全程在线，两端目录一致地"无 victim"。
	sessA := a.e.NewSession()
	d1Exec(t, a.e, sessA, "CREATE DATABASE victim")
	if !d1HasDatabase(t, b.e, "victim") {
		t.Fatalf("SHOW DATABASES on B: want victim after create broadcast, got %v", d1Databases(t, b.e))
	}
	d1Exec(t, a.e, sessA, "DROP DATABASE victim")
	if d1HasDatabase(t, b.e, "victim") {
		t.Fatalf("SHOW DATABASES on B: want victim dropped, got %v", d1Databases(t, b.e))
	}

	// C 停机期间错过删除广播：本地仍是"有 victim"的过期状态。
	if !d1HasDatabase(t, c.e, "victim") {
		t.Fatalf("SHOW DATABASES on C: want local stale victim, got %v", d1Databases(t, c.e))
	}

	// C 回 UP：A/C 互相入册（A 已删除该库，此刻起 C 的对齐会把残留条目推给 A）。
	if _, err := a.mgr.AddNode(c.addr); err != nil {
		t.Fatalf("A AddNode(C): %v", err)
	}
	if _, err := c.mgr.AddNode(a.addr); err != nil {
		// 已由上一步的 hello 互换入册时重复 AddNode 可能报错，属预期。
		t.Logf("C AddNode(A): %v (可能已通过 hello 入册)", err)
	}

	// 落后节点的周期对齐（推 create 给 A）——这是真机上把已删库推回去的那一步。
	if err := c.e.SyncDatabaseCatalogToNode(a.id); err != nil {
		t.Fatalf("C SyncDatabaseCatalogToNode(A): %v", err)
	}

	if d1HasDatabase(t, a.e, "victim") {
		t.Fatalf("SHOW DATABASES on A: want victim NOT revived, got %v", d1Databases(t, a.e))
	}
	if d1HasDatabase(t, b.e, "victim") {
		t.Fatalf("SHOW DATABASES on B: want victim NOT revived, got %v", d1Databases(t, b.e))
	}
	// A 拒绝时同步回推 drop，C 应已删掉自己的过期条目（回 UP 后自我收敛）。
	if d1HasDatabase(t, c.e, "victim") {
		t.Fatalf("SHOW DATABASES on C: want stale victim removed after rejection, got %v", d1Databases(t, c.e))
	}
	tombs, err := c.e.DBTombstones()
	if err != nil {
		t.Fatalf("C DBTombstones: %v", err)
	}
	if _, ok := tombs["victim"]; !ok {
		t.Fatalf("C tombstone: want entry after回推 drop, got %v", tombs)
	}
}

// TestV212TombstoneTTLPrune 墓碑按 TTL 回收：窗口内保留，超期清理后不再拦截。
func TestV212TombstoneTTLPrune(t *testing.T) {
	a := newD1Node(t, "node-a")
	sess := a.e.NewSession()
	d1Exec(t, a.e, sess, "CREATE DATABASE tomb_ttl")
	d1Exec(t, a.e, sess, "DROP DATABASE tomb_ttl")

	// TTL 窗口内不回收。
	removed, err := a.e.PruneDBTombstones(time.Hour, time.Now())
	if err != nil {
		t.Fatalf("PruneDBTombstones(now): %v", err)
	}
	if removed != 0 {
		t.Fatalf("PruneDBTombstones(now): want 0 removed, got %d", removed)
	}
	if a.e.DBTombstoneCount() != 1 {
		t.Fatalf("tombstone count: want 1, got %d", a.e.DBTombstoneCount())
	}

	// 超过 TTL 后回收，且回收只针对过期条目。
	d1Exec(t, a.e, sess, "CREATE DATABASE tomb_ttl_keep")
	d1Exec(t, a.e, sess, "DROP DATABASE tomb_ttl_keep")
	removed, err = a.e.PruneDBTombstones(time.Hour, time.Now().Add(2*time.Hour))
	if err != nil {
		t.Fatalf("PruneDBTombstones(now+2h): %v", err)
	}
	if removed != 2 {
		t.Fatalf("PruneDBTombstones(now+2h): want 2 removed, got %d", removed)
	}
	if got := a.e.DBTombstoneCount(); got != 0 {
		t.Fatalf("tombstone count: want 0 after prune, got %d", got)
	}

	// TTL 之外（墓碑已回收）再收到 stale create：按既定边界放行（不再有裁决依据）。
	stale := cluster.DDLPushReq{DDLID: newDDLID(), Op: cluster.DDLOpCreateDatabase, Name: "tomb_ttl"}
	if err := a.e.ApplyRemoteDDL(stale); err != nil {
		t.Fatalf("apply create after prune: %v", err)
	}
	if !d1HasDatabase(t, a.e, "tomb_ttl") {
		t.Fatalf("SHOW DATABASES: want tomb_ttl accepted after prune, got %v", d1Databases(t, a.e))
	}
}

// TestV212TombstoneNoExtraRpcWhenClean 稳定态无墓碑时，建库路径不产生额外 pending、
// 墓碑表保持空（零额外 RPC / 零写放大）。
func TestV212TombstoneNoExtraRpcWhenClean(t *testing.T) {
	a := newD1Node(t, "node-a")
	sess := a.e.NewSession()
	d1Exec(t, a.e, sess, "CREATE DATABASE clean_t1")
	if got := d1PendingCount(t, a.st); got != 0 {
		t.Fatalf("pending ddl: want 0 (单机无远端), got %d", got)
	}
	if got := a.e.DBTombstoneCount(); got != 0 {
		t.Fatalf("tombstone count: want 0, got %d", got)
	}
	// 建库时刻有记录（墓碑裁决的新旧对照依赖它）。
	tx, err := a.e.tm.Begin()
	if err != nil {
		t.Fatalf("tm.Begin: %v", err)
	}
	defer tx.Rollback()
	created, err := loadDBCreatedAt(tx.Get)
	if err != nil {
		t.Fatalf("loadDBCreatedAt: %v", err)
	}
	if created["clean_t1"] <= 0 {
		t.Fatalf("db created_at: want > 0 for clean_t1, got %v", created)
	}
}
