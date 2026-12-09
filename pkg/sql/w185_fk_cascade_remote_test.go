package sql

// v2.5.0 W18-5 缺陷修复验收用例：跨节点外键联动（ON DELETE CASCADE）漏做。
//
// 缺陷背景（v1.14 真机复测 TC-W142-021）：
//   父表在 node-a、子表 region 归属被自动平衡迁移到 node-b 后，从 node-a
//   删除父行时父行删除成功，但子表被引用行未被级联删除（202/203 上
//   稳定复现 `跨库 ON DELETE CASCADE 生效(期望 0) got[1] want[0]`；
//   在 201 上同一语句正常，说明与 region 归属相关）。
//
// 根因：collectFKDeleteOps / collectFKUpdateOpsRec 用 e.scanMerged 只扫本地
// 事务可见范围，子表 region 归属在远端时本地一行都扫不到，级联动作被静默跳过。
//
// 修复口径：新增 fkChildScanPairs，只要子表有任一 range 不属本机，就把整批
// range 交给集群感知扫描（本地走本地合并扫描、远端走 QUERY_REQ），单机与
// 全本地部署保持原路径（零回归）。

import (
	"encoding/json"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/tso"
)

// v185CatalogTable 从节点表目录解析指定库表元数据。
func v185CatalogTable(t *testing.T, st storage.Storage, db, name string) *TableMeta {
	t.Helper()
	raw, err := st.Get(metaKey)
	if err != nil {
		t.Fatalf("get catalog: %v", err)
	}
	var tabs []*TableMeta
	if err := json.Unmarshal(raw, &tabs); err != nil {
		t.Fatalf("decode catalog: %v", err)
	}
	for _, tb := range tabs {
		if tb == nil {
			continue
		}
		if tb.Name == name && tb.DB == db {
			return tb
		}
	}
	t.Fatalf("catalog: table %s.%s not found (tables=%d)", db, name, len(tabs))
	return nil
}

// v185RowCount 统计语句返回的单值行数（COUNT(*)）。
func v185RowCount(t *testing.T, e *Executor, sess *Session, text string) int64 {
	t.Helper()
	res := d1Exec(t, e, sess, text)
	if len(res.Rows) != 1 || len(res.Rows[0]) == 0 {
		t.Fatalf("%q: want 1 single-value row, got %d rows", text, len(res.Rows))
	}
	return res.Rows[0][0].I
}

// v185ChildRowKey 计算子表某主键行的物理键（含隐式 region 前缀）。
func v185ChildRowKey(t *testing.T, meta *TableMeta, pk Value) []byte {
	t.Helper()
	pkRaw, err := pkBytes(meta, pk)
	if err != nil {
		t.Fatalf("pkBytes: %v", err)
	}
	rid := sharding.ImplicitRegionID(storage.ID(meta.ID))
	return sharding.EncodeRegionKey(rid, EncodeTableKey(meta.ID, pkRaw))
}

// v185SeedChildRow 直接在归属节点写入子表行（模拟该行已落在远端 region 上）。
func v185SeedChildRow(t *testing.T, st storage.Storage, meta *TableMeta, key []byte, row []Value) {
	t.Helper()
	val, err := encodeRow(meta, row)
	if err != nil {
		t.Fatalf("encodeRow: %v", err)
	}
	if err := st.Write(&storage.WriteBatch{Puts: []storage.KVPair{{Key: key, Value: val}}}); err != nil {
		t.Fatalf("seed child row: %v", err)
	}
}

// TestW185FKCascadeDeletesRemoteChildRow 子表 region 归属远端节点时，
// 在父表所在节点删除父行必须把远端被引用子行一并级联删除。
func TestW185FKCascadeDeletesRemoteChildRow(t *testing.T) {
	a := newD1Node(t, "node-a")
	b := newD1Node(t, "node-b")
	d1Join(t, a, b)

	// 转发型写（远端 region 上的级联删除）需要协调者能力（mgr + TSO）。
	a.e.ts = tso.New()

	sess := a.e.NewSession()
	d1Exec(t, a.e, sess, "CREATE DATABASE fk_ca")
	d1Exec(t, a.e, sess, "CREATE DATABASE fk_cd")
	d1Exec(t, a.e, sess, "CREATE TABLE fk_ca.p (id INT PRIMARY KEY)")
	d1Exec(t, a.e, sess, "USE fk_cd")
	d1Exec(t, a.e, sess, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES fk_ca.p (id) ON DELETE CASCADE)")

	childMeta := v185CatalogTable(t, a.st, "fk_cd", "c")
	// 把子表隐式整表 region 归属改到 node-b：模拟自动平衡把子表迁走后的拓扑。
	if !a.e.router.SetImplicitRegionOwner(storage.ID(childMeta.ID), "node-b") {
		t.Fatalf("SetImplicitRegionOwner(fk_cd.c -> node-b) failed")
	}
	if a.e.regionLocal(storage.ID(sharding.ImplicitRegionID(storage.ID(childMeta.ID)))) {
		t.Fatalf("precondition: child region must be remote-owned on node-a")
	}

	// 子表行落在 node-b（该行在 node-a 的本地键空间不存在，即缺陷复现前提）。
	childKey := v185ChildRowKey(t, childMeta, IntVal(1))
	v185SeedChildRow(t, b.st, childMeta, childKey, []Value{IntVal(1), IntVal(7)})

	// 父表行落在 node-a 本地。
	d1Exec(t, a.e, sess, "INSERT INTO fk_ca.p (id) VALUES (7)")

	// 跨节点读可见性：父节点按远端扫描能看到子行（读路径本就集群感知）。
	if got := v185RowCount(t, a.e, sess, "SELECT COUNT(*) FROM fk_cd.c"); got != 1 {
		t.Fatalf("precondition: cluster read of fk_cd.c: want 1, got %d", got)
	}

	// 缺陷点：删除父行必须触发对远端子行的级联删除。
	d1Exec(t, a.e, sess, "DELETE FROM fk_ca.p WHERE id = 7")

	if got := v185RowCount(t, a.e, sess, "SELECT COUNT(*) FROM fk_cd.c"); got != 0 {
		t.Fatalf("W18-5: ON DELETE CASCADE over remote child region: want 0 child rows, got %d", got)
	}
	if _, err := b.st.Get(childKey); err == nil {
		t.Fatalf("W18-5: remote child row still present on node-b after cascade delete")
	}
}

// TestW185FKCascadeSingleNodeRegression 单机（无远端节点）级联删除行为不变：
// 子表行本地可见时按原路径删除，且不触发任何集群扫描。
func TestW185FKCascadeSingleNodeRegression(t *testing.T) {
	a := newD1Node(t, "node-a")
	sess := a.e.NewSession()
	d1Exec(t, a.e, sess, "CREATE DATABASE fk_sa")
	d1Exec(t, a.e, sess, "CREATE DATABASE fk_sd")
	d1Exec(t, a.e, sess, "CREATE TABLE fk_sa.p (id INT PRIMARY KEY)")
	d1Exec(t, a.e, sess, "USE fk_sd")
	d1Exec(t, a.e, sess, "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES fk_sa.p (id) ON DELETE CASCADE)")

	d1Exec(t, a.e, sess, "INSERT INTO fk_sa.p (id) VALUES (7)")
	d1Exec(t, a.e, sess, "INSERT INTO fk_sd.c (id, pid) VALUES (1, 7)")
	if got := v185RowCount(t, a.e, sess, "SELECT COUNT(*) FROM fk_sd.c"); got != 1 {
		t.Fatalf("single node: want 1 child row before delete, got %d", got)
	}

	d1Exec(t, a.e, sess, "DELETE FROM fk_sa.p WHERE id = 7")
	if got := v185RowCount(t, a.e, sess, "SELECT COUNT(*) FROM fk_sd.c"); got != 0 {
		t.Fatalf("single node regression: want 0 child rows after cascade delete, got %d", got)
	}
	if a.mgr.HasRemoteNodes() {
		t.Fatalf("single node regression: want no remote peers")
	}
}
