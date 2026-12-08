// W18-3：REGION_PUSH 装载时"非本次 region 的陈旧路由条目"处理口径测试。
//
// 背景（W18-2 三节点真机复测日志错位）：
//
//	`sql: failover candidate node-b failed for region 9223372036854777247:
//	 cluster: push failed: sql: stale region epoch ... (rid=9223372036854777235)`
//
// 候选失败日志描述的是 region A，括号里的 rid 却是 region B。根因在
// Server.applyPush：它在装载前遍历整批 req.Routes 做 epoch 校验，只要任意一条
// 路由条目陈旧就整批 return err——而错误文本里的 rid 属那条被拒的无关条目，
// 于是发送端把"无关 region B 陈旧"记成了"候选装载 region A 失败"，既误导运维，
// 又让一次无关的陈旧路由条目把整个 failover 数据装载打掉。
//
// 本文件锁住修复后的口径：
//   - 非本次 region 的陈旧条目：跳过学习、不阻断整批装载（不覆盖本地路由视图）；
//   - 本次接收 region 自身的陈旧条目：仍整批拒绝（防旧视图覆盖新视图）。
package cluster

import (
	"fmt"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/storage/btree"
)

// newW183PushServer 构造带路由视图与可控 epoch 校验器的 Server：
// staleRID 指定的 region 被视为陈旧，其余放行（模拟 sql.Executor.CheckRegionPushEpoch）。
func newW183PushServer(t *testing.T, seed []sharding.RegionInfo, staleRID storage.ID) *Server {
	t.Helper()
	srv := NewServer(btree.NewKV(32), "node-b")
	router := sharding.NewRouter()
	for _, rg := range seed {
		if err := router.UpsertRegion(rg); err != nil {
			t.Fatalf("seed router: %v", err)
		}
	}
	srv.SetRouter(router)
	srv.SetRegionEpochChecker(func(clusterEpoch, regionEpoch uint64, rid storage.ID) error {
		if staleRID != 0 && rid == staleRID {
			return fmt.Errorf("sql: stale region epoch %d (term 0) < known 99 (term 0) (rid=%d)", regionEpoch, rid)
		}
		return nil
	})
	return srv
}

// TestW183PushSkipsUnrelatedStaleRoute：无关 region 的陈旧路由条目只跳过，
// 本次 region 数据照常装载，且本地视图不会被陈旧条目覆盖。
func TestW183PushSkipsUnrelatedStaleRoute(t *testing.T) {
	const (
		pushRID  storage.ID = 247
		staleRID storage.ID = 235
	)
	srv := newW183PushServer(t, []sharding.RegionInfo{
		// 本地视图：无关 region 235 当前归属 node-c，epoch 99（高于陈旧条目）。
		{RegionID: staleRID, StartKey: []byte("a"), EndKey: []byte("z"), Node: "node-c", RegionEpoch: 99},
	}, staleRID)

	key := sharding.EncodeRegionKey(pushRID, []byte("k1"))
	resp, err := srv.applyPush(&RegionPushReq{
		SrcID:  "node-a",
		Region: sharding.RegionInfo{RegionID: pushRID, StartKey: []byte("a"), EndKey: []byte("z"), RegionEpoch: 3},
		Rows:   []QueryRow{{Key: key, Value: []byte("v1")}},
		// 陈旧条目排在本次 region 之前：修复前会在这一条直接整批 return err。
		Routes: []sharding.RegionInfo{
			{RegionID: staleRID, StartKey: []byte("a"), EndKey: []byte("z"), Node: "node-b", RegionEpoch: 1},
			{RegionID: pushRID, StartKey: []byte("a"), EndKey: []byte("z"), Node: "node-b", RegionEpoch: 3},
		},
		ClaimOwner:   true,
		ClusterEpoch: 7,
	})
	if err != nil {
		t.Fatalf("无关 region 陈旧不应阻断装载，applyPush 返回错误: %v", err)
	}
	if resp.Rows != 1 {
		t.Fatalf("装载行数 = %d, want 1", resp.Rows)
	}

	// 本次 region 数据已落库（修复前该行不会写入）。
	if _, err := srv.st.Get(key); err != nil {
		t.Fatalf("本次 region 数据未装载: %v", err)
	}

	// 陈旧条目未覆盖本地视图：235 仍归属 node-c、epoch 99。
	rg, ok := srv.router.FindRegion(staleRID)
	if !ok {
		t.Fatalf("region %d 在路由视图中丢失", staleRID)
	}
	if rg.Node != "node-c" || rg.RegionEpoch != 99 {
		t.Fatalf("陈旧条目污染了本地视图: node=%q epoch=%d, want node-c/99", rg.Node, rg.RegionEpoch)
	}
}

// TestW183PushRejectsStaleOwnRegionRoute：本次接收 region 自身的路由条目陈旧
// 仍整批拒绝——防旧视图覆盖新视图（该保护不能因上面的跳过策略被削弱）。
func TestW183PushRejectsStaleOwnRegionRoute(t *testing.T) {
	const pushRID storage.ID = 247
	srv := newW183PushServer(t, nil, pushRID)

	key := sharding.EncodeRegionKey(pushRID, []byte("k2"))
	_, err := srv.applyPush(&RegionPushReq{
		SrcID:  "node-a",
		Region: sharding.RegionInfo{RegionID: pushRID, StartKey: []byte("a"), EndKey: []byte("z"), RegionEpoch: 3},
		Rows:   []QueryRow{{Key: key, Value: []byte("v2")}},
		Routes: []sharding.RegionInfo{
			{RegionID: pushRID, StartKey: []byte("a"), EndKey: []byte("z"), Node: "node-b", RegionEpoch: 1},
		},
		ClaimOwner:   true,
		ClusterEpoch: 7,
	})
	if err == nil {
		t.Fatalf("本次 region 自身陈旧必须整批拒绝，实际放行")
	}
	if _, gerr := srv.st.Get(key); gerr == nil {
		t.Fatalf("整批拒绝后不应装载任何行")
	}
}
