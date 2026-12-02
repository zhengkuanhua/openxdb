package cluster

// T34 跨节点 DDL 元数据广播协议。
//
// 帧（在 M4/2PC/TSO 之后扩展）：
//
//	30 DDL_PUSH    -> 31 DDL_PUSH_OK
//
// 协调者在 DDL 本地提交成功后，把表目录变更（按表粒度 upsert/delete）广播到
// 全部在线注册节点；载荷不引用 sql 类型（Meta 为 TableMeta 的 JSON 字节），
// 避免 cluster 与 sql 包循环依赖。节点侧 apply 由注入回调（SetDDLApply）执行，
// 应用失败回 Err，协调者据此记录 pending 待重放。详见 docs/T34_m20_cross_node_ddl.md。

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"sort"
	"strings"
)

const (
	msgDDLPush   byte = 30
	msgDDLPushOK byte = 31

	// v2.1.2 D1-R-2（库目录入向补齐）新增请求-响应帧：
	// 落后节点主动向在线对端索取库目录快照，自行补齐本地缺失库。
	// 出向 DDL_PUSH 只能由"掌握权威目录的一方"发起，单节点自己的缺口
	// （对端不跑周期对齐、对端把本节点判 DOWN、节点重启后只有它自己缺库）
	// 无法靠出向覆盖，故补一条入向拉取通道。
	msgCatalogPull   byte = 34
	msgCatalogPullOK byte = 35
)

// DDL 目录操作类型（Op 字段取值）。
const (
	DDLOpCreate = "create" // CREATE TABLE：目标节点无该表则追加，有则覆盖（幂等）
	DDLOpAlter  = "alter"  // ALTER TABLE：按 TableID 覆盖最新表条目
	DDLOpDrop   = "drop"   // DROP TABLE：按 TableID 移除表条目

	// v2.1.0 D1（库目录跨节点同步）：database 库目录 DDL 复用同一 DDL_PUSH 帧，
	// TableID 恒为 0、Name 为库名、Meta 为空。Op 取独立取值而与表级操作区分，
	// 使表级按 TableID 幂等收敛与库级按库名幂等收敛互不干扰。
	DDLOpCreateDatabase = "create_database" // CREATE DATABASE：目标节点无该库则追加（幂等）
	DDLOpDropDatabase   = "drop_database"   // DROP DATABASE：按库名移除目录条目（级联表 DROP 另逐表广播）
)

// DDLPushReq DDL_PUSH 载荷。
// DDLID 为协调者生成的广播标识（审计/测试用，幂等不依赖它）。
// Meta 为 TableMeta 的 JSON 序列化字节（Op=create/alter 时携带，JSON 帧自动 base64）；
// Op=drop 时 Meta 为空，以 TableID+Name 定位删除目标。
//
// v2.1.2 D1-R-1（删除墓碑）新增两个可选字段，仅库级 Op 使用：
//   - Source：发起方节点 ID。接收端在"create_database 被本地墓碑拒绝"时需要回推
//     一条 drop_database 给发起方使其收敛；老版本载荷缺该字段时不做回推。
//   - DBCreatedAt：被推库在发起方记录到的建库时刻（unixnano，0 = 未知）。
//     接收端用它对照本地墓碑的删除时刻判新旧：建库时刻不晚于删除时刻即拒绝复活。
type DDLPushReq struct {
	DDLID       string `json:"ddl_id"`
	Op          string `json:"op"`
	TableID     uint64 `json:"table_id"`
	Name        string `json:"name"`
	Meta        []byte `json:"meta,omitempty"`
	Source      string `json:"source,omitempty"`
	DBCreatedAt int64  `json:"db_created_at,omitempty"`
}

// DDLPushResp DDL_PUSH_OK 载荷。
type DDLPushResp struct {
	Err  string `json:"err,omitempty"`
	Done bool   `json:"done"`
}

// SetDDLApply 注入节点侧 DDL 元数据 apply 回调（由 db 装配 sql.Executor 的方法）。
// 回调负责：读取本地表目录 -> 按 TableID upsert/delete -> 独立事务写回。
func (s *Server) SetDDLApply(fn func(req DDLPushReq) error) {
	s.ddlApply = fn
}

// handleDDLPush 处理 DDL_PUSH：调用注入的 apply 回调，回执 DDL_PUSH_OK。
// 无注入回调时返回错误（未装配集群 DDL 能力的节点不接收目录变更）。
func (s *Server) handleDDLPush(conn net.Conn, payload []byte) {
	var req DDLPushReq
	resp := DDLPushResp{}
	if err := unmarshalJSON(payload, &req); err != nil {
		resp.Err = "cluster: bad ddl push payload: " + err.Error()
		mustWriteJSON(conn, msgDDLPushOK, resp)
		return
	}
	if s.ddlApply == nil {
		resp.Err = "cluster: ddl apply not configured"
		mustWriteJSON(conn, msgDDLPushOK, resp)
		return
	}
	if err := s.ddlApply(req); err != nil {
		resp.Err = "cluster: ddl apply failed: " + err.Error()
		mustWriteJSON(conn, msgDDLPushOK, resp)
		return
	}
	resp.Done = true
	mustWriteJSON(conn, msgDDLPushOK, resp)
}

// PushDDL 将 DDL 目录变更推送到目标节点（协调者 -> 数据节点）。
func (m *Manager) PushDDL(nodeID string, req DDLPushReq) error {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return err
	}
	return m.clientFor(n.ID).pushDDL(req)
}

// pushDDL 短连接发送 DDL_PUSH 并读取 DDL_PUSH_OK。
func (c *Client) pushDDL(req DDLPushReq) error {
	addr, err := c.mgr.NodeAddr(c.nodeID)
	if err != nil {
		return err
	}
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	payload, err := marshalJSON(req)
	if err != nil {
		return err
	}
	if err := writeFrame(conn, msgDDLPush, payload); err != nil {
		return err
	}
	typ, raw, err := readFrame(conn)
	if err != nil {
		return err
	}
	if typ != msgDDLPushOK {
		return errors.New("cluster: unexpected ddl push reply")
	}
	var resp DDLPushResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		return err
	}
	if resp.Err != "" {
		return errors.New("cluster: ddl push failed: " + resp.Err)
	}
	return nil
}

// CatalogDBEntry 库目录条目（v2.1.2 D1-R-2 入向拉取载荷）。
// DBCreatedAt 为建库时刻（unixnano，0 = 未知/升级前老库），
// 供拉取方与本地墓碑对照裁决，语义与 DDLPushReq.DBCreatedAt 一致。
type CatalogDBEntry struct {
	Name        string `json:"name"`
	DBCreatedAt int64  `json:"db_created_at,omitempty"`
}

// CatalogDigest 计算库目录摘要（v2.1.2 D1-R-2 摘要比对前置）。
//
// 口径：库名集合（排序+去重后按换行拼接）的 sha256 十六进制串，**不含建库时刻**。
// 理由：两端的判断目标只是"本端是否缺库"，取决于库名集合；建库时刻在升级前老库上
// 可能为 0，纳入摘要会让两端永远不可比，从而退化为每轮全量传输。
// 空集合也有确定摘要（sha256 of 空串），因此"空串"只用于表达"本端未提供摘要"
// （快照不可用），不会与"零库"混淆。
func CatalogDigest(entries []CatalogDBEntry) string {
	names := make([]string, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		name := e.Name
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	sort.Strings(names)
	sum := sha256.Sum256([]byte(strings.Join(names, "\n")))
	return hex.EncodeToString(sum[:])
}

// CatalogPullReq CATALOG_PULL 载荷：请求方节点 ID（审计用，裁决不依赖它）。
//
// v2.1.2 D1-R-2 摘要前置：Digest 非空时表示请求方已给出本端库目录摘要，
// 节点侧比对一致则只回 DigestMatch、不回 Databases（稳定态零全量传输）。
// 旧版本节点不识别该字段时按原语义回全量快照，拉取方以"对端未给摘要"
// 降级处理，不会报错。
type CatalogPullReq struct {
	NodeID string `json:"node_id,omitempty"`
	Digest string `json:"digest,omitempty"`
}

// CatalogPullResp CATALOG_PULL_OK 载荷：本节点库目录快照。
// 快照只含"本节点认为存在"的库，不含墓碑；墓碑语义保留在拉取方本地裁决，
// 避免把"谁删的"这一强本地状态跨节点搬运。
//
// v2.1.2 D1-R-2：Digest 为本节点库目录摘要；DigestMatch=true 表示与请求方
// 给出的摘要一致，此时 Databases 故意留空（不发全量条目）。老版本拉取方
// 不读这两个字段，收到空 Databases 之外的行为与原来一致（它不会发摘要，
// 因此本节点也不会回 DigestMatch）。
type CatalogPullResp struct {
	Databases   []CatalogDBEntry `json:"databases,omitempty"`
	Digest      string           `json:"digest,omitempty"`
	DigestMatch bool             `json:"digest_match,omitempty"`
	Err         string           `json:"err,omitempty"`
}

// SetCatalogSnapshot 注入节点侧库目录快照回调（由 db.StartCluster 装配
// sql.Executor.CatalogSnapshot）。nil = 未装配，CATALOG_PULL 回执 Err，
// 拉取方按"对端不支持"降级（不阻断对齐主流程）。
func (s *Server) SetCatalogSnapshot(fn func() ([]CatalogDBEntry, error)) {
	s.catalogSnapshot = fn
}

// handleCatalogPull 处理 CATALOG_PULL：回执本节点库目录快照。
func (s *Server) handleCatalogPull(conn net.Conn, payload []byte) {
	var req CatalogPullReq
	resp := CatalogPullResp{}
	if err := unmarshalJSON(payload, &req); err != nil {
		resp.Err = "cluster: bad catalog pull payload: " + err.Error()
		mustWriteJSON(conn, msgCatalogPullOK, resp)
		return
	}
	if s.catalogSnapshot == nil {
		resp.Err = "cluster: catalog snapshot not configured"
		mustWriteJSON(conn, msgCatalogPullOK, resp)
		return
	}
	dbs, err := s.catalogSnapshot()
	if err != nil {
		resp.Err = "cluster: catalog snapshot failed: " + err.Error()
		mustWriteJSON(conn, msgCatalogPullOK, resp)
		return
	}
	// v2.1.2 D1-R-2 摘要比对前置：请求方给出摘要且与本端一致时，说明两端
	// 库名集合已无差异，只回摘要命中、不回全量条目——稳定态因此零条目传输。
	resp.Digest = CatalogDigest(dbs)
	if req.Digest != "" && req.Digest == resp.Digest {
		resp.DigestMatch = true
		mustWriteJSON(conn, msgCatalogPullOK, resp)
		return
	}
	resp.Databases = dbs
	mustWriteJSON(conn, msgCatalogPullOK, resp)
}

// FetchCatalog 从目标节点拉取库目录快照（v2.1.2 D1-R-2）。
func (m *Manager) FetchCatalog(nodeID string) ([]CatalogDBEntry, error) {
	entries, _, _, err := m.FetchCatalogWithDigest(nodeID, "")
	return entries, err
}

// FetchCatalogWithDigest 带本地库目录摘要向目标节点拉取库目录（v2.1.2 D1-R-2）。
//
// digest 传本端 CatalogDigest 结果：节点侧比对一致时回 digestMatch，
// 此时 entries 为空且不应产生任何本地写入。digest 传空串等价于原全量语义
// （兼容旧调用方，也用于本端快照不可用的降级路径）。
// remoteDigest 为对端回报的摘要，对端为不识别摘要的老版本时为空串。
func (m *Manager) FetchCatalogWithDigest(nodeID, digest string) (entries []CatalogDBEntry, remoteDigest string, digestMatch bool, err error) {
	n, err := m.ensureRemote(nodeID)
	if err != nil {
		return nil, "", false, err
	}
	return m.clientFor(n.ID).fetchCatalog(m.SelfID, digest)
}

// fetchCatalog 短连接发送 CATALOG_PULL 并读取 CATALOG_PULL_OK。
func (c *Client) fetchCatalog(selfID, digest string) (entries []CatalogDBEntry, remoteDigest string, digestMatch bool, err error) {
	addr, err := c.mgr.NodeAddr(c.nodeID)
	if err != nil {
		return nil, "", false, err
	}
	conn, err := dial(addr)
	if err != nil {
		return nil, "", false, err
	}
	defer conn.Close()
	payload, err := marshalJSON(CatalogPullReq{NodeID: selfID, Digest: digest})
	if err != nil {
		return nil, "", false, err
	}
	if err := writeFrame(conn, msgCatalogPull, payload); err != nil {
		return nil, "", false, err
	}
	typ, raw, err := readFrame(conn)
	if err != nil {
		return nil, "", false, err
	}
	if typ != msgCatalogPullOK {
		return nil, "", false, errors.New("cluster: unexpected catalog pull reply")
	}
	var resp CatalogPullResp
	if err := unmarshalJSON(raw, &resp); err != nil {
		return nil, "", false, err
	}
	if resp.Err != "" {
		return nil, "", false, errors.New("cluster: catalog pull failed: " + resp.Err)
	}
	return resp.Databases, resp.Digest, resp.DigestMatch, nil
}

// mustWriteJSON 写 JSON 载荷帧（handle 层错误已由上层记录，此处不回传）。
func mustWriteJSON(conn net.Conn, typ byte, v interface{}) {
	payload, err := marshalJSON(v)
	if err != nil {
		return
	}
	_ = writeFrame(conn, typ, payload)
}
