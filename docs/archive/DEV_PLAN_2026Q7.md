---
AIGC:
    Label: "1"
    ContentProducer: 001191440300708461136T1XGW3
    ProduceID: 60bbebc6db5a512fc5d10abafd5f3b57_072657b6d01e11f1b37d525400248c00
    ReservedCode1: yDw4pAQMnEZfbXsHt8DfKwIg6VilpY4FN+D8KTwJoCJm21KRDtAp4UM2+fd9rf04o+0qy8rn73WtUpKaqdS85tlaMx3PpcibTFNv190PX8uH0IKkE+TDzmfU/+rLdtAz/H/UcApJlwLq0b3GDYWcuXcHwdx5VVgL+jr/UR1pcRpxDdVA/qRvxhvqUvo=
    ContentPropagator: 001191440300708461136T1XGW3
    PropagateID: 60bbebc6db5a512fc5d10abafd5f3b57_072657b6d01e11f1b37d525400248c00
    ReservedCode2: yDw4pAQMnEZfbXsHt8DfKwIg6VilpY4FN+D8KTwJoCJm21KRDtAp4UM2+fd9rf04o+0qy8rn73WtUpKaqdS85tlaMx3PpcibTFNv190PX8uH0IKkE+TDzmfU/+rLdtAz/H/UcApJlwLq0b3GDYWcuXcHwdx5VVgL+jr/UR1pcRpxDdVA/qRvxhvqUvo=
---

# OpenXDB DEV_PLAN 2026Q7（v1.10.0 起）

## 1. 文档说明

- **范围**：对商业/生态（T32/T36/T37/T38）、m20 里程碑（T33/T34/T35）、备份恢复、HA 脑裂防护（HA_BRAIN_SPLIT_DESIGN）、历史遗留未跟踪文件及扫描新缺口等候选方向做交叉核对后，仅将**未落地项**入排期。
- **方法**：代码关键字扫描 + 测试/文件存在性 + git 跟踪状态 + 设计文档登记，四方交叉验证真实状态，不单信文档登记（吸取触发器/物化视图 M15 版"文档标未立项、代码已实现"教训）。
- **产物约束**：本文档为纯文档产物，**不入库、不提交**；T28 系列及随代码变更的文档随代码提交（与 Q4/Q5/Q6 约定一致）。
- **版本基线**：当前 HEAD 为 `b73bb9a`（v1.9.0 物化视图增量刷新）；Q7 从 **v1.10.0** 起排期。
- **已入库基线文件**（交叉核对依据，均为 `git ls-files` 确认在版本库内）：见第 4 节证据列。

## 2. 排期汇总

| 版本 | 推荐主题 | 推荐项（优先级） | 状态 |
|---|---|---|---|
| v1.10.0 | HA 脑裂防护生产化 | 脑裂开关默认开启评估（P0）、多节点组网脑裂演练（P1）、HA_BRAIN_SPLIT_DESIGN 状态对齐（P1）、dup_repro 入库决策（P2）、backup_schedule 测试补齐（P2） | 排期中 |
| v1.11.0 | 商业生态增强与文档对齐 | 商业能力增强项（T32/T36/T37 后续 P2）、README/KNOWN_LIMITATIONS 版本同步（P1）、生态导出回归（P2） | 排期中 |
| v1.12.0 | 性能与精度优化 | pipeline/协议解析性能优化（P1）、DECIMAL 高精度扩展（P2）、备份/导入提速（P2）、组提交默认开启评估（P2） | 已完成 |
| v1.13.0 | 服务端并发与 E5 pipeline 化 | 服务端多连接并发处理（P1）、E5 脚本 pipeline 化（P1）、E5 受控复测（P1）、文档同步（P2） | 已完成 |
| v1.15.0 | SQL 执行层性能优化 | W1 Scan 快路径（P0）、W2 COUNT 快速路径（P0）、W3 列投影下推（P1）、W4 ORDER BY 索引扫描/DISTINCT 免排序（P1）、W5 E5 受控复测+版本号统一+文档收尾（P1） | 已完成 |

> 推荐规则沿用 Q6：每版一主题，P0/P1 基线与 HA 优先，P2 为 SQL/性能增量；未立项项不占版本。

## 3. 详细排期

### 3.1 v1.10.0 —— HA 脑裂防护生产化（主题）

**背景**：交叉核对发现 HA 脑裂防护**主体代码与测试已落地**（epoch/quorum/fencing/分区检测/回迁自动化均有实现并入库，见 4.4 证据），但开关默认关闭、设计文档仍为 Draft、尚未做多节点组网演练，处于"部分实现→可生产化"过渡态。

| 需求项 | 优先级 | 周期 | 依据 |
|---|---|---|---|
| 脑裂防护开关默认开启评估（ha_epoch_enabled / ha_quorum_enabled） | P0 | 3d | pkg/db/epoch.go：两开关默认关闭，开启后升主需多数派仲裁、写路径 fencing；生产默认值需压测与回归确认 |
| 多节点组网脑裂演练（分区→仲裁拒绝升主→恢复→Reconcile/回迁全链路） | P1 | 5d | pkg/db/ha.go（PromoteToMaster/quorumGuard/ReconcileAfterPartition/TryRejoinAsFollower）、pkg/cluster/partition.go；单测已有，缺真实组网验证 |
| HA_BRAIN_SPLIT_DESIGN.md 状态对齐（Draft→已实现+未落地项清单） | P1 | 1d | 文档当前标 Draft v0.1，代码已实现 P0/P1/P2 主体，登记滞后 |
| pkg/sql/dup_repro_test.go 入库决策（保留不入库 or 纳入版本库） | P2 | 0.5d | git status 唯一未跟踪测试文件（并发事务 duplicate 复现测试）；fixregions/mysqlproto_adv/p1_10_edge 均已入库，此文件去留需明确 |
| backup_schedule 测试补齐（调度周期/保留份数/远程 push-pull 路径） | P2 | 3d | pkg/sql/backup_schedule.go 已入库但无同名测试文件（需补 backup_schedule_test.go） |

**执行状态**：已完成（v1.10.0，2026-10-25）。
- P0 开关默认开启评估与落地：`ha.epochEnabled` 默认开启（pkg/db/db.go DB.Open 置 true，quorum 保持默认关闭）；三包全量回归全绿（pkg/db 37.0s / pkg/replication 11.9s / pkg/sql 51.9s），既有基线无破坏；评估结论写入 HA_BRAIN_SPLIT_DESIGN.md §5.5；
- P1 组网脑裂演练：新增 pkg/db/brain_split_drill_test.go `TestP1BrainSplitDrill`（三节点分区→MajorityOK 翻转→B 升主→A 降级只读+fencing→回迁就绪，PASS）；TestM6AutoReassignRegionAfterDown 按 P1 持有校验适配；
- P1 设计文档对齐：HA_BRAIN_SPLIT_DESIGN.md Draft→已落地（v1.0），补已实现语义清单、开关评估结论、演练覆盖矩阵（§5.5）；
- P2 dup_repro 入库决策：pkg/sql/dup_repro_test.go 审查为有效并发正确性测试（TestDupReproConcurrent，8 会话并发事务复现 duplicate、断言 dup>0 即失败），**纳入本次提交**；
- P2 backup_schedule 测试补齐：新增 pkg/sql/backup_schedule_test.go（触发/跳过/失败恢复/保留轮转 4 用例，全部 PASS）。

### 3.2 v1.11.0 —— 商业生态增强与文档对齐（主题）

**背景**：T32/T36/T37/T38 全部已完成并入库，本版聚焦登记对齐与后续增强，避免文档滞后再次导致状态误判。

| 需求项 | 优先级 | 周期 | 依据 |
|---|---|---|---|
| README/KNOWN_LIMITATIONS 版本同步（当前 README 仍标 v1.3.0/v1.6.0，实际 v1.9.0） | P1 | 1d | README 版本号与 HEAD 不一致；KNOWN_LIMITATIONS 部分条目（如 CREATE DATABASE、binlog/mysqldump 全选项）已被 v1.6.0 T43/T44 落地，需更新 |
| T32 生态导出增强（JSON/Parquet 大结果集流式写、导出限流） | P2 | 4d | pkg/sql/export_json.go、pkg/export/parquet.go 已实现基础版；大表导出内存占用无流式保障 |
| T36 TLS 生产化（AutoTLS 默认关闭评估、证书轮换指引） | P2 | 3d | pkg/sql/gen_cert.go、pkg/server/listener.go 已实现；生产证书管理与轮换文档缺失 |
| T37 告警通知渠道扩展（webhook/钉钉/企业微信） | P2 | 4d | pkg/sql/alert_rules.go 已实现引擎+通知回调，仅内置 logx 通知，外部渠道未接 |
| 生态导出回归（m19 测试矩阵补 run 级验证） | P2 | 2d | T32 设计文档含测试计划，parquet_test.go/m19_export_test.go 已入库，补大文件回归 |

**执行状态**：已完成（v1.11.0，2026-10-25）。
- P1 README/KNOWN_LIMITATIONS 文档对齐：README 版本同步至 v1.10.0（简介版本号、特性亮点表补 SQL 子集扩展/HA 脑裂防护/流式导出/TLS 热轮换/webhook 告警/备份调度，版本状态节补 v1.4.0~v1.10.0 条目）；KNOWN_LIMITATIONS 版本头同步 v1.10.0，§1.1（ALTER 列级/CREATE DATABASE 已落地）、§1.2（binlog/mysqldump 已支持）、§1.3（存储过程/触发器范围扩充）、§2.1（会话锁已细化、客户端 pipeline 已落地）、§5（TLS 默认明文策略修正 + 热轮换）更新，新增 §3.4 quorum 开关边界条目；
- P2 T32/T36/T37 后续增强落地：T32 生态导出流式化——新增 pkg/export/parquet_writer.go 多 RowGroup 流式写出，export_json.go 改流式 parquetExporter，csv.go execExport 按 exportChunkRanges=64 分块扫描解码立即写盘（内存有界）；T37 告警规则级 webhook——AlertRule.Webhook 字段（JSON omitempty）、notifyLocked 异步 POST 触发/恢复载荷、parseAlertRulesJSON 拒绝非 http/https URL，新增 alert_webhook_test.go 三用例；T36 TLS 热轮换——AutoListener RWMutex/SetConfig/currentConfig、server.go SetTLS 加锁 + syncAutoListenerConfig、ReloadTLS，新增 tls_reload_test.go（TestAutoListenerConfigRotate/TestServerReloadTLS）；
- P1 quorum 全量开启评估：代码级影响面核对（pkg/db/epoch.go quorumGuard：Cluster==nil 拒、n<2 拒、两节点 up=1<2 拒）确认全量开启破坏单节点自动升主与两节点主从自动升主语义，**保持默认关闭**；结论写入 HA_BRAIN_SPLIT_DESIGN.md §5.5 与 KNOWN_LIMITATIONS §3.4；
- 验收：`go build ./...` 通过；pkg/export（0.7s）、pkg/server（5.6s）、pkg/sql（46.8s）三包全量测试全绿，既有基线无破坏；
- 交付：按粒度拆 4 个 commit（export 流式导出 / sql webhook / server TLS 热轮换 / docs 文档对齐）双端推送一致。

### 3.3 v1.12.0 —— 性能与精度优化（主题）

**背景**：KNOWN_LIMITATIONS 第 2 章公开的性能边界与 DECIMAL 4 位小数精度限制，为真实未落地缺口。

| 需求项 | 优先级 | 周期 | 依据 |
|---|---|---|---|
| pipeline/协议解析性能优化（全量对话边界覆层、逐词语句在线解析） | P1 | 6d | KNOWN_LIMITATIONS 2.1：read 1.73 TPS / write 0.93 TPS（单机客户端），高并发写入/合并负载受限 |
| DECIMAL 高精度扩展（4 位小数 → 可配置精度） | P2 | 5d | KNOWN_LIMITATIONS 1.4：DECIMAL 固定 4 位小数，金融场景需整数单位规避 |
| 备份/恢复与大批量导入提速（IMPORT BATCH 语义强化） | P2 | 4d | KNOWN_LIMITATIONS 2.2：大批量备份/导入耗时与数值量级相关 |
| 组提交（group commit）默认开启评估 | P2 | 3d | pkg/wal/wal.go SetGroupCommit 默认关闭；B2_group_commit.md 已设计，需压测后决定默认值 |

**执行状态**：已完成（v1.12.0，2026-10-25）。
- P1 pipeline/协议解析优化：mysqlproto.go 全量对话边界 bufio 读覆层（mysqlConn 外层 bufio.Reader，减少逐字节读系统调用）；handshake.go 增 `serverStatusMoreResults=0x0008`；command.go 重构 handleQuery 为 splitSQLStatements 切分逐条执行（引号/单双引号/注释内分号安全跳过），多结果串行返回并置 MORE_RESULTS 状态位，单语句行为兼容；新增 mysqlproto_multistmt_test.go（14 切分用例 + COM_QUERY 多语句流 3 用例）；
- P2 DECIMAL 高精度扩展：value.go 值对象新增 DS 小数位字段 + parseDecimalScaled/decValScaled/pow10Int64 等，parser/executor/ast/csv/export_json/procedure 联动（跨 scale 对齐比较/舍入、行协议按声明 scale 保留小数、JSON 导出不再 ParseFloat 近似）；新增 v1_12_decimal_internal_test.go / v1_12_decimal_precision_test.go；
- P2 备份导入提速：IMPORT BATCH 语义强化（按批事务提交、批内原子失败整批回滚、错误计数）；新增 v1_12_import_test.go；
- P2 组提交默认开启评估：pkg/wal/wal.go SetGroupCommit 默认改为 true，Append 仅写缓冲、SyncUpTo 合并 fsync；E5 实测收益 write 0.93→1.25 TPS（+34%）、TPC-C tpmC 13.5→41.0（+204%），结论写入 KNOWN_LIMITATIONS §2.3；
- E5 基准复测：OLTP read 1.33 / write 1.25 / read_write 1.22 TPS；TPC-C 5 仓 tpmC 41.00 / tpm_total 88.50（数据重置后干净运行）；
- 回归：`go build ./...` 通过；全仓 `go test ./...` 21 包全绿（含 pkg/db 43s、pkg/sql 65s），脑裂演练测试竞态修复（轮询等待 Replicator 停止）；
- 交付：按主题拆 5 个 commit（pipeline 优化 / DECIMAL 精度 / 导入提速 / 组提交 / 回归修复 + docs 文档对齐）双端推送一致。

### 3.4 v1.13.0 —— 服务端并发与 E5 pipeline 化（主题）

**背景**：KNOWN_LIMITATIONS 2.1 点名单连接逐命令串行瓶颈（协议读侧每连接单 goroutine scanner 逐行串行读命令）；E5 高并发下客户端存在连接超时错误（errs 含重试连接）待排查根因。

| 需求项 | 优先级 | 周期 | 依据 |
|---|---|---|---|
| 服务端多连接并发处理（消除单连接逐命令串行，会话级隔离、既有测试兼容、单节点零回归） | P1 | 4d | pkg/server/server.go REPLSession 逐行串行读命令；mysqlproto 多语句切分已具备基础 |
| E5 基准脚本 pipeline 化（bench_oltp.py/bench_tpcc.py 事务内语句客户端 pipeline 批量发送） | P1 | 2d | v1.5.0 客户端 pipeline + v1.12.0 服务端多语句切分已具备基础 |
| E5 受控复测（干净重置 + 多轮取中位数，排查高并发连接超时 errs 根因并修复） | P1 | 3d | KNOWN_LIMITATIONS 2.1：TPC-C 高并发下客户端连接超时 errs |
| 文档同步（README/KNOWN_LIMITATIONS 至 v1.13.0，DEV_PLAN 补 v1.13.0 排期标已完成不入库） | P2 | 1d | 版本头与性能边界需同步更新 |

**执行状态**：已完成（v1.13.0，2026-10-25）。
- P1 服务端多连接并发处理：pkg/server/server.go REPLSession 读侧改造为 reader goroutine 预读 + 有界 channel（256）+ 主循环顺序执行，bufio.Writer 逐条 flush，Scanner 单行上限提至 1MB（协议语义不变）；会话级隔离保持（connSession 独立 SQL 会话）；新增 pkg/server/server_pipeline_concurrent_test.go（TestREPLSessionPipelineBatchOrder 批序保持 + TestREPLSessionLongLineNoTruncation 长行截断回归）；
- P1 E5 脚本 pipeline 化：bench_oltp.py run_txn 整事务（BEGIN + 操作 + COMMIT）经 cur.pipeline 一次批量发送（语句级 ERR 抛 StmtError）；bench_tpcc.py 五类事务按阶段 pipeline（PAYMENT 整事务一次往返、DELIVERY 条件 UPDATE 抢占语义保留、固定两位小数规避 DECIMAL 溢出）；run_e5.ps1 补 --timeout 参数、CGO 路径修正为 D:\OpenXDBTools\；
- P1 E5 受控复测：干净重置 + 3 轮取中位数——OLTP read 0.40 / write 0.40 / read_write 0.40 TPS（errs=0 / reconnects=0）；TPC-C 5 仓 tpmC 78.00 / tpm_total 164.50（errs=0 / reconnects=0，较 v1.12 的 41.00 提升约 90%）；连接超时根因修复：客户端默认 --timeout 提升至 120s + 连接级异常自动关闭重建并计数（3 轮 errs=0）；OLTP read 侧受引擎聚合/范围查询执行开销制约（SUM/GROUP BY/ORDER BY 范围查询单条约 560ms、COUNT 全表约 580ms、点查约 3ms，SQL 执行层 v1.12→v1.13 零改动），单连接 pipeline vs 串行对照无差异证明瓶颈在服务端执行而非网络往返；
- P2 文档同步：README 当前版本升 v1.13.0、版本状态补 v1.13.0 条目；KNOWN_LIMITATIONS 版本头升 v1.13.0、§2.1 性能边界更新（并发处理落地 + 连接超时结论）；
- 回归：`go build ./...` 通过；pkg/server、pkg/mysqlproto 测试全绿；全仓 `go test ./...` 21 包全绿；
- 交付：按主题拆 commit 双端推送一致。

### 3.5 v1.15.0 —— SQL 执行层性能优化（主题）

**背景**：KNOWN_LIMITATIONS §2.1 记录 v1.13/v1.14 基线中 SQL 执行层为主要瓶颈（COUNT 全表约 580ms、全表扫描 780-900ms、范围聚合约 560ms），E5 OLTP 被引擎聚合/范围查询执行开销制约（个位数 TPS）。本版聚焦 SQL 执行层高频路径优化，量化收益。

| 需求项 | 优先级 | 周期 | 依据 |
|---|---|---|---|
| W1 Scan 快路径（txn 无未提交写时快照直透，跳过全量物化+重建排序） | P0 | 2d | pkg/txn/txn_impl.go Scan：ops 非空时 byKey/dirty/merged map 全量物化 + sort 重建为瓶颈 |
| W2 COUNT(*)/COUNT(1) 快速路径（无 WHERE/GROUP 等时走 storage.RangeCounter 逐 region 计数） | P0 | 2d | executor.go 普通 COUNT 全表物化逐行计数；存储层已有 RangeCounter 可选接口 |
| W3 SELECT 列投影下推（按需解码列，JOIN/子查询/星号保守全列回退） | P1 | 3d | meta.go decodeRowValue 全列解码；宽表场景解码与传输开销占比高 |
| W4 ORDER BY 索引顺序扫描免排序 + DISTINCT 相邻去重免排序 | P1 | 3d | executor.go ORDER BY 无索引时全量 sort；DISTINCT 经 map 去重+排序 |
| W5 E5 受控复测 + 版本号统一 + 文档收尾 | P1 | 2d | 量化 W1-W4 实际收益；W1/W2 注释误标 v1.14.0 需统一；DEV_PLAN/E5/KNOWN_LIMITATIONS 收尾 |

**执行状态**：已完成（v1.15.0，2026-10-27）。
- W1 Scan 快路径：pkg/txn/txn_impl.go Scan 在事务 ops 为空时直接透传快照有序结果并应用 limit 截断（跳过 byKey/dirty/merged 物化 + sort 重建）；CountRange 新增可选接口实现（storage.RangeCounter 类型断言探测），非 Serializable 且 ops 为空时直接走快照 CountRange；存储接口契约不破坏（可选接口 + 断言 + 回退）；
- W2 COUNT 快速路径：pkg/sql/executor.go tryCountFastPath——单物理表 + 单列 COUNT + 无 WHERE/GROUP BY/HAVING/ORDER BY/DISTINCT/JOIN/窗口/OFFSET 且事务支持 RangeCounter 时按 meta.rowRanges 逐 region CountRange 求和，条件不满足回退原路径；
- W3 列投影下推：pkg/sql/meta.go 抽出 decodeRowValue 并新增 decodeRowSelected（仅解码 SELECT 所需列），executor.go relFromTable/relFromScan 增加 needed 参数；JOIN/子查询/星号保守全列回退；
- W4 ORDER BY 索引扫描 + DISTINCT 免排序：新增 pkg/sql/order_index_fastpath.go（候选判定/已序验证/索引扫描），executor.go 普通路径、execSelectRel、finishRel/finishSelect 三处接入；仅单列二级索引 + ORDER BY 裸列升序且经 O(n) 运行时验证才免排序；DISTINCT 仅单列裸投影与 ORDER BY 列一致且有序时相邻去重；主键顺序扫描亦为候选；
- W5 E5 受控复测 + 版本统一 + 文档收尾：见下方实测数据；W1/W2 注释误标 v1.14.0 全部统一为 v1.15.0（pkg/txn/txn_impl.go ×2、pkg/sql/executor.go ×2，v1.14.0 真实特性 ro_parallel/WAL 组提交/E6 文档未动）；v1140_count_fastpath_test.go 更名为 v1150_count_fastpath_test.go；
- **E5 受控复测**（8 线程，3 轮取中位数，errs=0/reconnects=0，每轮前重新 prepare）：

| 指标 | v1.15.0（本轮实测） | v1.14.0 基线 | 结论 |
|---|---|---|---|
| OLTP read TPS | 0.38（QPS 5.37） | 0.43 | 持平（波动范围） |
| OLTP write TPS | 0.40（QPS 1.53） | 0.43 | 持平（波动范围） |
| OLTP read_write TPS | 0.40（QPS 6.30） | 0.43 | 持平（波动范围） |
| TPC-C tpmC | 81.50（tpm_total 170.50） | 85.50 | 持平（波动范围） |

- **单语句专项压测**（PEP 249 驱动，N=7-9 取中位数，sbtest 10,000 行≈9,947 行，对比 v1.14.0 执行层基线）：

| 查询 | v1.15.0 实测 | v1.14.0 基线 | 改善 |
|---|---|---|---|
| COUNT(*) 全表 | 5.18ms（两轮中位 5.18/5.63） | ~580ms | **约 103-112 倍**（W2） |
| 全表扫描多列（id,k,c,pad） | 613.51ms | 780-900ms | 约 1.27-1.47 倍（W3） |
| 全表扫描单列（c） | 532.33ms | 780-900ms | 约 1.47-1.69 倍（W3） |
| 点查（c WHERE id=?） | 2.09-3.25ms | ~3ms | 持平（W1 无感知损耗） |
| 范围聚合 SUM(k) WHERE id BETWEEN 1 AND 1000 | 525.36ms | ~560ms | 约 1.07 倍 |
| ORDER BY 主键 id | 548.51ms | （无 ORDER BY 对照 564.94ms） | 免排序生效：与普通投影持平 |
| ORDER BY 二级索引 k | 764.39ms | （无 ORDER BY 对照 613.59ms） | 免排序生效，索引+回表开销 +25% |
| DISTINCT k | 619.88ms | （普通投影对照 613.59ms） | 相邻去重生效：与普通投影持平 |

- **回归验证**：`go build ./...` 通过；pkg/sql、pkg/txn、pkg/storage 三包全量测试全绿；
- 交付：按主题拆 commit 双端推送一致（含 docs 文档对齐）。

## 4. 交叉核对结论表（候选方向 → 真实状态 → 证据）

| 候选方向 | 真实状态 | 证据（代码/测试/文档/git） |
|---|---|---|
| 商业/生态：T32 m19 生态导出（JSON/Parquet） | **已完成** | pkg/sql/export_json.go、pkg/export/parquet.go、parquet_test.go、m19_export_test.go 均入库 |
| 商业/生态：T36 商业 TLS | **已完成** | pkg/sql/gen_cert.go、gen_cert_test.go、pkg/server/listener.go（AutoTLS）、client.go 入库；docs/T36_commercial_tls.md 标已实现 |
| 商业/生态：T37 商业告警 | **已完成** | pkg/sql/alert_rules.go、alert_rules_test.go、alert_rules_internal_test.go 入库；logx 通知回调接通；docs/T37_commercial_alerting.md 标已实现 |
| 商业/生态：T38 真实用户验证 | **已完成** | validation/t38/ 全套 SQL/Python/PowerShell 产物 + results/（SUMMARY.txt、validate_results.json 落盘）；docs/T38_commercial_real_user_validation.md、real_user_validation_guide.md |
| m20：T33 同步/半同步复制 | **已完成** | pkg/replication/sync.go、sync_test.go、pkg/db/db_sync_repl_test.go 入库；docs/T33 标已实现 |
| m20：T34 跨节点 DDL | **已完成** | pkg/sql/ddl_broadcast.go、ddl_broadcast_test.go、pkg/cluster/ddl.go、ddl_test.go、pkg/db/db_t34_ddl_test.go 入库 |
| m20：T35 分布式备份一致性 | **已完成** | pkg/sql/dist_backup.go、dist_backup_test.go、pkg/cluster/backup.go、backup_test.go、pkg/db/db_t35_backup_test.go 入库 |
| 备份恢复：br_pitr_drill 演练 | **已完成** | tests/bench/br_pitr_drill/main.go、drill_test.go 入库；docs/br_pitr_drill.md |
| 备份恢复：备份调度/远程备份 | **部分实现** | pkg/sql/backup_schedule.go 已入库（调度周期/保留份数/远程 push-pull 实现），但缺专项测试文件 backup_schedule_test.go；docs/backup_schedule.md 存在 |
| HA 脑裂防护（HA_BRAIN_SPLIT_DESIGN） | **部分实现（主体代码+测试已落地）** | pkg/db/epoch.go（ErrQuorumNotMet/ErrFenced/quorumGuard/fencing）、pkg/db/ha.go（PromoteToMaster/ReconcileAfterPartition/StaleMasterReady/TryRejoinAsFollower/FullAlignViaRegionPush）、pkg/cluster/epoch.go（EPOCH_NOTIFY）、pkg/cluster/partition.go（PartitionStatus/MajorityOK/ViewVersion/CheckPartitionRecovery）、pkg/cluster/put.go（PushRegionEpoch）、pkg/sql/ha_p1.go/ha_p2.go/ha_config.go 均入库；测试：pkg/db/epoch_test.go、ha_p2_test.go、db_ha_test.go、db_ha_repl_test.go、db_rejoin_test.go、pkg/sql/ha_p1_test.go、ha_p2_test.go、pkg/cluster/partition_test.go 入库；v1.6.0 P2-4 回迁自动化（ef37eab）、v1.7.0 全量对齐兜底（5389303）已提交。**未落地**：开关默认关闭、组网演练缺失、设计文档仍 Draft |
| 历史遗留：cmd/fixregions/ | **已完成（已入库）** | b7796fc「fixregions 离线路由修复工具纳入版本库并补全测试」；main.go、main_test.go 在版本库 |
| 历史遗留：mysqlproto_adv_test.go | **已完成（已入库）** | 实际位于 pkg/mysqlproto/mysqlproto_adv_test.go，06f37d4「formalize mysqlproto advanced protocol tests」已入库 |
| 历史遗留：p1_10_edge_test.go | **已完成（已入库）** | pkg/sql/p1_10_edge_test.go 在版本库（P1-10 SQL 执行层边缘分支清理测试） |
| 历史遗留：dup_repro_test.go | **未跟踪（待决策）** | pkg/sql/dup_repro_test.go 仍为 git status `??`（并发事务 duplicate 复现测试）；当前仅剩该文件与 docs/DEV_PLAN_2026Q6.md 未跟踪 |
| 新缺口：SQL 能力（T39/T40/T41/T42/T43-sql/T44） | **已完成** | t39_sql_subset_test.go、t40_sql_test.go、t41_ddl_test.go、p04_having_groupby_test.go、t42_insert_select_test.go（internal）、pkg/mysqlproto/binlog_dump.go、binlog_dump_test.go 均入库；T43_sql_database_alter_window（ALTER MODIFY/CREATE DATABASE/多列窗口 v1.6.0 P1-1，47ac21b）、T44（v1.6.0 P1-2，cf82766/1c40460）已提交 |
| 新缺口：组提交（B2_group_commit） | **设计先行** | pkg/wal/wal.go SetGroupCommit 存在但默认关闭；B2_group_commit.md 已设计；未见组提交专项测试文件（wal_impl.go 有匹配） |
| 新缺口：性能边界 | **未立项** | KNOWN_LIMITATIONS 2.1（pipeline/协议解析、TPS 数据）明确未优化 |
| 新缺口：DECIMAL 精度 | **未立项** | KNOWN_LIMITATIONS 1.4：固定 4 位小数，金融场景受限 |
| 新缺口：README 版本滞后 | **文档缺口** | README 版本号停于 v1.3.0/v1.6.0，实际 HEAD v1.9.0 |

## 5. 基线失败与边界约束

- **未入库清单**：docs/DEV_PLAN_2026Q7.md（本文档）、docs/DEV_PLAN_2026Q6.md 按约定不入库；pkg/sql/dup_repro_test.go 当前未跟踪（v1.10.0 P2 项决策去留）。
- **调试残留/构建产物**：不入库（*.exe、*.log 等已由 .gitignore 兜底）。
- **双端一致**：后续提交需推送 gitee 与 origin（GitHub 443）双端并保持 SHA 一致；显式 git add 指定文件，禁 `git add -A/-u`。
- **Q7 排期期跨版本原则**：每版一主题；P0/P1 基线与 HA 优先；候选方向已完成后不再重复排期。
- **已知基线约束**：SQL/MySQL wire 协议为后代集合（非完整标准）；TLS 默认 1.0.0 TLS-only，需 `--tls-allow-legacy` 共存；备份为单文件路径（version+CRC32），跨版本恢复需确认 DataFormatVersion；测试覆盖 694+（含 E5 真实用户 30+ 行业场景），生产使用仍需独立验证。
*（内容由AI生成，仅供参考）*
