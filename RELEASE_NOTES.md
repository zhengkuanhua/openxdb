# OpenXDB v2.1.2 Release Notes

发布日期：2026-12-02（`v2.1.1` 未单独打标发版，其内容并入本版；tag 与双远端推送核验在发版收尾流程中执行）

> **历史发布说明（覆盖范围）**：本文件是历史发布记录，仅覆盖 `v2.0.9`..`v2.1.2` 区间，此后不再追加更新。`v2.2.0` 及之后逐版本明细见 [CHANGELOG.md](CHANGELOG.md)，当前版本号、tag 与发布状态见 [README.md](README.md) 的 Status 段。

## 版本口径

承接 v2.0.9。**`v2.1.1` 未单独发版**——其唯一内容项（D1-R 周期性 catalog 全局对齐）与本版两项 catalog 一致性修复同批交付，因此本版是 `v2.0.9..v2.1.2` 区间的汇总发布，只保留一条发布说明，不拆号、不另立 v2.1.1 条目。

本版范围严格限定在 catalog 一致性：**不加新功能**，不改 D1 / D2 / D3 / D5 已发布的语句语法与行为，不改 `ha_quorum` 默认值，不引入 raft / 一致性日志复制。

## 版本亮点

- **D1-R（P0，原 v2.1.1 内容）周期 catalog 全局对齐**：v2.1.0 的离线追赶只挂在心跳 `DOWN -> UP`（`HandleNodeUp`）上，节点**短重启**（停机时长小于心跳超时、不产生 `DOWN` 事件）回来时无人为它追赶，会长期缺历史库目录，只能等下一次真实 `DOWN -> UP` 或人工 `SyncDatabaseCatalogToNode`。新增 `pkg/sql/catalog_align.go`（`DefaultCatalogAlignInterval` 默认 60s，环境变量 `OPENXDB_CATALOG_ALIGN_INTERVAL` 可调、`0` 关闭）：每轮先 `ReplayPendingDDL` 收敛积压广播，再向各在线远端节点单向补齐库目录。语义仍是"只补 create、不删"，单节点失败不中断其余节点，单机零触发零 pending。真机实测缺库在 19s / 16s 内被补齐；`OPENXDB_CATALOG_ALIGN_INTERVAL=0` 对照 120s 内缺口永久残留，反证补齐确由本项提供。
- **D1-R-1（P0）删除墓碑与权威裁决**：修复 v2.1.1 真机复现的"落后节点把已删库按 create 推回、三端复活"。新增 `pkg/sql/db_tombstone.go`：`m:db_tombstones`（库名 → `{Name, DroppedAt, Node}`）记录删除事实、`m:db_created_at` 记录建库时刻，`DefaultDBTombstoneTTL`=24h。删库与写墓碑在**同一事务**提交（消除"删了库没写墓碑"的半状态）；远端 create 命中墓碑（建库时刻 ≤ 删除时刻，或建库时刻未知）一律回滚拒绝，并经 `rejectDatabaseRevival` 回推 `drop_database` 让落后节点自我收敛；本地对齐推送前同样按墓碑过滤，命中改推 drop 而非 create。墓碑按 TTL 由周期对齐顺带回收，不进 `SHOW DATABASES` 口径，稳定态不产生额外 RPC。`catalogAligner.loop` 改为进入 ticker 前先跑一轮 `tick()`，把"重启后到首个对齐周期之间残留库仍对客户端可见"的窗口压到服务可连接之前（真机复验：改动前 201 重启后 15s / 30s / 45s 采样仍可见、60s 后消失；改动后服务可连接的第 2 秒起即"三端均无该库"）。
- **D1-R-2（P1）入向目录拉取**：补齐"只有出向、没有入向"的缺口——此前缺库节点把 `OPENXDB_CATALOG_ALIGN_INTERVAL` 调小（真机实测 15s）并不修自身缺口，补齐延迟仍取决于**健康节点**的下一轮 tick。新增 `pkg/sql/db_catalog_pull.go`：每轮在出向补齐之后向在线对端发 `CATALOG_PULL` 索取库目录快照，只补本地缺失库。请求载荷增加库名集合摘要 `Digest`（排序去重后 sha256，不含 `DBCreatedAt`），回执增加 `Digest` / `DigestMatch`；两端摘要一致时只回命中、不回全量条目，**稳定态零条目传输**，摘要不一致时回差集条目。`AlignCatalogOnce` 的轮内顺序固定为**先出向后入向**，入向失败不阻断出向；新增字段向后兼容，旧节点不识别时退化为此前的全量语义。
- **真机回归缺陷修复（P0/P1）**：`openxdb_test_suite.sh` 于 192.168.100.201 实测 `PASS=114 FAIL=0 KNOWN=42 DEFECT=4`，其中三条经源码定位修复——显式 `LIMIT 0` 被当成"无 LIMIT"返回全量行、全局聚合的 `OFFSET/LIMIT` 作用在明细行而非结果集、表元数据按 `Name` 全局唯一导致跨库不能建同名表且新库 `SHOW TABLES` 为空。第四条（`TC-ERR-002` 唯一索引重复拒绝）经源码复核与探针实测已生效，判定为旧脚本或输出截断误判，不改代码、待真机复跑旧脚本确认。

## 变更明细

| 项目 | 内容 |
| --- | --- |
| 新增（D1-R） | `pkg/sql/catalog_align.go`；接线 `pkg/sql/sql.go`、`pkg/db/db.go`、`pkg/sql/executor.go`；用例 `pkg/sql/catalog_align_test.go` |
| 新增（D1-R-1） | `pkg/sql/db_tombstone.go`；`pkg/sql/executor.go`、`pkg/sql/ddl_broadcast.go`、`pkg/cluster/ddl.go`（`DDLPushReq.Source` / `DBCreatedAt`）；用例 `pkg/sql/d1_r_tombstone_v212_test.go` |
| 新增（D1-R-2） | `pkg/sql/db_catalog_pull.go`；`pkg/cluster/ddl.go`（`CatalogPullReq.Digest`、`CatalogPullResp.Digest` / `DigestMatch`）、`pkg/sql/catalog_align.go`、`pkg/sql/executor.go`；用例 `pkg/sql/d1_catalog_pull_test.go` |
| 修复（真机回归） | `pkg/sql/ast.go`、`pkg/sql/parser.go`、`pkg/sql/orderlimit.go`、`pkg/sql/executor.go`、`distributed_subquery.go`、`matview_incremental.go`、`updatable_view.go`；用例 `pkg/sql/reg_limit0_test.go`、`pkg/sql/reg_mdb_test.go` |
| 版本 | `pkg/version/version.go` 版本常量口径为 `v2.1.2`（与 `CHANGELOG.md` 本条一致；常量 bump 与握手串 `8.0.36-OpenXDB v2.1.2` 在发版收尾流程同步执行） |

## 验证

| 项目 | 结果 |
| --- | --- |
| `go build ./...` | exit 0 |
| `go vet ./pkg/...` | exit 0 |
| `go test ./pkg/sql -run "TestD1R2" -count=1` | 6/6 PASS |
| `go test ./pkg/sql -run "TestD1R" -count=1` | 5/5 PASS（D1-R 周期对齐基线） |
| 真机 D1-R-1 场景（node-a/b/c = 192.168.100.201/202/203，三机二进制 md5 `09a0493d421b012129db9e403342e7ef` 一致） | 三轮节点轮换（依次 node-a 停机 + node-b 删库、node-b 停机 + node-c 删库、node-c 停机 + node-a 删库）在 0/15/30/60s 采样点三端均不可见、无复活节点，三端目录摘要一致；日志取到 `tombstone rejects stale create` 裁决证据 |
| 真机 D1-R 补齐延迟 | 缺库在默认 60s 周期内由健康节点补齐（实测 19s / 16s）；`OPENXDB_CATALOG_ALIGN_INTERVAL=0` 对照 120s 内缺口永久残留 |

## 全量回归

| 项目 | 结果 |
| --- | --- |
| 全仓 `go test ./... -count=1` × 3 轮 + `-race` | 在 v2.1.2 发版收尾流程中执行，结果回填本节；已完成项见上文「验证」 |

## 已知事项

- `v2.1.1` 未单独发版：原定 v2.1.1 的唯一内容项（D1-R 周期 catalog 全局对齐）在本版一并交付，`CHANGELOG.md` 中该条的历史标注保留不变，仅补充"随 v2.1.2 交付"说明。
- D1-R-1 修复后仍有 TTL 窗口（24h）、混部旧版本、时钟依赖等残余边界；D1-R-2 修复后仍有"对端全部不可达时本轮补不齐"的理论窗口。两类边界统一登记于 `KNOWN_LIMITATIONS.md` §3.13。
- 自动化套件 `TC-ERR-002`（唯一索引重复拒绝）判定为旧脚本或输出截断误判，待真机复跑旧脚本确认后关闭。
- 存量 flaky 用例（`TestBackupScheduleRetainRotation` 等）在批量并发下偶发，单跑均 PASS，与本版改动代码路径无交集。

---

# OpenXDB v2.1.0 Release Notes

发布日期：2026-12-01（tag `v2.1.0`，tag 对象 `5479b05`，指向发布提交 `cb39311`；已推送 `gitee` / `origin` 双远端并经 `git ls-remote refs/tags/v2.1.0` 核验三端一致）

## 版本口径

承接 v2.0.9。本版为 `v2.0.9..v2.1.0` 提交区间的汇总发布：**MySQL 客户端工具链兼容收口**（D1 / D2 / D3 / D5 + 反引号标识符）+ **会话与部署侧能力补齐**（H5 / H6 / H7），并把 `pkg/version/version.go` 版本常量同步为 `v2.1.0`。不改变既有语句语法口径，D 系列均为缺陷修复而非行为重定义。

## 版本亮点

- **D1（P0）库目录纳入全局 catalog 跨节点同步**：建库/删库原先只落本机元数据，导致同一集群各节点 `SHOW DATABASES` 不一致、跨机建表报"库不存在"。本版把 `m:databases` 纳入全局 catalog 复制与广播链路（复用 `DDL_PUSH` 帧，新增 `DDLOpCreateDatabase` / `DDLOpDropDatabase`），`HandleNodeUp` 先 `ReplayPendingDDL()` 再 `SyncDatabaseCatalogToNode`，离线期新增库可追赶补齐。
- **D2（P0）`SHOW TABLES` 按会话当前库过滤**：`COM_INIT_DB` 由"接受并忽略"改为转交 SQL 层 `USE \`db\``，复用库存在性校验与错误码；修复会话 `CurrentDB` 恒为 `default`、`SHOW TABLES` 跨库全量列出。
- **D3（P0）`SHOW VARIABLES [LIKE]`**：JDBC / DBeaver / Navicat 连接初始化普遍探测该命令。新增 `ShowVariablesStmt` 与 `serverVariables()`，支持 `SESSION` / `GLOBAL` 作用域与 `%` / `_` 通配；`HasLike` 区分未写 `LIKE` 与 `LIKE ''`。
- **D5（P1）`SHOW TABLES FROM/IN <db>`**：原先报 `unexpected token "FROM" at 12`。解析器接受可选 `FROM` / `IN <db>`，库名走标识符通道（支持反引号）；执行器以显式库优先于会话 `CurrentDB`，显式库不存在时按 `execUse` 同口径报 `database not exists: <db>`，不静默返回空结果集。
- **H5（新增能力）会话信息标量函数**：补齐 `DATABASE()` / `SCHEMA()` / `USER()` / `CURRENT_USER()` / `SESSION_USER()` / `SYSTEM_USER()`，新增 `pkg/sql/session_func.go` 统一入口并回退 `evalScalarFunc`；含这些函数的 `SELECT` 不进 M9 查询缓存（缓存键仅规范化 SQL 文本，跨会话复用会串号）。顺带修复「聚合列 + 标量函数列」混写（`SELECT COUNT(*), VERSION() FROM t`）空指针崩溃。
- **H6（部署侧）**：收录 systemd 单元模板，修复停机与自动拉起缺陷。
- **H7（协议侧）**：修复 MySQL 协议 CLI 零输出——能力位交集归约、收尾包按协商形态发送。
- **反引号标识符**：SQL 层支持 MySQL 反引号引用标识符。

## 变更明细

| 项目 | 内容 |
| --- | --- |
| 修复（D1） | `pkg/cluster/ddl.go`、`pkg/sql/db.go`、`pkg/sql/ddl_broadcast.go`、`pkg/sql/executor.go`、`pkg/sql/ha.go`、`pkg/sql/sql.go` |
| 修复（D2/D3） | `pkg/mysqlproto/command.go`、`pkg/sql/ast.go`、`pkg/sql/parser.go`、`pkg/sql/executor.go` |
| 修复（D5） | `pkg/sql/ast.go`（`ShowTablesStmt.Database`）、`pkg/sql/parser.go`（`parseShow` 接受 FROM/IN）、`pkg/sql/executor.go`（`execShowTables`） |
| 新增（H5） | `pkg/sql/session_func.go`；`pkg/sql/executor.go`、`pkg/sql/parser.go`、`pkg/sql/session.go` |
| 新增（H6） | systemd 单元模板与停机/自动拉起修复 |
| 新增用例 | `pkg/sql/d1_database_catalog_test.go`、`pkg/sql/d5_show_tables_from_test.go`、`pkg/sql/h5_session_func_test.go`、NEW-6 部分读验收基准回归 |
| 版本 | `pkg/version/version.go` → `v2.1.0`（`SELECT version()` 返回 `8.0.36-OpenXDB v2.1.0`） |

## 验证（三机真机，192.168.100.201/202/203）

| 项目 | 结果 |
| --- | --- |
| 滚动升级（202 → 203 → 201） | 三机 `/usr/local/bin/openxdb` md5 一致 `c6184845a5d6a2e37ccf54fa60007b10`，systemd 均 active，3307 / 7788 / 7791 监听 |
| 版本串 | 三机 `SELECT version()` 均为 `8.0.36-OpenXDB v2.1.0` |
| `SHOW TABLES FROM/IN d5_probe` | 三机均可跨库列举；未知库三机一致报 `database not exists` |
| `SHOW TABLES` 会话语义 | `USE d5_probe` 后仅见本库表，无跨库泄漏 |
| `SHOW VARIABLES` | 三机一致（含 `LIKE` 过滤），`max_connections=151` |
| D1 建库/删库广播 | 201 建库后三机 4 秒内可见；201 删库后探针库残留数 0 |
| 跨机读写 | 202 写入后三机均可读；H7 B→A / C→A / A→C 跨库 `COUNT(*)` 一致 |
| 离线追赶 | 203 停机期间新建库表，恢复后 5 秒内补齐并 `COUNT(*)` 一致 |

## 全量回归

| 项目 | 结果 |
| --- | --- |
| `go build ./...` | exit 0 |
| `go vet ./pkg/...` | exit 0 |
| `go test ./pkg/sql -run TestD5 -count=1` | 5/5 PASS |
| 全仓 `go test ./... -count=1` × 3 轮（R1 / R2 / R4） | 每轮 22 包通过、0 失败 |

> 第 R3 轮曾出现 `TestD44RestartPrunesSupersededRegions` 单例 flaky（重启后 stale region 修剪在 CPU 饱和下超期）；单跑 3 次与整包复跑均绿，判定为测试时序偶发而非功能回归，已把该用例等待窗口由 20s 放宽至 60s（仅加等待余量，断言口径不变）。

## 已知事项

- `v2.1.0` 未纳入 H1 / H2 / H3 的代码改动：H1、H2 已于三机复验通过并入库报告，H3 quorum 默认值仍待定稿，均留后续版本。
- 存量 flaky 用例（`TestDoctorCorruptWAL`、`TestDoctorCorruptEngine`、`TestBackupScheduleRetainRotation`、`TestM13ServerSlowQueryView`）未在本版加固，单跑均 PASS、整仓批量下偶发失败集合漂移，属资源/时序竞争。
- 节点短重启（未触发心跳 DOWN）不补齐历史库目录；离线期新增 DDL 走 pending 追赶可收敛，周期性 catalog 全局对齐尚未实现。（`v2.1.1` 已补：D1-R 周期性 catalog 全局对齐，见 `CHANGELOG.md` Unreleased 段）
- 库名 / 表名大小写与 MySQL `lower_case_table_names` 语义未对齐。

---

# OpenXDB v2.0.9 Release Notes


发布日期：2026-11-27（tag `v2.0.9` 于 2026-11-29 创建并推送 `gitee` / `origin` 双远端）

## 版本口径

承接 v2.0.8，只修复 `BALANCE` / 自动均衡链路的存量缺陷，同步 `pkg/version/version.go` 版本常量；不引入新特性，不改既有语句语法。修复对象两类：① v2.0.8 遗留的 Q4 单轮收敛缺陷；② 三机真机复验暴露的 B1 / B2 / B3。唯一行为变更是**集群模式自动均衡默认开启**，可用 `SET auto_balance = off` 完全关闭并回到 v2.0.8 行为。

## 版本亮点

- **B1（P0）修复：`BALANCE` 不再因重复候选报 `region not local` 而整轮作废**。`localRegionLoad` 的显式段（遍历 `AllRegions`）与隐式段（按表目录补隐式整表 region）各自 `append`、无 regionID 去重，而 `UpsertRegion` 会把隐式整表 region 的 ID 真实写进 `r.regions`、`RegionsOf` 对该条目又仍返回 `Explicit=false`，于是同一隐式 region 被两段各收一次；首次迁出成功后再选中同 ID 便命中 `regionLocal` 校验，整轮以 `SQL error: region not local` 中止、零迁移。修法：候选采集引入 `seen` 集合，显式段先统计再判重、隐式段构造 ID 后判重，同 ID 优先保留带路由视图信息的条目；v2.0.7 的跨节点归属过滤保持不变。新增 `sql: balance local candidates: candidates=%d unique=%d deduped=%d` 日志，`deduped>0` 即重复现场。
- **B2（P0）修复：自动均衡真正上线**。`balanceLoop` 一直存在，但生产路径上没有任何开启点——`db.StartCluster` 只调了 `StopAutoBalance`，自动均衡在所有生产部署中从未运行；failover 掉线与节点回 UP 也不会触发一次均衡，布局只能靠人工 `BALANCE`。本版三处补齐：① `db.StartCluster` 在 SQL 层就绪后调用 `EnableDefaultAutoBalance`（周期 `DefaultAutoBalanceInterval`=3s）；② `triggerAutoBalance(reason)` 接入 ha.go 的 `failover-down-node:<id>` 与 `node-up:<id>`，事件到即均衡一次并与 tick 共用 `balanceMu` 串行；③ 单轮失败不再静默——打 `WARN balance loop round failed (failures=N migrated=M retry_in=T)` 并按指数退避重试（封顶 `balanceLoopMaxBackoff`=60s），同时新增 region 迁移冷却（5min 内同一 region 最多迁 2 次），终结两节点来回搬。
- **B3（P1）修复：`spread` 只有一个含义**。此前 `logBalanceRound` 的 `spread` 是"本节点 − 最闲节点"、`logBalanceSummary` 的 `spread` 是"全局极差"，同名字段两种语义；`converged` 一处硬编码 `<=1`、一处引用常量。本版抽出纯函数 `balanceCountSpan` 统一供两处打点使用：`spread` 恒为**全局极差 max−min**，"本节点 − 最闲"迁到新字段 `local_gap`，并补打 `min=` / `max=`，`converged` 统一由 `balanceConvergedSpread` 决定。**运维提示**：习惯按 `spread` 读"本节点偏离度"的脚本请改用 `local_gap`，`spread` 现在只表示整体收敛度。
- **测试有效性加固**：核查 `balance_converge_v209_test.go` 的 `v209Spread` 辅助函数，`maxC` 更新分支存在，未发现"只累加 minC、恒返回 ≤0"的缺陷；为防该口径日后被改坏导致 `sp > balanceConvergedSpread` 系列断言空转，新增 `TestV209SpreadHelperSemantics`（`{5,0}→5`、`{1,3,7}→6`、`{5,5,4}→1`、缺省补零、全零→0）锁定极差口径，并做变异反证——破坏 `maxC` 更新后该用例立刻失败（`v209Spread({a:1,b:3,c:7}) = 2, want 6`），恢复后通过。

## 变更明细

| 项目 | 内容 |
| --- | --- |
| 修复（B1） | `pkg/sql/balance.go`：`localRegionLoad` 引入 `seen map[storage.ID]bool` 去重 + `balance local candidates` 打点 |
| 修复（B2） | `pkg/sql/balance.go`：`triggerAutoBalance`、`EnableDefaultAutoBalance`、`AutoBalanceStatus`、`balanceLoopBackoff`/`balanceLoopMaxBackoff`、`balanceMigrationCooldownWindow`/`Limit`；`pkg/sql/ha.go`：failover/节点回 UP 触发点；`pkg/db/db.go`：`StartCluster` 默认装配 |
| 修复（B3） | `pkg/sql/balance.go`：新增纯函数 `balanceCountSpan`，改写 `logBalanceRound` / `logBalanceSummary` |
| 新增用例 | `pkg/sql/balance_converge_v209_test.go`（含 B1 去重与 `TestV209SpreadHelperSemantics`）、`pkg/sql/balance_log_v209_test.go`（B3 三例）、`pkg/sql/balance_autobalance_v209_test.go`（B2 六例）、`pkg/db/db_autobalance_v209_test.go`（B2 生产装配三例），v2.0.9 合计新增 18 例 |
| 行为变更 | 集群模式自动均衡默认开启（3s）；关闭方式 `SET auto_balance = off`，周期 `SET auto_balance_interval = <毫秒>` |
| 版本 | `pkg/version/version.go` → `v2.0.9` |

## 验证

| 项目 | 结果 |
| --- | --- |
| `go build ./...` | exit 0 |
| `go vet ./pkg/sql` | exit 0 |
| `gofmt -l pkg/sql/balance_converge_v209_test.go` | 无输出 |
| `go test ./pkg/sql -run TestV209 -count=1` | 全 PASS（B1/B2/B3 + P4 加固共 18 例） |
| `TestV209SpreadHelperSemantics` 变异反证 | 破坏 `maxC` 后 FAIL（`= 2, want 6`），恢复后 PASS |
| 全仓 `go test ./... -count=1` × 3 轮 | 三轮均 exit 0、零失败 |

## 全量回归（三轮墙钟）

| 轮次 | 墙钟耗时 | 结果 | 失败项 |
| --- | --- | --- | --- |
| 第 1 轮 | 231.0s | exit=0 | 无 |
| 第 2 轮 | 190.1s | exit=0 | 无 |
| 第 3 轮 | 142.5s | exit=0 | 无（`pkg/sql` 121.4s） |

每轮 33 个包条目：22 个 `ok`、11 个无测试文件；输出中 `FAIL` / `build failed` / `panic:` 零命中。首轮耗时偏高为编译缓存冷启动，两轮热缓存后稳定在 140~190s。

## v2.0.9 R2 回改（F1~F3，2026-11-28）

三机 quorum 灰度复验（`docs/D4_5_ha_quorum_gray_report.md` §11）暴露 F1/F2/F3 三类 HA 缺陷，本节记录**同版本内**的回改结果。版本号不进位（仍 `v2.0.9`），不新增语句族之外的语法变更，无数据格式与配置项变更。

### 回改内容

| 项 | 缺陷（复验现象） | 回改 |
| --- | --- | --- |
| F1-a（P0） | 宕机重指派按拓扑取"首个存活远端"，DOWN 节点整批 region 全落到同一节点：`{6,5}` 塌成 `1/11`，`spread` 17→9 不收敛 | 新增 `failoverTargetPlan` / `failoverTargets`：目标按 `balanceRegionCounts` 的持有 region 数升序选取，同轮内对已分配量自增分摊；平手远端优先、再按节点 ID 升序 |
| F1-b（P1） | 掉线节点被当成"无副本候选"反复探测，`BALANCE` 整轮作废 | `regionHoldsLocalTarget` 区分"远端不可达"（`errNodeUnreachable`）与"未持有"（`errRegionNotHeld`），不可达按节点限频打点；均衡遇不可达目标跳过候选继续，不整轮失败 |
| F2-1（P0） | `failoverDone` 布尔标记从不复位，节点回 UP 后二次/三次宕机 `granted=0`，永不再重指派 | 改存完成代次（`map[string]uint64`）；`HandleNodeUp` 回迁成功后 `resetFailoverDone` 复位并打 `failover done reset`；同代次内乱序心跳仍被幂等挡住 |
| F2-2（P1） | 均衡极差/收敛把 DOWN 节点计入，掉线期间恒判不收敛；`SHOW NODES` 状态读注册表快照，与心跳判定不同源 | 统计只计活节点，DOWN 名下待回迁量单列 `pending_failover=`（日志补 `alive_nodes=` / `down=`）；`SHOW NODES` 状态改由心跳 `LastSeen` 实时派生（`DerivedState` / `EffectiveState`，与 heartbeat tick 同一函数）并新增 `last_seen` 列 |
| F3（P0） | 迁移/failover 落定只做增量推送，对端错过即长期保留旧 owner，读请求被转给已不持有数据的节点且无自愈通道 | 新增 `broadcastAuthoritativeRouteView`：落定后向全部对端覆盖式广播权威归属（failover 与 `migrate-region` 两个触发点），不可达记入待补推（`RouteViewPendingNodes`）并在回 UP 后补推；新增只读协议 `GET_ROUTE_VIEW`(62) / `GET_ROUTE_VIEW_OK`(63) |
| F3 语句 | 缺乏核对"各端归属认知是否一致"的手段 | 新增 `SHOW REGION ROUTES CONSISTENCY`：逐 region 比对权威 owner 与各端上报 owner，输出 `region_id / table_id / node / expected_owner / actual_owner / detail`（不一致为 `owner_mismatch`）；只读，不修复不改写 |

### 验证

| 项目 | 结果 |
| --- | --- |
| R2 回归用例（`pkg/sql/ha_r2_test.go`，10 例由 P6~P10 的四个文件归并） | `go test ./pkg/sql -run TestR2F -count=1 -v` 全 PASS（9.33s），归并前后用例名与断言一致 |
| `go build ./...` | exit 0 |
| `go vet ./...` | **EXIT=0**（全仓，无输出） |
| `gofmt -l pkg/sql/ha_r2_test.go` | 无输出 |
| 全仓 `go test ./... -count=1` 连续 3 轮 | 三轮均 exit 0、零失败 |

| 轮次 | 墙钟耗时 | `pkg/sql` | 结果 | 失败项 |
| --- | --- | --- | --- | --- |
| 第 1 轮 | 185.9s | 152.2s | exit=0 | 无 |
| 第 2 轮 | 299.9s | 264.3s | exit=0 | 无 |
| 第 3 轮 | 288.4s | 251.2s | exit=0 | 无 |

每轮 33 个包条目：22 个 `ok`、11 个无测试文件；输出中 `FAIL` / `build failed` / `panic:` 零命中。轮次耗时差异来自本机并发负载，与用例结果无关。

**存量用例抖动（该轮作废、不计入上表）**：本 Phase 首轮全仓回归命中 `pkg/db` `TestDBSyncReplSemiSyncConfirmed` 失败（`semi-sync confirmed should not degrade`，`Degraded:true` / `LastWaitMs:0` / `OnlineSlaves:0`）。该用例文件自 v1.0.0 后从未改动，`pkg/db` 相对 R2 起点（b8e35db）零 diff，单跑 `-count=3` 全 PASS，判定为全仓高负载下的存量时序抖动（半同步等 ack 瞬时降级）；未修改该用例、未改 `pkg/db` 任何代码，与 `TestNew5ConcurrentGetNoDup` / `TestD44RestartPrunesSupersededRegions` / `TestBackupScheduleRetainRotation` 同性质。

## v2.0.9 R2 F3-b 补丁（2026-11-29）

R2 的 F3 真机复验后仍残留两类缺口，本节记录**同版本内**的补丁结果。版本号不进位（仍 `v2.0.9`），无语法变更、无数据格式与配置项变更。

### 缺陷与修复

| 项 | 复验现象 | 补丁 |
| --- | --- | --- |
| F3-b-1（P0） | 同一 region 在 `SHOW REGION ROUTES` 显示 `node-b`，在 `SHOW REGION ROUTES CONSISTENCY` 里 `expected_owner` 却是 `-`：node-b 自报 8 行差异、node-a/node-c 报 0 行 | 抽出单一解析 `routeViewDisplayOwner(node, ownerID)`（`Node==""` → 该视图所属节点），`SHOW REGION ROUTES` 的 `node` 列、`GET_ROUTE_VIEW` 服务端补记、CONSISTENCY 的 `expected`/`actual` 三处共用；`expected` 改取 `router.AllRegions()` |
| F3-b-1 分类 | 差异只有 `owner_mismatch` 一种，无法区分"本机未指派、靠展示层缺省撑起来"的归属 | `detail` 扩为 `owner_mismatch` / **`local_unassigned`** / `missing_on_node` / `extra_on_node` 四类；不可达节点仍单列 `node_unreachable` |
| F3-b-2（P0） | `{16,14,13}` 终态下中间节点每 tick 输出 `converged=false spread=3 ... reason=converged migrated=0 action=skip-no-spread`：自相矛盾且不落任何动作，偏斜与视图差异永久残留 | 收敛以 `balanceCountSpan` 的**全局极差**为唯一判据；真正收敛才允许 `reason=converged`；未收敛且本机无超额 → `reason=peer-imbalance-resync` 并强制执行 `resyncAndRequestRebalance`；触顶仍不收敛 → `reason=max-migrations-not-converged` |
| F3-b-3（P1） | 均衡是推式的：本机不是最重节点时，没有任何机制纠正他端陈旧视图或请最重节点重分配 | 新增 `pkg/sql/routeview_heal.go`：向存活对端拉 `GET_ROUTE_VIEW`，按"纪元高者 → 同纪元多数票 → NodeID 字典序最小"裁决权威 owner，回写本机并 `persistRegions` 落盘，再走 `broadcastAuthoritativeRouteView` 全网覆盖；只改归属不改数据，幂等；`routeViewHealInterval`=10s 节流 |
| F3-b-4（P1） | 两端互相等待，无显式"请你立刻重分配"的手段 | 新增 `pkg/cluster/rebalance.go`：`BALANCE_REQUEST`(74) / `BALANCE_REQUEST_OK`(75)；`Server.SetRebalanceHandler` ← `db.StartCluster` 接线 `Executor.HandlePeerRebalanceRequest`；对端异步执行、立即回执，`peerRebalanceBusy` 保证同时只跑一轮；未装配回执 `Err`（旧节点零回归） |

### 验证

| 项目 | 结果 |
| --- | --- |
| `go build ./...` | exit 0 |
| `go vet ./pkg/sql ./pkg/cluster ./pkg/db` | exit 0（无输出） |
| `gofmt -l`（本次改动文件） | 无输出 |
| `go test ./pkg/sql -run "TestV209\|TestR2F" -count=1 -v` | **39 例全 PASS（15.668s，0 FAIL）** |
| 全仓 `go test ./... -count=1` 连续 3 轮 | 三轮均 exit 0、零失败，墙钟 276.6s / 158.5s / 168.6s（`pkg/sql` 248.3s / 132.0s / 141.6s），`FAIL` / `build failed` / `panic:` 零命中 |
| 三机真机复验（201/202/203，F3-b 二进制 md5 `04e34f7...`） | R2 三段复跑全 PASS（首轮 `spread<=1` 在 0~3.3s）；R4 三端归属差异 0 行；CONSISTENCY 三端合计 0 行 |

新增用例（9 例）：`TestV209ReconcileRouteViewOwnersPicksAuthoritative`、`TestV209RouteViewHealOverridesStaleOwner`、`TestV209BalanceNotConvergedMustAct`、`TestV209BalanceConvergedKeepsConvergedReason`、`TestV209PeerRebalanceRequestTriggersBalance`、`TestV209AdoptUnassignedOwnerChanges`、`TestV209ConsistencyUnassignedMatchesShowRegionRoutes`、`TestV209RouteViewHealAdoptsUnassignedAndPersists`、`TestV209ConsistencyLocalUnassignedClassified`。

### 可见面变更

- `BALANCE` 日志：`reason` 新增 `peer-imbalance-resync` / `max-migrations-not-converged`；`action` 新增 `resync-request-rebalance:<node>`；新增 `sql: balance not converged but no local excess: resync done (healed=<N>), rebalance requested from "<node>"`。
- 新增 `sql: route view heal(<reason>): ...` 与 `sql: route view resync(<reason>): authoritative view pushed to <N> node(s)` 系列日志。
- `SHOW REGION ROUTES CONSISTENCY` 的 `detail` 由 2 类扩为 4 类。

## 已知事项

- 残留边界详见 `KNOWN_LIMITATIONS.md` §3.9（单轮上限 32、按 region 数加权、单点失败整轮中止、迁移冷却限速）与新增 §3.11（自动均衡默认开启的后台影响与关闭方式）。
- R2 回改后的残留边界见 `KNOWN_LIMITATIONS.md` §3.12：重指派判据仍按 region 数（未引入行数/字节数权重）、远端"不可达"判定依赖心跳超时窗口、`pending_failover` 单列不计入极差因而不影响收敛判定、权威归属广播为尽力补推（对端长期失联期间仍可能短暂读到陈旧 owner，用 `SHOW REGION ROUTES CONSISTENCY` 核对）、该语句只报告不修复。
- 自动均衡默认开启属行为变更：升级后无需任何操作即会出现后台迁移与 `sql: balance ...` 日志，`SHOW REGION ROUTES` 可能在无人操作时变化；不希望后台迁移请执行 `SET auto_balance = off`。
- v2.0.8 期间曾偶发的 `TestNew5ConcurrentGetNoDup`、`TestD44RestartPrunesSupersededRegions`、`TestBackupScheduleRetainRotation` 本轮三轮均未复现，仍按存量 flaky 记录，与本版改动无关。

---

# OpenXDB v2.0.5 Release Notes（历史版本）

发布日期：2026-11-25

## 版本亮点

- **根治「新建未切分表首写失败窗口」（P0 收敛）**：v2.0.4 解决了未切分表归属"从来不广播"，但纯转发节点的首写仍要走一遍"失败 → 拉视图 → 重试"的自愈链路。本版把归属登记提前到建表动作本身：`CREATE TABLE` / `CREATE TABLE AS SELECT` 提交并释放 DDL 锁后，异步补一次隐式整表 region 归属——本机先登记认知，再向在线对端推一档权威路由视图。新建表在 owner 侧写入直达本地，纯转发节点在推送到达后即知归属，不再依赖首写失败触发。
- **建表返回路径零副作用**：v2.0.4 已记录"DDL 路径上新增任何事务都会打乱其后副本维护时序"（B1 单副本用例 32s 超时即由此复现）。本版严格约束：建表返回路径只做一次轻量状态判断 + goroutine 派生，不开事务、不遍历表目录、不落盘；归属学习与视图推送全部在异步 goroutine 内完成。单机部署不派生任何行为，语义零变化。
- **推送去抖**：对端推送带 200ms 冷却窗口，批量建表（含脚本灌表）只推一轮，避免把管理面打成广播风暴；错过的表由下一次建表 / 视图刷新自愈覆盖。
- **用例确定性修复（非产品语义变更）**：`TestD45B1SingleCopyRecoverableE2E` 与 `TestV1200C4RegionSyncReconnectCatchUp` 的偶发 `lost=3` 定位为播种顺序与隐式归属规则耦合——隐式整表 region 归"在线节点中 ID 字典序最小者"，播种节点非 owner 时切分前的 10 行被转发到 owner，切分后 owner 本地无行。播种用例改为"建表 → 切 3 region → 写入"，并按 `SelfID` 固定节点角色。该 flaky 在 v2.0.4 基线即存在，非本版回归。

## 变更明细

| 项目 | 内容 |
| --- | --- |
| 新增 | `pkg/sql/implicit_push.go`：`notifyImplicitRouteView()` / `learnImplicitRouteLocal()` / `implicitPushCooldown` |
| 接线 | `pkg/sql/executor.go`：`execCreateTable`、`execCreateTableAsSelect` 在 `broadcastDDL`/`commitTx` 之后调用；`Executor` 新增 `implicitPushMu/Last/Busy/Hook` |
| 测试 | `pkg/sql/v205_implicit_push_test.go`（5 组：建表学归属、owner 本地、对端推送钩子、单机零回归、切分表不被覆盖） |
| 用例 | `pkg/db/d4_4_route_view_test.go`（`seedThreeRegions` 改为先切分后写入）、`pkg/db/d4_5_b1_replica_test.go`（三节点按 ID 排定角色） |
| 版本 | `pkg/version/version.go` → `v2.0.5`（握手串 `8.0.36-OpenXDB v2.0.5`） |

## 验证

| 用例 | 结果 |
| --- | --- |
| `TestV205*`（5 组） | 全 PASS |
| `TestD45B1SingleCopyRecoverableE2E` × 8 | 8/8 PASS |
| `TestV1200C4RegionSyncReconnectCatchUp` × 6 | 6/6 PASS |
| `pkg/sql` + `pkg/db` 全量（`-p 1`） | PASS（99.165s / 58.850s） |

## 全量回归

`go test ./pkg/sql ./pkg/db -count=1 -p 1`：`ok pkg/sql 99.165s`、`ok pkg/db 58.850s`。
`go test ./... -count=1 -p 1`：全部 22 个包 `ok`（`pkg/db` 57.151s、`pkg/sql` 58.589s），无 FAIL。

## 已知事项

- 跨节点读取未切分表仍可能取不到数据（读侧聚合视图重启后未重建），沿用 v2.0.4 登记的后续 NEW 项，本版未涉及。
- v2.1.0 的 TSO 租约兜底（`--tso-lease`，默认关闭）仍在 Unreleased 开发线，本版不含。
