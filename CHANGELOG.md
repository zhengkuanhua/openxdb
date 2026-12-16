# Changelog

OpenXDB 版本变更记录。

> 版本线说明：历史版本以仓库 README Status 行、docs/ 设计文档头部标注与 git 提交记录为准。早期部分中间 -alpha 版本未单独打标（git 与文档均无显式版本号），按里程碑区间归纳，版本号不做臆造。

## 未发布（v2.6.0-rc.2 之后）— R7-5 退避收敛与写路径 owner 快判

- **R7-5 候选退避**：新增 `pkg/sql/ha_nothold_r75.go`。同一 `(region, 候选节点)` 被判"未持有 region"后进入退避（1s→2s→4s→8s 封顶），退避期内不再发起注定失败的持有校验、不再打日志；退避到期自动重试，节点回 UP（`HandleNodeUp`）与 region 接管成功（`failoverRegionP1Plan` 成功分支）时立即清除对应条目，保证不延误 RTO。
- **日志收敛**：同一 `(region, 候选)` 明细日志 60s 至多一条，期间被抑制的条数以 `suppressed=N similar skips in last 1m0s` 汇总在同一条日志里；真实 notheld 量 = 放行日志数 + `NotholdSuppressedCount()`，观测口径不丢失。
- **开关**：新增 config key `ha_failover_nothold_backoff`（默认 `off` 零回归；关闭时读路径短路并不留残余状态）。
- **接线**：`pkg/sql/ha_p1.go` 的 `failoverRegionP1Plan` 候选循环接入 `notholdSkip` / `notholdRecord` / `notholdClearRegion`；`pkg/sql/ha.go` 的 `HandleNodeUp` 接入 `notholdClearTarget`。
- **用例**：新增 `pkg/sql/ha_nothold_r75_test.go`（7 例，覆盖默认关闭零回归、退避抑制、退避到期重试、日志汇总、region/节点清理、退避序列封顶、config 生效与非法值拒绝），`go test ./pkg/sql -run=TestR75` 全绿；回归 `-run=TestR7` / `-run=TestP1` / `-run=TestR2` 均通过。
- **写路径 owner 快判（R7-5 后半）**：新增 `pkg/sql/ha_write_probe_r75.go`。R7-3 的可达性快判此前只接在读路径（`resolveOwnerForRead`），写路径仍走 2PC 逐键拨号（`dialTimeout` 3s）+ 协议层 ACK 等待，隔离现场实测少数派写 6292ms / 23791ms 才返回 `CLUSTER_MINORITY`。现于 `groupOps` 组装远端组前对 `routeRemoteOwned` 的 owner 做带缓存 TCP 快判（300ms 探活、结论按节点缓存 2s，复用 `ownerReachableQuick` 并触发后台重指派 kick），明确不可达即返回 `REGION_OWNER_UNREACHABLE`（错误文案含 region 与 owner 节点名），把秒级等待压到毫秒级。**只判定 owner 这一跳通不通，不参与归属/epoch 裁决、不改路由**；结论缓存可被 `HandleNodeUp → forgetReachState` 立即失效，网络抖动恢复后写路径自动放行。
- **开关（后半）**：新增 config key `ha_write_owner_probe`（默认 `off` 零回归；关闭或单机/未装配集群管理器时 `ownerProbeWriteAuth` 直接放行，历史行为不变）。
- **用例（后半）**：新增 `pkg/sql/ha_write_probe_r75_test.go`（6 例，覆盖默认关闭零回归、不可达拒写且错误码/文案正确、可达放行、本机与空 owner 跳过探活、无集群管理器跳过、config 生效与非法值拒绝），`go test ./pkg/sql -run=TestR75` 全绿。
- **未验证**：baseline profile（`ha_quorum_enabled=on` + P3 四开关全 on）真机隔离复跑尚未执行，notheld 收敛幅度与少数派写耗时收敛幅度需在 baseline 下用 `scripts/ha_inject` 复跑量化（建议同时打开 `ha_failover_nothold_backoff` 与 `ha_write_owner_probe` 双开关按双口径核对）。

## v2.6.0-rc.2 (2026-12-13) — 预发布快照（非正式版）

> **本版仍为预发布快照，不是正式 `v2.6.0`。** 相对 rc.1 的实质变化是：R1~R7 系列一致性缺陷修复入库并推送双远端、故障注入骨架入库、三节点真机复测补跑、HA 隔离验收脚本固化、文档口径同步。**三道生产门槛仍未全部跨过**——P3 四开关默认仍为全关（真机现场为 `ha_quorum_enabled off` + `ha_fence_hardening on`），I1~I6 真机矩阵未按 `quorum on + P3 全开` 基线口径跑完，RPO=0 未在基线配置下重验，P4 默认翻转未做。故版本常量与 `select version()` 仍输出 `v2.6.0-rc.2`。

- **R1/R2 修复（提交 `6f7d53e` / `579f997`）**：fencing 强化与节点级分区拒写联动，少数派在多数派不可达时快速拒写而非挂起等待；`ha_commit_quorum` 关闭时语句级 fencing 以配置真值兜底，避免开关值与实际裁决不一致；拒写统一返回 `CLUSTER_MINORITY` 错误码，客户端可判别而非超时。
- **R5 修复（提交 `1a84408`）**：修正自持接管标记（`SourceOwner == selfID`）被误判为降级接管导致的 `PARTIAL_READ` 假阳性，路由视图自愈同步清理该错记，读路径不再对已本机归属的 region 报不完整。
- **R6 / R6-fix 修复（提交 `2569950` / `5f4ecdf`）**：补齐接管标记对账，原主回到 `UP` 后补触发回迁，消除"重启节点收不到 `UP` 转换、`PARTIAL_READ` 长期残留"；四端口（`7788/7789/7791/3307`）完整隔离 node-b 复测通过，恢复后三机一致、已确认事务无回滚。
- **R7-1 ~ R7-3 修复（提交 `9c0ac0c` / `c3170e9` / `06acb4b`）**：failover 候选筛选、源副本可达性判定、权威视图读取三处口径收紧，消除多数派写期间的长尾阻塞与 `addr-mismatch` 误判。
- **R7-4 修复（提交 `2850caa`）**：新增 `pkg/sql/ha_failover_r7.go`，候选快判、源副本扫描跳过不可达节点、广播降级、权威视图跳过不可达、节点回 `UP` 清探活缓存；`pkg/sql` 相关用例（`TestR1/R2/R5/R6/R7...`）43.6s 通过，`pkg/db` 全量 338s 通过（`TestM6AutoReassignRegionAfterDown` 存在偶发 flaky，单跑 3/3 通过，未修）。
- **真机复测（2026-12-13，三节点 `192.168.100.201/202/203`）**：R7-4 vs R7-3 隔离对照——少数派写 216ms（R7-3 基线 17034ms），多数派写稳定 14~38ms，`PARTIAL_READ` 0，`addr-mismatch` 0（R7-3 为 7/3/3），`fast_skipped` 0，恢复后三机 `count=39 max=7032` 一致。遗留：隔离期 `notheld`（`failover skip candidate ...: sql: region ... not held by candidate`）仍有量，属 R7-5 收敛项。
- **故障注入骨架入库（提交 `f9044b3`）**：新增 `pkg/cluster/faultinject/`（`harness.go` / `election_test.go` / `i1_i6_test.go`），基于集群公开 API 的内存故障注入与 I1~I6 自动化矩阵，`kill -9` 语义为内存丢失但磁盘持久化保留；**仅被测试引用，不进生产二进制**。
- **HA 隔离验收脚本固化**：新增 `scripts/ha_inject/`（`lib.sh` / `isolation.sh` / `acceptance.sh` / `README.md`），把四端口双向 `iptables DROP`（排除 `lo`）+ 多数派/少数派写计时 + 恢复后三机比对 + 日志统计封装为一键复跑，`trap` 兜底清理规则；判据与 2026-12-13 实测基线一并写入 README，作为 `v2.6.0` 验收基线执行体。
- **文档口径同步**：`KNOWN_LIMITATIONS.md` 头部版本由 v2.4.0 重标为 v2.6.0-rc.2 并补口径说明，§3.7 追加 R5/R6/R7 现状（W18-2 已入库，W18-1/W18-3 仍有效）；`docs/PLAN_20261210_v2.6.0_P2_真接线方案.md` 状态行由"待评审，未动手改代码"更正为"已落地并入库"。
- **未完成项（正式版门槛）**：I1~I6 真机矩阵（按 `quorum on + P3 四开` 基线口径）、RPO=0 基线复验、A-2 归属版本化、P4 默认翻转、`notheld` 日志收敛与写路径 owner 快判（R7-5 两段代码均已入库、开关默认 off，待 baseline 复跑量化）、M6 flaky 修复、孤儿 owner 分歧对账、`unsupported` 表述归并支持矩阵。

## v2.6.0-rc.1 (2026-12-11) — 预发布快照（非正式版）

> **本版为预发布快照（release candidate），不是正式 `v2.6.0`。** v2.6.0 的三道生产门槛中仅 P2 收口、P3 代码落地但未验收：P3 选举强化（PreVote / 优先级 / 租约自降级 / fencing 强化）已实现且**默认全关**，选举与故障注入矩阵（I1~I6）尚未在真机执行，RPO=0 未验证，P4 默认翻转未做。因此本快照版本常量标记为 `v2.6.0-rc.1`，握手串与 `select version()` 输出 `8.0.36-OpenXDB v2.6.0-rc.1`，tag `v2.6.0-rc.1` 指向本提交。正式 `v2.6.0` 需待 P3/P4 完成后另行打标。

- **P3 选举强化（2026-12-12，本地实现、默认全关）**：新增 `pkg/cluster/election_hardening.go`，在既有 term/vote/lease 状态机上补四件事，全部由新增开关控制且默认关闭——① `PreVote` 预投票：候选在发起真选举前先做一轮只读预检，已知 leader 租约未过期、日志不落后、优先级不低时直接拒绝竞选，避免分区恢复后无谓抢主；② 节点优先级：`data-complete` 节点优先，低优先级候选在被高优先级健康节点服务期间拿不到票，优先级只影响投票裁决、不改多数派门槛；③ owner lease 过期主动自降级：`CanWrite` / `RenewLease` / 周期看门狗三条路径一致地在租约过期瞬间自行降级并触发回调，不再等收到更高 term 才动；④ fencing 强化：就任 leader 时签发 fencing 令牌，观察到更高 term 即抬栅栏水位，陈旧 owner 即便未收到通告也会被写权校验拒绝。协议层不新增帧号，预投票复用 `51/52` 帧并靠 `prevote` 字段区分，旧节点忽略该字段后退化为普通拉票（方向安全）。
- **P3 开关 SQL/config 接线（2026-12-12）**：新增 `pkg/sql/ha_election.go`，把 P3 四个开关注册为正式 config key——`ha_election_prevote`、`ha_election_priority`、`ha_owner_lease_self_demote`、`ha_fence_hardening`，`SHOW CONFIG` 可见（默认 `off` / 来源 `default`）、`SET` 会话级生效、`SET PERSIST` 落盘并在重启时按持久化值装配。逐键独立语义：改一个键不会连带清掉其余三个。取值与错误文案沿用 `ha_commit_quorum` 口径（只认小写 `on/off/true/false/1/0`，非法值报 `invalid value for <key>: <v> (expected on/off)`）；集群未装配时开启报 `<key> requires cluster HA configuration (start cluster first)`，且不写持久化文件。装配判定以「集群已启动」为准（与 `ha_commit_quorum` 一致）：P1/P2 生产形态没有 `ConsensusState` 实例时，开关值先挂起在 `cluster.Server`，待 `SetConsensus` 装配状态机时补应用，避免「SET 成功但没生效」。全部默认 `off`，既有行为零变化。
- **P3 开关接线（2026-12-12）**：新增 `pkg/db/ha_election.go`，提供 `ElectionFlags` 与 `ParseElectionFlags`（支持 `prevote` / `priority` / `lease_self_demote` / `fence_hardening` 及其 `ha_election_*`、`ha_owner_lease_self_demote` 等别名），空串与全关形态不需要集群即可装配；任一开关打开但未装配 `cluster` 选举状态机时返回明确错误，不做静默降级。`off` 档下状态机字段与既有 `Observe` 断言保持不变（仅新增零值观测字段）。
- **P2 写路径接线（2026-12-11，提交 `a48577f`）**：普通表写入归属隐式 region——非分片表写入自动归属其隐式 region，消除此前多数派提交确认在隐式 region 上静默跳过的问题；主端 binlog v3 校验补齐，写入路径与复制链路口径对齐；多数派确认的跳过路径补可观测埋点，不再无声降级。
- **P2 提交一致验收报告（2026-12-11，提交 `15df4c5`）**：新增 `docs/REPORT_20261211_v2.6.0_P2_提交一致验收.md`，记录 P2 补丁验证口径（编译 / `go vet` / `gofmt` / P2 相关用例 38 项 / `pkg/db` 全量 201 项 / `-race` 无 DATA RACE）、既有基线抖动归因，以及尚未完成的真机故障注入 I1~I6 与 RPO=0 验证项。
- **本轮仓库元数据修复**：`.git/packed-refs` 中 `refs/heads/main`（旧值 `f2e19ef`）与 `refs/remotes/{gitee,origin}/main`（旧值 `7de3f3f`）为陈旧记录，导致 `git status` 误报 `ahead 27`。备份 `.git/packed-refs` 后按松散引用重建并以 `git pack-refs --all --prune` 重打包，`git remote update --prune` 复检，`git status` 不再误报，双远端 `ls-remote refs/heads/main` 与本地 HEAD 一致为 `15df4c5`。仅修复本地引用元数据，未改写任何提交历史。
- **未完成项（正式版门槛）**：P3 选举强化的代码与单测已落地但**默认关闭、未经真机验收**；故障注入 I1~I6 真机矩阵、RPO=0 验证、A-2 归属版本化、P4 默认翻转仍待完成；`PLAN_20261210_v2.6.0_P2_真接线方案.md` 状态标注与代码实际不一致，待同步。
- **验证边界**：本快照的自动化验证结论来自本地与既有用例，真机三节点尚未按 v2.6.0 口径复测，故不作为生产可用声明。

## v2.4.0 (2026-12-07)
- **W16-1 视图/物化视图按库寻址**：`ViewMeta` 新增 `DB` 字段，视图命名空间由全局改为 `(库, 视图名)`——不同库可建同名视图，`CREATE VIEW` / `CREATE OR REPLACE VIEW` 判重、`DROP VIEW`、`SHOW VIEWS`、循环引用检测与依赖校验全部按库匹配；`CREATE VIEW db.view` / `DROP VIEW db.view` 支持点号限定名（`parser.go`）。删除裸名 `findView`，改为 `viewDBOf` / `findViewInDB` / `findViewInStmt` / `splitDBNames`。
- **W16-1 视图定义绑定创建库**：`SelectStmt` 新增运行时字段 `DB`（`json:"-"`，不参与序列化）；视图展开出的子查询携带视图创建库，定义内未限定表引用按视图库解析，不再回落到查询会话当前库——跨库 `SELECT ... FROM otherdb.v` 读到的就是 otherdb 的基表数据。`expandViews` 增加基准库参数（取 FROM 限定名解析后的归属库），FROM / JOIN / 子查询三条展开路径统一。
- **W16-1 可更新视图写回按库定位基表**：`buildViewUpdatable` 增加基准库参数，写路径支持 `db.view`；新增 `viewBaseQualified`，基表与视图不同库时自动补库前缀，避免写回落到会话当前库的同名表。
- **W16-1 物化视图与裸名调用清理**：`collectMatViewDeps` / `simpleMatViewInfoOf` 增加基准库参数，依赖与 Simple 判定按 `(库, 表)` 解析，影子表按库查找；`trigger.go`、`csv.go`、`ddl_describe.go`、`sharding.go`、`mysqldump_import.go`、`backup.go` 中残留的裸名 `findTable` 全部改为 `lookupTableInStmt` / `findTableInDB`。
- **W16-2 物化视图依赖与变更键按 `(库, 表)` 记录**：`MatViewMeta` 新增 `DB` 字段（物化视图及影子表所属库）；`Deps` 元素统一为规范键 `库.表名`，dirty 键由 `m:mv_dirty:<裸名>` 改为 `m:mv_dirty:<库>.<表名>`。`mvDepKey` / `mvDepParts` / `mvDepCanonical` 负责键的生成与归一，`loadMVDirty` / `loadMVDirtyByKey` / `recordMVDirtyKeys` / `markMVDirtyOverflow` / `maybeCompactMVDirty` / `buildMVDependencySet` / `tableTrackedByMVs` 全部改为按 `(库, 表)` 读写；`execInsert` / `execUpdate` / `execDelete` / `DROP TABLE` / `ALTER TABLE` 的跟踪与标记调用补上已解析的 `refDB`。跨库同名基表从此各自维护独立变更集，a 库的写入不再驱动 b 库的物化视图刷新，也不会让增量重算读错行集。
- **W16-2 物化视图定义保留库限定名（缺陷修复）**：此前 `execSelect` 会把 `FROM db.t` 就地剥成裸名（按解析出的库执行），创建与刷新时直接执行原 AST 会使持久化定义只剩裸名——`CREATE MATERIALIZED VIEW mv AS SELECT ... FROM db_a.t` 被记成 mv 所在库的 `t`，依赖收集与全量重算都会串库。现创建初始快照与刷新重算均用 `cloneSelect` 的克隆体执行，原始定义（含显式库前缀）完整保留。
- **W16-2 存量数据兼容**：`default` 库的旧裸名 dirty 键（`m:mv_dirty:<表名>`）在读取时回退兼容，写入时自动迁移并清理；非 default 库的表只认新键。`ViewMeta.DB` / `MatViewMeta.DB` 为空的存量条目按 `default` 库归属，非 default 库的早期视图与物化视图可用 `REPAIR VIEW OWNER <db>` 补归属（见 W16-3），也可重建。
- **W16-3 存量视图库归属迁移（`REPAIR VIEW OWNER`）**：新增语句 `REPAIR VIEW OWNER [TO|FOR|IN] <db>`（`RepairViewOwnerStmt`），把 v2.4.0 之前写入、目录中缺少库字段（`ViewMeta.DB` / `MatViewMeta.DB` 为空，运行期按 `default` 归属）的存量视图与物化视图一次性归属到指定库，非 default 库的历史视图不再需要重建。迁移只处理 `DB` 为空的条目，显式归属的条目跳过，因此可重复执行（幂等）；物化视图的影子表（与物化视图同名、原属 `default` 的表）同步迁移，避免刷新时按新库找不到影子表；冲突预检先于任何修改——目标库已有同名视图 / 物化视图 / 表则整体失败并保持原样，不留半迁移状态。迁移逻辑抽为 `repairViewOwner` 纯函数（`view.go`），执行层 `execRepairViewOwner`（`executor.go`）只负责加载目录、校验目标库存在性、落盘与事务提交。解析在 `parseStmt` 的标识符分支分派（`REPAIR` 未注册为关键字，`parser.go`）。返回 `repaired_views` / `repaired_matviews` / `repaired_shadow_tables` 三个计数。
- **W17-1 `CREATE OR REPLACE FUNCTION`**：存储函数定义支持原地覆盖。`CreateFunctionStmt` 新增 `OrReplace` 字段；`parseCreate` 的 `OR REPLACE` 分支由「仅 `VIEW`」扩展为 `VIEW` / `FUNCTION`（其余对象仍报 `expected VIEW or FUNCTION after OR REPLACE`），`OR REPLACE` 与 `IF NOT EXISTS` 互斥。`execCreateFunction` 命中同名函数时整体覆盖 `Params` / `Returns` / `Body` / `Compound` 并刷新 `ModifiedAt`（保留 `CreatedAt`），未命中时等同普通创建；同名存储过程仍报 `name already used by a procedure`（跨类型不可覆盖）；覆盖随事务提交或回滚，覆盖后 `SHOW CREATE FUNCTION`、`SHOW FUNCTION STATUS` 与表达式调用立即按新定义生效，旧签名（参数个数变化）不再可调用。
- **W17-2 多语句 / 流程控制函数体在表达式上下文可调用**：存储函数体从「只允许一条 `RETURN`」扩展为可用完整过程体语法计算返回值。单语句体 `RETURN <expr>` 仍走 W15-1 的表达式快速路径（行为与开销不变）；`BEGIN ... END` 复合体改由过程体解释器在表达式求值期执行——`pkg/sql/user_func.go` 新增 `evalUserFuncCompoundBody` / `loadUserFuncBodyPlan`，复用 `parseFunctionBody` + `procRunner`，形参与局部变量以小写键写入块作用域 `env`，体内 `IF` / `CASE` / `WHILE` / `REPEAT` / `LOOP`（`EXIT` / `ITERATE`）/ `FOR` / `DECLARE` / `SET` / 嵌套 `BEGIN` 块全部可用。`procParser` 新增 `funcBody` 标记与 `parseFunctionBody` 入口（过程体路径行为不变），语句层新增 `procReturn` 节点：`RETURN <expr>` 求值后置位 `procRunner.returned`，沿 `run` / `runStmt` / 循环体与 `runBlock` 逐级上抛，任意嵌套深度的 `RETURN` 都能立即结束整个函数体（同 MySQL 语义）。表达式上下文没有会话与事务，故 `checkUserFuncBodyStmts` 在首次执行前递归校验语句树，只放行声明 / 赋值 / `RETURN` / 流程控制，遇到普通 SQL、游标、动态 SQL、异常处理直接报 `only DECLARE / SET / RETURN and flow control statements are supported in function body ...` 且不产生任何副作用。`procRunner` 新增 `loopBudget`（`maxLoopIterations`，单次调用内所有循环共享），每轮消费 1，超限报 `function body loop exceeded <n> iterations in expression context`，防止表达式内死循环拖死查询线程；执行到底未命中 `RETURN` 报 `function ... ended without RETURN`。
- **W17-3 JSON 通配路径写入**：`JSON_SET` 不再拒绝含通配/递归的路径（W15-3 时期的 `wildcard path is read-only` 已解除）。新增 `jsonExpandWritePaths`：写入前把路径展开为全部具体路径（`.*` 取对象成员、`[*]` 取数组元素、`**` / `..` 递归下降，深度优先按文档序），再由 `jsonSetPath` 对每条具体路径按「命中即替换」落地，写入值为 JSON 文档时每条位置各持一份克隆（`jsonClone`），避免多位置共享节点。命中集合为空时文档原样返回、不报错。两条拒绝口径：展开出现空路径（通配命中文档根，等价整体替换）报 `wildcard path matches the document root`；展开候选超过 `jsonWildcardWriteBudget`（4096）报 `wildcard path matches too many elements`，防 `$**` 组合爆炸。展开阶段只做匹配，含通配的路径不创建不存在的成员；不含通配的单键/单下标路径仍保持「不存在则创建、等于长度处追加」原语义。
- **遗留边界**：`MatViewMeta.DepMVs` 仍存裸名（物化视图名称空间全局唯一，暂无歧义）；跨库同名物化视图的 `REFRESH` 仍按裸名定位（见 `KNOWN_LIMITATIONS.md §1.20`）；`OR REPLACE` 未对 `PROCEDURE` / `TRIGGER` 开放，函数名仍按目录精确匹配（见 `KNOWN_LIMITATIONS.md §1.21`）；函数体内仍不能读写表、不能用游标 / 动态 SQL / 异常处理，循环有 10000 轮预算上限（见 `KNOWN_LIMITATIONS.md §1.22`）；JSON 写路径仍有 4096 候选上限，通配路径不创建成员（见 `KNOWN_LIMITATIONS.md §1.5`）。
- **验证**：新增 `pkg/sql/view_dbaddr_v240_test.go`（跨库同名视图共存 / OR REPLACE 与 DROP 按库 / 限定库基表依赖 / 可更新视图跨库写回）、`pkg/sql/matview_dbaddr_v240_test.go`、`pkg/sql/view_owner_repair_internal_test.go`（存量条目迁移 / 影子表联动 / 冲突整体失败 / 幂等）、`pkg/sql/view_owner_repair_v240_test.go`（语句解析与目标库校验）、`pkg/sql/func_replace_v240_test.go`（函数覆盖体 / 参数 / 返回类型、Created 保留、复合体标记随覆盖切换、同名过程与语法互斥、视图 OR REPLACE 不回归、覆盖随事务回滚）、`pkg/sql/func_body_v240_test.go`（`IF`/`ELSEIF`/`ELSE`、`CASE` 语句、`WHILE`、`REPEAT`、`LOOP` + `EXIT`/`ITERATE`、`FOR`、嵌套块 `RETURN` 穿透、未命中 `RETURN`、体内 SQL 语句被拒且无副作用、体内调用其它用户函数、循环预算超限）、`pkg/sql/json_wildcard_write_v240_test.go`（`.*` / `[*]` / `..` / `**` 写路径逐个替换、命中为空原样返回、根匹配与候选超限拒绝、通配与具体路径混用）；`go build ./...` 通过，`go test ./...` 全绿。
- **真机复测（2026-12-07）**：v1.13 回归套件（268 断言）在 `192.168.100.201` / `202` / `203` 三节点串行全量执行，三节点均 `PASS=268 FAIL=0 KNOWN=0 DEFECT=0`；三节点二进制 MD5 一致（`00e0325c60d59d14cac5522ad4901e0f`），服务 `active`、监听 3307、`select 1` 正常，`auto_balance` 跑前关闭跑后恢复。首轮在 follower 出现 `corrupted row` / `duplicate primary key` 间歇失败，根因为历史残留测试对象与复制未静默（清理 `sx*` / `sq_mv` 前缀表并等待静默后转绿），属测试编排而非功能缺陷。版本常量本版统一为 `v2.4.0`，握手串与 `select version()` 输出 `8.0.36-OpenXDB v2.4.0`。

## v2.3.0 (2026-12-06)

> 本段对应本地提交 `6e23734`（W15 收尾）与发版文档提交（本提交），tag `v2.3.0` 指向本提交，且已推送 gitee 与 GitHub 双远端。真机出口：套件 v1.13 在三节点（192.168.100.201/202/203）串行全量 `PASS=268 FAIL=0 KNOWN=0 DEFECT=0`。

- **W15 表达式函数调用与回显/审计能力补齐（2026-12-06，提交 `6e23734`）**：承接 W14-2，把「用户函数只能被 `CALL`」「触发器体只能写常量」「JSON 路径只认单键」「函数不可回显」「审计不可截断」五处口子一并收口。
  - **W15-1 用户函数表达式调用**：新增 `pkg/sql/user_func.go`。`evalFuncCall` 求值优先级改为「内建标量/JSON 函数 → `m:procedures` 函数目录 → 报 `function %q not supported`」，用户函数从此可出现在 `SELECT`/`WHERE`/`VALUES` 等任意表达式位置；支持单语句 `RETURN <expr>` 与只含一条 `RETURN` 的 `BEGIN...END` 体；参数个数不符、函数体引用非形参列均给明确错误；函数体解析结果按 `Body + 参数名` 缓存；自引用与互递归由 128 层嵌套守卫（`userFuncMaxDepth`）拦截。
  - **W15-2 `NEW.<col>` 算术组合**：`InsertStmt` 新增 `RowExprs`（与 `Rows` 逐行对齐，纯字面量行不建表项，既有字面量路径零变化）；`execInsert` 入口 `applyInsertRowExprs` 求值回填，求值前由 `checkNoColumnRef` 拒绝裸列引用；`trigger_row.go` 的 `replaceTrigRefs`/`collectTrigRefsStmt` 覆盖 `RowExprs`，`NEW.`/`OLD.` 一并物化；支持 `SET NEW.<col> = <expr>` 单语句触发器体。
  - **W15-3 JSON 路径通配**：`jsonPathStep` 新增 `wild`/`rec`/`fromEnd`；路径支持 `.*`、`[*]`、`**` 与 `..`、`[-n]`/`[last]`，`[-0]` 按非法下标报错；`jsonGetPathAll`/`jsonStepAll`/`jsonCollectDescendants` 实现多值求值，含通配的路径回传 JSON 数组、普通路径语义不变；写入侧 `jsonSetPath` 对通配/递归路径报 `wildcard path is read-only`，尾部索引越界报 `out of range`。
  - **W15-4 `SHOW CREATE FUNCTION`**：新增 `ShowCreateFunctionStmt` 与 `execShowCreateFunction`（`show_status.go`），6 列结果与 MySQL 8.0 对齐；`ProcedureMeta.Compound` 标记函数体是否 `BEGIN...END`，重建时据此补回包裹词；同名过程按「函数不存在」处理。
  - **W15-5 `SHOW AUDITLOG [LIMIT n]`**：parser 接入 `AUDITLOG`（按折叠文本匹配），`execShowAuditLog` 返回新→旧内存审计记录，`LIMIT` 缺省全量。
  - **验证**：`go build ./...`、`go vet ./pkg/sql/` 通过；`go test ./pkg/sql/ -count=1` 全绿（106.6s）；`go test ./... -count=1` 全仓通过。新增 `w151_user_func_test.go`（含递归守卫）、`w152_new_arith_test.go`、`w153_json_wildcard_test.go`、`w15_show_test.go`；旧口径同步 `reg_function_v220_test.go`、`json_func_test.go`、`pkg/db` 的 `TestV220W8OrderByAggGuard`。
  - **真机验收**：三节点替换新二进制（MD5 `dc2a4b41ad4beaabd882fa963b22e821`，备份 `openxdb.bak.pre_w15`）后，`CREATE FUNCTION zz_w15_add(a INT,b INT) RETURNS INT RETURN a+b` → `SELECT zz_w15_add(3,4)` 返回 `7`；`JSON_EXTRACT('{"a":1,"b":2}','$.*')` 返回 `[1, 2]`；`SHOW AUDITLOG LIMIT 2` 正常；触发器 `AFTER INSERT` 与 `SET NEW.v=NEW.v+100` 均按新语义生效。注意 `CREATE OR REPLACE FUNCTION` 仍不支持，须用标准 `CREATE FUNCTION`。
  - **遗留边界（详见 KNOWN_LIMITATIONS §1.5）**：多语句/流程控制函数体在表达式上下文仍报明确不支持（v2.4.0 W17-2 已解除，见 `KNOWN_LIMITATIONS.md §1.22`）；函数目录每次调用读 `m:procedures`，高频表达式场景有放大空间；嵌套深度守卫为进程级计数，极端并发下报错时机可能提前；`RowExprs` 只覆盖 `INSERT ... VALUES`；JSON 通配仅读路径；`SHOW CREATE FUNCTION` 的 `sql_mode` 列固定空串。
- **W14-2 派生路径统一按库寻址 + 跨库外键解绑（2026-12-06，提交 `f16fbf2`）**：W6 起表元数据已按 `(库, 表)` scope，但派生查询路径仍裸表名寻址，跨库同名表存在串库风险；同时跨库外键在前置表被删时不自动解绑。
  - **新增 `pkg/sql/db_addr.go`**：`lookupTableInStmt`（未限定取会话当前库，限定按 `db.tbl` 且校验库存在）、`lookupTableInDB`、`stmtQualifiedName`（库等于当前库时还原裸名）。
  - **派生路径改造**：`execSelect` 已解析的 `selDB` 注入 `tryCountFastPath`/`execSelectRel`，内部 6 处表定位改 `lookupTableInDB`；`relFromTable` 主 FROM 用 `stmtQualifiedName` 还原；`distjoin.go` 的 `joinRel`、`distributed_subquery.go` 的 `inSubqueryRoutable` 改走 `lookupTableInStmt`。
  - **只读辅助路径同步**：`SHOW INDEX`/`SHOW CREATE TABLE`/`EXPLAIN` 目标表按会话当前库解析，消除同名表串库。
  - **外键跨库**：`ForeignKey` 新增 `RefDB`（空=同库，兼容存量）；parser 支持 `REFERENCES db.tbl`（第三段点号报错）；新增 `fkParentDB`/`fkRefName`/`findFKParent`/`fkPointsTo`/`unbindForeignKeysTo`；`validateForeignKeys`、`checkFKOnRow`、`fkReferencing`、`collectFKDeleteOps`/`UpdateOps` 全部按 `(库, 表)` 精确匹配，未限定库名只在子表库解析、不跨库回退同名表；`DROP TABLE` 改 `unbindForeignKeysTo(tabs, meta)`，`DROP DATABASE` 逐表解绑，`SHOW CREATE TABLE` 回显 `db.tbl`。
  - **验证**：新增 `pkg/sql/w142_fk_db_addr_test.go` 7 例全 PASS；本地全量除 `pkg/wal` 的 `TestSyncUpToSingleWaitSkipsWindow`（单跑 `-count=3` 通过，判并行负载偶发）外全绿。
  - **遗留边界**：`ViewMeta` 无库字段，视图仍为全局名空间；`trigger.go`、`matview*.go`、`csv.go`、`mysqldump_import.go`、`sharding.go` 仍存在裸名 `findTable`，属跨库同名表风险面（详见 KNOWN_LIMITATIONS §1.14）。
- **W14 跨节点事务读己写与触发器副作用写可见性，修复唯一索引键被折叠误删（2026-12-05，提交 `b6b6dc1`）**：把 W12 起真机反复出现的「非 leader 节点写转发读不回自己的写」「UPDATE 后重复值不被拦」三条同源根因拆解修复。
  - **W14-1 read-your-writes**：非 owner 节点事务内 DML 只落 `Session.pendingRemote`，读远端 region 时未合并会话未提交写；新增会话读视图，在 `getKVClusterMode`/`scanMergedCluster`/`mgetKVCluster` 合并缓冲。
  - **W14-2 触发器副作用写丢失**：autocommit 语句内触发器体跨 region 写只挂 `pendingRemote`，外层 ops 未含导致提交时被丢弃；`exec2pcWrite` 提交前取回暂存远端 ops 并入。
  - **W14-3 唯一索引键被折叠误删**：`UPDATE` 非索引列时新旧索引键相同，`WriteBatch` 固定「先 Puts 后 Deletes」使 Delete 恒胜，跨节点 2PC 提交后唯一索引键丢失；`commit2pc` 构造批次前按 key 折叠写（后写胜出）。
  - **验证**：新增 `pkg/sql/w141_buffered_write_test.go`、`w141_buffered_read_test.go`、`pkg/cluster/w143_collapse_ops_test.go`；三节点 v1.10 套件均 `PASS=193 FAIL=0 KNOWN=2 DEFECT=0`；复刻脚本确认 UPDATE 后重复 name 报 `duplicate unique key`。
- **W13-2 BLOB 普通字符串口径定稿（2026-12-06，提交 `5beab8f`）**：`TC-REG-003` 长期挂 KNOWN 的根因是两条语义互斥——「合法 hex 文本按 hex 解码」与「任意字符串按原始字节落库」。本轮定方案 B：**写入侧普通字符串按 UTF-8 原始字节落库，合法 hex 文本仍按 hex 解释**（兼容 `X''` 与 `--hex-blob`），内部以大写 hex 文本承载，读回按原始字节还原。
  - **落点**：`value.go` 新增 `blobValueFromText`/`blobTextSafe`/`Bytes`/`OutputText`，普通字符串写 BLOB 不再报 `invalid BLOB hex`；`coerceValueScaled`、`convertColValue`、索引等值查找统一走新口径；输出层 MySQL 文本与二进制协议、行协议、CSV、JSON、PARQUET 均按原始字节还原，二进制载荷回落大写 hex；`CAST AS BLOB/TEXT`、物化视图投影同步。
  - **验证**：`reg_blob_v220` 旧断言按新口径改写，新增 `w132_blob_text_test.go`、`pkg/mysqlproto/w132_blob_bytes_test.go`；三节点 v1.12 套件 `PASS=205 FAIL=0 KNOWN=0 DEFECT=0`，`TC-REG-003` 由 KNOWN 转正。
- **W13-1 用户变量会话级隔离（2026-12-06，提交 `6d2a1e2`）**：此前 `SET @a=1` 后同连接读不到（`user variable not set: @a`）。修复后用户变量按会话隔离、新连接不可见，符合 MySQL 语义。
  - **口径**：用户变量键统一经 `userVarKey` 归一化（补 `@` 前缀 + 转小写），变量名大小写不敏感，读/写全路径（`SET`、`SELECT` 常量列、`WHERE`/`CASE`、`PREPARE USING`、过程实参）一致；`SET @var = 小数/指数` 不再被 `strconv.ParseInt` 吞成 `0`（整数走 `IntVal`，小数走 DECIMAL，`userVarNumberText` 规整指数文本、`userVarDecimalScale` 定标，解析失败显式报错）；`SELECT @a+1` 等含变量表达式改由 `parseExpr` 解析，`execSelect` 入口新增 `resolveSelectColumnVars` 递归替换 VAR 叶子。
  - **验证**：新增 `pkg/sql/w131_user_var_test.go`（会话隔离、大小写不敏感、数值保真、表达式参与、同名覆盖五组）；三节点 v1.11 套件 `PASS=200 FAIL=0 KNOWN=1 DEFECT=0`，`TC-SES-101` 由 KNOWN 转正。
- **v1.13 回归套件与三节点出口（2026-12-06）**：基于 v1.12 新增 `scripts/openxdb_test_suite_v1.13.sh`，补 M13（W14-2）与 M14（W15）两段共 71 条用例（`TC-W142` 43 条、`TC-W15` 28 条）。库级 helper 由 `mysql -D "$db"` 改为 `$CONN -e "USE $db; ..."`（握手指定库被引擎忽略）。三节点串行全量 `PASS=268 FAIL=0 KNOWN=0 DEFECT=0`；跑测纪律：跑前 `SET auto_balance=off; SET auto_balance_interval=3600;`，跑后恢复 `on`/`3`，节点间等待 ≥180 秒待复制静默。

## v2.2.0 (2026-12-05)

> 本段覆盖 W7–W12（含 W12-FIX）。真机口径按阶段演进：W10 后套件 v1.8 三节点 `182/0/5/1`；W11 后套件 v1.9 leader `192/0/2/1`；W12-FIX 后套件 v1.10 leader `PASS=193 FAIL=0 KNOWN=2 DEFECT=0`，非 leader `PASS=187 FAIL=6`（写转发边界，见 KNOWN_LIMITATIONS §7.2）。
> **本版未打 tag**：`v2.2.0` 为阶段版本口径，打标动作与 `v2.3.0` 合并处理。

- **W12-FIX 事务内同 key 后写胜出（2026-12-05，提交 `ade7640`）**：真机 `TC-ERR-002` 反复失败的最终根因在事务层而非索引层——batch 的 `Puts` 与 `Deletes` 是两张独立列表，存储层固定「先应用 Puts 再应用 Deletes」，同一 key 在一个事务内既 Put 又 Delete 时不作抵消，**Delete 恒胜**；`UPDATE` 维护索引（删旧键 + 重写未变更键）会把索引键整体删掉，表现为唯一索引失效、重复值不拦截。
  - **修复（`pkg/txn/txn_impl.go`）**：新增 `putIdx`/`delIdx` 记录同 key 在 batch 中的下标；`Put` 时撤销该 key 先前登记的 `Delete`，`Delete` 时作废先前登记的 `Put`（后写胜出）；被作废位置置 nil 占位，`compactBatch` 在提交/回滚写盘前剔除占位并重建下标；`batchDirty` 计数避免无抵消时重复压实。
  - **语义口径**：事务内「Put 后 Delete」净效果为删除，只作废 Put、保留一条 Delete，不互抵成空批（该 key 的前镜像可能已存在于存储，互抵会让旧值残留）；真空批仍走空批短路，不写 WAL、不消耗提交序号、不触发提交钩子。
  - **验证**：新增 `pkg/txn/w13_write_after_delete_test.go` 6 条（`Put`/`Delete` 互逆、混合覆盖最后写胜出、savepoint 回卷后保持最后写胜出、净效果删除、真空批短路）；`go test ./...` 22 个包全 ok，0 FAIL。
- **W12 索引整区间边界漏扫与表 ID 复用幽灵唯一索引（2026-12-04，提交 `e27baab`）**：`TC-ERR-002` 的第二个根因。
  - **根因一**：`IndexRange`/`IndexTableRange`/`indexTableRanges` 及 `DROP INDEX`、`DROP COLUMN`、`BACKUP`、`indexLookup` 的无值边界统一用 `EncodeIndexKey2(tid,idxID,nil,nil)`，尾部携带 `p`（0x70）分隔符；真实索引键为 `i{tid}{idxID}{idxVal}p{pk}`，当 `idxVal` 首字节 < 0x70（如 `alice`/`bob`/`carol`）时该键小于下界，落在整区间扫描范围之外，`DROP TABLE`/`DROP INDEX` 删不到这些索引键。
  - **根因二**：`nextTableID` 取 `tabs` 最大 ID +1，删除最大 ID 的表后新表复用同一 tableID，与残留索引键撞在同一物理键空间，新表首次插入旧唯一值即误报 `duplicate unique key`（`SELECT` 看不到任何旧行，只有索引键是幽灵）。
  - **修复**：`meta.go` 新增 `EncodeIndexKeyHead(tid,idxID)` 生成不含 `p` 的真实前缀，`IndexRange`/`IndexTableRange` 无值上下界改用它；`executor.go` 10 处、`backup.go` 2 处 nil 边界统一替换；`sharding.go` 的 `indexTableRanges` 改为 `[Head(tid,idxID), Head(tid,idxID+1))`；`meta.go` 新增 `m:tableseq` 持久水位键与 `nextTableIDInTx`，表 ID 单调分配、删除后不复用，`CREATE TABLE`/CTAS/物化视图 shadow 表三处改走该路径。
  - **验证**：新增 `w12_index_range_v220_test.go` 五项用例（边界定义、小写值索引扫描、`DROP TABLE` 清理、`DROP INDEX` 清理、tableID 不复用）全 PASS。
- **W11 复合体切分与过程体收尾（2026-12-04，提交 `6d031e8`）**：`TC-PROC-101`/`TC-PROC-106`/`TC-TRIG-101` 三项架构级能力，严格串行（过程体切不对，OUT 回写与复合体都无法端到端验证）。
  - **多语句过程体**：协议层不再按裸分号切分 `CREATE PROCEDURE`/`CREATE FUNCTION`/`CREATE TRIGGER` 体，`pkg/mysqlproto/command.go` 增加复合体识别；**OUT 参数回写**：`SET` 到 OUT/INOUT 形参后调用方可读回，`IN` 不回写；**复合触发器**：`BEGIN...END` 触发器体按序执行，`END` 后可接 `IF`/`SET` 组合不误判。
  - **验证**：新增 `pkg/mysqlproto/mysqlproto_multistmt_test.go` 增补与 `pkg/sql/w11_proc_trigger_v220_test.go`。
- **W10 语法补齐六项（2026-12-04，提交 `8b0b98b` + 文档收尾 `2612b2d`）**：
  - `TC-TXN-101`：`START TRANSACTION [READ WRITE|READ ONLY]` 接入并等价 `BEGIN`；`READ` 修饰仅语法兼容，不改变执行行为。
  - `TC-VIEW-101`：`CREATE OR REPLACE VIEW`（仅限 VIEW），同名视图整体替换，列映射与 `WITH CHECK OPTION` 一并刷新。
  - `TC-FUN-113`：`CREATE`/`DROP`/`SHOW FUNCTION` 接入目录层，`ProcedureMeta` 增 `IsFunction`/`Returns` 区分函数与过程并做同名互斥；`CALL` 一个函数报错，`SHOW PROCEDURE STATUS` 跳过函数条目，`SHOW CREATE FUNCTION` 当时明确拒绝（W15-4 补齐）。
  - `TC-PROC-102`：新增 `parseRoutineParamType`，入参接受 `VARCHAR(n)`/`CHAR(n)`/`CHARACTER VARYING(n)`/`DECIMAL(p,s)` 并归一到 `INT`/`TEXT`/`DECIMAL`，长度与精度修饰不参与校验。
  - `TC-REG-004`：词法新增 `tokHexString`，`X''` 校验偶数长度与 hex 字符后直接产出 `Kind=BLOB` 字面量，写 BLOB 列免 hex 文本校验，写字符列按原始字节还原；普通字符串写 BLOB 的 hex 文本语义保持不变（与 `TC-REG-003` 语义互斥，留待 W13-2 定稿）。
  - **验证**：`go build`/`go vet`/`go test ./pkg/sql/` 全绿（188.4s）。`go test ./...` 并发下三条失败（`TestDoctorCorruptWAL`、`TestDoctorCorruptEngine`、`TestBackupScheduleRetainRotation`），单包串行复跑均通过，判并行时序干扰。
- **W9 关联 EXISTS 子查询（2026-12-04，提交 `dcabcec`）**：新增 `pkg/sql/subquery_correlated.go`，`TC-QRY-107` 由 KNOWN 转正；分布式子查询路由同步适配。
- **W8 `ORDER BY` 直接书写聚合函数（2026-12-03，提交 `8fa8ced`）**：`order_expr.go` 扩展聚合结果集表达式排序，`TC-QRY-114` 由 KNOWN 转正；修复聚合结果集表达式排序键错位（`e57cbc2`），套件 v1.5 拆分 `TC-QRY-113/114`。
- **W7 UNION / UNION ALL 与 ORDER BY 表达式（2026-12-03，提交 `2ebf40f`）**：新增 `pkg/sql/union.go` 与 `order_expr.go`，支持 `UNION`/`UNION ALL` 及 `ORDER BY` 表达式列；信息模式与索引快路径同步。

## v2.1.4 (2026-12-03)

> 本段覆盖 W1、W4、W5、W6。真机出口：套件 v1.4 基线，KNOWN 索引与能力边界按 W6 口径重写。

- **W6 `SHOW STATUS` / `SHOW PROCEDURE STATUS`（2026-12-03，提交 `1c664af`）**：新增 `pkg/sql/show_status.go`，`SHOW STATUS` 输出会话/全局状态变量，`SHOW PROCEDURE STATUS` 列出过程目录条目并跳过函数（与 W10 的函数/过程互斥口径衔接）；`ast.go` 增相应语句节点，`procedure.go` 同步目录读取。
- **W6 远端排序规格确定性（2026-12-03，提交 `0559cd5`）**：集群 `ORDER BY` 分页在远端执行时缺少稳定 tie-breaker，跨段翻页可能重复/漏行。`pkg/cluster/server.go` 补确定性排序规格（`sort spec`），`pkg/sql/orderlimit.go` 同步下发；覆盖 DECIMAL 列的排序 + 分页组合（`db_v214w6_decimal_orderlimit_test.go`），新增 `v214w6_sort_spec_test.go`。
- **W5 `DESCRIBE` / `SHOW [FULL] COLUMNS|FIELDS`（2026-12-03，提交 `368dacb`）**：新增 `DescribeStmt`，支持 `DESCRIBE`/`DESC`/`EXPLAIN <table>` 与 `SHOW [FULL] COLUMNS|FIELDS FROM|IN`；`execDescribe` 与 `information_schema.columns` 口径对齐；顺带修复 `ALTER ... MODIFY` 丢失类型参数的问题；新增 `ddl_w5_describe_test.go`，限制清单补 §1.13。
- **W4 内建标量函数族（2026-12-03，提交 `b11db88`）**：新增 `pkg/sql/scalar_func.go`（681 行），补齐数值（`ABS`/`CEIL`/`FLOOR`/`ROUND`/`MOD`/`POWER`）、字符串（`CONCAT`/`SUBSTR`/`LENGTH`/`CHAR_LENGTH`/`UPPER`/`LOWER`/`TRIM`/`LTRIM`/`RTRIM`/`REPLACE`）、空值（`COALESCE`/`IFNULL`/`NULLIF`）、时间（`NOW`/`CURDATE`）、类型转换（`CAST`，含 `parseCastExpr`）与会话信息（`DATABASE`/`CONNECTION_ID`）六族；`session_func.go` 与 `session.go` 补连接 ID 分配。**此函数表即 W15-1 用户函数求值优先级的「内建」一侧**。
- **W1 列类型别名白名单与统一类型解析（2026-12-02，提交 `ef3d864`）**：`parser.go` 重写列类型解析，统一走白名单（`INT`/`INTEGER`/`VARCHAR`/`TEXT`/`BLOB`/`DATE`/`DECIMAL`/`TIMESTAMP`），别名归一到同一内部类型；新增 `ddl_w1_type_test.go`。

## v2.1.3 (2026-12-02)

> 本段覆盖 W2、W3 及其 HAVING / CASE WHEN 跟进。这两项是后续 W13-1（用户变量）、W14-2（按库寻址）的前置基础。

- **W3 `HAVING` / `CASE WHEN` 条件树跟进（2026-12-02，提交 `8f640a1`）**：抽出通用条件树递归下降解析器 `parseCondTree(leaf)`，`WHERE`/`HAVING`/`CASE WHEN` 共用；`HAVING` 三处过滤（全局聚合、`GROUP BY`、无聚合行过滤）改走条件树，纯 `AND` 仍走历史短路循环与顺序（零回归）；无聚合场景的聚合调用检查提前到过滤前一次性扫描叶子快照，报错口径不变；`CASE WHEN` 分支条件复用 `matchWhereRelCached`。新增 `cond_tree_w3_having_case_test.go`。**语义差异显式记录**：`HAVING`/`CASE WHEN` 的 `NOT` 为二值语义，`WHERE` 的 `NOT` 为三值语义（见 KNOWN_LIMITATIONS §1.10）。
- **W3 `WHERE` 条件表达式树（2026-12-02，提交 `ceb18e6`）**：新增 `CondNode`（`AND`/`OR`/`NOT`/leaf）与三值真值求值；`Where` 保留 `Conds` 叶子快照服务平面 `AND` 快路径，`Root` 持有条件树；parser 改递归下降，优先级 `NOT > AND > OR`，支持括号分组、`IS [NOT] NULL`、前缀 `NOT`、`NOT IN`/`NOT LIKE`/`NOT BETWEEN`（`BETWEEN` 自行消费内部 `AND`）；执行器 `matchWhere`/`matchWhereRelCached` 非平面条件转树求值，三值逻辑只放行 `TRUE`；优化器 `pkCondPlan`/`indexLookup`/`estimateAccess`/`accessOf`/`hasAdvancedSelect` 在非平面条件上回落全表扫描 + 树求值；视图 `CHECK OPTION` 深拷贝后重绑树叶子，物化视图增量刷新把主键谓词并为 `AND` 节点；`information_schema` 对 `OR`/`NOT` 显式拒绝而非静默按 `AND` 求值。新增 `cond_tree_w3_test.go`，覆盖 `TC-QRY-101/102/103/104`。
- **W2 列级约束（2026-12-02，提交 `7bd7cae`）**：`CREATE TABLE` 列定义支持 `AUTO_INCREMENT`、列级 `UNIQUE`、`DEFAULT`（含 `CURRENT_TIMESTAMP`）；`executor.go` 补隐式填充判定 `tableHasImplicitFill` 与默认值解析 `resolveDefaultValue`；唯一索引由列级约束自动生成（`appendColumnUniqueIndexes`）；`SHOW CREATE TABLE` 与 `information_schema` 同步回显（`buildCreateTableSQL`/`buildInfoSchemaRows`/`infoSchemaDefaultText`）；新增 `constraint_w2_test.go` 五组用例。

## v2.1.2 (2026-12-02)

> **版本口径（2026-12-02）**：本段内容统一定版为 **v2.1.2** 发布内容。`v2.1.1` **未单独发版**——其唯一内容项（D1-R 周期性 catalog 全局对齐）与 D1-R-1 删除墓碑、D1-R-2 入向目录拉取同批交付，因此不拆出 v2.1.1 条目，段内 `v2.1.1` 标注仅表示"该项原定随 v2.1.1 交付"的历史归属。发版时本段整体转为 `## v2.1.2`，不再保留 Unreleased 第二个未发布版本。

- **全仓 -race 数据竞争清零（2026-12-02，v2.1.2 发版前置）**：全仓 `go test ./... -race -count=1 -p 1` 原有 16 处 `WARNING: DATA RACE`（`pkg/cluster`/`pkg/db`/`pkg/replication`/`pkg/sql` 四包 `race detected during execution of test`），发版前全部清零，`DATA RACE` 计数为 0。
  - **`pkg/replication` 心跳配置并发保护（真实产品隐患）**：`HeartbeatInterval`/`HeartbeatTimeout` 是 `Serve()` 启动 `heartbeatLoop`/`pushLoop` 后仍被读取的公开字段，运行期调整与循环读取构成竞争。新增 `cfgMu sync.RWMutex` 与 `heartbeatInterval()`/`heartbeatTimeout()` 访问器，循环一律经访问器取值；新增 `SetHeartbeat(interval, timeout)` 持写锁写入并经 `cfgCh` 非阻塞唤醒，心跳循环收到信号后停旧 ticker、按新间隔重建；新增 `killCh`，`Close()` 在 `closed=true` 后关闭它以让心跳循环立即退出（`nil` 保护兼容未 Serve 的构造路径）；超时扫描拆为 `heartbeatScan()`，锁内标记 offline、锁外关闭连接；`DefaultHeartbeatInterval=2s`/`DefaultHeartbeatTimeout=10s` 常量化。`NewBinlogOnly` 补齐 `cfgCh`/`killCh` 初始化，修复 `close of nil channel` panic。
  - **`pkg/db` 复制器指针访问器化**：`DB.Replicator` 会在 `Close()`、epoch 降级（`reconcileWithMajorityLocked` 摘除复制器）、HA rejoin 摘除、region 同步处被并发置空/替换。新增 `replMu sync.RWMutex` 与 `GetReplicator()`/`SetReplicator()`/`takeReplicator()`；`db.go`、`epoch.go`、`ha.go`、`ha_region_sync.go` 全部改为经访问器访问（摘除场景统一 `takeReplicator()` 后由调用方 `Close()`），相关测试同步改用访问器，消除 `dA.Replicator` 轮询与产品代码置空之间的竞争。
  - **测试侧共享变量竞争**：`pkg/cluster` 分区恢复测试的 `recovered` 改 `atomic.Bool`（回调 goroutine 写、主 goroutine 轮询读）；`pkg/sql` 余额循环计数改 `atomic.LoadInt64(&balanceOnceN)` 读取（生产侧本为原子递增）；`pkg/sql` 日志捕获由裸 `bytes.Buffer` 改为带锁 `v209BalLogBuf`（`Write`/`String`/`Reset` 均持锁），并引入 `v209BalLogSink` 接口统一 `*bytes.Buffer` 与带锁缓冲的签名，消除全局 `log.SetOutput` 写入与测试解析并发读。
  - **偶发时序加固**：`TestD1RAlignLoopWithoutNodeUpEvent` 原「先等 B 补齐库、再断言 `CatalogAlignRuns()>=1`」存在补齐已可见而首帧 tick 尚未计数的窗口，合并为同一轮询条件（B 有库且 runs≥1），`-count=5` 稳定通过。
  - **验证口径**：本地 `pkg/cluster`+`pkg/db`+`pkg/replication`+`pkg/sql` 全量 `-race` 全绿（314.6s，`DATA RACE=0`）；201 真机全仓 `go test ./... -race -count=1 -p 1` 全绿（15:56:26–16:03:37，`DATA RACE=0`；首轮唯一失败为打包带入 CRLF 的 `scripts/deploy.sh` 触发 `TestDeployBashSyntax`，脚本转 LF 后该包复跑通过）；201 全仓普通回归 `go test ./... -count=1 -p 1` 全绿（16:04:55–16:09:26，rc=0）；本地 `go vet` 五包通过。
- **D1-R-1 删库墓碑与权威裁决（2026-12-01，v2.1.2；修复 v2.1.1 真机复现的「落后节点把已删库推回、三端复活」）**：v2.1.1 的对齐只有"只补 create、不删"单向语义，删除事件在短重启窗口丢失后，落后节点会把过期本地库目录当作权威推回，`DROP DATABASE` 被无限期回滚且过程中没有任何报错。本项新增**删除墓碑（tombstone）**，把"某库已被删除"变成持久事实并作为 create 的裁决依据。
  - **新增 `pkg/sql/db_tombstone.go`**：键 `m:db_tombstones`（库名 → `{Name, DroppedAt, Node}`）记录删除事实，键 `m:db_created_at`（库名 → 建库时刻 unixnano）记录建库时刻，用于"删除后重建"判新旧；`DefaultDBTombstoneTTL = 24h`。裁决函数 `tombstoneBlocks`：墓碑存在且 create 载荷的建库时刻 **≤** 墓碑 `DroppedAt` 时阻止，建库时刻缺失（旧载荷 / 升级前建库）视为未知、一律阻止。`writeDBTombstone` / `clearDBTombstone` / `touchDBCreatedAt` 均接受事务句柄，可与库目录写入同事务提交。观测口：`DBTombstones()` / `DBTombstoneCount()` / `PruneDBTombstones(ttl, now)`。
  - **写入点**：`execDropDatabase` 在删除库目录的**同一事务**内写墓碑（避免"删了库没写墓碑"的半状态）；`execCreateDatabase` 在同一事务内写建库时刻并清除同库旧墓碑（删除后重建是对旧墓碑的合法覆盖）；远端 apply 收到 `drop_database` 时，即使本地已无该库也落墓碑，使本节点此后不再把该库推回。
  - **裁决点**：`applyRemoteDatabaseDDL` 的 create 分支先查墓碑，命中即回滚事务、拒绝 apply（不复活），并经新增的 `Executor.rejectDatabaseRevival` 回推 `drop_database` 给发起节点，让落后节点删掉自己的过期条目实现自我收敛；`syncDatabaseCatalogToNode` 推送前逐库过滤，命中墓碑的库改推 `drop_database` 而非 create。
  - **协议扩展（向后兼容）**：`cluster.DDLPushReq` 新增 `Source`（发起方节点 ID）与 `DBCreatedAt`（发起方建库时刻），两者仅库级 Op 使用。旧载荷缺字段时 `DBCreatedAt` 为 0（保守拒绝）、`Source` 为空（只拒绝不回推）。
  - **回收**：`AlignCatalogOnce` 每轮在 `ReplayPendingDDL` 之后顺带 `PruneDBTombstones(DefaultDBTombstoneTTL, now)`，按 TTL 清理过期墓碑，清理失败不阻断对齐；墓碑不进入 `SHOW DATABASES` 口径。
  - **稳定态成本**：无墓碑时建库/删库仅多一次同事务内本地读写，不产生额外 RPC；pending 为空且库目录未变更的 tick 只多读两张小表，不发 RPC。
  - **回归用例**（`pkg/sql/d1_r_tombstone_v212_test.go`（新增），6 例）：删库写墓碑且用户不可见、过期 create 被墓碑拒绝且删除后重建放行、远端 drop 落墓碑、**进程内等价真机 D1-R-1 场景（落后节点把残留库推回被拒、回推 drop 使其自我收敛、健康两节点均不复活）**、TTL 窗口内保留 / 超期回收后不再拦截、单机稳定态零额外 pending 且建库时刻有记录。
  - **启动即对齐（真机复验后补充）**：`catalogAligner.loop` 在进入 ticker 之前先执行一轮 `tick()`。真机复验首轮发现：短重启节点从进程起来到首个 tick 之间（最长一个间隔，默认 60s）既不主动推送本地残留库被拒、也收不到回推的 drop，这段窗口里已删库对连到该节点的客户端仍然可见（实测 201 重启后 15s/30s/45s 三个采样点仍可见，60s 后消失）。首帧对齐把该窗口压到"服务可连接前即完成一轮"。
  - **裁决留痕**：`rejectDatabaseRevival` 在拒绝时按 `db / source / dropped_at / created_at` 记一条日志（`sql: d1-r-1 tombstone rejects stale create ...`），回推失败另记一条；此前该路径静默，真机只能靠"最终是否收敛"间接推断裁决是否生效。
  - **真机复验（192.168.100.201/202/203，v2.1.2 新二进制 md5 `411e9ca25d13585c9450ae3e6f89c314`）**：三轮"离线节点残留库目录推回"场景（离线节点分别为 203 / 202 / 201，各自由自身建库）全部不复活，三端 120~180s 采样一致；重建同名库成功；日志取到裁决证据（如 `tombstone rejects stale create db=r1_v4 source=node-a`、`db=r1_v6 source=node-b`），含 pending 重放路径上的 stale create 同样被拦。201 离线轮（改动前 15~45s 可见旧库）在改动后从服务可连接的第 2 秒起即为"三端均无该库"，重启窗口消失。
- **D1-R-2 入向目录拉取（2026-12-02，v2.1.2；解决 v2.1.1 遗留的「缺库节点自身无法补齐」）**：v2.1.1 D1-R 的 `AlignCatalogOnce` 只做"本端 → 远端"单向补齐，没有入向通道；缺库节点即使把 `OPENXDB_CATALOG_ALIGN_INTERVAL` 调小（真机实测 15s）也不修自身缺口，补齐延迟始终取决于**健康节点**的下一轮 tick，运维按"调小间隔"处置会误判为无效。
  - **新增 `pkg/sql/db_catalog_pull.go`**：每轮在出向补齐之后，向在线对端（跳过自身、空 ID、`IsDown`）发 `CATALOG_PULL` 索取库目录快照，按库名比对后只补**本地缺失库**；不删除、不覆盖本地已有库，删除语义仍完全由 D1-R-1 墓碑裁决负责。
  - **协议扩展（向后兼容）**：`CatalogPullReq` 增加 `Digest`（库名集合排序去重后 sha256，不含 `DBCreatedAt`，避免建库时刻抖动导致摘要恒不匹配）；`CatalogPullResp` 增加 `Digest` 与 `DigestMatch`。两端摘要一致时只回命中、**不回全量条目**——稳定态零条目传输，不给"pending 为空不产生 RPC"的成本口径添负担；摘要不一致时回差集条目。旧节点不识别新字段时退化为原全量语义，不报错。
  - **轮内顺序固定"先出向后入向"**：`AlignCatalogOnce` 先跑完既有出向补齐再进拉取；入向失败只记首个错误、不阻断已完成的出向，也不影响下一轮。
  - **回归用例**（`pkg/sql/d1_catalog_pull_test.go`（新增），`-run TestD1R2` 6/6 PASS）：摘要一致时零条目回传、摘要不一致时回差集、缺库节点拉取后本地补齐且对端库集合不变、入向不删本地多余库、旧载荷（无 `Digest`）走全量兼容路径、单机无对端零触发。
  - **质量门**：`go build ./...` exit 0、`go vet ./pkg/...` exit 0、`go test ./pkg/sql/ -run "TestD1R2" -count=1` 6/6 PASS。
- **真机回归缺陷修复（2026-12-01，v2.1.2 首批；来源 `openxdb_test_suite.sh` 于 192.168.100.201 实测 `PASS=114 FAIL=0 KNOWN=42 DEFECT=4`）**：四条 DEFECT 中三条经源码定位与探针复现确认为真实缺陷并修复，第四条判定为旧脚本或输出截断导致的误判。
  - **TC-REG-001 显式 `LIMIT 0`**：原实现以 `SelectStmt.Limit == 0` 表示"无 LIMIT"，显式 `LIMIT 0` 会返回全量行。新增 `SelectStmt.HasLimit` 区分"未写 LIMIT"与"显式 LIMIT 0"，`parser` 解析到 LIMIT 子句即置位；分页入口统一为 `applyOffsetLimit(rows, offset, hasLimit, limit)`，`orderlimit.go` 的分布式窗口判定改用 `hasPaging()` / `HasLimit`，`distributed_subquery.go`、`matview_incremental.go`、`updatable_view.go` 同步改口径。
  - **连带修复全局聚合分页语义**：`finishSelect` 原先在聚合前对明细行应用 OFFSET/LIMIT，`SELECT COUNT(*) ... OFFSET n` 会对被截断后的明细计数。改为 `deferAggPaging = hasAgg && len(GroupBy) == 0`，窗口与全局聚合在结果集生成后再分页，GROUP BY 分页位置保持不变。
  - **TC-MDB-003 / TC-MDB-004 表级库命名空间**：表元数据虽有 `TableMeta.DB`，但寻址、判重、删目录一律按 `Name` 全局唯一，导致不同库不能建同名表、新库内 `SHOW TABLES` 为空。新增 `findTableInDB(tabs, db, name)`（空 `DB` 兼容为 `default`，不做跨库同名回退）；`CREATE TABLE` 判重、`DROP TABLE`、`CREATE/DROP INDEX`、`ALTER TABLE`、`INSERT/UPDATE/DELETE/SELECT` 全部改按 `(db, name)` 寻址；`DROP TABLE` 的目录移除由"按名删除所有同名表"改为只移除目标表（指针比较），外键联动解绑仅作用于同库子表；`RENAME_TABLE` 重名检查限定本库。
  - **TC-ERR-002 唯一索引约束**：源码复核与探针实测表明插入、更新、存量重复建唯一索引三条路径均正确拒绝并返回完整的 `duplicate unique key` 文案，旧 DEFECT 判定为旧版脚本或输出截断误判，登记为待真机复跑确认，本版不改代码。
  - **回归用例**：`pkg/sql/reg_limit0_test.go`（新增，4 例：基础查询 / 聚合与分组 / 子查询与视图 / `EXPLAIN`）、`pkg/sql/reg_mdb_test.go`（新增，3 例：跨库同名表读写隔离与限定名、`SHOW TABLES` 按库过滤、`DROP TABLE` 只删本库）；`t40_sql_test.go` 的 `TestT40GroupByLimitLarge` 与 `d1_database_catalog_test.go` 的 `TestD1CreateDatabaseBroadcastToPeer` 随新语义更新（后者改为先 `USE` 目标库再建表）。
  - **质量门**：`go build ./...`、`go vet ./pkg/...` 均 exit 0；`pkg/sql` 全量 4 轮目标用例全绿，仅 `TestBackupScheduleRetainRotation` 在并发下偶发（单跑 3/3 通过，代码路径与本项无交集，属既有 flaky）。
- **D1-R 周期性 catalog 全局对齐（2026-12-01，原 v2.1.1 首条，随 v2.1.2 一并交付；解决 v2.1.0 遗留的「节点短重启不补齐历史库目录」）**：v2.1.0 D1 把库目录（`m:databases`）纳入广播链后，离线追赶只挂在心跳回调的 `DOWN -> UP`（`HandleNodeUp`）上；节点**短重启**（停机时长小于心跳超时、不产生 `DOWN` 事件）回来时，其余节点从未观察其离线，不会为它触发追赶，该节点就长期缺历史库目录，只能等下一次真实 `DOWN -> UP` 或人工 `SyncDatabaseCatalogToNode`。本项新增**不依赖任何节点状态事件**的周期对齐，把缺口收敛窗口压到分钟级。
  - **新增 `pkg/sql/catalog_align.go`**：`DefaultCatalogAlignInterval` 默认 60s；`catalogAligner` 后台循环（`ticker` + `stopCh`/`doneCh`，`sync.Once` 关闭）由 `StartCatalogAlign` 启动、`StopCatalogAlign` 停止并等待循环退出；`AlignCatalogOnce` 执行一轮"尽力而为"对齐——**先** `ReplayPendingDDL` 收敛积压广播（pending 为空时零 RPC 直接返回），**再**向每个在线远端节点（跳过自身、空 ID、`IsDown`）单向补齐库目录，单节点失败只记首个错误、不中断其余节点。语义严格对齐 D1：只补 create、不抹除对端多余库，对端已存在的库在 apply 侧幂等空操作。
  - **观测口径**：`CatalogAlignRuns()` 返回已执行轮次，`CatalogAlignLast()` 返回最近一轮的触及节点数 / 成功推送条目数 / 首个错误（均为测试与运维诊断用，不改变任何 SQL 可见行为）。
  - **开关与间隔**：环境变量 `OPENXDB_CATALOG_ALIGN_INTERVAL`（单位秒，`0` 关闭，非法值回落 60s）。关闭后行为与 v2.1.0 完全一致——只靠事件驱动追赶，适用于要求 catalog 完全静态的部署与"只验证事件路径"的回归场景。
  - **接线**：`pkg/sql/executor.go` 的 `Executor` 新增 `aligner *catalogAligner`（受 `e.mu` 守护）；`pkg/sql/sql.go` 的 `Engine` 增加 `StartCatalogAlign` / `StopCatalogAlign` / `AlignCatalogOnce` 三个转发；`pkg/db/db.go` 在 `StartHeartbeat` 之后按环境变量决定是否启动，`db.Close` 在 `stopReplicaMaintainer` 之后、`Cluster.Stop` 之前停止（先停循环再拆集群，避免 tick 打到正在关闭的传输层）。
  - **顺带重构（不改变既有语义）**：`SyncDatabaseCatalogToNode` 主体拆出 `syncDatabaseCatalogToNode(nodeID) (int, error)`，额外返回成功推送的库条目数供周期对齐打点；原公开方法签名与行为不变（`ddl_broadcast.go`）。
  - **回归用例**（`pkg/sql/catalog_align_test.go`（新增），5 例）：环境变量口径（空 / `0` / 正整数 / 非法 / 负数）、**短重启缺口只靠一次 `AlignCatalogOnce` 补齐且不经过 UP 事件**（同时校验幂等与 pending 零泄漏）、后台循环在无任何 UP 事件下自动补齐且 `StopCatalogAlign` 后轮次不再增长（含停止后可重启）、单机零触发零 pending、`interval <= 0` 不启动且对端看不到库。
  - **测试结论**：`go build ./...` exit 0；`go test ./pkg/sql -run 'TestD1R'` 5/5 PASS；`pkg/sql` 全量 `ok`（131.4s），唯一失败为既有 Windows 删除挂起类 flaky `TestBackupScheduleRetainRotation`（单跑 PASS，与本项无代码交集，见 v2.1.0 加固记录）；`pkg/db` 全量 `ok`（409.8s）。
  - **已知性能边界（登记于 `KNOWN_LIMITATIONS.md` §3.13）**：对齐沿用 D1 的"持执行器锁逐库短连接推送"，稳定态 pending 为空时不产生 RPC，库目录变更后才按间隔推送；节点数或库目录规模极大、或对端在"未判 DOWN 但响应挂起"时，单轮 tick 会延长持锁时间，用 `OPENXDB_CATALOG_ALIGN_INTERVAL` 拉长间隔或置 0 关闭即可。
  - **真机复验结论（192.168.100.201/202/203）与两项边界（v2.1.2 均已修复）**：D1-R 主体 PASS——短重启窗口造成的缺库在默认 60s 周期内由健康节点补齐（实测 19s / 16s）；`OPENXDB_CATALOG_ALIGN_INTERVAL=0` 对照 120s 内缺口永久残留（反证补齐确由本项提供）；`=15` 环境变量生效。复验同时暴露两项边界：**D1-R-1** 落后节点会把过期本地库目录当权威 create 推回，导致已删库三端复活（真机已复现）——v2.1.2 以「删除墓碑与权威裁决」修复（见本段前方 D1-R-1 条）；**D1-R-2** 对齐只有出向无入向，单节点调小间隔不修自身缺口——v2.1.2 以「入向目录拉取」修复（见本段 D1-R-2 条）。两项修复后的残余边界登记于 `KNOWN_LIMITATIONS.md` §3.13。复验报告为本地产物（不入库）。
- **H3 quorum 默认值定稿与存量 flaky 加固（2026-12-02，v2.1.0 发版遗留项收口）**：本项不改动任何产品行为语义，只做"默认值结论代码化 + 测试稳定性加固"。
  - **H3 定稿（默认值保留 `off`）**：`ha.quorumEnabled` 维持默认 `false`，并把默认值由"结构体零值"显式化为受测常量——`pkg/db/epoch.go` 新增 `DefaultEpochEnabled=true` / `DefaultQuorumEnabled=false`，`db.Open` 改用常量赋值（原先 quorum 靠零值兜底，属对外部署契约却无显式出处）。定稿依据：三独立 IP 真机复跑 T3 真分区 fencing / NEW-1 陈旧主写拒绝 / NEW-2 重启矩阵三项已于 2026-11-30 全部 PASS（见 docs/REPORT_20261130_v2.1.0_H7H3H6_真机复验.md），但 ① `1->N` 滚动起集群时首节点 N<2 满足不了多数派，默认开会让"先起一台再扩容"的正常流程直接拒绝升主；② 两节点拓扑多数派即 2/2，任一节点抖动就拒写，可用性低于默认关；③ 集群轨尚无一致性协议（无 raft 式日志复制与选举），默认开关对"单副本可写窗口"与 RPO>0 无改善。启用条件与摘流规范见 KNOWN_LIMITATIONS §3.4。
  - **新增默认值契约测试** `pkg/db/quorum_default_test.go`：锁定常量取值、`Open` 后 `QuorumEnabled()` / `EpochEnabled()` 与常量一致、默认配置放行单机写入、`SetQuorumEnabled(true)` 后未组网（N<2）时 `QuorumOK()` 必须返回 `ErrQuorumNotMet`。
  - **4 例存量 flaky 加固（仅测试侧观察方式，不改产品行为）**：`TestDoctorCorruptWAL` / `TestDoctorCorruptEngine` 改用 `removeWithRetry`（删除后轮询确认目录项真正消失，20s 上限）；`TestM13ServerSlowQueryView` 的 `SHOW SLOWQUERIES` 结果与 slow.log 落盘观测改为 15s 轮询收敛；`TestBackupScheduleRetainRotation` 的 `waitBackupFileCount` deadline 由 5s 放宽至 30s（断言口径不变）。
  - **第 5 例（全仓 R3 暴露的清理期 flaky）一并收口**：`pkg/server` 中 `t.TempDir()` 的一次性 RemoveAll 清理在 Windows 上会因 rocksdb 句柄短暂残留返回 ENOTEMPTY，直接以 `TempDir RemoveAll cleanup` 把用例误判 FAIL（表现为断言全过、仅清理报错）。新增 `tempDirSafe`（MkdirTemp + 20s 重试清理 + 清理失败不判 FAIL）并替换该包 11 处代码调用点。
  - **验证**：加固后四例连跑 6 次、`TestH3QuorumDefaultValues` 连跑 3 次全 PASS；全仓 `go test ./... -count=1` 连跑三轮全绿（22 包，167.1s / 160.7s / 159.5s），零回归、无随机 hang。
- **v2.1.0 D1/D2/D3/D5 真机复验缺陷收敛与版本号升级（2026-12-01，版本号 v2.0.9 -> v2.1.0）**：2026-12-01 三机（192.168.100.201/202/203）真机复验暴露 MySQL 客户端工具链兼容缺口，本版按"SHOW 层 + 库目录层"一次性收敛，均为缺陷修复而非行为重定义。
  - **D1（库目录跨节点不同步）**：建库/删库原先只落本机元数据，导致同一集群各节点 `SHOW DATABASES` 结果不一致、跨机建表因"库不存在"失败。本版把库目录（`m:databases`）纳入全局 catalog 的复制与广播链路，建库/删库随复制日志同步，节点重启后按心跳 `DOWN -> UP`（`notifyUp`）触发离线追赶补齐。
  - **D2（`SHOW TABLES` 未按库过滤）**：此前返回全库表清单，跨库泄漏且在客户端"当前库表"语义下错误。本版按会话当前库（`USE`）过滤，未指定时归 `default`，与 MySQL 口径一致。
  - **D3（`SHOW VARIABLES` 未实现）**：JDBC / DBeaver / Navicat 连接初始化与 `information_schema` 兜底脚本普遍探测该命令，缺失时报 `unsupported statement`。本版新增 `SHOW VARIABLES [LIKE '<pattern>']`，覆盖 `version` / `max_connections` / `sql_mode` 等会话与全局变量，`LIKE` 支持 `%` / `_` 通配。
  - **D5（`SHOW TABLES FROM/IN <db>` 缺解析）**：原先 `SHOW TABLES FROM <db>` 报 `unexpected token "FROM" at 12`。本版解析器接受可选 `FROM` / `IN <db>`（`IN` 为 MySQL 同义词），库名走标识符通道（支持反引号）；执行器以显式库名优先于会话 `CurrentDB`，显式库不存在时按 `execUse` 同口径报 `database not exists: <db>`，不静默返回空结果集。
  - **验证**：新增 `pkg/sql/d5_show_tables_from_test.go` 5 个用例（跨库列举 / 显式库优先且不污染会话 / 未知库报错 / `default` 与反引号库名 / 裸 `SHOW TABLES` 不回退）；真机三机滚动升级后复验版本号 `8.0.36-OpenXDB v2.1.0` 三机一致、`SHOW TABLES FROM` 三机结果一致（探针库 1 表 / `default` 36 表）、未知库报错一致、`SHOW VARIABLES` 54 项一致、跨机建库/删库双向广播、跨机 TCP 写入回读一致。
- **会话信息标量函数（v2.1.0 H5，新增能力）**：v1.17.0 D7 引入的无参标量函数求值（`evalScalarFunc`）只登记了 `VERSION()`，MySQL 客户端与 ORM 在连接初始化阶段普遍会探测 `DATABASE()` / `USER()`（Connector/J 会话初始化、GORM/MyBatis 连接校验、Navicat 库信息展示），缺失时直接得到 `unsupported scalar function`，连接建立后的首屏体验与 MySQL 明显偏离。本版以**纯新增**方式补齐会话信息函数族：`DATABASE()`、`SCHEMA()`、`USER()`、`CURRENT_USER()`、`SESSION_USER()`、`SYSTEM_USER()`，大小写不敏感。
  - **求值路径**：新增 `pkg/sql/session_func.go`——`evalScalarFuncWithSession` 作为统一入口，先按会话信息函数求值、未命中回退 `evalScalarFunc`（`VERSION()` 等原样保留）；三个投影点（无 `FROM` 常量投影、`finishSelect` 投影、`finishRel` 投影）由 `evalScalarFunc(...)` 改调该入口，另在聚合投影三条路径（单表 `doAgg`、JOIN 聚合 `aggRel`、`GROUP BY` 投影）补标量函数列分支。不新增执行路径，`WHERE`/`ORDER BY` 表达式求值不受影响。
  - **顺带修复（P1，同源缺陷）**：`SELECT COUNT(*), VERSION() FROM t` 这类「聚合列 + 标量函数列」混写此前会空指针崩溃——`aggResultType` → `aggOperand` → `relValue` 对 `Col`/`Expr` 均为空的函数列调用 `relColIndex(nil, "")`。本次在聚合投影入口统一拦截函数列（按会话求值、列类型 `TEXT`），`VERSION()` 与新增函数族同时受益，`GROUP BY` 下也不再报 `column not in GROUP BY`。
  - **会话身份来源**：`Session` 新增 `curUser`（`userMu sync.RWMutex` 保护）与 `SetCurrentUser`，由执行入口 `ExecuteTextAsSession` 在每条语句开头写入当前语句执行用户；SQL 层不保存凭据、不复制鉴权库，权限判定仍由 `checkPrivilege` 独立完成。
  - **返回值口径**：`DATABASE()` ≡ `SCHEMA()` 返回会话当前库（`USE` 即时生效，未指定时为 `default`）——OpenXDB 无 schema 层、也无「无当前库」连接态，故**不沿用 MySQL 的 `NULL` 返回**，恒返回有效库名以符合客户端探测习惯；`USER()` ≡ `SESSION_USER()` ≡ `SYSTEM_USER()` ≡ `CURRENT_USER()` 返回 `user@%`（账号模型只有用户名、无主机维度，host 侧恒为通配 `%`；空用户展示为 `guest@%`）。边界与差异见 `KNOWN_LIMITATIONS.md` §1.9。
  - **查询缓存**：返回值随会话身份/当前库变化，新增 `selectHasSessionInfoFunc`，含上述函数的 `SELECT` 不进入 M9 查询缓存（缓存键仅规范化 SQL 文本，跨会话复用会串号）；`VERSION()` 仍走原缓存路径，行为不变。
  - **解析层**：`parser.go` 的 `ident + LParen` 分支新增六个函数名，并在 `parseSelectColumn` 头部补 `tokKeyword + tokLParen` 特判（`USER`/`DATABASE` 是词法关键字，走不到 `ident` 分支）；无括号写法保持原 `expected select column` 报错，不放宽为列标识符。
  - **回归用例**（`pkg/sql/h5_session_func_test.go`（新增），`package sql_test`，与同目录既有测试约定一致）：`TestH5SessionFuncNoFrom`（无 `FROM` 六函数取值 + 大小写 + `AS` 别名）、`TestH5SessionFuncWithFrom`（带 `FROM` 全表投影、与普通列混用、`JOIN`）、`TestH5SessionFuncDatabaseFollowsUse`（`USE` 切换后 `DATABASE()`/`SCHEMA()` 同步）、`TestH5SessionFuncPerUser`（不同用户的 `USER()`/`CURRENT_USER()` 隔离）、`TestH5SessionFuncNotCached`（含会话函数不命中缓存、`VERSION()` 仍命中）、`TestH5SessionFuncParseBoundary`（未登记函数、无括号写法、`USER(x)` 带参报错）、`TestH5SessionFuncAggregateBoundary`（聚合 + 函数列三条路径、`VERSION()` 崩溃回归）。合计 7 例。
  - **测试结论**：`go build ./...`、`go vet ./...` 全绿（`gofmt -l pkg/sql` 无输出）；`go test ./pkg/sql -run TestH5SessionFunc -count=1` 7/7 PASS；`pkg/db` 全量通过；`pkg/sql` 全量在本版改动后仅 `TestBackupScheduleRetainRotation`（备份保留轮转，与本次改动无代码交集）在整包连跑时偶发失败，单独/组内运行稳定 PASS，属既有 Windows 删除挂起类 flaky（用例注释已记录），非本版回归；排除该用例后 `pkg/sql` 全量 `ok`（153.6s）。
  - **改动文件**：`pkg/sql/session_func.go`（新增）、`pkg/sql/executor.go`、`pkg/sql/parser.go`、`pkg/sql/session.go`；用例 `pkg/sql/h5_session_func_test.go`（新增）；文档 `KNOWN_LIMITATIONS.md`（新增 §1.9）、`CHANGELOG.md`。
- **v2.0.9 (2026-11-27，2026-11-29 打 tag 并推送双远端)**：版本口径：承接 v2.0.8，只修复 `BALANCE` / 自动均衡链路的存量缺陷，并同步 `pkg/version/version.go` 版本常量；不引入新特性。修复范围两类：① v2.0.8 遗留的 Q4 收敛缺陷（`KNOWN_LIMITATIONS.md` §3.9：三机连续 4 轮 `BALANCE` 后 node-a 仍滞留 13 个 region 未摊平）；② 三机真机复验暴露的 B1（候选重复收录致 `region not local`）、B2（自动均衡生产未装配、事件不触发、失败静默）、B3（`spread` 日志两处打点语义不一致）。既有语句语法不变；唯一行为变更是**集群模式自动均衡默认开启**（可用 `SET auto_balance = off` 关闭，见下方 Changed 段）。
  - **Fixed（Q4，P0，单轮只迁 1 条导致多轮 `BALANCE` 不收敛）**：`balanceOnce` 原先每次只挑 1 个本地 region 迁出即返回，而 `BALANCE` 语句只调用一次，偏斜量大时单条语句永远不足以摊平；同时本节点负载（含隐式整表 region）与远端计数（只数显式路由）口径不一致，判据失真使迁移提前停止。
    - 单轮内持续迁移：`balanceOnce` 改为执行内 `for migrated < balanceMaxMigrationsPerRun` 循环，每轮按统一口径取最闲存活节点比较，满足「本节点 region 数 ≤ 最闲节点 region 数 + `balanceConvergedSpread`(=1)」即收敛退出；退出原因分 `converged` / `max-migrations` / `migrate-error` / `nothing-to-do` 四类回显。
    - 计数口径统一：新增 `balanceRegionCounts`——显式 region 按 `Node` 归属计数（`Node==""` 视作本节点）；隐式整表 region（`tableID|1<<63`）优先取 `Router.ImplicitRegions()` 已学归属，未学到时退回 `implicitRouteOwner()`（在线节点中 ID 字典序最小者）派生；已切分表（`HasStoredRegions`）跳过隐式条目，避免 `SPLIT` 后被重复计成 N+1。`regionCountOnNode` 改写为该口径取数，本节点与远端统一。
    - 单轮上限取值（闭式推导）：本节点独占 N 个 region、集群 M 个存活节点，收敛要求本节点降到 ⌈N/M⌉，而每迁出 1 条两者的差值最多只减 1，故必需迁移数硬下界为 k(N,M) = N − ⌈N/M⌉，最坏再多 1 条。三机 14/0/0 需迁 9~10 条，初版取值 8 会留残差；`balanceMaxMigrationsPerRun` 上调为 **32**（等价于 N≤48 的偏斜可一次摊平），单次迁移为全量扫描 + `REGION_PUSH` + 路由切换落盘 + 增量广播，32 条把单条 `BALANCE` 最坏耗时限制在秒级。
    - 失败语义：迁移失败立即中止本轮；若失败发生在路由切换之后（增量广播对端不可达），按 `router.FindRegion` 实际归属判定该条是否已落定再计入已迁移数；`BALANCE` 失败时 `Result.AffectedRows` 仍携带已迁移条数并同时返回错误。
    - 收敛度打点：保留 v2.0.8 的 `logBalanceRound` 每轮快照，新增 `logBalanceSummary` 汇总本轮实际迁移条数、region 数极差、收敛状态与终止原因。
  - **Fixed（B1，P0，候选重复收录致整轮 `BALANCE` 报 `region not local`）**：`localRegionLoad` 采集本地候选分两段（显式段遍历 `AllRegions`，隐式段遍历表目录补隐式整表 region），两段各自 `append` 而无 regionID 去重；`UpsertRegion` 会把隐式整表 region 的 ID 真实追加进 `r.regions`，而 `RegionsOf` 对该登记条目仍返回 `Explicit=false`，于是同一隐式 region 在显式段与隐式段被各收一次。首次迁移成功后同轮/次轮再次选中同 ID，`migrateRegion` 的 `regionLocal` 校验即失败，整轮以 `SQL error: region not local` 中止、零迁移。
    - 修法：`localRegionLoad` 引入 `seen map[storage.ID]bool`，显式段先累计候选总数再判重跳过，隐式段构造 `rid` 后同样先判 `seen`；去重顺序显式段在前，同 ID 优先保留路由视图条目（带 `Node`/`StartKey`/`State`），丢弃隐式段合成的空 `Node` 条目。v2.0.7 的跨节点隐式归属过滤（`regionLocal`）原样保留，去重只收敛候选集合，不触碰迁移与 2PC 路径。
    - 可观测性：新增 `sql: balance local candidates: candidates=%d unique=%d deduped=%d`，`deduped>0` 即重复候选现场，便于复验与线上核对。
    - 回归用例：`TestV209LocalRegionLoadDedupesAcrossSegments`（隐式 region 经 `UpsertRegion` 登记且归属本地 → 候选数等于去重后唯一数、首条 `balanceOnce` 不返回 `region not local`、语句级 `BALANCE` 收敛 0 行无错误、迁出后该隐式 region 不再出现在本地候选且数据不丢）。
  - **Fixed（B2，P0，自动均衡生产未装配、事件不触发、失败静默）**：`balanceLoop` 早已存在，但生产路径上没有任何 `SetAutoBalance` 调用点——`db.StartCluster` 只调用了 `StopAutoBalance`，于是自动均衡在所有生产部署中从未真正运行；`failover` 掉线与节点回 UP 也不会触发一次均衡，布局只能靠人工 `BALANCE` 收敛。修法三处：
    - **生产默认装配**：`db.StartCluster` 在 SQL 层就绪后调用 `EnableDefaultAutoBalance(sql.DefaultAutoBalanceInterval)`（=3s），`db.Close` 仍调用 `StopAutoBalance`；`AutoBalanceStatus()` 暴露"是否开启 + 生效周期"供装配校验与运维核对。
    - **事件驱动触发**：新增 `triggerAutoBalance(reason)`，接入 `pkg/sql/ha.go` 的 failover 掉线（`failover-down-node:<id>`，两处调用点）与节点回 UP（`node-up:<id>`），事件到即均衡一次并与 tick 共用 `balanceMu` 串行，不并发抢迁移。
    - **失败可见与防抖**：单轮失败不再静默 `continue`——打 `WARN balance loop round failed (failures=N migrated=M retry_in=T)`（含错误链）并按 `balanceLoopBackoff` 指数退避重试，封顶 `balanceLoopMaxBackoff`=60s（避免目标长期不可达刷屏）；事件触发的失败另打 `WARN balance triggered by <reason> failed (migrated=M)`。新增 region 迁移冷却 `balanceMigrationCooldownWindow`=5min / `balanceMigrationCooldownLimit`=2：窗口内同一 region 最多被迁 2 次，超限本轮跳过并打 `balance skip N region(s) in migration cooldown (window=5m0s limit=2)`，终结两节点间来回搬。
    - 回归用例：`pkg/db/db_autobalance_v209_test.go`（`TestV209AutoBalanceAssembledOnClusterStart`、`TestV209AutoBalanceSwitchAndInterval`、`TestV209AutoBalanceOffKeepsManualBalance`）、`pkg/sql/balance_autobalance_v209_test.go`（`TestV209AutoBalanceDefaultAssemblyAndToggle`、`TestV209AutoBalanceTriggeredByFailoverConverges`、`TestV209AutoBalanceTriggeredByNodeUp`、`TestV209BalanceLoopFailureBackoff`、`TestV209RegionMigrationCooldownCapsFlapping`、`TestV209AutoBalanceDisabledMatchesLegacy`）。
  - **Changed（行为变更：自动均衡默认开启）**：v2.0.9 起**集群模式自动均衡默认开启**，周期 `DefaultAutoBalanceInterval`=3s。升级影响：此前只跑手动 `BALANCE` 的部署，升级后会自动出现后台迁移、路由视图变更与 `sql: balance ...` 日志（含事件触发的 `node-up:` / `failover-down-node:` 记录）。关闭方式：`SET auto_balance = off`（配置项登记于 `pkg/sql/config.go`，取值 on/off/1/0），关闭后周期循环与事件触发均不启动，行为完全回到 v2.0.8（仅手动 `BALANCE`）；周期用 `SET auto_balance_interval = <毫秒>` 调整（正整数毫秒，默认 3000，依附 `auto_balance` 生效）。显式配置优先于生产默认装配——一旦被显式置过（`configureAutoBalance(..., explicit=true)`），`enableDefaultAutoBalance` 不再覆盖其开关与周期。单机部署不派生自动均衡行为。
  - **Fixed（B3，P1，`BALANCE` 日志 `spread` 两处打点语义不一致）**：`logBalanceRound` 的 `spread` 打的是"本节点 region 数 − 最闲节点 region 数"，`logBalanceSummary` 的 `spread` 打的是"全节点极差 max−min"，同名字段两种含义；`converged` 一处硬编码 `<=1`、一处引用 `balanceConvergedSpread` 常量，常量调整后两处会分叉。
    - 修法：抽出纯函数 `balanceCountSpan(counts, selfID)`（`pkg/sql/balance.go`）一次算出 `min/max/spread/local_gap`，两处打点共用同一数据源——`spread` 统一为**全局极差 max−min**（收敛判据唯一语义），原"本节点−最闲"迁到新字段 `local_gap`，并补打 `min=` / `max=`；`converged` 统一改为 `spread <= balanceConvergedSpread`，删除硬编码 `<=1`，另增 `local_converged` 保留本节点视角。
    - 回归用例（`pkg/sql/balance_log_v209_test.go`）：`TestV209BalanceLogSpreadSemantics`（`{a:1,b:3,c:7}` 断言 round 的 `spread=6` 而非旧口径 2、`local_gap=2`，并校验 round 与 summary 的 `spread` 同值同源）、`TestV209BalanceLogConvergedUsesConstant`（遍历阈值两侧锁定 `converged` 由常量决定）、`TestV209BalanceLogFieldsMatchCounts`（真实三节点 BALANCE 逐行按 `nodes={}` 重算 min/max/极差比对字段）。已做反证：临时回退 round 的旧 `spread` 表达式，用例如实报 `round spread = 2, want 6` 失败，恢复后通过。
  - **测试用例有效性加固（P4）**：`balance_converge_v209_test.go` 的 `v209Spread` 辅助函数经核查 `maxC` 更新分支存在（`if c > maxC`），未发现"只累加 minC、恒返回 ≤0"的缺陷；为防止该口径日后被改坏而使 `sp > balanceConvergedSpread` 系列断言空转，新增 `TestV209SpreadHelperSemantics` 用五组固定分布（`{5,0}→5`、`{1,3,7}→6`、`{5,5,4}→1`、缺省补零、全零→0）锁定极差口径。已做变异反证：把 `if c > maxC` 临时改为永不成立后该用例立刻失败（`v209Spread({a:1,b:3,c:7}) = 2, want 6`），恢复后通过，证明既有 `spread` 断言真实有效、非空转。
  - **Changed（版本常量）**：`pkg/version/version.go` 的 `Version` 由 `v2.0.8` 同步为 `v2.0.9`（CLI 横幅、握手串 `ServerVersion`、`select version()` 均派生自此常量）；同文件换行符规整为 LF，与仓库其余文件一致。
  - **回归用例**（`pkg/sql/balance_converge_v209_test.go`（新增），随 `go test ./pkg/sql -run TestV209` 运行）：`TestV209SingleNodeMajorityConvergesInOneRun`、`TestV209ImplicitRegionCountedPerNode`、`TestV209MigrateFailureReturnsMigratedCount`、`TestV209_14RegionsSingleNodeConverges`（14/0/0 一次 `BALANCE` 迁 9 条到 5/5/4、二次执行 0 条）、`TestV209MigrationLimitIsBounded`（N=上限+20 时迁移数恰为上限 32、偏斜单调递减）、`TestV209LocalRegionLoadDedupesAcrossSegments`（B1 候选去重）、`TestV209SpreadHelperSemantics`（P4 辅助函数极差口径守卫）。另有 `pkg/sql/balance_log_v209_test.go`（B3 三例）、`pkg/sql/balance_autobalance_v209_test.go`（B2 六例）、`pkg/db/db_autobalance_v209_test.go`（B2 生产装配三例），合计 v2.0.9 新增用例 18 个。实测：14/0/0 → `migrated=9 limit=32 spread=1 converged=true nodes={node-a=5,node-b=5,node-c=4}`，二次 `migrated=0`；N=52 → `migrated=32 spread=4 reason=max-migrations`（20/16/16），二次 `migrated=2` 收敛到 18/17/17。
  - **测试结论**：`go build ./...`、`go vet ./pkg/sql` 全绿（`gofmt -l` 无输出）。全仓 `go test ./... -count=1` 连跑 3 轮（P4 收口回归），三轮均 `exit=0`、零失败用例，墙钟耗时依次 **231.0s / 190.1s / 142.5s**（首轮含编译缓存冷启动，后两轮为热缓存）；每轮 33 个包条目中 22 个 `ok`、11 个无测试文件，输出中 `FAIL` / `build failed` / `panic:` 零命中，`pkg/sql` 第 3 轮全量 121.4s 通过。B1/B2/B3 与 P4 加固用例（`go test ./pkg/sql -run TestV209`，含新增 `TestV209SpreadHelperSemantics`）全 PASS；`v209Spread` 已做变异反证（破坏 `maxC` 更新即失败），确认既有 `spread` 断言真实有效。v2.0.8 期间曾偶发失败的 `pkg/cluster` `TestNew5ConcurrentGetNoDup`、`pkg/db` `TestD44RestartPrunesSupersededRegions` 与 `TestBackupScheduleRetainRotation`，本轮三轮均未复现。
  - **残留边界**：单轮上限 32（N≤48 的偏斜可一次摊平，更大规模只保证逐轮单调递减）；判据仍为 region 数加权，未引入行数/字节数权重与热点行数单调性，热点少而大 region 场景可能分布均匀但负载不均；单点迁移失败仍整轮中止；自动均衡默认开启后，其周期收敛受 `balanceMigrationCooldownWindow`(5min)/`limit`(2) 约束，高频迁移场景下单个 region 的搬迁节奏被限速，只会延后收敛、不影响正确性。
  - 改动文件：`pkg/sql/balance.go`、`pkg/sql/ha.go`、`pkg/sql/config.go`、`pkg/db/db.go`、`pkg/version/version.go`；用例 `pkg/sql/balance_converge_v209_test.go`（新增）、`pkg/sql/balance_log_v209_test.go`（新增）、`pkg/sql/balance_autobalance_v209_test.go`（新增）、`pkg/db/db_autobalance_v209_test.go`（新增）；文档 `KNOWN_LIMITATIONS.md`（§3.9 改写为已修复并写明残留边界、新增 §3.11 自动均衡边界）、`CHANGELOG.md`、`RELEASE_NOTES.md`、`docs/DEV_PLAN_v2.0.9.md`。
- **v2.0.9 R2（2026-11-28，D4.5 quorum 灰度复验缺陷回改，随 v2.0.9 tag 于 2026-11-29 发布）**：版本口径：承接 v2.0.9 已落地的 B1/B2/B3，**只修** `docs/D4_5_ha_quorum_gray_report.md` §11 复验暴露的三类 HA 缺陷——F1（宕机重指派不看负载、均衡重复扫 DOWN 节点致整轮作废）、F2（`failoverDone` 永不复位、统计把 DOWN 节点计入、`SHOW NODES` 与心跳不同源）、F3（迁移落定不广播权威归属、陈旧 owner 长期残留）；不新增语句族之外的语法变更，版本号不进位（仍 `v2.0.9`），改动落在 `pkg/sql` 与 `pkg/cluster`。
  - **Fixed（F1-a，P0，宕机重指派全部压到同一存活节点）**：`failoverRegionP1` 原先按 `ListNodes` 拓扑顺序取"首个通过持有校验的存活远端"承接 DOWN 节点名下**全部** region，两存活节点 `6/5` 布局在一次宕机后会塌成 `1/11`（实测 `spread` 17→9 不收敛），只能等异步均衡慢慢拉回。本版引入 `failoverTargetPlan`（`pkg/sql/ha_p1.go`：`newFailoverTargetPlan` / `failoverTargets` / `failoverRegionP1Plan`）把目标选择由"拓扑序"改为"负载序"：`counts` 取自 `balanceRegionCounts`（与均衡判据同口径的真实持有序），每成功重指派一个 region 立即 `counts[target]++`，同轮后续 region 看到的负载已包含本轮已分配量，从而逐个填补最闲节点；平手时远端优先、本机兜底，再按节点 ID 升序，保证同一拓扑下目标可复现。修后 `{6,5}` 重指派结果差 ≤1。
  - **Fixed（F1-b，P1，DOWN 节点让 `BALANCE` 整轮作废）**：`regionHoldsLocalTarget` 原先把"远端扫描失败"折成"未持有"，于是掉线节点在每轮均衡里被当成"无副本候选"反复探测并把整轮打成失败。本版严格区分两态：远端联系不上返回 `errNodeUnreachable`（错误链可 `errors.As` 判定），只有真正扫到 0 行才返回 `errRegionNotHeld`（`isHeldElsewhere` 命中即跳过候选）；探测失败按节点限频打点（`logNodeUnreachableRateLimited`），避免失联节点刷屏。均衡侧（`pkg/sql/balance.go`）遇不可达目标改为**跳过候选继续**（`migrated>0` 且不整轮失败），`balanceFailuresCount()` 不因掉线目标增长。
  - **Fixed（F2-1，P0，同节点二次宕机永不再重指派）**：`failoverDone map[string]bool` 只记"处理过"、从不复位，节点回 UP 后再次宕机时被永久短路（P5 R2 复验二三轮 `granted=0`）。本版改为 `map[string]uint64` 存**完成代次**（`failoverDoneAtLocked` / `failoverDoneEpoch`），并新增复位点 `resetFailoverDone`（`pkg/sql/ha.go`）：仅在 `HandleNodeUp` 回迁成功后调用，删除记录并打 `sql: failover done reset node=<id> done_epoch=<e> cluster_epoch=<e>`；复位后同一节点二次/三次宕机可重新重指派，同代次内的乱序心跳仍被幂等挡住（不重复搬迁）。
  - **Fixed（F2-2，P1，统计与观测口径三处不一致）**：① 均衡的极差 `spread` 与收敛判定此前把 DOWN 节点计入，掉线节点名下的 region 既不能迁也不能丢，恒把布局判成"不均衡"；本版统计只计**活节点**，DOWN 节点名下待回迁量单列为 `pending_failover=`（`pkg/sql/balance.go` 的 `logBalanceRound` / `logBalanceSummary` 同时补 `alive_nodes=` / `down=`）。② `SHOW NODES` 的 `state` 改为由心跳 `LastSeen` 实时派生（`pkg/cluster/cluster.go` 新增 `DerivedState` / `EffectiveState` / `derivedStateLocked`），与 heartbeat tick 的判定**同一函数同源**，并把 `last_seen` 作为新列输出（`pkg/sql/multinode.go`）；`EverUp=false` 的从未上线节点仍按 `UP` 呈现，未知状态不误判 DOWN。
  - **Fixed（F3，P0，迁移落定后陈旧端 owner 长期残留）**：迁移与 failover 落定只写本机视图 + 增量推送，对端若错过推送就一直保留旧 owner，读请求被转到已不持有数据的节点而失败，且无自愈通道。本版新增 `broadcastAuthoritativeRouteView(reason)`（`pkg/sql/ha.go`）：落定后向**全部**对端做覆盖式权威归属广播，触发点接在 failover（`failover-down-node:<id>`，`ha.go`）与迁移（`migrate-region:<rid>-><node>`，`balance.go`）两处；对端不可达时记入待补推集合（`RouteViewPendingNodes()`，`handleUp` 路径回 UP 后补推）。同时新增只读协议 `GET_ROUTE_VIEW`（type 62）/ `GET_ROUTE_VIEW_OK`（type 63，`pkg/cluster/routeview.go`）用于按需拉取对端当前归属视图。
  - **新增语句（F3）**：`SHOW REGION ROUTES CONSISTENCY`（`pkg/sql/parser.go` 在 `SHOW REGION ROUTES` 后接 `CONSISTENCY` 标识符，`ast.go` 的 `ShowRegionRoutesStmt.Consistency`；执行器 `execShowRegionRoutesConsistency`）：逐 region 比对"本机权威 owner"与各端上报 owner，输出 `region_id / table_id / node / expected_owner / actual_owner / detail`（一致时无差异行，不一致为 `owner_mismatch`）；只读语句，不修复不改写。
  - **回归用例归并**：P6~P10 分散在 `pkg/sql/ha_r2_f1_test.go`、`ha_r2_f2_test.go`、`ha_r2_f2b_test.go`、`ha_r2_f3_test.go` 的 10 个 `TestR2F*` 用例及辅助函数，归并为单一回归文件 `pkg/sql/ha_r2_test.go`（用例名、断言口径、覆盖点一律不变，原四文件删除）；归并前后 `go test ./pkg/sql -run TestR2F -count=1` 均全 PASS（10 例：`TestR2F1FailoverLeastLoaded`、`TestR2F1HoldsScanDownAware`、`TestR2F1BalanceSkipUnreachableTarget`、`TestR2F2FailoverDoneReset`、`TestR2F2FailoverIdempotentSameEpoch`、`TestR2F2LiveOnlySpread`、`TestR2F2ShowNodesHeartbeatSameSource`、`TestR2F3AuthoritativeOwnerBroadcast`、`TestR2F3ConsistencyStmt` 等）。
  - **行为变更（可见面）**：`SHOW NODES` 新增 `last_seen` 列且 `state` 口径改为心跳实时派生（此前读注册表快照，节点掉线可能长时间显示 UP）；均衡日志新增 `alive_nodes=`、`down=`、`pending_failover=`；新增 `SHOW REGION ROUTES CONSISTENCY` 语句；failover 日志新增 `failover done reset`。无配置项新增，无数据格式变更。
  - **改动文件**：`pkg/sql/ha_p1.go`、`pkg/sql/ha.go`、`pkg/sql/balance.go`、`pkg/sql/multinode.go`、`pkg/sql/parser.go`、`pkg/sql/ast.go`、`pkg/sql/executor.go`、`pkg/cluster/cluster.go`、`pkg/cluster/routeview.go`、`pkg/cluster/server.go`；新增/归并测试 `pkg/sql/ha_r2_test.go`（替代原 `ha_r2_f1_test.go` / `ha_r2_f2_test.go` / `ha_r2_f2b_test.go` / `ha_r2_f3_test.go`）。
  - **文档同步**：`KNOWN_LIMITATIONS.md` 新增 §3.12（重指派判据仍按 region 数、不可达判定依赖心跳超时、`pending_failover` 不计入极差、归属广播为尽力补推、`SHOW REGION ROUTES CONSISTENCY` 只报告不修复）；`README.md` 版本状态段补 R2 三条；`RELEASE_NOTES.md` 新增"v2.0.9 R2 回改"章节。
  - **测试结论**：`go build ./...` exit 0；`go vet ./...` **EXIT=0**（全仓，无输出）；`gofmt -l pkg/sql/ha_r2_test.go` 无输出。全仓 `go test ./... -count=1` **连续 3 轮全绿**，墙钟 **185.9s / 299.9s / 288.4s**（`pkg/sql` 依次 152.2s / 264.3s / 251.2s）；每轮 33 个包条目中 22 个 `ok`、11 个无测试文件，`FAIL` / `build failed` / `panic:` 零命中。R2 回归用例 `go test ./pkg/sql -run TestR2F -count=1 -v` 10 例全 PASS（9.33s），归并前后结果一致。
  - **既有用例抖动说明**：本 Phase 首轮全仓回归（因下述失败作废、不计入上面三轮）命中 `pkg/db` 的 `TestDBSyncReplSemiSyncConfirmed`：`semi-sync confirmed should not degrade`（`Degraded:true` / `LastWaitMs:0` / `OnlineSlaves:0`），发生在全仓高并发编译+测试的负载窗口。该用例文件自 v1.0.0 后从未改动，`pkg/db` 相对 R2 起点提交（b8e35db）**零 diff**，单跑 `go test ./pkg/db -run TestDBSyncReplSemiSyncConfirmed -count=3` 全 PASS。判定为与 F1~F3 无关的存量时序抖动（半同步等 ack 在 CPU 争用下瞬时降级），**未修改该用例、未改 `pkg/db` 任何代码**，按存量 flaky 记录，与 v2.0.8 期间记录的 `TestNew5ConcurrentGetNoDup` / `TestD44RestartPrunesSupersededRegions` / `TestBackupScheduleRetainRotation` 同性质。
- **v2.0.9 R2 F3-b（2026-11-29，CONSISTENCY 口径同源 + 归属视图自愈，随 v2.0.9 tag 当日发布）**：版本口径：承接 v2.0.9 R2 的 F1/F2/F3，**只补** F3 复验后仍残留的两类缺口——① `SHOW REGION ROUTES CONSISTENCY` 的 `expected` 与本机展示层取的不是同一套解析，导致同一 region 在 `SHOW REGION ROUTES` 显示 `node-b`、在核对里 `expected` 却是 `-`，node-b 自报 8 行假差异（region 772/773/774/791 等）而 node-a/node-c 报 0 行；② 三机终态 `{16,14,13}` 时中间节点 `converged=false spread=3 reason=converged migrated=0 action=skip-no-spread` 自相矛盾且无自愈通道（均衡是推式的，本机不是最重节点时没有任何机制纠正他端陈旧视图、也没有机制请最重节点立即重分配）。版本号不进位（仍 `v2.0.9`），无语法/数据格式/配置项变更。
  - **Fixed（F3-b-1，P0，CONSISTENCY 三端口径分裂自报假差异）**：`execShowRegionRoutesConsistency` 的 `expected` 原先取自 `authoritativeRouteView()`（空 owner 只在本机物理持有时才补记），而 `SHOW REGION ROUTES` 的 `node` 列经 `regionNode` 对 `Node==""` 回退为 `selfID`、`GET_ROUTE_VIEW` 服务端也把空归属补成对端自身——三处三套解析，同一份视图自己跟自己报差异。本版抽出单一解析函数 `routeViewDisplayOwner(node, ownerID)`（`Node==""` → 该视图所属节点）并让三处共用；`expected` 改用 `router.AllRegions()` + 该函数取数，`actual` 对旧版本对端再解析一次（幂等，不改变非空 owner）。
  - **Added（F3-b-1 差异分类）**：`detail` 由单一 `owner_mismatch` 扩为四类——`owner_mismatch`（两侧都有归属但不同）、**`local_unassigned`（本机未指派、对端已有明确主：这种"归属"完全由展示层缺省撑起来，既不是本机陈旧 owner 也不是对端残留，必须单列）**、`missing_on_node`（本机有、对端无）、`extra_on_node`（对端有、本机无）；不可达节点仍以 `node_unreachable` 单列、不伪造归属不参与差异计数。
  - **Fixed（F3-b-2，P0，未收敛却自称 `converged`、`BALANCE` 静默跳过）**：`balanceRun` 原先只比"本机 vs 最轻对端"（`localCount <= minRegions+1`）就判定无事可做并把 `reason` 硬编码成 `converged`，而 `converged` 字段本身按**全局活节点极差**计算，于是同一行出现 `converged=false + reason=converged` 的自相矛盾且该分支不落任何动作。本版收敛以 `balanceCountSpan` 的**全局极差**为唯一判据：真正收敛才输出 `reason=converged`；未收敛而本机无超额可迁时禁止静默 skip，必须走 `resyncAndRequestRebalance`（见下）并记 `reason=peer-imbalance-resync`；达到单轮迁移上限但极差仍超阈值记 `reason=max-migrations-not-converged`，不再自我表述为"正常结束的 `max-migrations`"。
  - **Added（F3-b-3，P1，归属视图自愈通道）**：新增 `pkg/sql/routeview_heal.go`。`healRouteViewsFromPeers` 向全部存活对端拉取 `GET_ROUTE_VIEW`，`pickAuthoritativeOwner` 按"**纪元高者优先 → 同纪元多数票 → 仍并列取 NodeID 字典序最小**"裁决（纪元判据与 `applyRouteSync` 的 `checkPushEpoch` 同源，不会互相打架），把裁决结果回写本机归属（来源标记 `route-view-heal`）并 `persistRegions` 落盘，最后复用 `broadcastAuthoritativeRouteView` 把结论覆盖式推给全对端；对"对端一致指向本机且本机确实持有（`Local=true`）"的空归属一并补记。只改归属、不动 region 数据与副本，幂等可反复执行。日志：`sql: route view heal(<reason>): rid=%d owner %q -> %q (authoritative epoch=%d)`、`sql: route view heal(<reason>): <N> region owner(s) rewritten from peer majority`、`sql: route view resync(<reason>): authoritative view pushed to <N> node(s)`。收敛态下按 `routeViewHealInterval`=10s 节流做兜底，未收敛/触顶分支必做，避免每 tick 跨节点拉取放大链路开销。
  - **Added（F3-b-4，P1，跨节点重分配请求协议）**：新增 `pkg/cluster/rebalance.go`，帧 `BALANCE_REQUEST`(74) / `BALANCE_REQUEST_OK`(75)，载荷 `BalanceRequest{Reason}` / 回执 `BalanceResp{NodeID,Err}`；`Manager.RequestRebalance` → `Client.requestRebalance` 短连接请求指定节点立即跑一轮既有均衡。服务端经 `Server.SetRebalanceHandler` 装配回调（`db.StartCluster` 接线 `Executor.HandlePeerRebalanceRequest`），**对端异步执行、立即回执"已受理"**，`peerRebalanceBusy`（`atomic.Bool`）保证同时只跑一轮；未装配回调时回执 `Err`，调用方只打 `WARN`，本地视图收敛照常生效（旧节点零回归）。
  - **行为变更（可见面）**：`BALANCE` 日志 `reason` 新增 `peer-imbalance-resync` / `max-migrations-not-converged`，`action` 新增 `resync-request-rebalance:<node>`；新增 `sql: balance not converged but no local excess: resync done (healed=<N>), rebalance requested from "<node>"`、`sql: route view heal(...)` 系列、`sql: rebalance request(<reason>) -> <node> failed: ...`；`SHOW REGION ROUTES CONSISTENCY` 的 `detail` 取值由 2 类扩为 4 类（含 `local_unassigned`）。无配置项新增、无数据格式变更、无语法变更。
  - **回归用例**（`pkg/sql/routeview_heal_v209_test.go`、`pkg/sql/routeview_consistency_v209_test.go`，均新增，随 `go test ./pkg/sql -run TestV209` 运行）：`TestV209ReconcileRouteViewOwnersPicksAuthoritative`、`TestV209RouteViewHealOverridesStaleOwner`、`TestV209BalanceNotConvergedMustAct`、`TestV209BalanceConvergedKeepsConvergedReason`、`TestV209PeerRebalanceRequestTriggersBalance`、`TestV209AdoptUnassignedOwnerChanges`、`TestV209ConsistencyUnassignedMatchesShowRegionRoutes`、`TestV209RouteViewHealAdoptsUnassignedAndPersists`、`TestV209ConsistencyLocalUnassignedClassified`，共 9 例。
  - **测试结论**：`go build ./...` exit 0；`go vet ./pkg/sql ./pkg/cluster ./pkg/db` exit 0（无输出）；`gofmt -l` 对本次改动文件无输出；`go test ./pkg/sql -run "TestV209|TestR2F" -count=1 -v` **39 例全 PASS（15.668s，0 FAIL）**；全仓 `go test ./... -count=1` **连续 3 轮全绿**，墙钟 **276.6s / 158.5s / 168.6s**（`pkg/sql` 依次 248.3s / 132.0s / 141.6s），每轮 `FAIL` / `build failed` / `panic:` 零命中。
  - **三机真机复验**：F3-b 二进制（md5 `04e34f7...`）部署 201/202/203 并重启后，R2 三段复跑全 PASS（首轮 `spread<=1` 落在 0~3.3s），R4 三端归属差异 **0 行**、`SHOW REGION ROUTES CONSISTENCY` 三端合计 **0 行**。
  - **残留边界**：自愈只改归属不改数据与副本条数；对端不回传纪元信息时退化为多数票，极端 1:1 且 NodeID 判据不一致的旧版本混部场景需人工 `ASSIGN REGION`；重分配请求为单跳 best-effort，对端不可达只 WARN 不影响本地收敛；`routeViewHealInterval`=10s 节流意味着视图不一致最长持续约 10s。
  - **改动文件**：`pkg/sql/balance.go`、`pkg/sql/multinode.go`、`pkg/sql/executor.go`、`pkg/sql/sql.go`、`pkg/cluster/server.go`、`pkg/db/db.go`；新增 `pkg/sql/routeview_heal.go`、`pkg/cluster/rebalance.go`；用例新增 `pkg/sql/routeview_heal_v209_test.go`、`pkg/sql/routeview_consistency_v209_test.go`；文档 `KNOWN_LIMITATIONS.md`（§3.12 该条目改写为"只比对、不改写对端"并补四类差异与口径同源说明）、`CHANGELOG.md`、`RELEASE_NOTES.md`。
- **v2.0.8 (2026-11-26，已打 tag v2.0.8)**：版本口径：承接 v2.0.7，只收敛 v2.0.7 三节点（201/202/203）真机分片复测暴露的 4 项遗留缺陷，不引入新特性；除 Q2 纠正错误返回值语义外，不改既有语句行为。
  - **Fixed（Q1，P0，多行 INSERT/UPSERT 误报 `duplicate primary key`）**：写入路径的"主键是否已存在"判定此前复用读路径 `getKVCluster`，在 `allow_partial_read=on` 且归属节点不可达时会回退本地副本，本地残留/缺失副本足以让判定失真；同时 `upsertConflicts` 把"任一唯一索引冲突"一律当主键冲突，唯一索引扫描溢出到相邻索引值时会把一个并不存在的主键判成 `duplicate primary key`（真机现象：202 入口多行 INSERT 报主键重复，实际数据已全部写入）。
    - 新增 `getKVClusterStrict` 与 `resolveOwnerForRead(rid, allowPartial)`：写路径唯一性判定恒以 strict 模式走决策链（保留自动重指派，不做部分读回退），读路径 `resolveReadOwner` 仍按 `allow_partial_read` 的既有语义。
    - `upsertConflicts` 改为返回 `(conflicts, pkConflict, err)`，只有"磁盘已存在同主键"或"同语句 pending 行已占用同主键"才 `pkConflict=true`，其余索引命中按 `duplicate unique key` 报错。
    - 两处抛错点（`insertRowUpsertOpsHook` 逐行 UPSERT 路径、普通 INSERT 路径）在抛错前调用新增的 `logDupConflictDiag`（`pkg/sql/dup_diag.go`），输出 region / 主键 hex / 路由视图归属 / 本节点归属，正常路径零开销。
  - **Fixed（Q2，P0，空 region `SPLIT` 返回 `AffectedRows=1` 但未分裂）**：`splitRegion` 在内部键不足两个时此前静默 `return nil`，`execSplitRegion` 据此返回成功。现在区分"已分裂/未分裂"，空表、单行表、被清空的显式 region 执行 `SPLIT` 一律返回 `AffectedRows=0` 并回显未分裂原因，region 数量不变。
  - **Added（Q3，P1，no live copy 日志限频）**：孤儿 region 此前每 3s 刷一条 failover 日志，长时间无人工介入会把日志打满。新增 `pkg/sql/ha_lograte.go` 按 region 维度的限频器：首次输出全量日志，窗口内仅累计计数，窗口到期汇总一条"抑制 N 条"，各 region 状态互相独立；`clearB1Pending`（region 恢复）与 `DROP REGION` 清除该 region 的限频状态，异常复现时重新全量输出。`noLiveCopyLogWindow` 由常量改为变量，便于单测缩短窗口。
  - **Added（Q3，P1，`DROP REGION` 回收孤儿 region 路由）**：新增 `DROP REGION <regionID> [FORCE] [EXECUTE]`，清理孤儿 region 的路由/归属元数据（此前只能等 failover 反复重试，无任何语句可清）。
    - 安全分层：默认 **dry-run**，只回显 `region_id/table_id/implicit/live_rows/force/action` 且 `AffectedRows=0`，不改任何状态；追加 `EXECUTE` 才真正执行；该 region 在本节点仍有行数据且未加 `FORCE` 时拒绝执行（`FORCE` 仅解除路由，物理数据同样保留）。
    - 执行路径：清 no-live-copy 限频与 B1 pending → 隐式 region 走 `ForgetImplicitRegion`、显式 region 走 `DeleteRegion` → `persistRegions` 落盘 → `broadcastRegionView` 全网摘视图；仅 root 可执行（authz 登记），并入 `AuditDDL` 审计。
    - 解析支持 `FORCE`/`EXECUTE` 任意顺序（两者均未登记为关键字，按文本匹配，与列级 `NOT` 同类处理）。
  - **Added（Q4，P2，`BALANCE` 收敛度打点）**：`balanceOnce` 每轮输出各节点 region 数、spread、是否收敛、本轮动作，仅日志不改均衡行为；真机 4 轮 `BALANCE` 后 node-a 仍滞留 13 region 的收敛问题按排期留到 v2.0.9。
  - **回归用例**（4 个新增用例文件，随 `go test ./pkg/sql -run TestV208` 运行）：`dup_conflict_v208_test.go`（TEXT 唯一索引前缀不误报、真主键冲突报 primary、语句内 pending 同主键报 primary、不同主键同唯一值报 unique、多行合法插入全落库）、`balance_split_semantics_v208_test.go`（空表/单行/有数据/清空后 `SPLIT` 的 `AffectedRows` 与 region 数断言）、`ha_lograte_v208_test.go`（首次全量/窗口内抑制/窗口外汇总/region 独立/clear 后重置）、`balance_drop_region_v208_test.go`（语法组合、默认 dry-run 不改状态、空 region 回收、有数据未 FORCE 拒绝且路由不变、`FORCE EXECUTE` 后路由消失）。
  - **真机复验（201/202/203 三机滚动替换至含本次修复的二进制后）**：
    - Q1：三入口各以全新表名执行多行 `INSERT`（3 行）均成功落库，唯一键冲突正确报 `duplicate unique key`、主键冲突正确报 `duplicate primary key`，续插 3 行后 `COUNT=6`，三入口结果一致，误报 `duplicate primary key` 现象不再复现。
    - Q2：对仅有 1 行数据的显式 region（5/7/8）执行 `SPLIT REGION` 均返回 `Query OK, 0 rows affected`，路由表 region 数保持 26 不变（v2.0.7 下同一操作返回 1 却未分裂）。注：隐式整表 region 的 ID 为 `tableID|1<<63` 的负数编码，而 `SPLIT`/`DROP REGION` 的解析器按 `ParseUint` 取 ID，真机无法用 SQL 指定隐式 region，空表/清空后场景由 `balance_split_semantics_v208_test.go` 单测覆盖。
    - Q3 限频：替换后连续观察 90s，三机 `journalctl` 中 `no live copy` 日志 0 条（此前每 3s 一条）。
    - Q3 回收：对孤儿 region `9223372036854775825`（table_id=17、live_rows=0）先 `DROP REGION ...` dry-run 确认三机视图一致，再 `DROP REGION ... EXECUTE`，三机路由表由 26 条收敛为 25 条且一致，`m27_imp` 三机 12 行 / `SUM(id)=78` 保持一致，无限频日志复现。
  - **测试结论**：`go build ./...`、`go vet ./pkg/sql` 全绿；全仓测试连跑 3 轮，`pkg/sql` 全量 73s 通过。两处偶发失败（`cmd/openxdb` 的 `TestSetupTSOHAFailoverE2E`、`pkg/server` 的 `TestM13ServerSlowQueryDisable`）已在干净 HEAD 上复现，属存量时序型 flaky，与本次改动无关。
  - 改动文件：`pkg/sql/ast.go`、`pkg/sql/parser.go`、`pkg/sql/executor.go`、`pkg/sql/balance.go`、`pkg/sql/ha.go`、`pkg/sql/ha_b1.go`、`pkg/sql/multinode.go`、`pkg/sql/authz.go`、`pkg/sql/audit.go`、`pkg/sql/dup_diag.go`（新增）、`pkg/sql/ha_lograte.go`（新增）；用例 `dup_conflict_v208_test.go`、`balance_split_semantics_v208_test.go`、`ha_lograte_v208_test.go`、`balance_drop_region_v208_test.go`（新增）；文档 `KNOWN_LIMITATIONS.md`、`docs/DEV_PLAN_v2.0.8.md`。
- **v2.0.7 (2026-11-26，已打 tag v2.0.7)**：版本口径：承接 v2.0.6，根治 v2.0.6 真机回归暴露的 `BALANCE` 跨节点隐式 region 归属缺陷（原 `KNOWN_LIMITATIONS.md` §3.8，v2.0.4 起既有、非 v2.0.6 引入）。
  - **Fixed**：`pkg/sql/balance.go` 的 `localRegionLoad` 隐式段补 `regionLocal(rid)` 归属过滤，与显式段对齐。隐式整表 region（未显式分片、`tableID|1<<63`）一旦归属登记到远端节点，其路由仍留在本节点路由表；旧实现无归属过滤，把它计入本地候选，按行数排序后往往优先入选 `local[0]`，`migrateRegion` 的归属校验立即失败，整轮 `BALANCE` 以 `ERROR 1045 (HY000): SQL error: region not local` 结束、零迁移（自动均衡循环走同一路径，按周期反复失败）。修复后本地负载只统计真正持有的 region，跨节点隐式 region 不再污染候选集，无需人工 `SPLIT REGION` / `ASSIGN REGION` 收拢。
  - **回归用例**：`pkg/db/db_m7_test.go` 新增 `TestM7BalanceSkipsRemoteImplicitRegion`——A 建未切分表灌 12 行（行数高于任一显式 region，确保旧实现下必被选为迁移首选）→ `ASSIGN REGION <隐式 ID> TO NODE 'B'` → `BALANCE` 应正常完成且隐式 region 归属保持 B、A 侧读转发一致。已双向验证：回退修复即 FAIL（`region not local`），应用修复 PASS；`TestM7*` 全 5 例通过。
  - 改动文件：`pkg/sql/balance.go`、`pkg/db/db_m7_test.go`、`KNOWN_LIMITATIONS.md`。

- **v2.0.6 (2026-11-25)**：版本口径：承接 v2.0.5，根治三机分片演示暴露的"SPLIT REGION 显式 ID 撞隐式 ID"缺陷——显式 region ID 分配水位可能越过 `1<<63`，落进隐式整表 region 的负 ID 编码区间，导致新 region 与其它表的隐式 region 撞号（实测撞号 ID 为 `2^63+8` / `2^63+9`），且物理键前缀 `r{regionID}` 不含表 ID，跨表键随 regionID 串台；同时水位越界后不再推进，此后每次分裂都复写同一批 ID，三节点路由表与行数出现不一致。
  - **Added**：`pkg/sharding` 新增显式 ID 空间常量与水位收敛函数。`ExplicitRegionIDLimit = uint64(1)<<63` 明确显式 region ID 的取值上界（不含），`IsImplicitRegionID` 判定边界，两者共同保证显式与非隐式 ID 空间不相交；`SanitizeRegionSeq(seq, regions)` 统一纠正分配水位，四类分支：水位在界内且不小于现存显式 ID 最大值 → 原样返回；界内但落后于最大值 → 抬到最大值；越过上界（历史污染水位）→ 回退到现存显式 ID 最大值；无现存显式 region 且水位越界 → 归零重来。
  - **Fixed**：`pkg/sharding/sharding.go` 的加载路径（启动时按物理目录重建路由表）与分裂路径（`SPLIT REGION` 生成新 ID）在取 `seq` 后统一过一遍 `SanitizeRegionSeq`，历史污染水位在启动即被收敛，不再延续越界分配；`pkg/sql/sharding.go` 与 `pkg/sql/balance.go`（`BALANCE` 拆分）在分配批量 ID 前追加区间护栏——一旦 `seq + 待分配个数 >= ExplicitRegionIDLimit` 立即报错拒绝，宁可分裂失败也不产生撞号 ID。
  - **验证**：三机真机滚动替换至 v2.0.6 后清污重建表，连续分裂 16 次（region ID 5~20）全部严格小于 `1<<63`，无撞号、水位正常推进，三节点路由表与各 region 行数一致。
  - **已知残留**：修复前产生的负 ID 隐式 region 记录（旧表 `tid` 3~7 共 5 条）仍留在路由表中，与显式 ID 空间无交叠、无撞号风险，随表重建自然消失，不做额外清理动作。另：本轮真机回归发现 `BALANCE` 在节点视图含跨节点隐式 region 时会整体报 `region not local`（`localRegionLoad` 隐式段缺归属过滤，v2.0.4 起既有缺陷、非本版引入），已在 `KNOWN_LIMITATIONS.md` §3.8 登记并排入后续版本线，本版不做改动。
  - 改动文件：`pkg/sharding/sharding.go`、`pkg/sql/sharding.go`、`pkg/sql/balance.go`、`pkg/sharding/d206_region_id_space_test.go`（新增）、`pkg/sql/d206_split_id_test.go`（新增）、`pkg/version/version.go`。

- **v2.0.5 (2026-11-25)**：版本口径：承接 v2.0.4，把 v2.0.4 的"写完失败再拉视图自愈"升级为"建表即归属可见"，消除新建未切分表在纯转发节点上的首写失败窗口。
  - **Added**：建表后主动补隐式整表 region 归属（`pkg/sql/implicit_push.go` 新增）——`execCreateTable` / `execCreateTableAsSelect` 在 `broadcastDDL` 与 `commitTx` 返回、DDL 锁释放之后调用 `notifyImplicitRouteView(tableID)`；异步 goroutine 内先登记本机归属认知（`learnImplicitRouteLocal`：纯内存映射、不开事务、不遍历表目录、不落盘，已切分表不登记），再向在线对端推一次权威路由视图（复用 `REGION_PUSH` 的 `implicit_routes` 通道）；带 200ms 冷却去抖，批量建表只推一轮；`Executor` 新增 `implicitPushMu/Last/Busy/Hook` 字段与 `implicitPushHook` 测试注入点。效果：新建未切分表不再依赖"首写失败→拉视图→重试"链路，owner 侧写入直达本地，纯转发节点在推送到达后即知归属。
  - **约束**：建表返回路径零副作用（仅一次轻量状态判断 + goroutine 派生），严格遵守 v2.0.4 记录的"DDL 路径新增任何事务都会打乱其后副本维护时序"纪律；单机部署不派生任何行为。
  - **Fixed（用例确定性，非产品语义变更）**：`pkg/db` 的 `TestD45B1SingleCopyRecoverableE2E` 与 `TestV1200C4RegionSyncReconnectCatchUp` 偶发 `lost=3`（region has no live copy）。根因：播种用例"建表 → 灌 10 行 → `SplitTable`"的顺序依赖隐式归属，而隐式整表 region 归"在线节点中 ID 字典序最小者"；播种节点不是该 owner 时 10 行经 2PC 转发到 owner 落盘，随后 `SplitTable` 把 3 个显式 region 归给播种节点，owner 本地扫不到行，B1 判 lost（该 flaky 在 v2.0.4 基线即存在）。修法：`seedThreeRegions` 改为"建表 → 切 3 region → 写入 10 行"（按显式 region 路由，与隐式归属无关）；B1 用例再按 `SelfID` 排定三节点角色、固定 A = 最小 ID。复验：D45B1 8/8、C4 6/6 全过。
  - 改动文件：`pkg/sql/implicit_push.go`（新增）、`pkg/sql/executor.go`、`pkg/sql/v205_implicit_push_test.go`（新增，5 组）、`pkg/db/d4_4_route_view_test.go`、`pkg/db/d4_5_b1_replica_test.go`、`pkg/version/version.go`。

**Added**
- **TSO 租约兜底与失效切换（v2.1.0 H1 / NEW-5，P0，默认关闭）**：v1.21.0 三机真机复验 §10.4 确认 TSO 仍是写路径硬单点——停掉发号节点后全集群写失败（`tso unavailable`），恢复需人工改 `--tso-node`。本次在既有 epoch 选主之上补齐"何时可以安全换人"的判定：发号权由组内**多数派授予的租约**决定（`TSO_LEASE_VOTE` / `TSO_LEASE_RENEW` 两帧），主失联或续约未获多数派即自行降级、到期拒绝发号，由客户端按回执 `retry_after_ms` 等待旧租约到期后重新拉票，选出新主接续发号，无需人工介入。
  - **安全不变量**（均配单测）：①号段单调不减——接任方以"调用方已观测最大戳 ∪ 投票回执中各副本 `last`"为水位抬升号段窗口，首批号严格越过旧主已发序列（即使接任客户端刚启动、`maxSeen=0`）；②跨节点不重号——同纪元一票制 + 租约窗口取"拉票发起时刻+TTL"（⊂ 各副本授予窗口），双主窗口为零；③租约判断只用本地时长（`now` 可注入，`time.Now()` 自带单调读数），不比较跨节点绝对时间，不依赖单点时钟；④分区少数派拿不到多数派即无法接任。
  - **开关与兼容**：`--tso-lease` / `[server] tso_lease`（默认 **off**，未真机验收前不启用）+ `--tso-lease-ttl` / `[server] tso_lease_ttl`（默认 10s，续约 TTL/3）；需配合 `--tso-ha-group`，未配置组时启动报错。关闭状态下发号权仍由 v1.21.0 epoch 选主单独决定，行为与 v1.21.0 完全一致；`--tso-node` 单点部署不受影响。
  - **不破坏既有预取**：NEW-5 低水位预取、`maxSeen` 单调护栏、`acceptLocked` 回退拒绝全部保持原样，租约只接管"选主等待策略"，不改号段消费路径。
  - 改动文件：`pkg/cluster/tso_lease.go`、`pkg/cluster/tso_lease_client.go`（新增）、`pkg/cluster/tso_ha.go`、`pkg/cluster/tso_ha_client.go`、`pkg/cluster/server.go`、`pkg/db/tso_ha.go`、`cmd/openxdb/main.go`、`pkg/configfile/configfile.go`；单测 `pkg/cluster/tso_lease_test.go`、`cmd/openxdb/main_tso_lease_test.go`。

## v2.0.4 (2026-11-25)

**版本口径**：承接 v2.0.3，根治「隐式整表 region（表未切分）归属从未广播」——v2.0.3 只修显式 region 视图缺失，未切分表在纯转发节点上仍永久不可写。

**Fixed**：纯转发节点直连写入未切分表恒报 `region N missing from local route view (forward-only node)`，且无任何通信通道能让它学到该表归属（P0）：根因是隐式 region 归属只存在于 owner 本机内存（`implicitRegion()` 构造，`Node` 字段为空、`TableMeta` 无归属字段、路由条目不落盘），建表/DDL 路径从不广播，而 v2.0.3 又把纯转发节点的隐式 ID 一律判 `routeLocalOwned` → 写落本地 → 被 fence 拒。修复走「归属派生 + 视图同步」：
  - **归属确定性派生**（`pkg/sql/implicit_route.go` 新增）：未切分表的隐式 region 归属不再依赖落盘状态，按确定性规则从表目录派生（与该表显式 region 的既有归属一致），owner 与任何节点算出同一结果；`implicitRoutesForViewSync` 遍历表目录，为每个未切分表生成 `RegionInfo{Implicit:true, Explicit:false, Node:<owner>}` 视图条目。
  - **随权威路由视图下发**：`pkg/cluster` 的 `REGION_PUSH` 载荷新增独立字段 `implicit_routes`（`RegionPushReq.ImplicitRoutes`，旧节点忽略该字段，兼容零回归），`SyncRouteViewToEpochWithImplicit` 在拉取/下发权威视图时一并携带；接收端 `serveRegionPush` 调 `implicitLearnFn` 学习。
  - **接收端只学不审**：`LearnImplicitRoutesFromPeers` 仅写 `Router.implicit` 内存映射，nil 载荷等价于清空（避免重启残留过期归属），不触碰 `m:regions` 落盘，因此不改变显式路由的持久化语义。
  - **写路径三态收敛**：`routeViewMissing` 对「隐式 region + 纯转发节点 + 尚未学到归属」返回 true，`routeDecision` 对同一情形返回 `routeUnassigned`（而非 `routeLocalOwned`），由 `decideWriteRoute` 触发 `requestRouteViewSync` 异步补齐后重判 → 学到归属即 `routeRemoteOwned` 转发真实 owner，绝不静默落本地。
  - **消除 epochMu 重入死锁**（真机前发现的回归）：写路径 `regionOwnershipFence → AllowWriteRegion → routeDecision → forwardOnlyNode → db.ForwardOnlyNode` 在已持有 `epochMu` 的调用链内再次加锁会自死锁（`TestD45P9RestartOwnerConfirmedByPeersE2E` 从 3s 变 4min 超时）。改为 `db.forwardOnlyMirror`（`atomic.Bool` 无锁镜像）：`ForwardOnlyNode` 用 `TryLock`，能取到锁则以最新状态计算并刷新镜像，取不到锁直接返回最近镜像值；`forwardOnlyLocked` 与 `loadClusterTermMeta` 启动装载处同步刷新镜像。
  - 改动文件：`pkg/sql/implicit_route.go`（新增）、`pkg/sql/multinode.go`、`pkg/sql/balance.go`、`pkg/sql/sql.go`、`pkg/sql/ddl_broadcast.go`、`pkg/sharding/sharding.go`、`pkg/cluster/put.go`、`pkg/cluster/server.go`、`pkg/db/db.go`、`pkg/db/ha_p9.go`、`pkg/version/version.go`；单测 `pkg/sql/v204_implicit_route_test.go`（新增），并移除 v2.0.3 中与新语义冲突的 `TestV203ForwardOnlyImplicitRegionZeroRegression`。

**Known**：跨节点读取未切分表仍可能取不到数据（读侧聚合视图重启后未重建），与本次写路径修复无关，登记为后续 NEW 项。

## v2.0.3 (2026-11-25)

**版本口径**：v2.0.2 未单独打 tag（仅本地提交、未对外发布），本版合并两批改动一并发布——① v2.0.2 的纯转发节点复制轨 fence 豁免（见下一条 `## v2.0.2` 章节）；② 本轮视图缺失写路径修复。跳号说明：v2.0.2 无 tag、无 Release、无二进制外发，对外可见版本为 v2.0.1 → v2.0.3。

**Fixed**：显式 region 在本机路由视图缺失被误判为「隐式单 region + 本机归属」，写请求因此不走转发、反被节点级归属 fence 以 `cluster ownership revoked` 拒绝（P0）：v2.0.2 三机替换后复验暴露，node-c（203）直连写入新表 region（5816/5817）恒报 `write fenced by newer cluster epoch: cluster ownership revoked at term 11677897130952884224`，且 `SHOW REGION ROUTES` 在 203 上完全没有这些新 region 条目、启动日志也缺 `ownership confirmed by route view`。链路：① `regionIsExplicit` 对「本机视图完全没有该 region 条目」返回 false，与「表未切分的隐式单 region」混为一谈 → ② `routeDecision` 判 `routeLocalOwned`，写请求落本地而非转发 → ③ 本地落盘触发节点级归属 fence（`clusterOwned=0`）报「归属被收回」 → ④ `loadClusterTermMeta` 重启只置 `clusterPend` 不置 `clusterNonOwner`，v2.0.2 的纯转发豁免在重启后永不生效。修复：
  - **隐式/显式按 ID 位区分**：`pkg/sharding` 新增 `ImplicitRegionBit` / `IsImplicitRegionID`，不再用「视图里查不到」推断隐式单 region；`routeDecision` 拆成「隐式 ID → 本机」「有条目但未标 Explicit → 本机」「显式 ID 且本地无条目 → 归属未知」三种情形，仅纯转发节点把第三种判为 `routeUnassigned`，普通节点保持旧行为（零回归）。
  - **错误语义分离**：`pkg/db` 新增 `ErrRegionViewMissing`（本机路由视图缺该 region），`clusterOwnershipFenceRegion` 在纯转发节点视图缺失时短路返回它，不再落回节点级 `ErrFenced`；`groupOps` 相应给出 `region missing from local route view on this node ... route view resync requested, retry shortly`，不再引导运维去执行 `ASSIGN REGION` 修一个并不缺归属的 region。
  - **视图自愈**：`pkg/sql` 新增 `forwardOnlyNode()`（可选能力接口 `ForwardOnlyNode()`，由 `db.DB` 实现，口径与 `copyTrackWriteFenceLocked` 豁免条件一致）、`routeViewMissing()`、`requestRouteViewSync()`（异步向任一在线 peer 拉一次权威 region 路由视图，冷却窗口 + 并发互斥限频，不阻塞写语句）与 `decideWriteRoute()`（缺失时拉取后重判；补齐未完成则按 `REGION_NOT_ASSIGNED` 拒写，**绝不静默落本地**）。
  - **重启即识别纯转发节点**：`loadClusterTermMeta` 在 `!clusterOwned && clusterOwnTerm>0` 时启动即置 `clusterNonOwner=true`，修复 node-c 重启后标记缺失导致豁免失效的问题。
  - **fencing 未削弱**：复制轨陈旧主（`clusterOwnTerm==0`，从未参与集群轨授权）不进入豁免、写本机 region 仍 `ErrFenced`；`clusterPend` 重启待确认拒写与节点级 `AllowWrite` 契约不变。
  - 改动文件：`pkg/sharding/sharding.go`、`pkg/db/ha_p9.go`、`pkg/sql/multinode.go`、`pkg/sql/2pc.go`、`pkg/sql/executor.go`；新增 `pkg/sql/v203_route_fix_test.go`（转发节点缺视图拒写且零落盘 / 文案不含 `ownership revoked` / 普通节点零回归 / 隐式 region 零回归，3 组）、`pkg/db/v203_forward_view_test.go`（启动识别纯转发、owned 节点不识别、视图缺失返回 `ErrRegionViewMissing`、非转发节点保持 `ErrFenced`，4 组）；同步调整 `pkg/db/v1210_new3_region_fence_test.go` 旧断言口径。
  - 真机待复验：203 替换后写入应返回 `REGION_NOT_ASSIGNED`（视图缺失形态）并在视图补齐后自动转发到 owner；跨节点新表读可见性属读侧聚合问题，另立 NEW 项跟进。

## v2.0.2 (2026-11-24)

**Fixed**：纯转发节点被复制轨只读降级永久 fence，转发型写无法进入 2PC（P0）：v2.0.1 三机真机复验暴露，直连不持有任何 region 的 node-c 写入恒报 `write fenced by newer cluster epoch: demoted stale master is read-only`，而同批写入经 node-a / node-b（均 `self_owns=true`）正常。根因是语句级入口 `AllowWriteStatement` 只做复制轨判定，`copyTrackWriteFenceLocked` 的短路条件仅为 `clusterOwned`，而 node-c 的 `clusterOwned=false`（历史误授被权威视图收回）且 `readOnly=true`（历史降级未复位）→ 落入"降级陈旧主"分支，整节点所有写被拒，与 v1.21.0 NEW-3「归属 fence 下沉 region 粒度」口径冲突。修复：新增运行期标记 `clusterNonOwner`（权威全量视图确认本机不持有任何 region 时置位、`selfOwns=true` 时清除，不持久化），`copyTrackWriteFenceLocked` 在 `clusterOwned` 之外追加豁免，**豁免成立须同时满足 `clusterOwnTerm>0 && !clusterOwned`**（集群轨曾授予归属后被收回）；仅凭"视图显示本机无 region"不放行——复制轨脑裂演练中的陈旧主同样收到 `selfOwns=false` 权威视图，若一并放行会与多数派新主分叉。fencing 未削弱：本机落盘路径仍由 `clusterOwnershipFenceRegion` 按 region 粒度裁决（陈旧主写自己的 region 照旧 `ErrFenced` / `cluster ownership revoked`），`AllowWrite` 节点级契约与 `clusterPend` 重启待确认拒写不变。
  - 改动文件：`pkg/db/db.go`、`pkg/db/ha_p9.go`、`pkg/db/epoch.go`；新增 `pkg/db/v2020_nonowner_forward_test.go`（转发型写放行 / 陈旧主写本机 region 仍 fence / 无权威视图零回归 / 复制轨陈旧主零回归 / 重新授予后清除，5 组用例）。

## v2.0.1 (2026-11-24)

**版本口径**
- **发行版本号由 v2.0.0 调整为 v2.0.1（补丁发布）**：本版交付 H1 TSO 租约失效切换的同纪元选举死锁修复（提交 `2459d64`），相对 v2.0.0 仅含该缺陷修复与配套活性单测，不含新 SQL 语法、不新增或改动默认开关、不动存储引擎与读路径；`MySQLServerPrefix`（`8.0.36-OpenXDB `）兼容契约不变，mysql CLI / JDBC 仍识别为 MySQL 8.0.x。

**Fixed**
- **H1 租约失效切换同纪元选举死锁（P0）**：`runElect` 竞选失败只回滚 `seenLeader` / `seenUntil`，未回滚 `votedEpoch` / `votedFor` 且不推进纪元，导致同纪元内各候选自投互斥、租约永远拿不到多数派（实测报错 `lease quorum not reached (1/2) (epoch=4)`），主节点停摆后集群无法自动换人。修复：① `runElect` 失败完整回滚 `voted*`，并将纪元推进到 `max(seen, voted)+1`；② `vote()` 同纪元拒票改为带回观测纪元，不再自旋；③ `electOnceLocked` / `electLeaseLocked` 失败推进纪元并做毫秒级短退避重试（上限 5 次）。
  - 改动文件：`pkg/cluster/tso_lease.go`、`pkg/cluster/tso_ha_client.go`、`pkg/cluster/tso_lease_client.go`；新增 `pkg/cluster/tso_lease_liveness_test.go`（同纪元碰撞、并发竞选、串行重试、租约过期重拉票 4 组活性用例，18 项断言）。
  - 真机复验：三机 v2.0.0 + `tso_lease=on`，双向终止 leader 各一轮，累计写入 220 条全部成功，零 `lease quorum` 错误。
  - 开关状态不变：`--tso-lease` / `[server] tso_lease` 仍默认 **off**，关闭时行为与 v2.0.0 完全一致。

## v2.0.0 (2026-11-23)

**版本口径**
- **发行版本号由 v1.21.0 升格为 v2.0.0（发布口径，无新增功能改动）**：本次仅调整 `pkg/version` 版本常量与发布文档口径，代码实现与此前 v1.21.0 提交 `5c98877` 等价；`MySQLServerPrefix`（`8.0.36-OpenXDB `）保持不变的兼容契约继续有效，mysql CLI / JDBC 仍识别为 MySQL 8.0.x。升格理由为集群轨（2PC / 持续复制 / 写授权 / TSO / 跨区读）能力首次以正式大版本对外交付，并按双端 Release 附带二进制与 `SHA256SUMS`。

**Fixed**
- **版本常量漂移修正，三机版本串统一为 v1.21.0（版本一致性，P1）**：`pkg/version/version.go` 的 `const Version` 仍停留在 `v1.20.1`，而实机二进制已含 v1.21.0 全部功能（8c3a4f4），导致启动横幅、`openxdb version`、握手包与 `@@version_comment` / `select version()` 四处口径统一显示旧串，运维易误判为未部署新版本。修复将常量改为 `v1.21.0` 并同步 `ServerVersion` 注释；`MySQLServerPrefix`（`8.0.36-OpenXDB `）按兼容契约**保持不变**，确保 mysql CLI / JDBC 仍识别为 MySQL 8.0.x。重新静态编译（md5 `3efe118c3eb284d8747bcde64266a63f`，链接期使用 `librocksdb.a` + `libzstd.a`，无运行时 libzstd 依赖），并按 node-a → node-b → node-c 滚动优雅重启。真机复验 PASS：三节点 `select version()` 均为 `8.0.36-OpenXDB v1.21.0`，`SHOW NODES` 三节点全 UP，只读计数跨节点一致（`v1210_t1`=103、`v120_t1`=56、`t121_t2`=1），分别由 node-a / node-c 发起的写入三节点均可读回。
- **归属写 fencing 下沉 region 粒度并收口接管误授（40bcc19，NEW-3，P0）**：修复 owner 节点因历史误授标记被**节点级** fence 永久拦截所有写（含转发型写）、重启不恢复的 P0 缺陷。根因为三条叠加——`cluster_term.meta` 持久化了误授记录（`owned=false` 却被判为曾持有）、`notifyLocalTakeover` 恒传 `selfOwns=true`（任何走接管路径的节点都被记为曾持有目标 region）、归属 fence 做成节点级全局判定（`!clusterOwned` 即拒写，单个 region 的误授放大为本节点全部写被拦）。修复将归属 fence 下沉到 region 粒度：仅当本节点当前持有目标 region 时才做归属一致性 / epoch 校验，目标 owner 非本机的转发型写放行，归属不可判定时退回节点级保守拒写；`notifyLocalTakeover` 改为携带 region id，并加 `takeoverLandedLocally` 前置判定（路由快照该 region 的 `Node` 为本机、`regionEpoch` 非零、历史接管纪元不大于本次）后才上报归属。新增 `v1210_new3_region_fence_test.go`、`v1210_new3_region_ownership_test.go`；P9 契约测试全绿，集群轨授权不写 `masterEpoch`。真机三机复验 PASS（201 / 202 / 203 三入口各写 3 行，三端行数与行集合一致，26 → 29）。
- **复制轨 fencing 增加 `clusterOwned` 短路，修复语句级写入口误拒回归（df7ad73，NEW-3，P0）**：真机滚动重启复验暴露 owner 节点历史降级未复位（`readOnly=true`）且 `d.epoch > masterEpoch` 时，语句级入口 `AllowWriteStatement` 只走复制轨判定、缺少 `clusterOwned` 短路，导致合法 owner 写入恒报 `demoted stale master is read-only`。修复把短路收敛在公共函数 `copyTrackWriteFenceLocked` 开头（`if d.clusterOwned { return nil }`），`AllowWrite` / `AllowWriteStatement` / `AllowWriteRegion` 三个入口共用同一口径；`clusterOwned=false` 时保留原有 `ErrFenced` 语义，归属收回 / 重启待确认仍由归属 fence 拒写。新增 `v1210_new3_copy_track_shortcircuit_test.go`（`TestNew3CopyTrackFenceSkippedWhenClusterOwned` / `TestNew3CopyTrackFenceKeptWhenNotClusterOwned`）。

**Added**
- **TSO 号段低水位预取与抖动容忍（NEW-5）**：`HATSOClient` 与单点 `tsoClient` 由「缓存耗尽才拉批」升级为「低水位异步预取 + 池内兜底」——剩余量低于 `batch/4`（最小 1）时后台补充拉取，拉取失败按短退避重试且**不使当前取号失败**，仅在池真正耗尽时返回错误；任何补充响应仍须严格大于 `maxSeen`（回退保护），否则丢弃并按拉取失败计。新增观测字段 `prefetchFails`。`tso.Source` 接口不变。测试 `pkg/cluster/v1210_new5_prefetch_test.go`（低水位触发、抖动吸收、`maxSeen` 回归保护、退避、HA 侧预取、并发取号不重复、接口不变）。

**Changed**
- **跨区不可达读默认显式报错（NEW-6，行为变更）**：归属节点不可达且重指派后无存活持有者时，读路径（`resolveReadOwner`）不再静默回退本地副本返回部分结果，改为返回含 region 与节点标识的错误（如 `remote region unavailable: region 3 (node-b: dial tcp ...)`）；分布式排序、`ORDER BY ... LIMIT` 合并等路径同步收口。存量部署可设 `--allow-partial-read` / `[server] allow_partial_read=on` / `SET allow_partial_read=on` 退回旧行为（本地副本尽力服务并打 WARN）。测试 `pkg/sql/v1210_new6_partial_read_test.go`（不可达报错、兼容开关回退、本地 owner 与单机零回归、配置键注册）。

## v1.20.1 (2026-11-22)

**Fixed**
- **归属视图分裂收敛（3bf395d，P0）**：`selfOwnsAny()` 由「`Node == ""` 即视为本机归属」收紧为「`Node == SelfID`」或「`Node == "" && Local == true`」，修复真机 T3 复验暴露的分区恢复后 node-a 与 node-c 同时 `self_owns=true`（双写风险）；新增 `reconcileOwnerView()` 在 `applyPush` / `applyRouteSync` 落盘 `m:regions` 前收敛「归属他人却标本地」的矛盾条目（只清内存 `Local` 标记、不触碰物理数据），并新增 `ownerConflicts` 累计计数与 `OwnerViewConflicts()` 只读口径。测试 `pkg/cluster/v1201_owner_view_split_test.go`（未指派不持有不自认 owner / 未指派但持有仍归属 / 冲突收敛且计数 +1）。
- **归属视图落盘归一（f160387，P0）**：本地 `ASSIGN REGION` 只改 `Node` 不触碰 `Local`，复制轨推来的 route 可能残留 `local=true`，使跨 region 2PC 用例对 route `local` 标记的断言偶发失败。新增 `normalizeRegionOwnerView()` 于 `persistRegions` 落盘前按 `Node` 统一归一 `Local`（归属远端置 `false`，本机归属与未指派不变，幂等）。测试 `pkg/sql/v1201_owner_view_normalize_test.go`。

**Changed**
- **测试稳定性加固（仅测试侧，不改产品行为）**：新增 `testDir()` 替代 `tb.TempDir()`，目录清理放入独立 goroutine 限时 5s——消除 Windows `DELETE_PENDING`（`os.RemoveAll` 阻塞在 `NtSetInformationFile`）导致的整包随机挂死；新增 `safeCloseDB()`，`db.Close` 限时 30s，规避 rocksdb 后台 compaction/flush 线程 join 偶发长时间阻塞拖死全量测试。`pkg/sql` 全部 15 个测试文件已切换。

**Docs**
- `KNOWN_LIMITATIONS.md` 新增 §3.6 归属视图收敛与写授权口径（不变量、收敛口径、`OwnerViewConflicts()` 排障建议）；`DEV_PLAN_v1.20.1.md` 回填 P0-1 / P0-2 完成态与实测证据（计划文档仍为本地 untracked）。

**Known**
- `pkg/db` 全量耗时在 80s~330s 间波动（`TestM13SlowQueryPublic` 等含后台 IO 的用例串行叠加），属慢而非挂；产品侧 `DB::Close` 在 Windows 下偶发长时间阻塞的根因（后台线程 join 与 WAL checkpoint 循环竞争）未在代码层消除，随 v1.21.0 写轨生产化统一处理。
- `NEW-1` 陈旧主写拒绝 / `NEW-2` 重启矩阵代码级已就绪，三独立 IP 真机复跑仍为欠账，与 T3 真分区 fencing 一并归入 v1.21.0 真机收口范围。

## v1.20.0 (2026-11-22)

**Added**
- **C1 2PC 参与者提交接入提交钩子（989503c，P0）**：`pkg/cluster/txn2pc.go` 参与者侧 COMMIT 不再直接 `st.Write(batch)`，改走 `db.Txn` 提交钩子路径，使 2PC 远端提交同样产生 binlog（此前绕过钩子导致远端写无 binlog）。开关 `ha_2pc_participant_hook` 默认 `off`，关闭时退回直写路径；测试 `pkg/db/v1200_c1_participant_hook_test.go`（V-B1）。
- **C2 写路径强制路由闭环（e386d47，P1）**：新增开关 `ha_write_route_enforce`（默认 `off`），以 `routeDecision` 四态判定取代死代码 `checkWritable`（已删除）；显式分区的未指派场景不再默认本地，集群模式下孤立视图被显式拒绝。测试 `pkg/sql/write_route_enforce_test.go`（V-A1/A2/A3/A5）。
- **C3 2PC 参与面扩展（7588810，P2）**：参与者集合纳入 region 副本（副本集合落独立元数据键 `m:repl:replicas:<rid>`，不改 `sharding.RegionInfo`），参与者 PREPARE 校验自身 region 归属并做副本 quorum 判定；开关默认 `off`，关闭时参与者集合退化为仅 owner，语义与 v1.19.0 逐字一致。测试见 `pkg/cluster/v1200_c3_participant_owner_test.go` 等（V-B2/B3）。
- **C4 持续复制 region 化（aeecbca，P3）**：binlog 记录携带 region 维度，影子副本由「静态一次性 bootstrap」改为持续跟随 owner 写入（新增 `pkg/db/ha_region_sync.go`、`pkg/replication/binlog_region.go`）；旧格式 binlog 向下兼容。V-C1~V-C6 通过（V-C7 为静态基线核对，非运行期用例）。
- **C5 集群轨写授权统一（e63c6c0，P4）**：新增 `pkg/cluster/partition_snapshot.go` 分区状态快照——由心跳 watcher 每秒采样刷新，写路径最多一个调用者触发真实采样、其余立即复用旧快照（`stale-while-refresh`，TTL 2s），彻底消除「逐语句真实 PING 远端」带来的 P95 延迟绑定点；新增 `pkg/sql/ha_c5.go` 节点级分区写授权（错误码 `CLUSTER_MINORITY`），在 `groupOps` 中先于 region 归属校验生效；`majorityProbe`（P3 语句级 fence）改为优先读快照，快照不可用时回退仲裁器同步判定。原 C2 后置的 V-A4「分区场景拒写」由此交付。
- **测试**：`pkg/sql/ha_c5_test.go`（分区少数派拒写与恢复放行、quorum 仅联动分区拒写不联动归属判定、单机零回归）、`pkg/cluster/partition_snapshot_test.go`（采样刷新与 TTL 复用、未采样返回 unknown、watcher 刷新后快照可见）。
- **C6 发版收尾**：`pkg/version` 版本常量升级至 `v1.20.0`，CLI 版本输出、MySQL 握手版本串与 `select version()` 三者同源；`RELEASE_NOTES` / `README` / `KNOWN_LIMITATIONS` / `docs/index.md` 文档口径同步。

**Changed**
- `CheckPartitionRecovery` 改为经 `RefreshPartitionSnapshot` 刷新快照，由 watcher 周期采样承担探活，取代逐语句真实探活。
- 分区拒写由 `ha_write_route_enforce=on` **或** `ha_quorum_enabled=on` 触发；而 region 归属的三类判定（LOCAL / NOT_ASSIGNED / NOT_LOCAL）仍只读显式位，不随 quorum 联动——既有 quorum 用例的集群轨基线写保持放行，避免误拒导致的零回归破坏。
- 拒绝计数复用 P3 fence 计数器（`PartitionMinorityFencedCount`），不新增独立统计口径。

**Docs**
- `DEV_PLAN_v1.20.0.md` 回填 C1~C5 完成态（含提交号）与 §8 本轮实测结论；本轮计划文档仍为本地 untracked 文件，不入库。

**Known**
- `ha_quorum` 仍默认关闭（决策点 D-5 未解除）；D-3「C5 后再议默认 on」本轮不执行，待真机证据后单独评估。
- 环境级验收（T3 真分区 fencing、NEW-1 陈旧主写拒绝、NEW-2 重启矩阵，三独立 IP 真机）记为欠账，不阻塞本版发版；阻塞项仅代码级验收（C1~C5 全部用例）。
- 已定位的既有 flaky：`pkg/db` 的 `TestV1200C4TwoPCWriteEntersRegionRepl` 偶发失败（单跑与二轮全量均 PASS）；`pkg/sql` 全量随机 hang 经与 HEAD 基线对照确认与 v1.20.0 改动无关。

## v1.19.0 (2026-11-20)

**Added**
- **远端区间聚合 + 远端 Scan 流式协议（`remote_range_agg`，默认 off）**：跨 region 多区间读由「逐区间独立 `QUERY_REQ` 往返」合并为「按归属节点聚合的单次 `QUERY_MULTI` 往返」。协议新增帧 `msgQueryMultiReq` / `msgQueryMultiResp`（编号 66/67，避开既有 REGION_PUSH 20-21、2PC 22-27、TSO 28-29、DDL 30-31、注册表 32-33、备份恢复 40-45、epoch 50、全量对齐 60-61、TSO HA 70-71）；新增 `QueryRange` / `MultiQueryReq` / `MultiQueryChunk`，服务端按区间复用既有 `scanRange`（含 `beginTS` 版本过滤与排序截窗）后以 512 行 / 4MB 预算分块流式回传，`Done` 收尾、任一区间出错即错误前置。客户端新增 `Client.ScanMulti` 与 `Manager.ScanMultiRemote`。
- **执行器侧接线**：`pkg/sql` 的 `scanMergedCluster` 在开关开启时分流至新增 `scanMergedClusterAgg`——按 `sharding.DecodeRegionKey` 分类，本地区间一次 `scanMergedVisible` 合并扫描，同归属节点的远端区间按节点分组后单次取回，结果按内层键全局稳定排序，与旧路径逐行等价；保留 M6 读 failover（`resolveRegionOwner`）、P3 READY 前置（`checkRemoteReady`）、P2-13 Serializable 远端读集登记语义。
- **独立 feature flag**：`remote_range_agg` 四级透传（`configSpec` 注册默认 off → `Engine` → `Executor.SetRemoteRangeAgg` / `RemoteRangeAgg` 原子读写 → `scanMergedCluster` 分流），关闭时完全走 v1.18.0 逐区间路径，不发新帧、零回归可灰度回退。
- **测试**：`pkg/cluster/query_multi_test.go`——同节点多区间单次往返且与逐区间 `ScanRemote` 逐行等价、超 512 行分块流式、空区间与未知节点错误、服务端排序截窗语义；`pkg/sql/remote_range_agg_test.go`——同节点两远端区间往返 2 → 1、本地+远端混合结果行序与内容等价、全本地区间零远端往返、目标节点未就绪整体拒绝且不发起往返。
- **存储过程异常处理**：新增 `DECLARE {CONTINUE|EXIT} [<name>] HANDLER FOR <cond>[, ...] <stmt>`，条件支持 `SQLSTATE '<值>'`、数字错误码、`SQLEXCEPTION`（非 01/02 类）、`SQLWARNING`（01 类）、`NOT FOUND`（02 类）；处理器按「最近声明优先」匹配，随块退出自动出栈（`procRunner.handlers` 栈 + 块级 `depth` 截断），`CONTINUE` 继续执行出错语句之后的语句、`EXIT` 退出当前块。游标取尽（`02000`）纳入 `NOT FOUND` 捕获范围，错误文本不变。新增 `SIGNAL SQLSTATE '<值>' [SET MESSAGE_TEXT|MYSQL_ERRNO|SQLSTATE = ...]` 与 `RESIGNAL [SET ...]`（无参重抛当前错误，处理器执行期间禁止自捕获）。无 SQLSTATE 的过程错误统一归入 `HY000` 供 `SQLEXCEPTION` 匹配。
- **存储过程动态 SQL**：新增 `PREPARE <stmt> FROM '<文本>'|@var`、`EXECUTE <stmt> [USING <expr>[, ...]]`、`DEALLOCATE PREPARE <stmt>`。`?` 占位符按出现顺序以实参字面量绑定（个数不符报 `argument count mismatch`），绑定结果走标准 `Parse` + `execStmt` 路径，并对语句类型做过程体白名单校验（如 `SHOW` 等过程体不支持的语句不允许经动态 SQL 绕过）。预处理语句表为单次 CALL 调用级（`procRunner.prepared`），不跨调用泄漏。
- **存储过程嵌套 `BEGIN…END` 块**：过程体内 `BEGIN … END` 可任意层嵌套，块内 `DECLARE` 的局部变量、游标、处理器均建立独立嵌套作用域——进入块时压栈、退出块时按进入前快照整体出栈（同名变量在块内遮蔽、块退出后恢复外层值；块内声明的游标与处理器不再对外层可见，块外引用报 `unknown procedure variable` / 未声明游标等既有错误文本）。块内 `EXIT` 仅退出当前块（不影响外层控制流），`ITERATE` / 循环语句在嵌套块中语义不变。
- **命名条件 `DECLARE <name> CONDITION FOR ...`**：支持 `SQLSTATE '<值>'` 与数字错误码两种定义形式；命名条件按块作用域登记（块内声明仅块内可见），可在 `DECLARE ... HANDLER FOR <name>`、`HANDLER FOR CONDITION <name>`、`SIGNAL <name>`、`RESIGNAL <name>` 中按名引用，匹配时与直接书写 `SQLSTATE` / 错误码完全等价。未声明或已出作用域的条件引用在创建期或执行期报 `unknown condition in ...`；`CONDITION FOR SQLEXCEPTION` 等不支持的形态报 `CONDITION FOR requires SQLSTATE`，非法状态值报 `invalid SQLSTATE`。
- **`GET DIAGNOSTICS`**：支持 `GET [CURRENT] DIAGNOSTICS [CONDITION <n> | CONDITION <@var>] <@var> = <item>[, ...]`，诊断目标覆盖 `ROW_COUNT`（最近一条 DML 的影响行数）与 `CONDITION <n>` 条件信息项 `RETURNED_SQLSTATE` / `MYSQL_ERRNO` / `MESSAGE_TEXT`（诊断区仅保留最近一条，序号须为 1）。越界序号、`ROW_COUNT` 与 `CONDITION` 混用、无前置条件时读取条件信息项均报明确错误。
- **HANDLER 体支持多语句复合块**：`DECLARE {CONTINUE|EXIT} HANDLER FOR <cond> BEGIN <stmt>; ... END` 可含块内声明、条件分支与任意嵌套块，处理器执行期与普通过程体共用同一解释器路径。
- **缺陷修正**：过程内变量值带入普通 SQL 语句时按 SQL 标准转义单引号（`''` 表示一个字面引号）。此前含单引号的字符串变量（如 `GET DIAGNOSTICS ... MESSAGE_TEXT` 取到的错误文本 `SQLSTATE '45000': boom`）代入后会破坏重建后的语句并报 `expected )`，现可正常执行。
- **测试**：`pkg/sql/proc_handler_dynsql_test.go`（12 例）——CONTINUE/EXIT 语义、游标 NOT FOUND、嵌套块出栈、SQLEXCEPTION/SQLWARNING/错误码匹配、SIGNAL 未捕获冒泡与过程体中止、RESIGNAL 外层接管、PREPARE 字面量与 @var、EXECUTE USING 绑定、未定义语句 / 参数个数不匹配 / 空文本 / 白名单拒绝、创建期非法 SQLSTATE / 缺条件 / 缺语句体 / 不支持的 HANDLER 条件；`pkg/sql/proc_nested_block_test.go`（8 例）——嵌套块变量作用域与遮蔽恢复、块内 `EXIT` 只退本块、块内游标 FETCH 写外层变量、块内处理器随块出栈（外层未捕获错误上抛）、嵌套块内 `ITERATE`、三层嵌套、`BEGIN` 未闭合的创建期报错；`pkg/sql/proc_condition_diag_test.go`（9 例）——命名条件在 `HANDLER FOR <name>` / `HANDLER FOR CONDITION <name>` / `SIGNAL <name>` / `RESIGNAL <name>` 中的匹配与块作用域、`GET DIAGNOSTICS` 的 `ROW_COUNT` 与三项条件信息项、HANDLER 复合块体、以及各类创建期/执行期错误路径。
- **触发器体复合块 `BEGIN…END`**：`CREATE TRIGGER ... FOR EACH ROW BEGIN <stmt>; ... END` 的触发器体可写任意语句数的复合块，内部复用 v1.19.0 已落地的过程体解释器（`parseProcedureBody` + `procRunner`），由此自动获得块级作用域 `DECLARE`（变量 / 游标 / 命名条件 `CONDITION`）、`IF` / `LOOP` / `WHILE` / `REPEAT` / `CASE`、`DECLARE {CONTINUE|EXIT} HANDLER`（含 `BEGIN…END` 复合处理器体）/ `SIGNAL` / `RESIGNAL`、`CALL` 存储过程与 `PREPARE` / `EXECUTE` / `DEALLOCATE PREPARE` 动态 SQL；行上下文以 `procRunner.rowRefs` 注入，表达式按 `new.<col>` / `old.<col>` 环境键求值。体首 token 非 `BEGIN` 时仍走 v1.8.0 单语句路径（`Parse` + `NEW`/`OLD` 物化 + `execStmt`），执行行为与错误文案完全不变。
- **`BEFORE INSERT` / `BEFORE UPDATE` 的 `SET NEW.<col> = <expr>` 回写**：BEFORE 行级触发器可在体内（单语句体或复合块体）对 `NEW.<col>` 赋值，赋值按行上下文累积，该行全部 BEFORE 触发器执行完毕后统一写回待写入行切片（`applyToRow` 按 `TableMeta.Columns` 对齐），后续触发器与落盘读到的是回写后的值；列名大小写不敏感、以表实际列名落键。`OLD.<col>` 只读，`SET OLD.<col> = ...` 在执行期拒绝；`SET NEW.<不存在列>` 在创建期即报 `unknown column in NEW row`；`AFTER` 触发器与语句级触发器体内引用 `NEW`/`OLD` 仍按事件语义报错。
- **触发器执行顺序 `FOLLOWS` / `PRECEDES`**：`CREATE TRIGGER` 支持在 `FOR EACH ROW` 之后声明 `FOLLOWS <trigger>` / `PRECEDES <trigger>`（可叠加多个），触发时对同表同事件同时机的命中集做稳定拓扑排序（`orderTriggers`），无依赖约束的触发器保持创建顺序（与 v1.8.0 一致），依赖指向已不存在或非同组触发器名时忽略该依赖、成环时按创建顺序兜底。创建期校验：同一触发器不得同时声明 `FOLLOWS` 与 `PRECEDES`、不得引用自身、被依赖触发器须已存在且同表同事件同时机，违反均在建表期报错。
- **测试**：`pkg/sql/trigger_body_test.go`（13 例）——复合块体的 `DECLARE`+`IF`、`WHILE` 累加、`HANDLER`+`SIGNAL` 捕获、`CALL` 存储过程、`PREPARE`/`EXECUTE` 动态 SQL；`BEFORE INSERT`/`BEFORE UPDATE` 的 `SET NEW` 回写与 `AFTER` 触发器读到回写值；`FOLLOWS` / `PRECEDES` / 无依赖创建顺序兜底三组执行顺序断言（以自增序号列保证结果有序可比）；顺序与体语义错误路径（互斥声明、自引用、依赖不存在、依赖非同表同事件同时机、复合块体语法错误、`OLD` 只读、未知列、语句级体引用 `NEW` 被拒）；既有单语句体路径零回归断言。
- **事务保存点 `SAVEPOINT` / `ROLLBACK TO` / `RELEASE SAVEPOINT`**：新增事务子语句族，语法对齐 MySQL `SAVEPOINT <name>`、`ROLLBACK [WORK] TO [SAVEPOINT] <name>`、`RELEASE SAVEPOINT <name>`（关键字大小写不敏感，`ROLLBACK TO` 的 `WORK` 与 `SAVEPOINT` 修饰词均可省略）。`pkg/txn` 新增 `SavepointTxn` 接口与 `ErrSavepointNotFound`：`txnImpl` 在保存点标记处记录有序操作日志 `ops` 的序位（`savepointMark` 栈），`ROLLBACK TO` 用标记前的前缀重建写批次 `batch *storage.WriteBatch` 并原地重建 `writeSet`（回滚后写入不进提交、读己写 dirty 路径同步回到标记点状态），`Commit`/`Rollback` 结束后清空全部保存点。语义对齐 MySQL：重名保存点覆盖旧标记、`ROLLBACK TO` 不删除该点（可重复回同一标记点）、`RELEASE SAVEPOINT` 级联删除该点及其后所有点（不撤销已写入数据）、未知名报 `savepoint <name> does not exist`、未开启事务报既有文案 `no active transaction`、支持任意层嵌套。SQL 层新增 `SavepointStmt` / `RollbackToSavepointStmt` / `ReleaseSavepointStmt` 三个 AST 与对应解析分支（`parseSavepoint` / `parseRollback` / `parseReleaseSavepoint`），`Engine.IsSQL` 关键字同步；执行器侧保存点状态以会话栈 `spPending` 维护，同步记录 2PC 暂存水位（`pendingLocal` 长度 + `pendingRemote` 各节点长度），`ROLLBACK TO` 时本地与跨节点写集按同一水位前缀截断，`COMMIT`/`ROLLBACK`/会话复位统一清空。**分布式 2PC 场景策略：本地保存点生效、跨节点写集按写集前缀丢弃**——远端参与者的 `PREPARE` 延迟到 `COMMIT` 阶段，`ROLLBACK TO` 时远端不存在未提交状态，按前缀截断即等价于远端丢弃，无需参与者交互且不产生语义不一致（策略与理由记入 `KNOWN_LIMITATIONS` §1.5）。
- **测试**：`pkg/txn/txn_savepoint_test.go`（9 例）——三步基本流程（`TestTxnSavepointBasicFlow`）、回滚后 dirty 读己写回到标记点状态（`TestTxnSavepointRestoresDirtyState`）、多层嵌套逐层回滚（`TestTxnSavepointNested`）、重名覆盖（`TestTxnSavepointDuplicateNameOverwrites`）、`ROLLBACK TO` 可重复回（`TestTxnSavepointRollbackRepeatable`）、`RELEASE` 级联删除（`TestTxnSavepointReleaseCascade`）、未知名与未开事务报错（`TestTxnSavepointErrors`）、写集前缀重建（`TestTxnSavepointWriteSetRewind`）、回滚至空后提交（`TestTxnSavepointEmptyAfterRollbackCommit`）；`pkg/sql/savepoint_test.go`（10 例）——SQL 层三步基本流程与读己写（`TestSavepointSQLBasicFlow`）、语法变体与大小写不敏感（`TestSavepointSQLSyntaxVariants`）、未开事务报错（`TestSavepointSQLNoActiveTransaction`）、未知名报错（`TestSavepointSQLUnknownName`）、多层嵌套（`TestSavepointSQLNested`）、重名覆盖（`TestSavepointSQLDuplicateNameOverwrite`）、可重复回（`TestSavepointSQLRollbackRepeatable`）、`RELEASE` 级联删除（`TestSavepointSQLReleaseCascade`）、`COMMIT`/`ROLLBACK` 后保存点失效（`TestSavepointSQLCommitClears`）、回滚后再写入仍可正常提交（`TestSavepointSQLWriteAfterRollbackCommit`）。
- **递归 CTE（`WITH RECURSIVE`）**：新增 `WITH RECURSIVE <name> [(<col>, ...)] AS (<anchor> UNION [ALL] <recursive>) [, ...] <SELECT>` 语法，支持可选列名列表、可选 `ALL`（`UNION` 去重 / `UNION ALL` 保留重复）、同一 `WITH` 内与非递归 CTE 混用（后定义可引用先定义，递归 CTE 的 anchor 可引用前置普通 CTE，普通 CTE 引用递归 CTE 时按作用域取物化结果），递归 CTE 可被外层 `FROM` / `JOIN` 右端 / 子查询引用。实现上**非递归 CTE 继续走 v1.10.0 的宏展开路径（`expandCTEs` 深拷贝替换表名），代码零改动、行为零回归**，仅 `RECURSIVE` 定义走新增物化 worktable 路径（`pkg/sql/cte_recursive.go`）：执行 anchor 得初始行集 → 每轮把上一轮新增行（delta）作为递归项自引用表的输入反复执行 → 无新增行即收敛；`UNION` 按整行（各列值序列化）去重、`UNION ALL` 不去重。物化结果以语句级作用域栈（`Session.recCTEPush/recCTEPop/recCTELookup`，内层遮蔽外层、语句结束出栈）注入执行器，`execSelectRel` 的 FROM 主表与 JOIN 右端命中时直接取物化结果（按别名重限定列名），并强制该语句走既有 Rel 管线（过滤/JOIN/聚合/排序）以复用全部既有语义。递归项与 anchor 的读仍走既有物理表扫描 / `scanMergedCluster` 路径，**不绕过 region 路由与可见性过滤**。
- **递归 CTE 限制与配置**：新增配置项 `recursive_cte_max_depth`（默认 1000，对齐 MySQL `cte_max_recursion_depth`），支持 `SET recursive_cte_max_depth = <n>` 热切换与 `SHOW` 查看，取值非正数报 `invalid value for recursive_cte_max_depth`；达到上限报 `recursive CTE <name> exceeded maximum recursion depth <n>`，**不静默截断结果**。递归项校验（MySQL 口径）：自引用缺失报 `must be referenced in the FROM clause of the recursive term`、同一递归项内重复引用报 `must not be referenced more than once`、出现在子查询/派生表内报 `is not allowed inside a subquery of the recursive term`、作为聚合/窗口函数参数报 `is not allowed as an aggregate function argument in the recursive term`；递归项列数与 anchor（或声明列名列表）不一致报 `column count mismatch`；未声明 `RECURSIVE` 却写 `UNION` 的定义报 `requires WITH RECURSIVE`，未声明 `RECURSIVE` 的循环引用仍报既有文案 `cyclic CTE reference`。
- **缺陷修正**：`JOIN ... ON <cond>` 之后紧跟外层 `)` 时（典型如 CTE 定义体、派生表收尾）解析器会把该括号当作 `ON (cond)` 的闭合符吞掉，导致随后报 `expected )`。现改为仅在 `ON` 子句自身打开过包裹括号时才消费结尾 `)`（`parseJoin` 的 `parenBudget`），带括号的 `ON (a.x = b.x)` 写法行为不变。
- **测试**：`pkg/sql/cte_recursive_test.go`（12 例）——1..N 递推序列与输出列名（`TestRecursiveCTESequence`）、多列列名列表与列间递推（`TestRecursiveCTEMultiColumnList`）、树形父子表遍历且递归 CTE 作 JOIN 右端（`TestRecursiveCTETreeTraversal`）、菱形图下 `UNION` 去重与 `UNION ALL` 保留重复（`TestRecursiveCTEUnionDedupVsUnionAll`）、环形图 `UNION` 去重收敛（`TestRecursiveCTEUnionCycleTerminates`）、深度上限默认值/`SET` 热切换/超限报错/非法取值（`TestRecursiveCTEDepthLimit`）、递归项与列名列表列数不匹配（`TestRecursiveCTEColumnCountMismatch`）、递归引用非法位置四类（缺失 FROM 引用、重复引用、子查询内、聚合参数内，`TestRecursiveCTEInvalidReferencePosition`）、与普通 CTE 三种混用形态（`TestRecursiveCTEMixedWithPlainCTE`）、anchor 空集不启动迭代（`TestRecursiveCTEEmptyAnchor`）、作用域不跨语句泄漏（`TestRecursiveCTEScopeNotLeaked`）、非递归 CTE 既有行为零回归（链式引用 / `cyclic CTE reference` / 未声明 `RECURSIVE` 的 `UNION` 报错 / 未定义表仍报错，`TestRecursiveCTENonRecursiveUnchanged`）。
- **SQL JSON 函数族（D6）**：新增 8 个 JSON 标量函数——`JSON_VALID`、`JSON_EXTRACT`、`JSON_UNQUOTE`、`JSON_TYPE`、`JSON_LENGTH`、`JSON_OBJECT`、`JSON_ARRAY`、`JSON_SET`（函数名大小写不敏感）。实现（`pkg/sql/json_func.go`）自带保序 JSON 文档模型（object 保留键序、number 保留原始字面量），解析用 `encoding/json` + `UseNumber` 并校验尾部无多余内容；输出为 MySQL 紧凑风格（分隔符 `", "` / `": "`，转义 `" \\ \n \r \t \b \f` 及控制字符 `\uXXXX`）。路径语法支持根 `$`、成员 `.key`、引号成员 `$."key with space"`、数组下标 `[n]`，`JSON_EXTRACT` 支持多路径并按路径序输出数组（缺失路径以 `null` 占位）；`JSON_SET` 为 copy-on-write 深拷贝写入，支持替换既有键、追加缺失键、数组末尾追加、根替换与多路径顺序写入，中间层级为标量或数组下标越界时明确报错。`JSON_TYPE` 返回 `OBJECT`/`ARRAY`/`STRING`/`INTEGER`/`DOUBLE`/`BOOLEAN`/`NULL`，`JSON_LENGTH` 对标量返回 1。
- **表达式函数节点**：`ast.Expr` 新增 `Fn string` / `Args []*Expr`（不改变既有 `Op`/`Left`/`Right`/`Ref`/`Col`/`Val` 语义；`isPlainColumn()`/`isLiteral()` 显式排除函数节点，避免被误判为列引用），解析层在 `parseExprPrimary` 与 `parseSelectColumn` 注册 JSON 函数名后由通用 `parseExpr` 生成 Fn 节点，因而支持任意位置出现——投影列（含算术与 `AS` 别名组合）、`WHERE` 条件、`UPDATE SET` 赋值、`CASE` 分支及函数实参嵌套。求值接入三条路径：投影与 `WHERE` 走 `evalExprForRow`、`UPDATE SET` 走 `evalSetExpr`，并同步 `collectExprCols`/`hasColRef`/`joinExprResolvable`/`exprHasCTECol`/`exprHasUserVar`/`replaceTrigRefExpr`/`collectTrigRefsExpr` 的实参遍历，保证列依赖收集、分布式 JOIN 可解析判定、递归 CTE 列引用、用户变量批量化与触发器 `NEW.`/`OLD.` 替换对函数实参同样生效；嵌套调用的 JSON 结果按 JSON 值而非字符串参与构造（如 `JSON_ARRAY(JSON_ARRAY(1))` → `[[1]]`）。
- **结果类型与报错口径**：所有 JSON 函数仅使用既有 `Value` 的 `TEXT`/`INT`/`NULL` 类型，不引入新 `Kind`，协议层零改动；非法 JSON 文本报 `invalid JSON text`（携带函数名与实参位次）、非法路径报 `invalid JSON path` 系列（含空成员名 `empty member name`、引号成员未闭合 `unterminated quoted member`、缺 `]` 等）、实参个数不符报 `incorrect parameter count` / `wrong number of arguments`，均不静默返回 `NULL`；`JSON_VALID` 例外——对任意（含非法）文本返回 `1`/`0`；`NULL` 实参按 SQL 语义传播为 `NULL`。
- **测试**：`pkg/sql/json_func_test.go`（15 例）——`TestJSONValid`（合法 1 / 非法 0 / 尾部垃圾 / 空串 / `NULL` 传播 / 参数个数）、`TestJSONExtract`（成员、嵌套、数组下标、引号成员、根路径、数字字面量保真、缺失路径 `NULL`、多路径数组）、`TestJSONUnquote`（去引号、非 JSON 文本原样、`NULL`）、`TestJSONType`（7 种类型）、`TestJSONLength`（对象/数组/空数组/标量/带路径/缺失路径）、`TestJSONObject`（类型映射、`NULL` 值、`NULL` 键报错、奇数实参报错）、`TestJSONArray`（混合类型、空数组、嵌套）、`TestJSONSet`（替换、新增键、数组替换/末尾追加/越界报错、`NULL` 值、根替换、多路径、标量中间层报错）、`TestJSONNestedCalls`（三层嵌套）、`TestJSONColumnRef`（列引用投影、`AS` 别名、`WHERE` 过滤）、`TestJSONWithAggregateAndCase`（`COUNT` + `JSON_VALID`、算术组合、`CASE` 分支）、`TestJSONUpdateSet`（`UPDATE SET` 内函数与列实参）、`TestJSONInvalidInput`（非法 JSON / 路径 / 非字符串路径）、`TestJSONSelectNoFrom`（无 `FROM` 常量投影）、`TestJSONFuncNotSupportedName`（未注册函数名报错口径不变）。
- **文档口径同步**：`KNOWN_LIMITATIONS` §1.3 存储过程/触发器受限子集边界更新（异常处理、动态 SQL、嵌套 `BEGIN…END` 块、`CONDITION` 命名条件、`GET DIAGNOSTICS`、HANDLER 复合块体、触发器体复合块、`SET NEW` 回写、`FOLLOWS`/`PRECEDES` 均已支持，剩余边界改为诊断区其余条件信息项、`DECLARE ... CONDITION FOR` 引用已声明条件、游标 `FOR UPDATE` 等）；新增 §1.5「事务保存点（`SAVEPOINT`）语义与 2PC 边界」，写明 MySQL 兼容语义、跨节点 2PC 所选「本地保存点生效 + 跨节点写集按写集前缀丢弃」策略及其理由（远端 `PREPARE` 延迟到 `COMMIT`，截断即等价丢弃），并列出会话内存态、崩溃恢复不按保存点粒度、不改变事务快照读视图等边界，§3.1 跨节点写章节同步指向；`README` 能力表存储过程行、触发器行与事务行同步（事务行新增保存点能力）；同日同步递归 CTE 口径——新增 §1.6「递归 CTE（`WITH RECURSIVE`）边界」，写明物化 worktable 迭代语义、`recursive_cte_max_depth` 默认 1000 与 `SET` 热切换、递归项受限位置与列数校验、`UNION` 去重成本与深递归/分片读的轮数量级边界，`README` 能力表 SQL 行补充递归 CTE 能力；同日同步 SQL JSON 函数族口径——新增 §1.7「SQL JSON 函数族边界」，写明支持的 8 个函数与路径子集、非法 JSON/非法路径一律报错而 `JSON_VALID` 返回 0/1 的口径、单遍解析与深拷贝写入的性能量级、以及大文档与高频路径解析的开销建议，`README` 能力表 SQL 行补充 JSON 函数能力。
- **可更新视图（A1）**：`CREATE VIEW` 时静态判定可更新性，并把「视图列名 → 基表列名」映射或不可更新原因随视图目录持久化；`INSERT` / `UPDATE` / `DELETE` 目标为可更新视图时按映射重写为对基表的写操作。判定条件为单表 `FROM`、无 `DISTINCT` / `GROUP BY` / `HAVING` / 聚合 / 窗口函数 / CTE / `LIMIT` / `OFFSET`、投影列全部为可逆裸列引用（允许 `t.col` 与 `AS` 别名，`SELECT *` 按基表列序恒等展开）。
- **视图元数据扩展**：`ViewMeta` 新增 `Updatable` / `NotUpdatableReason` / `BaseTable` / `ColumnMap` / `ColumnOrder`（均 `omitempty`）——旧视图目录（无新字段）反序列化后按不可更新处理，不改写既有目录结构、不影响旧视图读写。
- **写操作重写**：`INSERT` 列清单按映射落到基表列（省略列清单时按视图列顺序，视图未暴露的基表列走类型默认值）；`UPDATE` 的 `SET` 列必须落在视图列集合内并映射到基表列；`WHERE`（含列对列比较的右值列引用）与 `ON DUPLICATE KEY UPDATE` 中的视图列名（含算术语境内）一并重写为基表列名，视图未暴露的列统一报 `view <name> has no column: <col>`；写目标改为基表后权限校验按基表判定（重写发生在 `checkPrivilege` 之前）。
- **写重写下沉层**：可更新视图 DML 重写下沉到 `execStmt` 分发到 `execInsert` / `execUpdate` / `execDelete` 之前，存储过程体、动态 SQL（`EXECUTE`）与触发器体语句内的视图写与顶层一致；语句对象携带幂等标记，顶层 `ExecuteTextAsSession` 与下沉层的重复进入直接复用首次结论（不二次映射、不重复报错、不重复读视图目录），顶层「先重写、再权限校验」的既有顺序不变。
- **报错口径**：不可更新视图的写操作报 `view <name> is not updatable: <reason>`（`reason` 为建表期记录的具体条款，如 `aggregate function in definition`、`JOIN in definition`、`base object is a view: <v>`）；目标既非表也非视图仍保持既有 `table not exists: <name>`；视图定义尾部的 `WITH CHECK OPTION` 自 A2 起按语义实现（见下方 A2 条目）。
- **测试**：`pkg/sql/updatable_view_test.go`（17 例）——经视图 `INSERT`（含无列清单与未暴露列默认值）、`UPDATE`（含别名列与 `SET col = col + 1`）、`DELETE`（条件与全量）、`SELECT *` 视图、`INSERT ... SELECT` 与 `ON DUPLICATE KEY UPDATE` 重写、九类不可更新定义的原因口径、嵌套视图基表、视图不存在口径、`WITH CHECK OPTION` 拒绝、写权限按基表判定、显式事务内写入回滚、存储过程体内的 `INSERT` / `UPDATE` / `DELETE` 经视图落基表（含过程内写不可更新视图的口径）、`WHERE` 右侧列引用重写与未暴露列两侧同口径、重复执行与视图重建后的幂等无二次映射。
- **文档口径同步**：`KNOWN_LIMITATIONS` §1.8 可更新视图边界（判定条款、列映射随 `ALTER TABLE` 陈旧的后果、无 `CHECK OPTION` 时视图不可见行可被改写的影响与建议、每语句一次视图目录读取的开销），`README` 能力表 SQL 行补充可更新视图能力。
- **WITH CHECK OPTION（A2）**：`CREATE VIEW ... WITH [CASCADED|LOCAL] CHECK OPTION` 语法落地（`WITH` 后可省略写法，省略时按 `CASCADED` 记录；单独出现 `CHECK OPTION` 缺 `WITH` 仍按语法错误拒绝）。建视图时把定义 `WHERE` 规范化为「基表裸列名」条件副本并随视图目录持久化，`INSERT` / `UPDATE` 经视图写入时对新行求值，不满足报 `CHECK OPTION failed '<view>'` 并整条语句回滚；`DELETE` 不受限、不校验。求值对象为写入后最终行值——`INSERT` 含视图未暴露基表列的类型默认取值，`UPDATE` 为 `SET` 生效后的整行，`WHERE` 中 `t.col` 限定引用与 `AS` 别名引用在规范化阶段统一剥离为基表裸列名。
- **视图元数据扩展（A2）**：`ViewMeta` 新增 `CheckOption` / `CheckCond`（均 `omitempty`）——旧视图目录（无新字段）反序列化后按无 `CHECK OPTION` 处理，不改写既有字段与 JSON 结构。不可更新视图带 `CHECK OPTION` 在建表期即报 `view <name> is not updatable: <reason>`（不落库半成品视图）。**`LOCAL` 与 `CASCADED` 本版本语义等价**：可更新性判定要求基表为真实表（不支持视图套视图），不存在级联检查的下层视图，两者仅按写法原样记录。`ON DUPLICATE KEY UPDATE` 命中冲突后的更新分支与 `REPLACE` 的冲突替换分支不施加校验（仅普通插入与 `UPDATE` 产生的新行求解条件）。
- **校验挂载点**：`viewCheckPlan` 由 DML 重写阶段（`rewriteUpdatableViewDML`，含顶层与 `execStmt` 下沉层）挂到 `InsertStmt` / `UpdateStmt` 上，`execInsert` 在冲突判定后、写集收集处对普通插入行校验（`insertRowUpsertOpsHook` 的 `buildRow` 与 BEFORE 触发器回写之后，保证校验的是最终落盘值），`execUpdate` 在 `SET` 表达式应用后、外键校验前校验；两处均只产出待应用写集、语句末尾统一提交，故校验失败天然整条回滚。存储过程体、动态 SQL 与触发器体内的视图写经同一下沉层，约束与顶层一致。
- **测试**：`pkg/sql/check_option_test.go`（13 例）——`INSERT` 越界拒绝与拒绝后基表零残留、多行 `INSERT` 任一行越界整条回滚、未暴露列按默认值参与求值、`UPDATE` 改出边界拒绝与改回边界内放行、多行 `UPDATE` 整条回滚、`DELETE` 不受限、无 `CHECK OPTION` 视图不校验、`LOCAL` / `CASCADED` / 裸写法等价、限定列名与 `AS` 别名列引用、复合条件（`AND` / 比较组合）、无 `WHERE` 定义恒通过、不可更新视图带 `CHECK OPTION` 建表期拒绝、存储过程体内的写入约束。
- **文档口径同步（A2）**：`KNOWN_LIMITATIONS` §1.8 改写为 A2 语义（`CHECK OPTION` 支持范围、`LOCAL` / `CASCADED` 等价理由、整语句回滚粒度、`ON DUPLICATE KEY UPDATE` 更新分支不校验的差异、校验条件随 `ALTER TABLE` 陈旧的口径与建议），`README` 能力表 SQL 行同步。

**D7 发版收尾（2026-11-20 完成本地准备）**

- **版本常量单点化**：新增零依赖包 `pkg/version`（`Version` / `MySQLServerPrefix` / `ServerVersion`），`cmd/openxdb/main.go` 的版本常量、`pkg/mysqlproto` 的握手版本串与 `pkg/sql` 的 `select version()` 全部取自同一常量，消除 `main.go` 与 `handshake.go` 两处独立版本常量，发版只需改 `pkg/version.Version` 一处。
- **版本串漂移修正**：握手版本串与 `select version()` 此前各自硬编码且停留在 `v1.17.0`（落后版本线两轮），本次随单点化一并修正为 `8.0.36-OpenXDB v1.19.0`；相关测试改为对 `pkg/version` 常量的同源断言，避免下次发版再次漂移。
- **文档同步**：`RELEASE_NOTES.md` 整体改写为 v1.19.0 口径；`README.md` 版本口径升级 v1.19.0 并补版本状态条目；`KNOWN_LIMITATIONS.md` 版本口径升级 v1.19.0（§1.3 / §1.4 / §1.5 / §1.7 / §1.8 既有的 v1.19.0 能力条目保留）；`docs/index.md` 头部版本口径同步。
- **回归验证**：`go build ./...`、`go vet ./...`、`go test ./...` 全通过（33 个包：22 个 ok、11 个无测试文件，无 FAIL）。`gofmt` 仅在仓库工作区 CRLF 换行约定下会把全部 CRLF 文件列出，按 LF 归一化后本次改动文件无格式差异；`pkg/server/status.go` 存在一处历史遗留对齐差异，非本次引入，未纳入本轮改动。
- **tag 与远端核验**：annotated tag `v1.19.0` 与 gitee / origin 双远端推送及三方 SHA 比对由主链在本地改动落库后执行。

## v1.18.0 (2026-11-17)

v1.18.0（分布式纵深：跨节点数据分布 + HA quorum 灰度）按 DEV_PLAN_v1.18.0 推进并完成 D2–D7：D2/D3/D4/D5/D6 已收口，D7 发版收尾于 2026-11-17 完成本地准备（版本常量、文档同步、回归验证），2026-11-18 完成 annotated tag 创建与双远端核验。

**Added**

- **D2 会话锁重试收口**：v1.17.0 回退后在干净库重建复测，16 连接 read 17.12 TPS（≥ 14.22，+44.6%）、read_write 8 连接 13.58 TPS 无回归，errs=0。
- **D3 跨节点数据分布策略**：显式 REGION 指派（隐式 region 显式化 + ASSIGN REGION）三节点分布落地；`SHOW REGION ROUTES` 可见指派结果，跨节点点查可见性、COUNT/SUM 跨节点聚合不丢不重，非并发全链路验证通过；数据分布操作指南成文。
- **D4 HA quorum 灰度全链路演练**（D4.1–D4.5）：`ha.quorumEnabled=true` 三节点多数派评估、宕机 failover（读 failover 自动重指派 + 数据可读）、脑裂与 epoch fencing 拒绝旧主写、节点恢复回迁与路由收敛四项演练完成；灰度报告与 `HA_BRAIN_SPLIT_DESIGN` §5.5 结论更新（quorum 仍默认关闭，结论见报告）。
- **D6.1 块缓存调优（负收益，不采纳）**：块缓存调至 256MB 实测 -1.6%，已回退；确认 SQL 路径瓶颈为 cgo 往返（`runtime.cgocall` flat 63.75%）而非引擎缓存容量。
- **D6.2 批量点查合并**：`routedJoin`（routed JOIN 回表）与 `evalInSubqueryRouted`（IN 子查询）由逐行/逐值点查改为一次 `mgetKVCluster` 批量读，保持左行原序、LEFT JOIN 补空、未命中跳过与路由错误前置返回语义；N=64 基准 33.3ms → 0.52ms（点查往返 64 次 → 1 次），验证用例断言 `Get=0` / `MGet=1`。
- **D6.3 Snapshot 批量 Scan 评估**：核对确认快照号语句级/事务级复用、多区间单次合并扫描、版本可见性批量过滤均已具备，无新增代码；跨 region 远端区间聚合（多 `QUERY_REQ` 合并）转 v1.19.0 与写路径 2PC 一并处理。
- **D5 Linux E5 受控复测**：D5.1 在 RHEL 9.7 目标机（2 vCPU / Go 1.22.12 / RocksDB 11.8.1 CGO，源码 HEAD `dac6843`）以 `scripts/build.sh --rocks-src/--rocks-build` 构建并安装为 `/usr/local/bin/openxdb`，bench 依赖（仓库内 `drivers/python`）对齐，Linux 从零部署链路打通；D5.2 与 Windows 同口径采集（同脚本、8 连接、每轮 prepare 重置、3 轮取中位数）——OLTP read / write / read-write **8.17 / 8.13 / 8.10 TPS**（QPS 114.33 / 32.53 / 145.80），TPC-C 5 仓 tpmC **749.50** / tpm_total 1684.50，14 组采集全部 `errs=0` / `reconnects=0`。对比 Windows v1.17.0 基线（14.15 / 13.40 / 12.60 TPS，tpmC 774.50）：OLTP 达 57.7%–64.3%，TPC-C 达 96.8%；差异主因为 CPU 配额（2 vCPU vs 16 逻辑核），非代码路径——同机 threads=2 与 threads=8 的 read TPS 同为约 8.2 而 p50 延迟差约 4 倍（0.24 s → 0.95 s），表明 2 vCPU 下吞吐已饱和、8 连接属超配口径。同步确认"每轮 prepare 重置"口径的必要性（不重置连跑 TPC-C tpmC 衰减 565.00 → 230.50 → 220.00）及 `bench_tpcc.py` 主键起点限制（库内已有历史订单时重跑触发 duplicate primary key: history / order_line）。详见 `docs/experiments/D5_linux_e5_controlled_retest.md`。

**D7 发版收尾（2026-11-17 完成本地准备；2026-11-18 完成 tag 与双远端核验）**

- **版本口径统一**：`cmd/openxdb/main.go` 版本常量升级 `v1.18.0`（握手版本串 `8.0.36-OpenXDB v1.18.0` 与 `select version()` 由该常量同源注入，自动联动）；`cmd/oxsql` 交互提示符由 `oxsql>` 改为 `openxdb>`（头部注释与 REPL 注释同步，命令名仍为 `oxsql`）。
- **文档同步**：`RELEASE_NOTES.md` 整体改写为 v1.18.0 口径（覆盖 D2/D3/D4/D5/D6 + D7 收尾）；`README.md` 版本口径升级 v1.18.0 并补 v1.18.0 特性亮点行与版本状态条目；`KNOWN_LIMITATIONS.md` 版本口径升级 v1.18.0（§2.1 / §3.4 既有的 v1.18.0 结论保留）。
- **回归验证**：`go build ./...` 与 `go vet ./...` 全通过，无回归。
- **tag 与远端核验（2026-11-18 完成）**：annotated tag `v1.18.0` 打在 `302b8a2`（v1.18.0 收尾提交），gitee 与 origin（GitHub443）双远端推送成功；`git rev-parse refs/tags/v1.18.0^{}` 本地与 `git ls-remote` 双端 deref 结果均为 `302b8a2f013be4f61edfa75cca0221d76d4d72c4`，tag 对象 SHA 双端一致。tag 注释内已留痕 D4/D5/D6 变更摘要与三项真机验证欠账说明。
- **工作区清理（2026-11-18 完成）**：删除 `tests/bench/c5_sql_bench/result_*.md` 12 份基准散落结果、`tests/bench/tmp_c6_smoke_out.md`、两个空中间目录（`bench_data/d45`、`tmp_mini/c6_slowcheck`）与三个 bench 数据目录（`e2_data_1m`、`rocksdb/e2_fsync_run1m`、`rocksdb/e2_fsync_run2m_b1000`，各 68.2MB，共约 204.6MB，均由脚本可重建）。`DEV_PLAN_v1.17.0.md`、`DEV_PLAN_v1.18.0.md`、`docs/DEV_PLAN_2026Q6/Q7/Q8.md` 按项目约定保留为 untracked 排期文档。
- **口径裁定（A6）**：T3 / NEW-1 / NEW-2 真机复验按 `docs/D4_5_ha_quorum_gray_report.md` §8.2 执行——**v1.18.0 发版前不阻塞，v1.19.0 前必须完成**。打 `v1.18.0` tag 仅表示版本节点落定，**不改变**该三项欠账状态，也不构成 `ha_quorum` 可开启的依据；`ha_quorum` 维持默认关闭，三项真机验证完成前不得在文档中改写为 PASS。

## v1.17.0 (2026-10-30)

v1.17.0（显式事务写路径优化 + 可观测性/稳定性补强）正式发布。按 DEV_PLAN_v1.17.0 完成 D1 三项写路径改造（D2 会话锁调度精细化因并发伸缩验收未达标整体回退）、D3 可观测性与诊断闭环、D4 并发规模与稳定性验证，并经 D5 发版前 E5 受控复测，将 write 吞吐从"贴近目标线"拉到"稳定余量"（QPS +50%）；全仓回归全绿。

**Added**

- **D1.1 UPDATE 快照刷新锁外化**：显式事务 UPDATE 的锁内快照刷新移到锁外（对齐 C2 Begin 锁外化同型改造），降低写语句延迟；`snapshot_lock_external` 独立 flag，失败可回退锁内刷新。
- **D1.2 autocommit 写 pipeline 深化**：写语句接入连接内 pipeline（原 pipeline 仅覆盖读路径），减少端侧逐条往返；`write_pipeline` 独立 flag 默认 off，可热切换回退逐条执行。
- **D1.3 WAL 组提交主动定时窗口**：`group_commit_active_window`（默认 off 回退 v1.16.0 C1 单等待者免窗口）在写密集下主动定时刷新合并 fsync，降低 fsync 次数与写放大；不影响 WAL 重放 / 崩溃恢复 / 复制 2PC 顺序。
- **D3.1 EXPLAIN 节点级耗时/行数估算**：执行计划 planLines 追加 `rows=N est_ms=X.XX` 节点级耗时与行数估算，真实行数走存储层 CountRange 计数，输出向后兼容追加字段，旧解析器不受影响。
- **D3.2 slowlog 阈值区间 TOP N 汇总**：`SHOW SLOWQUERIES SUMMARY` 按阈值区间汇总 TOP N（降序稳定排序 + bucket 区间聚合），配合 `SET slow_query_threshold` 热配置形成诊断闭环。
- **D4.1 并发规模长稳验证**：8 连接写密集 30min 长稳——errs=0、goroutines 恒 2、heap 42MB、wal.log 受控（45.6MB）、崩溃恢复 check COUNT 严格等价（2355864）。
- **D4.2 bench 工具参数化**：`bench_oltp.py --rows` CLI 化、`run_e5.ps1 -OltpRows`、`load.go` 追加 goroutine/heap 观测，便于复测与 CI。
- **E5 受控复测（发版最终）**（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read / write / read-write **14.15 / 13.40 / 12.60 TPS**（QPS 198.10 / 53.60 / 226.80，errs=0 / reconnects=0），较 v1.16.0（10.37 / 8.33 / 8.15 TPS，QPS 145.13 / 33.33 / 146.70）**write QPS +61%**、read-write TPS +55%、read 无回归 +36%；TPC-C 5 仓 tpmC **774.50** / tpm_total 1746.50（较 v1.16.0 的 254.00 / 581.00 提升约 **3.0 倍**）。**达成 v1.17.0 验收目标：OLTP TPS read ≥11（14.15）/ write ≥9（13.40）/ rw ≥8.5（12.60），QPS read ≥145（198.10）/ write ≥40（53.60）/ rw ≥146（226.80），TPC-C tpmC ≥300（774.50），errs=0 / reconnects=0**。详见 [docs/experiments/E5_standard_bench_alignment.md](docs/experiments/E5_standard_bench_alignment.md)。

- **D6.1 replica SQL 常驻监听**：`openxdb replica --mysql-port <port>` 支持 MySQL wire 常驻读监听（复用主端装配路径，支持 `--auth` / `--tls-cert` / `--tls-key`），mysql CLI / oxsql 可直连备库常驻查询。
- **D6.2 replica 只读强制**：备库写语句按 `isWriteStmt` 白名单统一拒绝（错误 `read-only replica: write statement rejected`），仅 replica 模式开放，主端读写零回归。
- **D6.3 复制应用与 SQL 读并发**：以 `AppliedLSN` 为界，读快照创建前经 `ReadBarrier` 短临界区对齐复制应用批次；存储原子批次 + 快照隔离保证无半批次可见，读不阻塞复制应用、无死锁；未采用「读/复制全互斥」回退方案（并发方案经 `-race` 与专项回归验证通过）。
- **D6.4 专项验证与文档**：6 项验收全通过——备库常驻查询、写语句拒绝且数据不受污染、滞后窗口读断言（30 轮 lagOk/worstGap=0）、崩溃恢复二次重启追平且顺序一致、`go build ./...` 与 `go test ./...` 全绿、主端读写无回归；验证脚本与说明见 [docs/experiments/D6_replica_resident_read.md](docs/experiments/D6_replica_resident_read.md) 与 [docs/experiments/run_d6_replica_validate.ps1](docs/experiments/run_d6_replica_validate.ps1)。
- **D7.1 MySQL 握手版本串**：`serverVersion` 由硬编码 `8.0.36-OpenXDB` 改为与 v1.17.0 版本常量同源注入，mysql CLI 登录握手显示 `8.0.36-OpenXDB v1.17.0`（前缀保持 mysql CLI 版本格式识别兼容）。
- **D7.2 version() 函数**：SQL 函数注册表登记 `version`，`select version();` 返回 `8.0.36-OpenXDB v1.17.0`（与握手版本同源）。
- **D7.3 SHOW INDEXES 复数兼容**：`parseShow` 同时接受 `INDEX` / `INDEXES`，复用单数实现，输出等价；验收修复大小写敏感（`show indexes` 小写未识别），`parseShow` switch 归一化为 `strings.ToUpper` 并新增大小写等价单测。
- **D7.4 SHOW CREATE TABLE**：`parseShow` 新增 `CREATE` 分支 + `ShowCreateStmt`，executor 基于表存储元数据重建 CREATE TABLE（列定义/类型/主键/二级索引/约束），供 mysqldump 与第三方工具使用。
- **D7.5 oxsql> 客户端提示符**：自研交互 CLI `cmd/oxsql` 提示符落地为 `oxsql>`（仓库无 `mysql>` 实现，`mysql>` 为第三方 mysql CLI 客户端侧固定）。
- **D7.6 专项验证与文档**：5 项验收全通过（G1 握手版本串、G3 `version()`、G4 `SHOW CREATE TABLE` 可重建 schema、G5 `SHOW INDEXES` 与 `SHOW INDEX` 四种大小写组合等价、G2 `oxsql>` 提示符生效），全仓 `go test ./...` 全绿；验证脚本与说明见 [docs/experiments/D7_mysql_compat_validate.md](docs/experiments/D7_mysql_compat_validate.md) 与 [docs/experiments/run_d7_mysql_compat_validate.ps1](docs/experiments/run_d7_mysql_compat_validate.ps1)。

**回退记录（D2）**

- **D2 会话锁与调度精细化已回退**：D2.1 session lock granularity split（d7660f5）与 D2.2 read-parallel in write txn（442c4cb）因并发伸缩验收未达标（D2.3 复测 16 连接 read TPS 10.80 较 8 连接 11.85 为 -8.9%、read-write 10.28 较基线 12.40 为 -17.1%，未达"16 连接较 8 连接提升 ≥20%"验收目标）而整体回退，恢复 D1 基线行为（等价 cdd62e7）；D2.3 并发伸缩 bench 数据与实验文档（e1ba367）保留作为记录。回退后全仓回归全绿（`go test ./... -count=1 -p 1`），E5 受控复测（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read / write / read-write **12.75 / 12.63 / 10.97 TPS**（QPS 178.50 / 50.53 / 197.40，errs=0 / reconnects=0），TPC-C 5 仓 tpmC **709.00** / tpm_total 1568.00。**D1 指标复测仍达标：write QPS 中位 ≥40（50.53）、TPS write ≥9（12.63）、tpmC ≥300（709.00），read / read-write 无回归，errs=0 / reconnects=0**。

**边界声明**

- TPS/QPS 受全局会话锁与单机端侧往返制约，数值为**单机端侧功能基准**，非生产级吞吐承诺；write 模式已脱离吞吐下限（QPS 中位 53.60，三轮最低 52.87 仍高于 v1.16.0 中位 33.33）。
- 所有优化均有独立 feature flag 可灰度回退；与 v1.16.0 兼容、可回退。

## v1.16.0 (2026-10-28)

v1.16.0（SQL 执行内核并发模型优化 + WAL 持久化增强）正式发布。按 DEV_PLAN_2026Q8 完成 C1-C7 六项内核并发优化与 E5 受控复测，并落地 WAL 自动 checkpoint / truncate 持久化收敛；全仓回归全绿。

**Added**

- **C1 WAL 组提交增强**：单等待者免 0.5ms 窗口 + 批量刷盘，写事务 COMMIT 延迟显著下降；`group_commit_window_ms` 可回退。
- **C2 Begin 快照创建锁外化**：快照创建移至锁外，ID / 序号仍单调；点查 / autocommit 密集场景 Begin 锁竞争消除。
- **C3 ro_parallel 下沉 executor + 显式事务只读并行**：只读并行覆盖 REPL 批与 autocommit 直调场景，显式事务内纯只读语句并行执行（MVCC 快照语义）；`ro_parallel` 默认 on 可回退。
- **C4 提交应用流水线化 / 组提交**：阶段 3 按 seq 排队改写为注册聚合，WAL 重放结果严格等价、复制 / 2PC 顺序不变。
- **C5 cgo 扫描拷贝优化**：arena 单块 xscan + 两趟 do_scan + 零拷贝 xscan_item（unsafe 边界专项测试）；全表 / 范围读加速。
- **C6 连接内语句 pipeline / 快照复用**：autocommit 顶层纯只读 SELECT 共享快照 + 连接内 pipeline flush；`snapshot_share` / `pipeline_flush` 独立 flag 默认开。
- **WAL 自动 checkpoint / truncate**：新增安全位点模型（safe = min(LastSyncedLSN, AppliedLSN)，截断前 RocksDB Flush 落 SST），后台周期检查自动截断，长期运行 wal.log 大小受控；配置 `wal_auto_checkpoint`（默认 on）/ `wal_checkpoint_interval_ms`（60000）/ `wal_checkpoint_max_mb`（64）；新增 LastSyncedLSN / AppliedLSN 位点基础设施与 storage.Flusher 接口。
- **C7 E5 受控复测**（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read / write / read-write **10.37 / 8.33 / 8.15 TPS**（QPS 145.13 / 33.33 / 146.70，errs=0 / reconnects=0），较 v1.15.0（0.38 / 0.40 / 0.40 TPS）TPS 提升约 **20-27 倍**、QPS 提升约 **22-27 倍**，达成验收目标（TPS≥1.5、QPS≥30）；TPC-C 5 仓 tpmC **254.00** / tpm_total 581.00（较 v1.15.0 81.50 / 170.50 提升约 3.1-3.4 倍）。详见 [docs/experiments/C7_e5_controlled_retest.md](docs/experiments/C7_e5_controlled_retest.md)。

**边界声明**

- TPS/QPS 受全局会话锁与单机端侧往返制约，数值为**单机端侧功能基准**，非生产级吞吐承诺；write 模式为吞吐下限（QPS 中位 33.33）。
- 所有优化均有独立 feature flag 可灰度回退；与 C1-C6 兼容、可回退。

## v1.15.0 (2026-10-27)

v1.15.0（SQL 执行层单语句路径优化）落地四项优化：W1 Scan 快路径、W2 COUNT 快速路径、W3 列投影下推、W4 ORDER BY 索引顺序扫描免排序 + DISTINCT 相邻去重免排序。

**Added**

- **W1 Scan 快路径**：txn 无未提交写时快照直透，跳过全量物化 + 重建排序。
- **W2 COUNT(*)/COUNT(1) 快速路径**：无 WHERE/GROUP 等时走存储层 RangeCounter 逐 region 计数求和。
- **W3 SELECT 列投影下推**：按需解码列，JOIN / 子查询 / 星号保守全列回退。
- **W4 ORDER BY 索引顺序扫描免排序 + DISTINCT 相邻去重免排序**：单列二级索引 / 主键 + 运行时 O(n) 已序验证。
- **E5 受控复测**（3 轮取中位数，8 连接）：OLTP read 0.38 / write 0.40 / read-write 0.40 TPS（与 v1.14.0 持平、无回归）；TPC-C tpmC 81.50。单语句专项：COUNT(*) 全表 580ms → **5.18ms**（约 103-112 倍）、全表扫描多列 613.51ms（约 1.27-1.47 倍）、全表扫描单列 532.33ms（约 1.47-1.69 倍）、ORDER BY 主键 / DISTINCT 免排序生效（详见 [docs/experiments/E5_standard_bench_alignment.md](docs/experiments/E5_standard_bench_alignment.md)）。

## v1.6.0 ~ v1.14.0（里程碑区间摘要）

介于 v1.5.0 与 v1.15.0 之间的正式版本按里程碑区间归纳（细节见 README 版本状态节）：

- **v1.6.0 阶段一/二（2026-10-24）**：ALTER TABLE 列级操作补全（MODIFY COLUMN）、CREATE DATABASE / 库级管理（`db.tbl` 前缀）、多列窗口扩展、binlog / mysqldump 全选项、存储过程受限子集补齐（DECLARE/游标/OUT 参数）、HA 回迁自动化。
- **v1.7.0（2026-10-24）**：HA 全量对齐兜底联动；空表 AVG 语义转正。
- **v1.8.0（2026-10-24）**：触发器行级语义（FOR EACH ROW、NEW/OLD、体回滚与递归策略）。
- **v1.9.0（2026-10-24）**：物化视图增量刷新（CONCURRENTLY 快照交换、依赖链管理）。
- **v1.10.0（2026-10-25）**：HA 脑裂防护生产化（ha.epochEnabled 默认开启）。
- **v1.11.0（2026-10-25）**：商业生态增强与文档对齐（Parquet 多 RowGroup、告警 webhook、TLS 证书热轮换）。
- **v1.12.0（2026-10-25）**：性能与精度优化（bufio 读覆层 + COM_QUERY 多语句、DECIMAL 按列 scale、IMPORT BATCH 强化、WAL 组提交默认开启，E5 tpmC 13.5→41.0）。
- **v1.13.0（2026-10-25）**：服务端多连接并发处理 + E5 pipeline 化，TPC-C tpmC 41.00→78.00。
- **v1.14.0（2026-10-25）**：只读 SELECT 并行（ro_parallel）+ WAL 组提交定时窗口，E5 tpmC 78.00→85.50。

## v1.5.0-dev (2026-10-23)

v1.5.0（协议与吞吐）第 1 项「客户端 pipeline 协议」先行启动落地。服务端 `REPLSession` 本就逐行按序处理，改造集中在驱动层。

**Added**

- **Python 驱动流水线批量执行**：`OpenXDBProtocol.pipeline()` 一次性连续发送多条命令并按序批量读取响应；`Cursor.pipeline()` / `Connection.pipeline()` 暴露 `PipelineResult`（`ok` / `affected` / `table` / `error` 四类结果）；复用既有单条响应边界解析，与 `command()` 行为完全一致。
- **JDBC 驱动批量执行**：`OpenXDBStatement.addBatch()` / `executeBatch()` / `executeLargeBatch()` 由 `SQLFeatureNotSupportedException` 升级为真实流水线实现（底层 `OpenXDBProtocol.pipeline` 一次写出多行并按序读回），失败语句抛 `BatchUpdateException` 且保留已成功语句更新计数。
- **服务端回归测试**：`pkg/server/server_pipeline_test.go` 新增 `TestREPLSessionConsecutiveLinesInOrder`，覆盖连续多行混合语句（DDL/DML/查询/非法语句交错）按序执行、错误不中断、表格回复边界。
- **吞吐基准**：Python 侧 `tests/test_pipeline.py` 与 JDBC 侧 `OpenXDBPipelineTest.java` 内置批量 vs 逐条对比基准（本地实测约 1.2–1.3 倍提升）。

## v1.0.0 (2026-10-16)

正式发布版，自研单机/分布式关系型数据库内核（Go + RocksDB）功能闭环收尾。

**Added**

- **中英文产品手册**：新增 [docs/product_manual_zh.md](docs/product_manual_zh.md)（中文版）与 [docs/product_manual_en.md](docs/product_manual_en.md)（英文版），11 章节对应结构，覆盖架构、SQL、复制/分片/集群、运维、性能基准、已知限制与 FAQ。
- **发布收尾文档**：新增 CHANGELOG.md、[RELEASE_NOTES.md](RELEASE_NOTES.md)、[KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md)，README 版本号定稿 v1.0.0 并补充文档导航。
- **docs 站点骨架**：新增 [mkdocs.yml](mkdocs.yml) 与 [docs/index.md](docs/index.md)，提供 MkDocs 文档站点入口。
- **版本定稿**：`cmd/openxdb` 发行版本常量更新为 v1.0.0，与 README Status 行保持一致。

**Milestones covered（随历史版本交付，本版本汇总确认）**

- M1–M21、T1–T42、E1–E5 全部里程碑：存储/WAL/事务/SQL 子集/二级索引、复制、分片、多节点集群、2PC 分布式写、HA、自动分裂与负载均衡、分布式事务（TSO + 快照隔离）、备份恢复与 PITR、客户端驱动（JDBC/Python）、运维工具链、SQL 解析修复、M9–M16 功能/兼容/可观测/生态/运维簇、M17 审计与 RBAC、M18 MySQL 兼容（prepared statement + information_schema）、M19 生态导出（JSON/Parquet）、M20 分布式纵深（同步/半同步复制、跨节点 DDL、分布式备份一致性）、M21 商业加固（TLS、监控告警、真实用户验证）、E1–E5 基准与稳定性实验。

## v0.30.0-alpha

- **T42 INSERT INTO SELECT**：`INSERT [INTO] table [(cols)] SELECT` / `REPLACE INTO ... SELECT`，列清单可选、全 SELECT 源兼容（表达式/别名/聚合/DISTINCT/WHERE/GROUP BY/ORDER BY/LIMIT/OFFSET）、原子事务与回滚、自插入快照语义。见 [docs/T42_insert_select.md](docs/T42_insert_select.md)。
- **中英文产品手册**：docs/product_manual_zh.md 与 docs/product_manual_en.md（本版本内新增）。

## v0.29.0-alpha

- **T41 DDL 兼容簇**：CREATE 系列 IF NOT EXISTS（TABLE/VIEW/MATERIALIZED VIEW/INDEX/USER/ROLE/TRIGGER/PROCEDURE 幂等跳过）+ CREATE TABLE AS SELECT（表达式/聚合/DISTINCT/别名、结果驱动列类型推断、原子创建+插入+回滚）。见 [docs/T41_ddl_compat_cluster.md](docs/T41_ddl_compat_cluster.md)。

## v0.28.0-alpha

- **T40 SQL 能力簇**：MAX/MIN 聚合（全局/GROUP BY/window、空表返回 0）、算术表达式（+ - * / %、优先级、一元负号、除零报错）、SELECT DISTINCT（单/多列、与 WHERE/ORDER BY/LIMIT/聚合组合）。见 [docs/T40_sql_capability_cluster.md](docs/T40_sql_capability_cluster.md)。

## v0.27.0-alpha

- **T38 真实用户验证**：端到端商业场景验证（订单/库存/用户中心业务 schema、事务 ACID、查询分析、运维生态脚本、Python 驱动 30+ 场景全绿）。见 [docs/T38_commercial_real_user_validation.md](docs/T38_commercial_real_user_validation.md)。
- **T39 SQL 能力差距评估**：SQL 能力差距盘点与排期。见 [docs/T39_sql_capability_gap_assessment.md](docs/T39_sql_capability_gap_assessment.md)。
- **E5 标准基准对齐**：标准 sysbench/TPC-C 因非 wire 协议不可直接运行，改用 Python PEP 249 驱动等价实测：OLTP read 1.73 TPS / write 0.93 / read-write 1.32（8 线程 × 60s），TPC-C 5 仓 tpmC 13.50 / TPM 32.50（8 线程 × 120s），0 错误。见 [docs/experiments/E5_standard_bench_alignment.md](docs/experiments/E5_standard_bench_alignment.md)。

## v0.26.0-alpha

- **T37 监控与告警**：告警规则模型（metric/op/threshold/duration_sec/severity，JSON 持久化）+ 评估引擎（NORMAL/ALERT/RESOLVED 状态机 + 持续时长去抖）+ logx 告警通道（环缓冲/文件/webhook）+ SHOW ALERT RULES / STATUS / ALERTS。见 [docs/T37_commercial_alerting.md](docs/T37_commercial_alerting.md)。

## v0.25.0-alpha

- **T36 TLS 合规**：连接层 TLS 加密与证书管理（默认仅 TLS 监听、`--tls-allow-legacy` 明文/TLS 共存、会话级 secure 标记、verify-full/verify-ca 客户端配置、`openxdb gen-cert` 自签名证书生成器、JDBC/Python 驱动 TLS 参数）。见 [docs/T36_commercial_tls.md](docs/T36_commercial_tls.md)。

## v0.24.0-alpha

- **T35 分布式备份一致性**：协调者四阶段多节点全局一致备份（PREPARE 收集 LastLSN/TSO → GlobalLSN=max(all LSN) → DO 以 global_lsn 对齐快照 → manifest 一致性标记）+ 分布式 RESTORE 恢复到全局时间点，产物格式向后兼容。见 [docs/T35_m20_dist_backup_consistency.md](docs/T35_m20_dist_backup_consistency.md)。

## v0.23.0-alpha

- **T34 跨节点 DDL**：DDL 元数据经 DDL_PUSH 帧广播到全部在线节点、按 TableID 幂等收敛、离线/失败记 pending 并在下次广播前或 ReplayPendingDDL 重放，单机零触发兼容。见 [docs/T34_m20_cross_node_ddl.md](docs/T34_m20_cross_node_ddl.md)。

## v0.22.0-alpha

- **T33 同步/半同步复制**：异步（M2）默认兼容 + sync/semi-sync 两种增强模式（WaitAck 在事务锁外确认、ACK 超时/无从降级异步、SET replication_mode/ack/timeout 热切换）。见 [docs/T33_m20_sync_semi_sync_replication.md](docs/T33_m20_sync_semi_sync_replication.md)。

## v0.21.0-alpha

- **M18 MySQL 兼容簇**：prepared statement（PREPARE/EXECUTE/DEALLOCATE + `?` 占位符 + `@var` 用户变量、会话级缓存）+ information_schema 只读虚拟视图（schemata/tables/columns/statistics）。见 [docs/T31_m18_mysql_compat.md](docs/T31_m18_mysql_compat.md)。
- **M19 生态导出**：EXPORT TABLE FORMAT JSON（JSON Lines）+ FORMAT PARQUET（自包含极简 Parquet v1 writer，Thrift Compact 编码、单 row group、PLAIN/UNCOMPRESSED）。见 [docs/T32_m19_ecosystem_export.md](docs/T32_m19_ecosystem_export.md)。

## v0.20.0-alpha

- **T29 M16 运维簇**：热配置重载（SET PERSIST/SHOW CONFIG、persisted.json 原子写、重启生效）+ 优雅关闭（SHUTDOWN [GRACEFUL]、drain 活跃事务）+ 升级辅助（openxdb preflight 检查、rolling_upgrade.ps1）。见 [docs/T29_m16_hot_config.md](docs/T29_m16_hot_config.md)、[docs/T29_m16_graceful_shutdown.md](docs/T29_m16_graceful_shutdown.md)、[docs/T29_m16_upgrade.md](docs/T29_m16_upgrade.md)。
- **T30 配置与告警日志链路**：统一配置文件与结构化日志告警。见 [docs/T30_config_log_alert.md](docs/T30_config_log_alert.md)。

## v0.19.0-alpha

- **T28 M15 SQL 功能簇（完成）**：物化视图（shadow-table 物化 + REFRESH [CONCURRENTLY] + DROP ... RESTRICT）+ 触发器 + 存储过程。见 [docs/T28_m15_matview.md](docs/T28_m15_matview.md)、[docs/T28_m15_trigger.md](docs/T28_m15_trigger.md)、[docs/T28_m15_procedure.md](docs/T28_m15_procedure.md)。

## v0.18.0-alpha

- **T27 M14 生态接入簇（推进）**：mysqldump 兼容导入（IMPORT MYSQLDUMP）+ binlog 订阅 CDC（pkg/cdc Subscriber pull-based）+ 工具链闭环（openxdb import CLI、examples/binlog_subscriber）。见 [docs/T27_m14_mysqldump_import.md](docs/T27_m14_mysqldump_import.md)、[docs/T27_m14_binlog_sub.md](docs/T27_m14_binlog_sub.md)、[docs/T27_m14_toolchain.md](docs/T27_m14_toolchain.md)。
- **T28 M15 SQL 功能簇（推进）**：物化视图/触发器/存储过程开始落地。

## v0.16.0-alpha

- **T26 M13 可观测簇（推进）**：慢查询日志（SHOW SLOWQUERIES / SET slow_query_threshold，环缓冲 + 持久化）。见 [docs/T26_m13_slowlog.md](docs/T26_m13_slowlog.md)。

## v0.14.0-alpha

- **T23 M10 SQL 兼容簇（推进）**：CTE（WITH 链/环保护）+ upsert（ON DUPLICATE KEY UPDATE + REPLACE INTO）。见 [docs/T23_m10_cte.md](docs/T23_m10_cte.md)、[docs/T23_m10_upsert.md](docs/T23_m10_upsert.md)。
- **T24 M11 认证与权限簇**：用户管理（SHA-256+salt）+ GRANT/REVOKE 权限模型 + 连接认证与权限校验。见 [docs/T24_m11_user.md](docs/T24_m11_user.md)、[docs/T24_m11_grant.md](docs/T24_m11_grant.md)、[docs/T24_m11_auth.md](docs/T24_m11_auth.md)。
- **T25 M12 分布式 SQL 簇**：分布式 join + 跨节点 ORDER BY/LIMIT + 分布式子查询。见 [docs/T25_m12_join.md](docs/T25_m12_join.md)、[docs/T25_m12_order_limit.md](docs/T25_m12_order_limit.md)、[docs/T25_m12_subquery.md](docs/T25_m12_subquery.md)。
- **T26 M13 可观测簇（推进）**：Prometheus 指标导出 + 状态视图。见 [docs/T26_m13_metrics.md](docs/T26_m13_metrics.md)、[docs/T26_m13_status.md](docs/T26_m13_status.md)。
- **T27 M14 生态接入簇（推进）**：binlog 订阅 CDC 方向。见 [docs/T27_m14_binlog_sub.md](docs/T27_m14_binlog_sub.md)。

## v0.13.0-alpha

- **T22 M9 SQL 功能簇**：在线 DDL（ALTER TABLE）+ 查询缓存 + 批量导入 + 外键（ON DELETE CASCADE|RESTRICT）+ 视图（CREATE/DROP VIEW、定义展开、环保护）。见 [docs/T22_m9_online_ddl.md](docs/T22_m9_online_ddl.md)、[docs/T22_m9_query_cache.md](docs/T22_m9_query_cache.md)、[docs/T22_m9_bulk_import.md](docs/T22_m9_bulk_import.md)、[docs/T22_m9_foreign_key.md](docs/T22_m9_foreign_key.md)、[docs/T22_m9_view.md](docs/T22_m9_view.md)。
- **T23 M10 SQL 兼容簇（推进）**：窗口函数（ROW_NUMBER/RANK/DENSE_RANK + SUM/AVG/COUNT，PARTITION BY/ORDER BY）。见 [docs/T23_m10_window.md](docs/T23_m10_window.md)。

## v0.12.0-alpha

- **T21 SQL 解析修复**：DROP TABLE IF EXISTS（幂等删除）+ 内联列级 PRIMARY KEY（`id INT PRIMARY KEY`）。见 [docs/T21_sql_parser_fixes.md](docs/T21_sql_parser_fixes.md)。

## v0.11.0-alpha

- **T20 运维工具链**：`openxdb doctor` 健康巡检（数据目录/WAL/RocksDB/元数据/日志 LSN/端口/慢查询，退出码 0/1/2）+ `openxdb stats` 实时指标（连接/表/region/慢查询/日志 LSN）+ 一键部署脚本（deploy.ps1 / deploy.sh）。见 [docs/T20_ops_toolchain.md](docs/T20_ops_toolchain.md)。

## v0.9.0-alpha ~ v0.10.0-alpha（里程碑区间，版本未逐版留档）

- **T18 备份与恢复**：一致性快照逻辑备份（单文件、version + CRC32）+ 幂等恢复（drop-then-recreate）+ LSN 基 PITR（RESTORE ... TO LSN）。见 [docs/T18_backup_restore.md](docs/T18_backup_restore.md)。
- **T19 客户端驱动**：JDBC 驱动（jdbc:openxdb://、META-INF/services 自动注册）+ Python 驱动（PEP 249 connection/cursor/protocol、qmark paramstyle），包装 pkg/server TCP 协议。见 [docs/T19_client_drivers.md](docs/T19_client_drivers.md)。

## v0.8.0-alpha

- **T17 M8 分布式事务增强**：全局 TSO（64 位 ms+logical 布局、批量发放、事务边界 Reset）+ 分布式快照隔离（版本记录 m:ver + begin_ts/commit_ts 全局过滤）+ 2PC 恢复加固（CoordRecord 持久化、重启后 commit/abort 决策）。见 [docs/T17_m8_dist_txn.md](docs/T17_m8_dist_txn.md)。

## v0.7.0-alpha

- **T16 M7 region 自动分裂与负载均衡**：写路径自动分裂（DML 计数水印 → 行数检查 → 数据中点分裂）+ BALANCE/周期触发负载均衡（最空闲节点、热 region 在线迁移）。见 [docs/T16_m7_split_balance.md](docs/T16_m7_split_balance.md)。

## v0.6.0-alpha

- **T15 M6 高可用与故障转移**：心跳超时节点下线检测 + OnDown 回调、region 自动重分配（副本扫描 + REGION_PUSH）、跨节点读故障转移、复制链路主从自动提升。见 [docs/T15_m6_ha.md](docs/T15_m6_ha.md)。

## v0.2.0-alpha ~ v0.5.0-alpha（里程碑区间，版本未逐版留档）

- **B2 写路径组提交**：批提交/批量 fsync（group commit / batch fsync）。见 [docs/B2_group_commit.md](docs/B2_group_commit.md)。
- **P0 SQL 增强**：JOIN / GROUP BY / FROM+IN 子查询 / BETWEEN / 会话事务（BEGIN/COMMIT/ROLLBACK）。见 [docs/T8_p0_sql_enhancements.md](docs/T8_p0_sql_enhancements.md)。
- **P1 CSV 类型**：CSV 导入导出 + DATE/DECIMAL/BLOB 类型。见 [docs/T9_p1_csv_types.md](docs/T9_p1_csv_types.md)。
- **P2 运维语句与表达式**：SHOW TABLES / SHOW INDEX / EXPLAIN / 慢查询 + LIKE / CASE WHEN。见 [docs/T10_p2_ops_expr.md](docs/T10_p2_ops_expr.md)。
- **M2 复制**：binlog + 复制器 + 从节点 + 心跳（异步主从）。见 [docs/T11_m2_replication.md](docs/T11_m2_replication.md)。
- **M3 分片**：RegionInfo 元数据 + Router + region 前缀物理键 + 跨 region 查询。见 [docs/T12_m3_sharding.md](docs/T12_m3_sharding.md)。
- **M4 多节点集群**：节点拓扑 + 握手/存活 + 集群路由表 + 跨节点 SELECT 转发/合并。见 [docs/T13_m4_multinode.md](docs/T13_m4_multinode.md)。
- **M5 分布式写路径 / 2PC**：跨节点事务两阶段提交（协调者/参与者、prepare 持久化、幂等 commit/abort、崩溃恢复、单机零触发）。见 [docs/T14_m5_2pc.md](docs/T14_m5_2pc.md)。
- **E1–E4 基准与稳定性**：RocksDB 写基准（E1a）/B+Tree 对比（E1b）、fsync 同步写基准（E2，batch=1000 时 sync 747k TPS seq / 198k rand）、SQL OLTP 端到端基准（E3，cgo MultiGet 修复后 256.3 TPS 8:2 / 605.4 TPS 5:5）、长时间稳定性与持久性（E4，6 分钟混合负载 307-385 TPS 无退化、重启 COUNT(*) 一致）。见 [docs/experiments/](docs/experiments/)。

## v0.1.0-alpha

- **M1 基础内核**：RocksDB cgo 桥存储层（+ 纯 Go 内存 B+Tree 参考实现）、追加式 WAL 与重放恢复、快照隔离本地事务、SQL 子集与二级索引、CLI/REPL 与 TCP 服务。见 [docs/T1_rocksdb_storage_impl.md](docs/T1_rocksdb_storage_impl.md)、[docs/T2_wal_impl.md](docs/T2_wal_impl.md)、[docs/T3_sql_layer.md](docs/T3_sql_layer.md)、[docs/T3_txn_impl.md](docs/T3_txn_impl.md)、[docs/T5_cli_impl.md](docs/T5_cli_impl.md)、[docs/T6_index_layer.md](docs/T6_index_layer.md)。
- **设计决策与早期文档**：ACID 笔记（[docs/T4_acid_notes.md](docs/T4_acid_notes.md)）、M2/M3 接口预留（[docs/T7_m2m3_reservations.md](docs/T7_m2m3_reservations.md)）、引擎选型 ADR（[docs/W4_adr_engine_selection.md](docs/W4_adr_engine_selection.md)）、博客 [docs/blog_why_openxdb_rocksdb.md](docs/blog_why_openxdb_rocksdb.md)。
*（内容由AI生成，仅供参考）*
*（内容由AI生成，仅供参考）*
*（内容由AI生成，仅供参考）*
*（内容由AI生成，仅供参考）*
