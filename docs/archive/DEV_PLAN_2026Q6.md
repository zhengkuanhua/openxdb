---
AIGC:
    Label: "1"
    ContentProducer: 001191440300708461136T1XGW3
    ProduceID: 60bbebc6db5a512fc5d10abafd5f3b57_60a4d6afcf8511f1a443525400393706
    ReservedCode1: IvIjZf/NCb+boK8+CJrHgSoYFT8WJz6SNexso9HLsuhQekaG7DfxonUsH3XFM3aKU+bJjwODVfA19TJ19og1zrvuYz09r85FbG44xhXSPXm8wrOHRHFViLyIzI2osRcwrdYqw0xqmrjr8+NfEH/i3Uql+BYkCYaeNJAtrnT0UA0R8uAJ05X9f2Cx9Js=
    ContentPropagator: 001191440300708461136T1XGW3
    PropagateID: 60bbebc6db5a512fc5d10abafd5f3b57_60a4d6afcf8511f1a443525400393706
    ReservedCode2: IvIjZf/NCb+boK8+CJrHgSoYFT8WJz6SNexso9HLsuhQekaG7DfxonUsH3XFM3aKU+bJjwODVfA19TJ19og1zrvuYz09r85FbG44xhXSPXm8wrOHRHFViLyIzI2osRcwrdYqw0xqmrjr8+NfEH/i3Uql+BYkCYaeNJAtrnT0UA0R8uAJ05X9f2Cx9Js=
---

# OpenXDB 阶段计划 v1.7.0 - v1.9.0
> 文档版本号：DEV_PLAN_2026Q6
> 计划周期：2027-01-01 ~ 2027-02-18（约 7 周）
> 适用版本：v1.7.0 / v1.8.0 / v1.9.0

## 1. 文档说明与版本更新概览
Q5（v1.4.0-v1.6.0）已完成：工程债清理、协议吞吐、SQL/兼容补齐（含 HA 阶段二回迁自动化与存储过程受限子集 P1-3）。本计划将 Q6 候选方向正式立项：基线失败转正、全量对齐兜底联动、触发器行级语义增强、物化视图增量刷新。经交叉核对（设计文档 ⇄ 代码现状），触发器/物化视图 M15 基础版（语句级触发、影子表全量物化视图）实际已落地，Q6 立项方向相应调整为「增强项」而非「从零实现」。

**版本更新原则**
- 每个版本一个主题，禁止多主题并行讨论；
- 基线质量与 HA 稳定性优先（P1），SQL 增量能力次之（P2）；
- 严格基于排期文档推进，排期外既有基线失败不越界修改；
- Q5 标记「排期外不修改」的两个基线失败已在 v1.7.0 正式立项转正，不再视为排期外项。

**交叉核对与文档登记差异**
- T28_m15_trigger.md / T28_m15_matview.md 登记为「未立项/设计就绪（v0.18.0-alpha 本地未 push）」，但 pkg/sql/trigger.go、pkg/sql/matview.go 已存在完整 M15 基础实现（语句级触发、影子表物化视图 CREATE/REFRESH/DROP），文档状态未随代码同步，Q6 按「增强」立项。
- FullAlignViaRegionPush 登记「入口骨架、SQL 层联动待接通」与代码一致：pkg/db/ha.go:286-292 仅返回 ErrFullAlignNotReady；SQL 层 region push 基础（REGION_PUSH 装载、epochSrc、checkRegionPushEpoch）已实现并有测试，联动缺口仅在 DB 层入口接通。

## 2. 排期汇总
| 版本 | 主题 | 周期 | 说明 |
|---|---|---|---|
| v1.7.0 | HA 稳定与基线转正 | 3 周（01.01 - 01.21）| 基线失败转正（P1）、全量对齐兜底联动（P2） |
| v1.8.0 | 触发器行级语义增强 | 2 周（01.22 - 02.04）| FOR EACH ROW 行级触发、NEW/OLD 行引用、体回滚增强 |
| v1.9.0 | 物化视图增量刷新 | 2 周（02.05 - 02.18）| 增量刷新、CONCURRENTLY 语义化、依赖管理 |

## 3. 详细排期
### 3.1 v1.7.0（HA 稳定与基线转正，2027-01-01 ~ 2027-01-21）
| # | 需求项 | 优先等级 | 预估周期 | 依据与说明 |
|---|---|---|---|---|
| 1 | TestM6DownNodeReadFailover 心跳时序竞态修复 | P1 | 1 周 | pkg/db/db_ha_test.go:72 双节点滚动启动心跳误判 DOWN；修复心跳握手与启动时序判定，消除竞态 |
| 2 | TestP1DecimalAgg 空表 AVG 语义转正 | P1 | 0.5 周 | pkg/sql/sql_test.go:826 断言期望 0.0000，实现返回 NULL 符合 SQL 标准；转正方向为断言对齐 NULL |
| 3 | FullAlignViaRegionPush 联动 SQL 层 region push | P2 | 1.5 周 | pkg/db/ha.go:286-292 入口骨架仅返回 ErrFullAlignNotReady；SQL 层 REGION_PUSH 装载（pkg/sql/balance.go:15461 附近）、epochSrc（pkg/sql/executor.go:38）、checkRegionPushEpoch（pkg/sql/ha_p1.go:136/142/179）已就绪，接通 DB 层入口与 SQL 层数据通道，更新 db_rejoin_test.go:166 断言 |
| 4 | 三包全量回归 | P1 | 0.5 周 | 转正后 pkg/db、pkg/sql、pkg/replication 全量测试全绿 |

**执行状态**：
- 第 1 项（M6 心跳时序竞态修复）：已转正完成。修复方式为关闭节点前先确认心跳握手完成（waitEverUp），EverUp 启动竞态防护保持有效；TestM6DownNodeReadFailover 连续多次运行稳定通过。
- 第 2 项（空表 AVG 语义转正）：已转正完成。空表/空组 SUM/AVG 返回 NULL（SQL 标准：COUNT=0，SUM/AVG=NULL），aggColumn/aggValues 与断言同步对齐，TestP1DecimalAgg 通过。
- 第 3 项（FullAlignViaRegionPush 联动）：已完成。DB 层入口已接通 SQL 层 region push 通道：新增 cluster.FullAlignReq/handleFullAlign 服务端装配（SetFullAlignHandler）、SQL 层 PushAllRegionsToNode 导出（balance.go 扫描全部 region + e.mgr.PushRegion 推送、applyPush 覆盖落本地）、TryRejoinAsFollower 补偿失败（binlog 损坏等）自动降级调用 FullAlignViaRegionPush，对齐后 archiveBinlog + StartFollower 从 LSN=1 追平新主；ErrFullAlignNotReady 移除改 ErrFullAlignFailed；db_rejoin_test.go 断言更新并新增降级对齐/追平新写/未注册节点错误用例；docs/T43_ha_rpo_rejoin.md 全量对齐段同步更新。
- 第 4 项（三包全量回归）：已完成。go build ./... 通过；pkg/db、pkg/sql、pkg/replication 全量测试全绿。

### 3.2 v1.8.0（触发器行级语义增强，2027-01-22 ~ 2027-02-04）
| # | 需求项 | 优先等级 | 预估周期 | 依据与说明 |
|---|---|---|---|---|
| 1 | FOR EACH ROW 行级触发语义 | P2 | 1 周 | 当前 fireTriggers 仅语句级（pkg/sql/trigger.go:275 受影响行数>0 触发一次），FOR EACH ROW 仅语法兼容（trigger.go:71）；行级需逐行触发并携带行上下文 |
| 2 | NEW/OLD 行引用 | P2 | 0.5 周 | 触发器体支持 NEW.col / OLD.col 引用，需解析器扩展 + 行快照绑定 |
| 3 | 体写回滚与递归策略增强 | P2 | 0.5 周 | 当前体在独立故障事务执行、主 DML 失败时不回滚（trigger.go:278），triggerDepth 全局抑制递归；增强为体参与主事务回滚 + 可控递归深度 |

**执行状态**：已完成（2026-10-24）。三项 P2 全部落地并全绿：① FOR EACH ROW 逐行触发（行快照 triggerRow：INSERT 仅 NEW、DELETE 仅 OLD、UPDATE NEW+OLD），FOR EACH STATEMENT 保持语句级；② NEW./OLD. 行引用（parser TRIGREF，parseValue/parseExprPrimary 双位置识别；创建期事件语义与列存在性校验，执行期 replaceTrigRefs 物化）；③ 体写同事务原子性（autocommit 下检测行级触发器时提升会话事务，主 DML 失败体写同步回滚）+ 可控递归（Session.triggerStack 同键栈抑制直接递归，Executor.triggerMaxDepth 默认 1 允许 1 层链式嵌套）。新增 trigger_row.go / trigger_row_test.go（8 用例），T28_m15_trigger.md 同步语义与测试矩阵；go build ./... 与 go test ./pkg/sql/ 全绿；提交以 feat(sql): v1.8.0 触发器行级语义（FOR EACH ROW/NEW OLD 引用/体回滚递归策略）为前缀，双远端（gitee + GitHub 443）一致。

### 3.3 v1.9.0（物化视图增量刷新，2027-02-05 ~ 2027-02-18）
| # | 需求项 | 优先等级 | 预估周期 | 依据与说明 |
|---|---|---|---|---|
| 1 | 增量刷新 | P2 | 1 周 | 当前 REFRESH 为全量重算（pkg/sql/matview.go:215-217），影子表无增量通道；需基表变更跟踪 + 增量合并 |
| 2 | CONCURRENTLY 语义化 | P2 | 0.5 周 | CONCURRENTLY 仅语法兼容（matview.go:216），语义为全量重算；语义化需并行刷新与快照交换 |
| 3 | 多物化视图依赖管理 | P2 | 0.5 周 | 物化视图可引用其它物化视图/虚拟视图（matview.go:282），依赖链刷新与失效传播需显式管理 |

**执行状态**：已完成（2026-10-25）。三项 P2 全部落地并全绿：① 增量刷新（新增 matview_incremental.go：m:mv_dirty 基表变更键集+全局版本跟踪，execInsert/Update/Delete 挂变更钩子，Simple 行级定义走增量合并只重算变更键、无变更幂等跳过；DROP/ALTER 溢出标记走全量兜底）；② CONCURRENTLY 语义化（并行刷新+快照交换：单写事务内重算新快照，提交前并发读旧影子表、提交后原子切换，Session.forcedTx 透传保证依赖 MV 增量对重算可见）；③ 依赖管理（创建期解析 Deps/DepMVs，refreshMatViewRec 依赖序递归刷新、失效传播与整链幂等）。新增 matview_incremental_test.go（4 用例），T28_m15_matview.md 同步 v1.9.0 落地语义与测试矩阵；go build ./... 与 go test ./pkg/sql/（含 pkg/server 回归）全绿；提交以 feat(sql): v1.9.0 物化视图增量刷新（基表变更跟踪/CONCURRENTLY 快照交换/依赖链管理）为前缀，双远端（gitee + GitHub 443）一致。

## 4. 基线失败与边界约束
- Q6 起，Q5 排期外的两个基线失败正式转正立项（v1.7.0 第 1、2 项）：
  - TestM6DownNodeReadFailover：双节点心跳时序竞态（滚动启动误判 DOWN），修复方向为心跳握手/启动时序判定。
  - TestP1DecimalAgg：空表 AVG 断言期望 0.0000 与实现返回 NULL 的分歧（实现符合 SQL 标准），转正方向为断言对齐 NULL。
- 排期外既有基线失败不越界修改。
- 未跟踪代码保留不删：cmd/fixregions/、mysqlproto_adv_test.go、dup_repro_test.go、p1_10_edge_test.go。
- 调试残留 / 构建产物（*.exe、*.log、*_out.txt 等）一律不得纳入提交。
- 设计先行说明：T28_m15_trigger.md 与 T28_m15_matview.md 设计文档已就绪（v0.18.0-alpha 本地未 push），Q6 无新增 P3 设计任务，v1.8.0 / v1.9.0 直接按既有设计推进实现。
- 排期文档为纯文档产物，不修改代码、不提交 git；入库由后续版本提交承载（与 Q5 流程一致）。
*（内容由AI生成，仅供参考）*
*（内容由AI生成，仅供参考）*
