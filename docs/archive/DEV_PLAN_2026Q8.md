---
AIGC:
    Label: "1"
    ContentProducer: 001191440300708461136T1XGW3
    ProduceID: 60bbebc6db5a512fc5d10abafd5f3b57_5dcec735d2b011f18460525400393706
    ReservedCode1: EQQkENYtZhbLKieW7jfxTTBgbp0+KD3rVxwlKTDt247A5KPfws8XQLjPBzDkSEILyrlDRiJwvlAcVx70x1UUN9rxdFw+S79UpAKFLqcUbzr9p797TqjLNLhFauw+9X/MIrZesMZfq5AX9mcxQi4XoL5wqDYoyTU4+49zEr70PedcGGO51kXbm09nB+I=
    ContentPropagator: 001191440300708461136T1XGW3
    PropagateID: 60bbebc6db5a512fc5d10abafd5f3b57_5dcec735d2b011f18460525400393706
    ReservedCode2: EQQkENYtZhbLKieW7jfxTTBgbp0+KD3rVxwlKTDt247A5KPfws8XQLjPBzDkSEILyrlDRiJwvlAcVx70x1UUN9rxdFw+S79UpAKFLqcUbzr9p797TqjLNLhFauw+9X/MIrZesMZfq5AX9mcxQi4XoL5wqDYoyTU4+49zEr70PedcGGO51kXbm09nB+I=
---



# DEV_PLAN_2026Q8 —— v1.16.0 SQL 执行内核并发模型优化（排期）

> 依据：`docs/experiments/openxdb_concurrency_audit.md`（只读盘点，v1.15.0 现状）
> 状态：C1-C7 已完成（2026-10-28 C7 E5 受控复测收尾，验收目标达成）
> 约定：本文档按项目约定不入库；正式内容落盘后同步 KNOWN_LIMITATIONS / README

---

## 1. 背景与动机

v1.15.0（W1-W5 SQL 执行层优化）后单语句路径显著改善（COUNT 全表 5.18ms、投影 1.3-1.7 倍、ORDER BY/DISTINCT 免排序），但 **E5 事务级吞吐未见提升**：OLTP TPS 0.38-0.40、QPS 5-7，与 v1.14.0 基线持平。

只读盘点确认：SQL 执行路径无全局锁（跨连接并行，server.go:942 每连接独立 goroutine），**瓶颈集中在事务提交与 WAL 写路径的串行化与固定延迟**，按影响排序：

| 序 | 瓶颈 | 代码证据 | 定性 |
|---|---|---|---|
| 1 | 单连接串行 + 显式事务延迟全链路叠加 | bench main.go:245-310；server.go REPLSession 逐条 | 结构性上限（最优先） |
| 2 | COMMIT 锁内 Append + 按序 st.Write 全局串行 | txn_impl.go:444-452、461-480 | 写吞吐硬瓶颈 |
| 3 | 每 COMMIT 实付 leader fsync（单连接无合并） | wal_impl.go:177-204（0.5ms 窗口） | 写事务延迟固定项 |
| 4 | Begin 锁内创建快照（含 cgo） | txn_impl.go:29-44 | 读语句延迟项 |
| 5 | cgo 往返 + 扫描双重拷贝 | rocksdb.go:55-58、349-360；bridge.cc:211-215 | 读延迟放大项 |
| 6 | ro_parallel 对 OLTP 无效（直调不经批 + 显式事务排除） | server.go:752-772；bench 直调 ExecuteAsSession | 收益缺位 |
| 7 | 显式事务 UPDATE 锁内刷新快照 | executor.go:691-709 | 写语句延迟项 |

**目标**：动执行内核并发模型，把事务级吞吐从 0.4 TPS / 5-7 QPS 提升到 2+ TPS / 30+ QPS（5 倍级），零回归、可回退。

---

## 2. 排期需求项

| 需求项 | 优先级 | 周期 | 依据 | 验收基准 |
|---|---|---|---|---|
| C1 WAL 组提交增强：单等待者免窗口 + 批量刷盘 | P0 | 2d | wal_impl.go:177-204：无并发等待者仍 sleep 0.5ms + fsync；Append 锁内写文件（L87-118） | 单写事务 COMMIT 延迟下降 ≥0.5ms；高并发写 fsync 合并率提升 |
| C2 Begin 快照创建锁外化 | P0 | 2d | txn_impl.go:29-44：m.mu 锁内 st.Snapshot（RocksDB 快照线程安全） | 点查/autocommit 密集场景 Begin 锁竞争消除；ID/序号仍单调 |
| C3 ro_parallel 下沉 executor + 显式事务只读并行 | P1 | 3d | server.go:752-772 仅覆盖 REPL 批 + autocommit；bench 直调 ExecuteAsSession 不可用 | E5 直调场景读密集 TPS 提升；显式事务只读语句并行正确（MVCC 快照语义） |
| C4 提交应用流水线化/组提交 | P2 | 3d | txn_impl.go:461-480：阶段3 按 seq 排队 st.Write 全局单写者 | 写吞吐提升；WAL 重放结果严格等价、复制/2PC 顺序不变 |
| C5 cgo 扫描拷贝优化 | P2 | 2d | rocksdb.go:349-360 逐行 xscan_item+GoBytes 双拷贝；bridge.cc:211-215 逐行 malloc/memcpy | 全表/范围读加速（对照 v1.15.0 全表扫描 532-613ms） |
| C6 连接内语句 pipeline / 快照复用 | P3 | 2d | server.go:660 逐条执行；executor.go:494 每语句独立快照 | 单连接延迟隐藏；只读语句共享快照正确性 |
| C7 E5 受控复测 + 文档收尾 | P3 | 1d | 3 轮取中位数；KNOWN_LIMITATIONS §2.1 同步 | ✅ 达成：OLTP TPS 8.15-10.37 / QPS 33.33-146.70；TPC-C tpmC 254.00；详见 [C7_e5_controlled_retest.md](experiments/C7_e5_controlled_retest.md) |

**总周期**：约 3 周（P0 4d → P1 3d → P2 5d → P3 3d），P0/P1 先行可独立验证。

---

## 3. 实施顺序与依赖

```
W1(C1 WAL 增强, P0) ──► W2(C2 Begin 锁外化, P0) ──► W3(C3 ro 下沉, P1)
                                                            │
                                                            ▼
W6(C7 E5 复测收尾) ◄── W5(C6 pipeline, P3) ◄── W4(C4 提交流水线, P2) / W5'(C5 cgo, P2)
```

- C1 无依赖，先做（低风险立即见效，为 C4 提供 WAL 语义验证基线）；
- C2 无依赖，与 C1 可并行（不同包：pkg/wal vs pkg/txn）；
- C3 依赖 C2 的快照锁外化结果（只读并行需低竞争 Begin）；
- C4 依赖 C1 验证 WAL 组提交语义（提交流水线的恢复等价性以 WAL 为基石）；
- C5 无依赖，可并行于 C4；
- C6 为单连接延迟隐藏，风险中等，排 P3 可选；
- C7 全量收尾：E5 OLTP/TPC-C + 单语句专项 3 轮中位数，更新 DEV_PLAN/KNOWN_LIMITATIONS/E5 文档。

---

## 4. 风险与回退

| 项 | 风险 | 回退策略 |
|---|---|---|
| C1 | 低：窗口与 fsync 语义不变 | 保留 `group_commit_window_ms` 开关（0 关闭）；失败回退 syncOnAppend=true |
| C2 | 低-中：快照可见性顺序依赖 TSO/beginTS | 保持 ID 单调分配；顺序性校验不过即回退锁内创建 |
| C3 | 中：批序重组、用户变量/错误传播语义 | 只对纯只读语句开并行；E5 直调口径专项验证；失败回退串行 |
| C4 | 中-高：st.Write 串行是崩溃恢复等价性基石 | 独立回归 WAL 重放 + 复制/2PC 顺序；不符即回退按 seq 排队 |
| C5 | 中：C 内存生命周期 | unsafe 边界专项测试；失败回退逐行拷贝 |
| C6 | 中：事务边界/错误传播 | 仅 autocommit 只读共享快照；失败回退逐条执行 |

**共性纪律**（沿用 Q7）：
- 每项独立 feature flag 可灰度回退；少量试点 → 确认 → 全量；
- 显式 git add 指定文件（禁 add -A/-u），双远端（gitee + GitHub443）SHA 一致；
- Agent 交付后逐文件 diff 复核 + 全仓回归全绿方可验收。

---

## 5. 验收目标（v1.16.0 发布口径）

| 指标 | v1.15.0 基线 | v1.16.0 目标 | 提升 |
|---|---|---|---|
| OLTP TPS（3 模式中位数） | 0.38-0.40 | ≥ 1.5 | ≥ 4 倍 |
| OLTP QPS | 5.37-6.30 | ≥ 30 | ≥ 5 倍 |
| 写事务 COMMIT 延迟 | 含 0.5ms 窗口 + fsync | 免窗口/合并后显著下降 | 实测披露 |
| 全表/范围读 | 532-613ms | 下降（C5 量化） | 实测披露 |
| 回归 | 全绿 | 全绿 + WAL 重放专项 | 零回归 |

> 注：TPS/QPS 受全局会话锁与单机端侧往返制约，目标值基于 C1-C6 结构性改造的合理预期；最终以 E5 受控复测 3 轮中位数为准，禁止以未受控数值宣称收益。

*（内容由AI生成，仅供参考，待用户确认后启动）*
*（内容由AI生成，仅供参考）*
*（内容由AI生成，仅供参考）*
