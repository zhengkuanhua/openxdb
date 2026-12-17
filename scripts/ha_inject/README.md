# 三节点 HA 隔离验收基线（v2.6.0）

本目录把 2026-12 三机验证场反复手敲的隔离/观测脚本固化为一键可复跑资产，作为 `v2.6.0` 上线门槛（P3 选举强化 + 故障注入 I1~I6）的**验收基线执行体**。

## 1. 为什么隔离必须整端口

只拦 SQL 端口（`3307`）不足以模拟节点真死：进程仍在互相心跳、仍在参与投票、仍在推复制，测出来的只是"客户端连不上"，不是"节点失联"。

**完整隔离端口清单（缺一不可）**：

| 端口 | 用途 | 说明 |
| --- | --- | --- |
| `7788` | 心跳 / 元数据 | 拦掉才会产生真正的 `DOWN` 事件 |
| `7789` | 复制 / 路由推送 | 拦掉才会触发复制中断与路由降级 |
| `7791` | 集群协议（term/vote） | 拦掉才会隔离投票，否则分区不成立 |
| `3307` | SQL | 拦掉客户端入口，用于测少数派拒写 |
| `9104`（可选，`EXTRA_PORTS`） | 监控/导出 | 需要观察指标时才加 |

规则形态固定为**双向 DROP + 排除 lo**：

```bash
iptables -I INPUT  ! -i lo -p tcp --dport <port> -j DROP
iptables -I OUTPUT ! -o lo -p tcp --dport <port> -j DROP
```

- 排除 `lo`：否则本机 `127.0.0.1` 入口一起断，连状态都查不到；
- 双向：单向只能模拟丢入包，对端仍能收到我方包，会出现半连接假象；
- 恢复时做**多轮删除**（3 轮 × 每个端口），保证半途失败或重复执行都能回到干净状态。

## 2. 文件

| 文件 | 作用 |
| --- | --- |
| `lib.sh` | 拓扑、端口、mysql 客户端探测、`wr` 计时写、iptables 增删、日志统计 |
| `isolation.sh` | `isolate` / `release` / `status` 三个子命令，可手工单步演练 |
| `acceptance.sh` | 一键验收：隔离 → 多数派写 → 少数派写 → 恢复 → 三机比对 → 日志统计 → PASS/FAIL 汇总 |

`acceptance.sh` 用 `trap` 兜底：无论正常结束、报错还是 Ctrl-C，退出前都会清空隔离规则，不会把验证机留在断网状态。

## 3. 用法

```bash
# 默认：隔离 node-b（202），端口 7788/7789/7791/3307
./acceptance.sh

# 换目标 / 延长恢复观察
TARGET=192.168.100.203 SETTLE=120 ./acceptance.sh

# 严格校验基线配置（不满足 quorum on + P3 四开即判 FAIL）
PROFILE=baseline ./acceptance.sh

# 只做单步
./isolation.sh isolate 192.168.100.202
./isolation.sh status  192.168.100.202
./isolation.sh release 192.168.100.202
```

可覆盖的环境变量：`NODES`、`TARGET`、`PORTS`、`EXTRA_PORTS`、`SQL_PORT`、`DB`、`TBL`、`SETTLE`、`LOGDIR`、`SSH_OPTS`。日志落在 `$LOGDIR/acceptance_<ts>.log`。

## 4. 验收判据（全部满足才 exit 0）

| # | 判据 | 阈值 | 依据 |
| --- | --- | --- | --- |
| 1 | 隔离期多数派写不阻塞 | 单条 < 2000ms | R7-4 实测 14~38ms |
| 2 | 少数派写快速失败 | < 1000ms 且含 `CLUSTER_MINORITY` | R7-4 实测 216ms；R7-3 为 17034ms |
| 3 | 隔离期无 `PARTIAL_READ` | 三机日志计数 = 0 | R5/R6 语义 |
| 4 | 恢复后三机一致 | `count(*), max(id)` 三机相同 | RPO = 0 |
| 5 | 多数派写入全部可见 | 三机均命中全部"返回成功"的多数派 id（报错 id 走 `REJECTED_IDS`，expect=0） | 已确认事务不可回滚；2026-12-17 修正分流口径，避免把"正确拒写"误判成"数据丢失" |
| 6 | 少数派写入不落库 | 三机均查不到少数派 id | 少数派不产生幻影写 |
| 7 | 无残留隔离规则 | `iptables -S` 中 DROP 计数 = 0 | 验证机可复用 |

## 5. 验收基线配置（profile）

| profile | `ha_quorum_enabled` | P3 四开关 | 用途 |
| --- | --- | --- | --- |
| `baseline`（对外承诺口径） | `on` | `ha_election_prevote` / `ha_election_priority` / `ha_owner_lease_self_demote` / `ha_fence_hardening` 全 `on` | 上线验收，RPO=0 承诺以此为准 |
| `quorum_off`（历史兼容口径） | `off` | 同上，按需 | 复现 R1~R7 修复前的问题现场 |

当前三机 2026-12-13 状态为 `ha_quorum_enabled off` + `ha_fence_hardening on`，属 `quorum_off` 现场；切 `baseline` 需 `SET PERSIST` 后按 `203 → 202 → 201` 滚动重启，重启窗口内不要跑验收。

脚本只读取并打印 `show config`（`show_baseline_config`），不自动改配置——改配置属人工受控动作。

`acceptance.sh` 内置 `check_profile`（`lib.sh`）：

- `PROFILE=baseline`：任一键不为 `on` 即输出 `PROFILE_MISS` 并判 FAIL，防止在 `quorum_off` 现场误当基线验收；
- `PROFILE=auto`（默认，即不设该变量）：只输出 `PROFILE_WARN` 与缺失键，不改判，便于先采集数据。

## 6. 2026-12-13 实测基线（R7-4 vs R7-3 对照，隔离 node-b 全端口）

| 指标 | R7-4（`2850caa`，sha `3dfc562f…`） | R7-3 基线（sha `d0900289…` 系） |
| --- | --- | --- |
| 少数派写耗时 | 216ms | 17034ms |
| 多数派写耗时 | 14~38ms 稳定 | 同期未见同量级尖峰记录 |
| `fast_skipped` | 0 | — |
| `degraded`（broadcast） | 7 / 36 / 2 | — |
| `PARTIAL_READ` | 0 | 0 |
| `addr-mismatch` | 0 | 7 / 3 / 3 |
| 恢复后三机 | `count=39 max=7032` 一致 | — |

超过上述量级（多数派写 > 2s、少数派写 > 1s、出现 `PARTIAL_READ` 或 `addr-mismatch`）即视为回归，先收集 `journalctl -u openxdb --since <隔离时刻>` 再判定。

### 6.1 2026-12-13 22:05 / 22:08 复跑（`quorum_off` 现场，脚本固化后首次复跑）

三机运行版本串 `8.0.36-OpenXDB v2.6.0-rc.1`，基线表 `p3ctl.t1`。两次均为 `ha_quorum_enabled off` + P3 四开关全开，`PROFILE=auto`：

| 指标 | 第一次（22:05） | 第二次（22:08） | 判据结果 |
| --- | --- | --- | --- |
| 多数派写（T0，5 条） | 395 / 386 / 3347 / 389 / 388 ms | 全部 < 2000ms | 有 ≥2s 尖峰，阈值内但需关注 |
| 多数派写（T20，2 条） | 3404 / 491 ms | — | 同上 |
| 少数派写 | 23791ms（`CLUSTER_MINORITY`） | 6292ms（`CLUSTER_MINORITY`） | **FAIL**（阈值 1000ms） |
| 三机 `count/max` 一致 | `54 / 9001` | `61 / 9412` | PASS |
| 多数派 id 三机可见 | 7/7 | 7/7 | PASS |
| 少数派 id 未落库 | 0 | 0 | PASS |
| `PARTIAL_READ` | 0 | 0 | PASS |
| `addr-mismatch` | 0 | 0 | PASS |
| `notheld` | 52 / 16 / 52 | — | 遗留项，见 §7 |
| 残留 DROP 规则 | 0 | 0 | PASS |

结论与待办：

- 脚本本身可一键复跑、`trap` 清理正常、判据落点准确；两次 `ACCEPTANCE FAIL` 均由**少数派写耗时**一项触发。
- 少数派写已是**正确语义**（快速返回 `CLUSTER_MINORITY`，未产生幻影写），但延迟为秒级（6.3s / 23.8s），与 §6 的 R7-4 的 216ms 不在同一量级，**暂不能认定为 R7-4 回归**：本次是 `quorum_off` 现场，写权判定路径与 R7-4 对照实验时的配置口径不同，需切 `PROFILE=baseline`（quorum on + P3 四开）复跑后再定性。
- 若 `baseline` 复跑仍为秒级，则归入 R7-5：把少数派本地写的 `CLUSTER_MINORITY` 快判前置到 lease/quorum 等待之前。

## 7. 已知遗留（不属本脚本范围）

- `notheld`（`failover skip candidate ...: sql: region ... not held by candidate`）在隔离期仍会有量：**R7-5 已入库**（`pkg/sql/ha_nothold_r75.go`，开关 `ha_failover_nothold_backoff`，默认 `off`）。开启后同一 `(region, 候选)` 按 1s→8s 指数退避、明细日志 60s 一条并汇总 `suppressed=N`，真实 notheld 量 = 放行日志数 + `NotholdSuppressedCount()`。baseline 复跑时建议同时打开该开关，按"日志条数 + suppressed"双口径核对收敛幅度；
- 少数派写耗时（2026-12-13 首复跑 23791ms / 6292ms，判据 1000ms 判 FAIL）：**R7-5 后半已入库**（`pkg/sql/ha_write_probe_r75.go`，开关 `ha_write_owner_probe`，默认 `off`）。开启后写远端 region 前对 owner 做 300ms TCP 快判（结论按节点缓存 2s），不可达即毫秒级返回 `REGION_OWNER_UNREACHABLE` 并 kick 后台重指派，不再逐键等 3s `dialTimeout` 与协议层 ACK。baseline 复跑时建议与 `ha_failover_nothold_backoff` 一起打开，复跑后把少数派写耗时与首复跑基线并列对照；注意该开关拒写错误码由 `CLUSTER_MINORITY` 变为 `REGION_OWNER_UNREACHABLE`（语义更准确：分区授权未挡住时，第一跳 owner 已不可达），统计脚本按错误码分类时需同时收纳两者；
- `pkg/db` 全量跑时 `TestM6AutoReassignRegionAfterDown` 偶发 flaky（单跑稳定通过），未修；
- 孤儿 owner 分歧对账（多节点对同一孤儿 region 的归属判定）仍未做仲裁实验。

## 8. 2026-12-17 baseline 真机复跑结论（R7-5 二进制 + 严格 baseline）

现场：`201/202/203`（用户提供的 `192.168.100.200` 不可达，实测 200 的 22/7788/7791/3307 全不通）。
profile：`ha_quorum_enabled=on` + P3 四开关 on + `ha_failover_nothold_backoff=on` + `ha_write_owner_probe=on`，三节点均 `persisted`。
二进制：sha256 `c9cd1113...416db86e`，203→202→201 滚动部署。

结果：`ACCEPTANCE FAIL`，但与本轮口径修正后逐项对齐如下。

| 项 | 结果 | 说明 |
| --- | --- | --- |
| 隔离/清理 | PASS | `DROP_RULES_LEFT=0` |
| 三机一致 | PASS | 三机 count/max 均 61/9412 |
| 无 PARTIAL_READ / addrmismatch | PASS | 三机计数均为 0 |
| 少数派拒写语义 | PASS | `CLUSTER_MINORITY`，未落库 |
| 少数派写耗时 | FAIL | 6216ms（判据 1000ms）；`notheld=52`，退避被认定为放大因素 |
| 多数派写可见性 | FAIL | 其中 2 条 **返回成功但三机不可见**（RPO≠0） |
| 拒写正确性 | PASS | 5 条 T0 写全部明确拒写：`REGION_OWNER_UNREACHABLE`（4）+ i/o timeout（1） |

**必须记住的一条**：本轮 FAIL 中"多数派 0/7"混了两类情况——5 条是**被正确拒写**（旧口径误算成丢失，已按 §判据 5 修正），
2 条（`ID_BASE+11/12`）是**真丢**：隔离期 201 与 203 对同一 region（`9223372036854776449`）判出不同 owner（node-a / node-c），
写入落到 203 本地并返回成功；node-b 恢复后以**更低 epoch**（11704782256752033800）通过"票数平局 + 字典序"抢回 owner，
其副本不含这 2 行，最终对客户端不可见（203 日志有 `2 local rows not covered by push (retained, not deleted)` 佐证）。

根因与待修（详见 `docs/REPORT_20261217_v2.6.0_baseline三机真机复跑.md`）：
1. A-2 归属版本化：恢复节点不得以低于已知全局 epoch 的自我声明参与 owner 竞争；
2. 孤儿副本对账：本地有数据但非 owner 时不得静默保留，须参与对账回传或计为 `orphan_replica`；
3. 隔离期双 owner 抑制：`failover-takeover-remote` 后在 term 内禁止同 region 判出不同 owner；
4. 少数派写 1000ms 门限与 R7-5a 退避（1s→8s）冲突，需先定标 measure 口径再判。

**在 1~3 修完并重跑通过前，`v2.6.0` 正式版不得对外宣称 RPO=0。**
