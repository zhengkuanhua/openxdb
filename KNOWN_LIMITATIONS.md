# OpenXDB Known Limitations

版本：v2.3.0（2026-12-06）

> 测试用例 ID 与本文限制条目的对应关系见 **第 7 章「测试用例 ID 映射索引」**：回归套件报出的每条 KNOWN 都能查到它命中的是哪一节限制，便于判断"某条限制是否该改了口径"。

本文档列出 OpenXDB v2.3.0 的已知限制与边界。每条目给出限制描述、影响与建议，帮助用户在选型、部署与使用时做出合理判断。详细功能范围请以 [docs/product_manual_zh.md](docs/product_manual_zh.md)（第 4 章 SQL 参考）与设计文档 docs/ 为准。

---

## 1. SQL 能力边界

### 1.1 SQL 为子集（非完整标准）

- **限制描述**：OpenXDB 实现的是 SQL 子集，并非完整 SQL 标准。当前 `HAVING` 子句、聚合表达式参数（如 `SUM(a+b)`）、`COUNT(DISTINCT expr)` 及 `GROUP BY` 后 `ORDER BY`/`LIMIT` 已支持（v1.2.0，详见 docs/T41_sql_having_groupby.md）；v1.6.0 起补齐 `ALTER TABLE ... MODIFY COLUMN` 列级类型变更、`CREATE DATABASE [IF NOT EXISTS]` / `DROP DATABASE` / `SHOW DATABASES` / `USE <db>` 多库目录与 `db.tbl` 前缀（详见 docs/T43_sql_database_alter_window）；窗口函数支持多列 `ORDER BY`（RANGE 帧仍限首列键域）；v2.1.4 W5 起补齐 `DESCRIBE` / `DESC` / `SHOW [FULL] COLUMNS|FIELDS FROM|IN` / `EXPLAIN <t>` 列清单入口（口径见 §1.13）；DDL/DML/查询能力以产品手册第 4 章 SQL 参考为准。
- **影响**：迁移自 MySQL/PostgreSQL 等系统的存量 SQL 可能需要改写；依赖完整窗口（如多列窗口排序列）与子查询等高级分析场景仍受限。
- **建议**：迁移前对照 SQL 参考做语法兼容性评审；复杂分析需求可先用 `EXPLAIN` 与子查询/视图组合验证等价改写。

### 1.2 MySQL wire protocol 兼容为子集（--mysql-port）

- **限制描述**：OpenXDB 默认使用自研二进制 TCP 协议（`pkg/server`）；自 v1.1.0 起可通过 `openxdb start --mysql-port <port>` 启用 **MySQL wire protocol 兼容监听**（`pkg/mysqlproto`），支持 MySQL 官方客户端、go-sql-driver/mysql、JDBC（MySQL 方言）驱动直接连接，覆盖常用查询/DML/预处理语句（含 COM_CHANGE_USER、COM_STMT_SEND_LONG_DATA、常用参数类型映射）等能力。协议兼容为常用能力子集；v1.6.0 起已支持 binlog 复制（COM_REGISTER_SLAVE / COM_BINLOG_DUMP 位点订阅）与 mysqldump 常用选项/整库导入（T44），更外围的 MySQL 生态工具链场景仍不受支持。
- **影响**：MySQL 生态监控、备份、管理工具链中依赖更新协议扩展（如 GTID、半同步原生协议、复制过滤）的场景仍不可直接复用；E5 基准采用 Python PEP 249 驱动等价实测，而非标准 sysbench/TPC-C 工具直连。
- **建议**：标准 MySQL 客户端与驱动场景使用 `openxdb start --mysql-port <port>` 直连；需要完整生态工具链的场景请使用驱动包装层或适配层，或使用内置 REPL（`openxdb repl`）与随仓库交付的 JDBC / Python 驱动。
- **v1.17.0 D7 更新**：补齐 MySQL 兼容缺口五项——① 握手版本串由硬编码 `8.0.36-OpenXDB` 改为与 v1.17.0 版本常量同源注入，mysql CLI 登录显示 `8.0.36-OpenXDB v1.17.0`（G1）；② `select version();` 返回 `8.0.36-OpenXDB v1.17.0`（G3）；③ `SHOW CREATE TABLE <t>` 基于存储元数据重建可执行 schema（列定义/类型/主键/二级索引/约束）（G4）；④ `SHOW INDEXES` 与 `SHOW INDEX` 等价（含大小写归一化）（G5）；⑤ 自研交互 CLI 提示符 `oxsql>` 生效（G2）。边界：握手/`version()` 版本号与版本常量同源、发版需同步更新；`oxsql>` 为自研 CLI 提示符，第三方 mysql CLI 的 `mysql>` 属客户端侧展示不受影响；五项均为读路径/客户端体验改动，不触碰事务、复制与 WAL 语义，全仓回归全绿。详见 [docs/experiments/D7_mysql_compat_validate.md](docs/experiments/D7_mysql_compat_validate.md)。
- **v1.20.0 更新（集群写轨默认值口径）**：`ha_2pc_participant_hook` / `ha_write_route_enforce` 为本版新增开关，均默认 `off`；`ha_quorum` 仍默认关闭，D-5（是否解除默认关闭）未在本版解除。**行为边界**：开启 `ha_write_route_enforce` 或 `ha_quorum_enabled` 后，集群轨未指派 region 的写会被拒绝（`REGION_NOT_ASSIGNED`），副本少数派侧写被拒绝（`CLUSTER_MINORITY`）——这是本版交付的防护语义，单机与默认配置不受影响。**验收口径**：代码级验收（C1~C5 进程内双/三节点模拟）已全绿并阻塞发版；环境级验收（T3 真分区 / NEW-1 陈旧主写 / NEW-2 重启矩阵，三独立 IP 真机）记为欠账，未执行不改变本版发布，但 D-5 默认值评估必须待其转 PASS。
- **v1.19.0 D7 更新（版本常量单点化与漂移修正）**：新增零依赖包 `pkg/version`（`Version` / `MySQLServerPrefix` / `ServerVersion`），`cmd/openxdb` 版本输出、`pkg/mysqlproto` 握手版本串与 `pkg/sql` 的 `select version()` 全部取自同一常量，消除 `cmd/openxdb/main.go` 与 `pkg/mysqlproto/handshake.go` 两处独立版本常量。同时修正历史漂移：握手串与 `select version()` 此前各自硬编码且停留在 `v1.17.0`（落后版本线两轮，未随 v1.18.0 发版更新），现均为 `8.0.36-OpenXDB v1.19.0`。边界：后续发版只需修改 `pkg/version.Version` 一处，握手串与 `select version()` 自动联动；客户端若硬编码校验过 `8.0.36-OpenXDB v1.17.0` 需相应调整。

- **v1.19.0 客户端实测边界（MySQL 8 CLI，Windows）**：MySQL 官方命令行客户端直连 `--mysql-port` 监听可完成握手、鉴权与查询，但存在两处客户端侧差异：① 非交互模式 `mysql ... -e "<SQL>"` 执行时结果集不回显（无表头与数据行输出），交互模式下查询结果正常；② 以 `--auth` 触发客户端侧密码交互流程时连接被 EOF 中断，需改用 `--ssl-mode=DISABLED` 且不使用 `--auth` 的直连方式。Python PEP 249 驱动与 JDBC 驱动不受上述两项影响（AUTH 握手实测正常）。
- **影响**：运维脚本若以 `mysql -e` 串联取结果会拿到空输出，易被误判为执行失败或数据为空；`--auth` 强制路径在自动化流水线中会直接连接断开。
- **建议**：脚本化取数请使用 Python / JDBC 驱动，或使用内置 REPL（`openxdb repl`）与自研 CLI（`oxsql>`）；确需 mysql CLI 时以交互方式登录并加 `--ssl-mode=DISABLED`，不要依赖 `-e` 回显。

### 1.3 存储过程/触发器为受限子集

- **限制描述**：存储过程与触发器覆盖设计文档（T28）所定义的语法与语义：v1.2.0 补齐 IF/循环/CASE/递归深度上限，v1.6.0 补齐 DECLARE/DEFAULT、IF/ELSIF/ELSE、WHILE/LOOP/FOR/REPEAT、游标（OPEN/FETCH/CLOSE）与 OUT/INOUT 参数回写；v1.8.0 补齐触发器行级语义（FOR EACH ROW、NEW/OLD 行引用、体回滚递归策略），v1.19.0 补齐触发器体 `BEGIN…END` 复合块（复用过程体解释器，自动获得块作用域、DECLARE、控制流、异常处理与动态 SQL）、`BEFORE INSERT/UPDATE` 的 `SET NEW.<col> = <expr>` 行回写、`FOLLOWS`/`PRECEDES` 执行顺序声明；同一版本亦补齐存储过程异常处理（`DECLARE {CONTINUE|EXIT} HANDLER FOR SQLSTATE / 错误码 / SQLEXCEPTION / SQLWARNING / NOT FOUND`、`SIGNAL`、`RESIGNAL`）与动态 SQL（`PREPARE ... FROM`、`EXECUTE ... USING`、`DEALLOCATE PREPARE`），并补齐嵌套 `BEGIN…END` 复合语句块（块内 `DECLARE` 变量/游标/处理器的嵌套作用域与块退出出栈）、`DECLARE <name> CONDITION FOR SQLSTATE '<值>' / <错误码>` 命名条件（可在 `HANDLER FOR` / `SIGNAL` / `RESIGNAL` 按名引用）、`GET DIAGNOSTICS`（`ROW_COUNT` 与 `CONDITION <n>` 的 `RETURNED_SQLSTATE` / `MYSQL_ERRNO` / `MESSAGE_TEXT`）、HANDLER 体多语句复合块。仍不支持完整 SQL/PL 能力（如 `GET DIAGNOSTICS` 的其余条件信息项、`DECLARE ... CONDITION FOR` 引用已声明条件、游标 `FOR UPDATE` / 可更新游标、`SIGNAL` 之外的 `RAISE` 等方言语法）。
- **影响**：复杂业务逻辑若依赖完整 PL/SQL 需要改写为应用层逻辑或其他等价实现；动态 SQL 仅覆盖过程体已支持的语句类型（如 `SHOW` 等语句经 `EXECUTE` 会被拒绝），且 `HANDLER` 匹配按「最近声明优先」、不做同块重复条件声明校验；诊断区仅保留最近一条语句的条件信息（`CONDITION <n>` 序号仅支持 1）。触发器体复合块与过程体共用同一解释器，故可用语句范围与存储过程一致；`SET NEW.<col>` 仅在 `BEFORE INSERT` / `BEFORE UPDATE` 行级触发器内生效，`OLD` 侧始终只读；`FOLLOWS` / `PRECEDES` 仅表达同表同事件同时机触发器组内的相对次序，跨表或跨事件无排序语义，成环与指向组外触发器名的依赖被忽略并按创建顺序兜底。
- **建议**：业务逻辑优先在应用层实现；确需数据库内逻辑时，使用文档内已支持的 CREATE PROCEDURE / TRIGGER 语法子集；异常处理建议把 `EXIT HANDLER` 放在过程顶层做统一兜底，`CONTINUE HANDLER` 限定在需要跳过失败的语句附近，需读取错误详情时在处理器体内首条语句使用 `GET DIAGNOSTICS`；触发器若需改写待写入值，把赋值逻辑集中在 `BEFORE` 触发器内，`AFTER` 触发器只做观测与落痕，并用 `FOLLOWS` 显式声明有先后依赖的触发器，避免依赖隐式创建顺序。
- **v2.2.0 W10 补充（用户函数与入参类型）**：`CREATE FUNCTION <name>([[IN|OUT|INOUT] <p>] <type>) RETURNS <type> <body>`、`DROP FUNCTION [IF EXISTS]`、`SHOW FUNCTION STATUS [LIKE]` 已接入（`TC-FUN-113`；`OR REPLACE` 在 W10 时不适用于函数，v2.4.0 W17-1 起已支持，见 §1.21）。函数与存储过程共用同一目录（`m:procedures`），以 `ProcedureMeta.IsFunction` / `Returns` 区分并做同名互斥；函数体只校验非空且含 `RETURN`，**不做返回表达式求值，也不支持在 SQL 表达式中调用用户函数**（`SELECT myfunc(1)` 仍按未知函数报错），`CALL` 一个函数会报 `name refers to a function, not a procedure`，`SHOW PROCEDURE STATUS` 会跳过函数条目，`SHOW CREATE FUNCTION` 未实现（提示改用 `SHOW FUNCTION STATUS`）。入参类型统一走 `parseRoutineParamType`：接受 `VARCHAR(n)` / `CHAR(n)` / `CHARACTER VARYING(n)` / `DECIMAL(p,s)` 并归一到 `INT` / `TEXT` / `DECIMAL` 之一（`TC-PROC-102`），长度与精度修饰被丢弃、不参与校验，`IN` / `OUT` / `INOUT` 语义不变。

- **v2.3.0 W15 补充（用户函数表达式调用、`NEW.<col>` 算术、`SHOW CREATE FUNCTION`）**：用户函数自 W15-1 起可在**任意表达式位置**调用（`SELECT myfunc(1)`、`WHERE`、`INSERT ... VALUES`），求值优先级为「内建标量/JSON 函数 → `m:procedures` 函数目录」；函数体支持单语句 `RETURN <expr>`，或 `BEGIN...END` 体内只含一条 `RETURN`；参数个数不符、函数体引用非形参列、函数不存在三类错误均给明确定义。W15-2 起触发器体与 `INSERT ... VALUES` 支持 `NEW.<col>` 参与算术与标量函数（`SET NEW.v = NEW.v + 100`、`VALUES(NEW.id + 1, ...)`），裸列引用仍被拒绝。W15-4 起 `SHOW CREATE FUNCTION` 可用（6 列，对齐 MySQL 8.0）。
- **W15 边界**：`CREATE OR REPLACE FUNCTION` 自 v2.4.0 W17-1 起支持（存在即整体覆盖，见 §1.21）；`OR REPLACE` 于视图见 §1.8；多语句/流程控制函数体在表达式上下文报明确不支持（`unsupported function body`），函数体只允许一条 `RETURN`；函数体解析结果按「体 + 参数名」缓存，自引用与互递归由 128 层嵌套守卫（`userFuncMaxDepth`）拦截，该守卫为进程级计数，极端并发下报错时机可能提前；函数目录每次调用读 `m:procedures`，高频表达式场景有额外读放大；`RowExprs` 仅覆盖 `INSERT ... VALUES`，`INSERT ... SELECT` 与 `UPDATE SET col = <expr>` 不走该路径；`SHOW CREATE FUNCTION` 的 `sql_mode` 列固定空串。

### 1.4 行协议与类型精度

- **限制描述**：行协议单元格边界自 v1.5.0 起已消除 NULL/空串二义：NULL 渲染为 `\N` 字面量、空字符串渲染为空单元格；单元格内换行/回车/反斜杠由服务端转义为 `\n` / `\r` / `\\` 并在驱动端解码还原，文本参数通过 `E'...'` 转义字符串字面量发送（详见 docs/T19_client_drivers.md §2.2/§5）。DECIMAL 自 v1.12.0 起支持按列声明 scale 的可配置精度：内部值对象携带小数位（DS）字段，跨 scale 比较/舍入按对齐规则处理，行协议与 JSON 导出按声明 scale 保留小数位，不再强制 4 位规范化。
- **影响**：高精度 DECIMAL（>4 位小数）按列精度直接存取，无需整数单位换算；未声明 scale 时沿用默认 4 位；超列 scale 的导入值按拒绝策略处理（宽松模式跳过该行）。
- **建议**：金融等要求高精度的场景在 DDL 中显式声明 DECIMAL scale（如 `DECIMAL(18,6)`）；文本/NULL/空串语义边界保持不变。
- **v2.2.0 W10 补充（BLOB 字面量口径）**：`X'...'` / `x'...'` 十六进制字面量已支持（`TC-REG-004`），词法层产出独立的 `tokHexString`（要求长度为偶数且字符落在 `0-9a-fA-F`，否则 `invalid hex literal`；未闭合为 `unterminated hex literal`），字面量层直接构造 `Kind=BLOB` 的值：写 BLOB 列不再走 hex 文本校验、追加零成本；写字符列按原始字节还原（`X'414243'` → `ABC`）。BLOB 值对外仍统一以**大写 hex 文本**承载（协议渲染、CSV / PARQUET 导出、`SELECT` 展示均沿用既有形态），因此 `X'62696e'` 读取结果仍是 `62696E`。**普通字符串字面量写 BLOB 列的语义未变**：按 hex 文本解释（`'0a1b'` → `0A1B`），非法 hex 报 `invalid BLOB hex`——这条与 `TC-REG-003` 要求的「普通字符串按原始字节落库」互斥，见 §7.5，本次不放开。

- **v2.3.0 W13-2 补充（BLOB 普通字符串口径定稿）**：`TC-REG-003` 长期挂 KNOWN 的根因是两条语义互斥——「合法 hex 文本按 hex 解码」与「任意字符串按原始字节落库」。定稿口径：**普通字符串写入 `BLOB` 按 UTF-8 原始字节落库，合法 hex 文本仍按 hex 解释**（兼容 `X''` 与 `--hex-blob`）；内部以大写 hex 文本承载、读回按原始字节还原；输出侧 MySQL 文本与二进制协议、行协议、CSV、JSON、PARQUET 全部同步（`blobValueFromText` / `blobTextSafe` / `Bytes` / `OutputText`）。
- **BLOB 文本口径边界**：纯文本与 hex 文本无法区分，因此 `'0a1b'` 仍按 hex 解码为 `0A1B`（不按四字节原始字节落库）；需要保证字面量按字节落库时，用 `X'...'` 字面量或含非 hex 字符的普通字符串；二进制载荷在文本协议下回落大写 hex 文本。

### 1.5 事务保存点（`SAVEPOINT`）语义与 2PC 边界

- **限制描述**：v1.19.0 落地 `SAVEPOINT <name>`、`ROLLBACK [WORK] TO [SAVEPOINT] <name>`、`RELEASE SAVEPOINT <name>` 三条语句（关键字大小写不敏感），语义对齐 MySQL：同一事务内重名 `SAVEPOINT` 覆盖旧标记；`ROLLBACK TO` 只回退标记点之后的本事务写入、不删除该保存点（可重复回到同一点）；`RELEASE SAVEPOINT` 删除该点及其之后所有保存点但不撤销已写入数据；回滚到已释放/不存在的名报 `savepoint <name> does not exist`；`COMMIT` / `ROLLBACK` 结束事务时清空全部保存点；未开启事务时执行三条语句均报既有文案 `no active transaction`；支持任意层嵌套。实现上保存点标记的是事务有序操作日志（`ops`）的序位，`ROLLBACK TO` 用标记前的日志前缀重建写批次与写集，因此回滚后读己写（dirty 读路径）同步回到标记点状态。**跨节点 2PC 场景采用「本地保存点生效 + 跨节点写集按写集前缀丢弃」策略**（非显式拒绝）。
- **影响**：显式事务内的语句级局部回退（如应用侧 SAVEPOINT 包裹的乐观重试、存储过程内局部补救）可直接使用保存点，无需整事务回滚重做。2PC 路径下 `ROLLBACK TO` 的有效范围限于本节点已应用写入与已暂存的跨节点写集：远端参与者只在 `COMMIT` 阶段才收到 `PREPARE`，`ROLLBACK TO` 时远端不存在任何未提交状态，故按写集前缀截断即等价于远端丢弃，保持本地与远端写集一致，不产生语义漂移。边界：保存点状态仅存于单次事务会话内存中，不写入 WAL/协调者记录，进程崩溃后不做保存点级恢复（崩溃恢复以整事务为粒度）；会话级代理/连接池切换会话后保存点不跨会话可见；保存点不改变事务快照隔离的读视图（回滚不重建快照，仍读事务开始时的可见版本）。
- **建议**：把保存点用于「语句级可重试的局部失败」而不是「事务级进度管理」；跨节点写事务中若需回退到某个业务阶段，仍应显式设计重新执行的写集，不要依赖保存点保存跨节点中间态；长时间运行的事务中保存点数量与嵌套深度应受控（每个保存点保留一份操作日志序位，`ROLLBACK TO` 的重建成本与标记点后的日志长度相关）。
- **v2.2.0 W10 补充（`START TRANSACTION`）**：`START TRANSACTION` 已接入 parser（`TC-TXN-101`），与 `BEGIN` 等价开启显式事务，支持 `START TRANSACTION READ WRITE` / `READ ONLY` 两个可选修饰，但两者**仅做语法兼容、不改变执行行为**（不引入只读拦截，等价于无修饰），`WITH CONSISTENT SNAPSHOT` 未解析（按额外 token 报语法错误）。事务状态机、TSO 取号路径与 `BEGIN` 完全共用，不引入新的隔离级别或快照语义。

### 1.6 递归 CTE（`WITH RECURSIVE`）边界

- **限制描述**：v1.19.0 落地 `WITH RECURSIVE <name> [(<col>, ...)] AS (<anchor> UNION [ALL] <recursive>) [, ...] <SELECT>`，语义对齐 MySQL：支持可选列名列表、`UNION`（整行去重）/ `UNION ALL`（保留重复）、同一 `WITH` 内与非递归 CTE 混用（后定义可引用先定义，anchor 可引用前置普通 CTE），递归 CTE 可被外层 `FROM` / `JOIN` 右端 / 子查询引用。实现上**非递归 CTE 仍走原有宏展开路径（按定义深拷贝并替换表名），零改动零回归**；只有声明 `RECURSIVE` 的定义改走物化 worktable：先执行 anchor 得到初始行集，随后每轮把上一轮新增行作为递归项中自引用表的输入反复执行，直到某轮无新增行（收敛）或达到深度上限。深度上限配置项为 `recursive_cte_max_depth`（默认 1000，对齐 MySQL `cte_max_recursion_depth`），支持 `SET recursive_cte_max_depth = <n>` 热切换与 `SHOW` 查看，超限报 `recursive CTE <name> exceeded maximum recursion depth <n>`，不做静默截断。递归项受限：自引用必须且只能出现一次、且必须位于递归项的 `FROM` 主表或 `JOIN` 右端表位置；不得出现在子查询 / `FROM` 派生表内，不得作为聚合或窗口函数参数；递归项列数须与 anchor 输出列（及声明的列名列表）一致。未声明 `RECURSIVE` 却使用 `UNION` 的定义报 `requires WITH RECURSIVE`；未声明 `RECURSIVE` 的循环引用保持既有 `cyclic CTE reference` 文案。
- **影响**：递归结果为语句级物化快照，行数即物化行数；`UNION` 去重需按整行建立去重集合，内存开销与结果行数线性相关（宽表 / 大文本列值成本更高），`UNION ALL` 无去重开销但环形数据不会自动收敛，必须以 `WHERE` 谓词或深度上限终止。递归项每轮完整执行一次（含 `JOIN` / 过滤），轮数与结果深度同阶，深递归耗时随轮数线性增长。递归项与 anchor 的读沿用既有物理表扫描与 `scanMergedCluster` 路径，不绕过 region 路由与可见性过滤，因此分片（跨节点）场景下每轮迭代都要完成一次分布式读，网络往返次数与轮数同阶。物化结果为语句内临时表，不落盘、不参与其它语句的读己写交叉校验；暂不支持 `WITH` 与 `INSERT` / `UPDATE` / `DELETE` 的组合（如 `INSERT ... WITH RECURSIVE ...`）、递归项内的聚合 / 窗口 / `DISTINCT` / `GROUP BY` 分析语义，以及多递归 CTE 之间的相互自引用（互相递归）。
- **建议**：用递归 CTE 处理层数可控的层级数据（组织树、BOM、分类路径）与序列生成，并在递归项中显式给出终止谓词（如 `WHERE n < 100`、`WHERE depth < 6`），不要把收敛完全寄托于 `UNION` 去重或深度上限；深递归 / 大结果集场景优先在递归项中前置过滤以减少每轮参与行数；分片表上的递归查询应把 anchor 的起点行限制为少量键（避免每轮扫描大量 region），必要时先用非递归 CTE 或子查询把候选键收敛到单 region 再递归展开。

### 1.7 SQL JSON 函数族边界

- **限制描述**：v1.19.0 落地 8 个 JSON 标量函数——`JSON_VALID`、`JSON_EXTRACT`、`JSON_UNQUOTE`、`JSON_TYPE`、`JSON_LENGTH`、`JSON_OBJECT`、`JSON_ARRAY`、`JSON_SET`（函数名大小写不敏感），可在投影列（含算术与 `AS` 别名组合）、`WHERE` 条件、`UPDATE SET` 赋值、`CASE` 分支及函数实参嵌套位置使用，实参可为列引用、字面量与嵌套函数。路径语法为子集：根 `$`、成员 `.key`、引号成员 `$."key with space"`、数组下标 `[n]`（非负整数），**不支持**通配符 `*` / `[*]`、递归下降 `..`、过滤表达式与负数下标（`$[-1]` 报 `invalid array index`）。`JSON_SET` 为 copy-on-write 深拷贝写入，可替换既有键、追加缺失键、数组末尾追加与根替换，但中间层级已是标量时写入报错（不自动覆盖中间层），数组下标仅允许等于长度处追加（越界报 `out of range`）。非法 JSON 文本报 `invalid JSON text`、非法路径报 `invalid JSON path` 系列错误，**不静默返回 `NULL`**；`JSON_VALID` 例外——对任意（含非法）文本返回 `1` / `0`；`NULL` 实参按 SQL 语义传播为 `NULL`。结果类型仅使用既有 `TEXT` / `INT` / `NULL`：文档类结果（`JSON_EXTRACT` 的对象 / 数组 / 字符串、`JSON_OBJECT`、`JSON_ARRAY`、`JSON_SET`）为紧凑 JSON 文本（分隔符 `", "` / `": "`，字符串值带引号），数值类结果（`JSON_LENGTH`、`JSON_VALID`）为 `INT`，无 `BOOLEAN` / `DOUBLE` 结果类型——`JSON_TYPE` 以文本返回 `OBJECT` / `ARRAY` / `STRING` / `INTEGER` / `DOUBLE` / `BOOLEAN` / `NULL`。自 v2.1.4 W1 起建表侧接受 `JSON` 类型声明（`CREATE TABLE ... j JSON`），但声明归一为 `TEXT` 存储（见 1.12），JSON 文档仍以 `TEXT` 列承载，不做列级 JSON 校验。
- **影响**：每个函数调用都在执行期对实参文本做一次**完整单遍解析**（`encoding/json` + `UseNumber`，保留数字原始字面量与对象键序，并校验值之后无多余内容），无计划期缓存、无路径预编译、无列级 JSON 索引，因此含 JSON 函数的查询开销与「行数 × 每行文档大小 × 函数调用次数」同阶；同一行内多次引用同一文档会重复解析（如 `JSON_EXTRACT` 与 `JSON_LENGTH` 并列时解析两次）。`JSON_SET` 每次写入完整重建文档并深拷贝，超大文档的更新成本随文档体积线性增长，`UPDATE` 逐行调用时按影响行数放大。`JSON_EXTRACT` 结果为文本，字符串值带引号（如 `"alice"`），与普通字符串列比较需先 `JSON_UNQUOTE`——`JSON_EXTRACT(doc, '$.name') = 'alice'` 为假，`JSON_UNQUOTE(JSON_EXTRACT(doc, '$.name')) = 'alice'` 为真；多路径并列时输出 JSON 数组（缺失路径以 `null` 占位），而非按首路径短路。文档合法性仅在实际求值时校验，`WHERE` 中未加 `JSON_VALID` 守卫时，遇到非 JSON 文本的行会直接报错中断整条查询（与 MySQL 行为一致），扫描顺序靠前的坏数据优先暴露。
- **建议**：写入时用 `JSON_VALID` 做约束性校验（或应用层前置校验）；查询时对可能含脏数据的列显式加 `JSON_VALID(doc) = 1` 谓词限定后再取值，避免单行坏数据中断整条查询。需要按 JSON 字段做等值 / 范围过滤时，先 `JSON_UNQUOTE(JSON_EXTRACT(...))` 归一为文本再比较，或将该字段在写入时冗余为独立列并建索引（当前无 JSON 函数索引，无法索引下推过滤 JSON 路径）。大文档（数百 KB 以上）避免在逐行 `UPDATE` 中反复 `JSON_SET`，改为整篇替换一次写入，或把高频访问的键拆为独立列；单行内多路径取值优先用 `JSON_EXTRACT(doc, '$.a', '$.b')` 一次调用替代多次单路径调用，减少重复解析。

- **v2.3.0 W15-3 补充（JSON 路径通配）**：读路径支持通配与递归——`.*` / `[*]` 取全部成员或元素、`**` 与 `..` 做递归下降、负索引 `[-n]` 与 `[last]` 从尾部取值；含通配的路径回传 JSON 数组，普通路径语义不变；`[-0]` 按非法下标报错。
- **JSON 通配边界**：写入路径（`JSON_SET` 等）对含通配/递归的路径一律报 `wildcard path is read-only`，只支持单键路径；尾部索引越界报 `out of range`；递归下降不保证去重顺序稳定，多值结果的顺序按文档内遍历序给出，不宜作为排序依据。

### 1.8 可更新视图边界

- **限制描述**：v1.19.0 A2 在 A1 可更新视图基础上落地 `WITH CHECK OPTION`。`CREATE VIEW ... WITH [CASCADED|LOCAL] CHECK OPTION` 在建视图时把定义 `WHERE` 规范化为「基表裸列名」条件副本，随视图目录持久化（`ViewMeta` 新增 `CheckOption` / `CheckCond`，均 `omitempty`；写法省略 `CASCADED` / `LOCAL` 时按 `CASCADED` 记录）。可更新性判定与 A1 一致（仅单表 `FROM`、无 `DISTINCT` / `GROUP BY` / `HAVING` / 聚合函数 / 窗口函数 / CTE / `LIMIT` / `OFFSET`，投影列全部为可逆裸列引用，允许 `t.col` 与 `AS` 别名，`SELECT *` 按基表列序恒等展开）；不可更新视图带 `CHECK OPTION` 在建表期即报 `view <name> is not updatable: <reason>`。**`LOCAL` 与 `CASCADED` 在本版本语义等价**——可更新性判定要求基表为真实表（不支持视图套视图），不存在需要级联检查的下层视图，两者仅按写法原样记录。经带 `CHECK OPTION` 的视图写入时，对新行（`INSERT` 含视图未暴露基表列的默认取值，`UPDATE` 为 `SET` 生效后的整行）求值视图定义条件，不满足报 `CHECK OPTION failed '<view>'` 并整条语句回滚；`DELETE` 不受限、不校验。`ON DUPLICATE KEY UPDATE` 命中冲突后的更新分支与 `REPLACE` 的冲突替换分支不施加校验（仅普通插入与 `UPDATE` 产生的新行求解条件）。
- **影响**：带 `CHECK OPTION` 的视图写入失败粒度为**整条语句**——多行 `INSERT` / 多行 `UPDATE` 中任一行越界即全语句回滚（此前已处理的行同样不落盘，语句末尾统一应用写集的设计天然保证这一点）。校验复用查询侧条件求值（`matchWhereRel`），不引入额外全表扫描，仅在逐行写入路径上多一次条件求值开销；写入仍按 A1 的列映射落到基表，权限按基表判定。不带 `CHECK OPTION` 的视图沿用 A1 行为——视图「看不到」的基表行同样可能被 `UPDATE` / `DELETE` 改动（与 MySQL 无 `CHECK OPTION` 时一致）。视图列映射与校验条件均在 `CREATE VIEW` 时静态固化，`ALTER TABLE` 增删改被引用的基表列**不会**刷新既有视图，失效后写入报 `unknown column`。语句级额外开销为一次视图目录读取（每条视图 DML 一次只读事务，显式事务内复用当前事务），无计划期缓存。
- **建议**：需要严格约束「写入不得越出视图可见范围」时使用 `WITH CHECK OPTION`；批量写入前在应用层预校验可减少整条语句回滚的代价（一行越界会使同批全部回滚）。需要 `ON DUPLICATE KEY UPDATE` 的更新分支也受约束时，改为显式 `UPDATE`（走校验）或应用层比对。`LOCAL` 与 `CASCADED` 可任选其一，本版本无行为差异。基表结构变更（尤其重命名 / 删除被视图引用的列）后重建视图以刷新列映射与校验条件。高频写入路径直接写基表可省去每语句一次的视图目录读取。旧版本创建的视图如需可写或需要校验，重建一次即可补齐映射与条件。
- **v2.2.0 W10 补充（`CREATE OR REPLACE VIEW`）**：`CREATE OR REPLACE VIEW` 已接入（`TC-VIEW-101`），同名视图存在时按新定义整体替换（列映射、`WITH CHECK OPTION` 校验条件一并刷新，等于 `DROP` + `CREATE` 的原子效果），不存在时等价于普通 `CREATE VIEW`；`OR REPLACE` **仅对 `VIEW` 生效**：紧随 `OR REPLACE` 的不是 `VIEW` 时直接报 `expected VIEW after OR REPLACE`，即 `CREATE OR REPLACE TABLE|PROCEDURE|FUNCTION|TRIGGER` 均不支持。替换不改变视图可更新性与权限判定口径，被引用列的权限仍按基表判定。

### 1.9 会话信息标量函数（`DATABASE()` / `SCHEMA()` / `USER()` / `CURRENT_USER()` / `SESSION_USER()`）边界

- **已支持范围（v2.1.0 新增）**：`SELECT` 投影位置的无参调用——`DATABASE()`、`SCHEMA()`、`USER()`、`CURRENT_USER()`、`SESSION_USER()`、`SYSTEM_USER()`；可与 `FROM`/`JOIN`/`GROUP BY`/聚合列混用（如 `SELECT COUNT(*), DATABASE() FROM t`），大小写不敏感。求值位置与既有 `VERSION()` 完全一致（无 `FROM` 常量投影、`finishSelect` 投影、`finishRel` 投影、聚合投影），不引入新的执行路径。
- **语义映射**：`DATABASE()` ≡ `SCHEMA()`（MySQL 亦为同一函数的两个名字）返回会话当前库，`USE` 切换即时生效，未指定库时为 `default`；`USER()` ≡ `SESSION_USER()` ≡ `SYSTEM_USER()`，`CURRENT_USER()` 与 `USER()` 恒等（无 `SECURITY DEFINER` 身份切换）。
- **无 schema 概念的返回口径**：OpenXDB 是「库 → 表」两层命名，没有 MySQL 的 schema 层。为满足客户端探测习惯（Connector/J 会话初始化、GORM/MyBatis 连接校验、Navicat 库信息展示都会直接 `SELECT DATABASE()`），`DATABASE()`/`SCHEMA()` **不使用 MySQL 的"无当前库返回 `NULL`"语义**，而是恒返回一个有效库名（默认 `default`），避免客户端把 `NULL` 误判为未选中库而中断初始化。
- **账号展示口径**：`USER()` 系列返回 `user@host` 形态，host 侧恒为通配符 `%`（OpenXDB 账号模型只有用户名，无「用户@主机」维度，见 `GRANT` 语法），因此 `user@localhost`、`user@10.0.0.5` 等按主机区分的展示不会出现；未鉴权降级身份（用户名为空串）显式展示为 `guest@%`，不伪装成 `root`、也不返回空串。
- **与 MySQL 的差异**：① `CURRENT_USER()` 不区分「认证账号」与「当前生效账号」，与 `USER()` 恒等；② `SYSTEM_USER()` 无独立系统账号概念，等同于 `USER()`；③ 返回值固定字符串，`mysql.user` / `information_schema` 侧不因此新增字段。
- **不支持的场景**：仅支持**投影位置的无参调用**。`WHERE`/`HAVING`/`ORDER BY` 表达式中的 `DATABASE()`、带参形式 `USER(x)`（解析期报 `expected select column` / `unsupported scalar function`）、以及 `SELECT database` 这种无括号写法（`DATABASE`/`USER` 是词法关键字，仍按原 `expected select column` 报错，不放宽为列标识符）均不生效。
- **查询缓存**：返回值随会话身份与当前库变化，含上述函数的 `SELECT` **不进入 M9 查询缓存**（缓存键只有规范化 SQL 文本，跨会话复用会串号）。
- **建议**：以 `DATABASE()` 做库探测的 ORM/客户端可直接使用；需要「库是否已选中」的严格判定时，请改用 `SHOW TABLES` 的行为或应用层状态，不要依赖 `DATABASE() IS NULL`。

### 1.10 条件表达式树（`WHERE` / `HAVING` / `CASE WHEN` 逻辑组合）边界

- **限制描述**：v2.1.3 W3 把 `WHERE` 从「全 `AND` 平面」升级为条件表达式树；W3 后续把同一套条件树解析与求值设施泛化复用到 `HAVING` 子句与 `CASE WHEN` 分支条件（条件树递归下降解析器抽为 `parseCondTree` 并按叶子解析器注入，`HAVING` 叶子由 `parseHavingCond` 解析、保留以聚合函数为左操作数的能力，`CASE WHEN` 叶子复用 `parseCond`）。`WHERE` 支持 `OR`、`NOT`、括号嵌套条件组，优先级 `NOT` > `AND` > `OR`，括号最高；支持 `IS NULL` / `IS NOT NULL`、前置 `NOT`，以及否定谓词形态 `NOT IN` / `NOT LIKE` / `NOT BETWEEN` / `NOT EXISTS`；`BETWEEN a AND b` 内部的 `AND` 属谓词自身，不参与布尔解析，可与外层 `AND` / `OR` 任意组合。求值按 SQL 三值逻辑：比较遇 `NULL` 得 `UNKNOWN`，`OR` / `AND` / `NOT` 按标准真值表传播，出口只在 `TRUE` 放行。纯 `AND` 条件仍以 `Where.Conds` 平面表示，行为与旧版一致；含 `OR` / `NOT` / 嵌套时 `Conds` 退化为叶子快照，仅供应遍历收集（子查询预计算、列引用收集、触发器/视图重写）使用，不再具备「合取式」语义。`HAVING` 与 `CASE WHEN` 分支条件现已同样支持 `OR` / `NOT` / 括号嵌套：`HAVING` 的逻辑节点在组级求值（`havingMatchWhere` / `havingMatchNode`，纯 `AND` 仍走历史短路循环、顺序不变），`CASE WHEN` 分支条件复用 `matchWhereRelCached` 的行级树求值（`evalCaseRel`）。需注意 `HAVING` 与 `CASE WHEN` 的单条件求值本身是二值语义（比较遇 `NULL` 视为「不成立」而非 `UNKNOWN`），其 `NOT` 按布尔取反：某行 `x` 为 `NULL` 时 `HAVING NOT (x > 1)` 为真，而等价 `WHERE NOT (x > 1)` 因 `UNKNOWN` 被过滤。仍未覆盖：`information_schema` 虚拟表条件含 `OR` / `NOT` 时显式报 `information_schema: OR/NOT conditions are not supported yet`；关联（correlated）`EXISTS` 子查询的外层列绑定已于 v2.2.0 W9 落地（`TC-QRY-107`）：子查询内列引用先在内层作用域解析、解析不到时回退绑定外层查询的当前行，支持 `WHERE` 条件树与 `JOIN ON` 中的限定形式外层引用，算术表达式叶子与函数实参叶子同样生效；裸列名的外层回退需读表元数据，本实现按内层语义处理（内层无该列仍报 `unknown column`）；关联引用出现在子查询投影 / `GROUP BY` / `HAVING` / `ORDER BY` 时不处理，执行期报 `unknown column`；多层嵌套关联只绑一层，`IN` 子查询的关联绑定仍未实现；关联 `EXISTS` 按外层行逐行执行（复杂度 O(外层行数 × 子查询代价)），大表应改写为 `JOIN`；跨分片关联子查询不静默降级。
- **影响**：非平面条件下的优化一律放弃——点查（`pkCondPlan`）、二级索引范围（`indexLookup`）、物化视图增量刷新、`EXPLAIN` 访问路径估算均退化为全表扫描 + 树求值，大表上 `OR` 的代价可能明显高于等价的 `AND` 组合；`EXPLAIN` 对非平面条件统一报全表扫描口径。视图 `WITH CHECK OPTION` 在定义含 `OR` / `NOT` 时按完整条件树校验（拷贝时叶子重新绑定到规范化后的条件副本），不会因条件树与叶子快照分离而放过越界写入；物化视图定义含 `OR` / `NOT` 时增量刷新把主键等值条件以 `AND` 节点并入条件树，不写入叶子快照。`information_schema` 与关联子查询的拒绝均为显式报错，不会静默返回错误行集。`HAVING` 与 `CASE WHEN` 的条件树不引入新的优化降级：二者本就不具备索引下推能力（`HAVING` 是聚合/组级过滤，`CASE WHEN` 是投影期逐行求值），非平面条件下每行多出的是节点遍历开销，量级与条件数同阶；无聚合 `HAVING`（等价行过滤）在非平面下同样逐行树求值，聚合调用检查提前到过滤前一次性扫描叶子快照，报错口径不变。
- **建议**：能用 `AND` 表达的谓词保持 `AND`（继续走点查 / 索引下推）；大表上需要 `OR` 时优先改成两次查询在应用层合并，或确认全表扫描代价可接受；`OR` 各分支即使都能命中同一索引列，当前版本仍退化为全表扫描。需要 `HAVING` / `CASE WHEN` 内的 `OR` 时可直接书写，但若该列可为 `NULL` 且要求与 `WHERE` 一致的三值取反语义，请显式补 `IS NULL` 分支（如 `NOT (x > 1) OR x IS NULL`），不要依赖 `NOT` 自动吞掉 `NULL` 行。关联子查询改写为 `JOIN` 或两次查询（子查询内不要引用外层表列）。

### 1.11 列级约束与列属性（`AUTO_INCREMENT` / `UNIQUE` / `DEFAULT`）边界

- **限制描述**：v2.1.3 W2 补齐 `CREATE TABLE` 列级 `AUTO_INCREMENT`、`UNIQUE`、`DEFAULT` 三项列属性。列尾属性统一由 `parseColumnTail` 解析，支持 `NOT NULL` / `NULL` / `AUTO_INCREMENT` / `PRIMARY KEY` / `UNIQUE [KEY]` / `DEFAULT <字面量>` / `REFERENCES` / `COMMENT` / `COLLATE|CHARSET` / `ON UPDATE`，可任意串联、顺序不限。`DEFAULT` 接受数字、字符串、`NULL`（等同未声明，缺省仍按类型零值）、`CURRENT_TIMESTAMP[(n)]` / `NOW()`（插入期求值为当前时间）；`DEFAULT (expr)` 形式跳过括号内容并按「未声明」处理。列级 `UNIQUE` 在建表时物化为唯一索引 `uniq_<col>`（重名自动加数字后缀，已有覆盖同列的唯一索引则跳过），唯一性校验与索引维护完全复用既有 `IndexMeta.Unique` 路径。缺省列填充优先级为 `AUTO_INCREMENT` → `DEFAULT` → 类型零值，`DEFAULT` 只在插入语句未提供该列时生效。`AUTO_INCREMENT` 首次分配时扫表取该列 `max+1` 作为初值，此后进程内内存计数器单调递增，显式写入更大值时推进计数器，避免后续回落到已占用值。仍未覆盖：自增仅支持单列且只在缺省插入时分配（显式写 0 / 负值按显式值落盘）；`DEFAULT` 不支持任意表达式与函数（`CURRENT_TIMESTAMP` / `NOW()` 除外）；`ALTER TABLE ... ADD COLUMN` 暂不接 `DEFAULT` / `UNIQUE` 列属性（见 `TC-DDL-110`）；自增计数器键为「表名 + 列名」不含库名，跨库同名表共享同一计数器。
- **影响**：自增计数器按表名而非「库 + 表」隔离，跨库同名表的自增列会共用一条计数器——只会跳号，不会分配出重复值（唯一性由主键/索引校验兜底）；进程重启后首次分配重新扫表取 `max+1`，不依赖持久化计数器，因此重启不会回落到历史值。同一行在 `INSERT` 路径中的缺省填充只执行一次（补齐为全列后再进入行处理），不因 `INSERT ... SELECT`、触发器快照等二次 `buildRow` 造成跳号。`SHOW CREATE TABLE` 回显 `AUTO_INCREMENT` 与 `DEFAULT <字面量>`；`information_schema.columns` 新增 `COLUMN_DEFAULT` 与 `EXTRA` 两列，`COLUMN_KEY` 在本列被唯一索引覆盖时报 `UNI`。
- **建议**：需要严格连续无跳号请勿依赖 `AUTO_INCREMENT`（显式写入更大值、跨库同名表共享计数器都会造成空洞）；多列组合唯一约束请用表级 `UNIQUE KEY (a, b)`；需要动态表达式默认值（如 `DEFAULT (uuid())`）时在应用层显式写入；给存量表补列属性请走 `ALTER TABLE` 的已支持子集，`DEFAULT` / `UNIQUE` 待 `TC-DDL-110` 落地后再用。

### 1.12 列类型白名单（MySQL 常用类型声明）边界

- **限制描述**：v2.1.4 W1 把列类型声明从六种字面量（`INT` / `TEXT` / `STRING` / `DATE` / `DECIMAL` / `BLOB`）扩展为一套集中归一的别名白名单，`CREATE TABLE`、`ALTER TABLE ... ADD COLUMN`、`ALTER TABLE ... MODIFY` 三条解析路径共用同一份归一逻辑与同一套精度参数解析：`BIGINT` / `SMALLINT` / `TINYINT` / `MEDIUMINT` / `BOOLEAN` / `BOOL` → `INT`；`VARCHAR` / `CHAR` / `STRING` / `JSON` / `CLOB` → `TEXT`；`DATETIME` / `TIMESTAMP` → `DATE`；`FLOAT` / `DOUBLE` / `REAL` / `NUMERIC` → `DECIMAL`；`BINARY` / `VARBINARY` → `BLOB`，类型名大小写不敏感。精度参数 `(n)`、`(p,s)` 三路一致接受，`DECIMAL` 小数位仍受 `[0,12]` 校验。声明兼容**不等于**新增内核存储类型：归一后仍只有上述五种存储类型，`information_schema.columns.DATA_TYPE`、`SHOW CREATE TABLE` 回显与 CSV / JSON 导出均呈现**归一后的内核类型**，不保留原始 MySQL 类型名与显示宽度；`BIGINT` 不校验 64 位取值范围，`FLOAT` / `DOUBLE` 不按浮点存储而由 `DECIMAL` 定点承载（精度受 `maxDecScale` 约束），`DATETIME` 的时分秒在 `DATE` 存储中被截断为日期部分，`JSON` 列不在写入期校验文档合法性（仅在 JSON 函数求值时校验）。
- **影响**：声明兼容降低 MySQL 语法迁移成本，但类型语义按内核能力降级——需要毫秒级时刻、浮点科学计数范围或超过 12 位小数的场景，写入后取值与 MySQL 不一致（时刻截断、浮点转定点舍入）；依赖 `COLUMN_TYPE` / `DATA_TYPE` 做类型反射的工具会看到归一后的类型而非原始声明。
- **建议**：需精确保留时刻时用 `TEXT` 存 ISO 字符串（或冗余 `DATE` 列供范围过滤）；浮点列如需保证精度，直接声明 `DECIMAL(p,s)` 并显式指定小数位；`JSON` 列在应用层完成合法性校验，写入前用 `JSON_VALID` 断言；迁移上游 MySQL 表结构时按上述映射核对降级影响，不要假定类型名兼容即语义等价。
- **修复记录**：本轮关闭 `TC-DDL-101`（`BIGINT`）、`TC-DDL-102`（`BOOLEAN`）、`TC-DDL-103`（`FLOAT`）、`TC-DDL-104`（`DOUBLE`）、`TC-DDL-105`（`DATETIME`）、`TC-DDL-106`（`JSON`）与 `TC-DDL-110`（`ALTER ... ADD COLUMN` 带长度路径未复用类型归一）；回归用例见 `pkg/sql/ddl_w1_type_test.go`（`TestTypeWhitelistCreate` / `TestTypeWhitelistRoundTrip` / `TestTypeWhitelistAlter` / `TestTypeWhitelistReject` / `TestTypeWhitelistCaseInsensitive`）。
### 1.13 列清单展示（`DESCRIBE` / `SHOW COLUMNS`）边界

- **限制描述**：v2.1.4 W5 起支持 `DESCRIBE <t>` / `DESC <t>` / `SHOW [FULL] COLUMNS|FIELDS FROM|IN <t>` / `EXPLAIN <t>`，四个入口共用同一 AST 与同一执行路径，输出列固定为 `Field | Type | Null | Key | Default | Extra`（MySQL 顺序）。取值口径：`Type` 为内核归一类型原文大写并回放精度参数（`VARCHAR(32)` → `TEXT(32)`、`DECIMAL(12,2)` → `DECIMAL(12,2)`），与 §1.12 及 `SHOW CREATE TABLE` 同一事实源，不保留原始 MySQL 类型名与显示宽度；`Null` 主键列为 `NO`、其余列为 `YES`，与 `information_schema.columns.IS_NULLABLE` 同口径（内核尚无 NULL 语义，该列仅作展示兼容，不代表非主键列可写入 NULL）；`Key` 取 `PRI`（含复合主键成员）/ `UNI`（单列唯一索引，含列级 `UNIQUE`）/ `MUL`（其余索引成员）；`Default` 回放列级 `DEFAULT` 字面量（数值不带引号、其余带引号；`CURRENT_TIMESTAMP` 回放为关键字），未声明时返回 SQL NULL（不是字符串 `NULL`）；`Extra` 仅 `AUTO_INCREMENT` 列返回 `auto_increment`。
- **影响**：`DESCRIBE` 只读表元数据、不扫行数据、不改元数据；不支持 MySQL 的 `DESCRIBE <t> <col>` 单列形式、`DESCRIBE <SELECT>` 与 `SHOW COLUMNS` 的 `LIKE` / `WHERE` 过滤子句；表不存在返回 `table not exists: <t>`，与 `SHOW CREATE TABLE` / `SHOW INDEX` 同一错误口径；复合唯一索引的成员按 MySQL 口径回落为 `MUL`（只有单列唯一索引为 `UNI`）。
- **建议**：需按列名过滤时在应用层筛结果集，或直接查 `information_schema.columns`（带 `WHERE` 条件）；需要原始 MySQL 类型名（如 `BIGINT` / `VARCHAR(32)`）请在应用侧维护映射表，内核一律回放归一后的类型。

### 1.14 内置标量函数族边界
- 限制：v2.1.4 W4起注册字符串/数值/NULL/时间/类型转换五族带参标量函数，与JSON函数族共用Expr.Fn求值入口（scalar_func.go的evalFuncCall）。
- 已支持：CONCAT、UPPER/UCASE、LOWER/LCASE、LENGTH/OCTET_LENGTH、CHAR_LENGTH/CHARACTER_LENGTH、SUBSTR/SUBSTRING、TRIM/LTRIM/RTRIM、REPLACE、ROUND/CEIL/CEILING/FLOOR、ABS/MOD/POWER、IFNULL/COALESCE/NULLIF、CAST、NOW/CURRENT_TIMESTAMP/CURDATE/CURRENT_DATE、CONNECTION_ID。
- 影响：TRIM仅按半角空格裁剪，TRIM(BOTH/LEADING/TRAILING ... FROM ...)未支持；CAST目标类型收敛到内核五类型（INT/TEXT/DATE/DECIMAL/BLOB），CHAR(n)长度语义与SIGNED/UNSIGNED完整整数族未支持，非法数值前缀按0处理；ROUND整数位结果落INT、其余落DECIMAL，MOD/POWER按DECIMAL默认4位小数，POWER非有限值或超出int64缩放返回NULL；NOW/CURDATE/CONNECTION_ID按会话或时钟求值，出现在投影列时不进入M9查询缓存；CONNECTION_ID由执行入口惰性分配、进程内单调递增，未经执行入口的会话返回0。
- 建议：需精确小数位用DECIMAL列或CAST(x AS DECIMAL(p,s))；按字节计长用LENGTH、按字符计长用CHAR_LENGTH；会话标识可用CONNECTION_ID但不可跨进程持久化依赖。

### 1.15 `SHOW STATUS` 与 `SHOW PROCEDURE STATUS` 边界
- 限制：v2.1.4 W6起支持`SHOW [GLOBAL|SESSION] STATUS [LIKE '<pattern>']`与`SHOW PROCEDURE STATUS [LIKE '<pattern>']`。
- 已支持：`SHOW STATUS`输出`Variable_name`/`Value`两列，行按变量名字典序稳定输出，取值与`SHOW STATS`/Prometheus导出同源（连接数、SQL总量、慢查询、表数、提交/回滚、查询缓存命中/未命中、region数、binlog位点、存储字节数、会话连接ID）；`SHOW PROCEDURE STATUS`输出MySQL标准11列`Db`/`Name`/`Type`/`Definer`/`Modified`/`Created`/`Security_type`/`Comment`/`character_set_client`/`collation_connection`/`Database Collation`，与M15-3的`SHOW PROCEDURES`（`procedure`/`params`/`statement`）并存。
- 影响：内核无会话级独立状态变量表，`GLOBAL`与`SESSION`返回同一结果集，作用域仅作语法兼容；状态变量为OpenXDB自有子集，MySQL的数百个`Innodb_*`/`Ssl_*`/`Performance_schema`等变量未提供，客户端按缺失变量判存需回退；两条`SHOW`的`LIKE`仅支持`%`/`_`通配，`WHERE`扩展条件未支持；过程目录为全库共享键（`m:procedures`），`Db`列取会话当前库（空库回退`default`）、`Definer`取当前会话账户，`Created`/`Modified`自W6起按UTC记录，W6之前写入的存量过程目录该两列为`NULL`（不做回填推断），`Comment`恒为空串。
- 建议：跨版本一致的监控口径以`SHOW STATS`或Prometheus导出为准，`SHOW STATUS`主要用于MySQL客户端连通性与能力探测；过程清单用`SHOW PROCEDURE STATUS`对接Navicat/mysqldump等客户端，查看过程参数与过程体仍需`SHOW PROCEDURES`。

### 1.16 跨节点 `ORDER BY` 排序键（`SortSpec`）边界
- 限制：v2.1.4 W6起，分布式排序下推的`SortSpec`必须携带排序列类型信息（`Kind`）与`DECIMAL`定点小数位（`Scale`）；`Scale`由`pkg/sql/orderlimit.go`的`sortColumnScale`按列定义归一（`DECIMAL(p,s)`取`s`，缺省或越界回退内核默认4位），非`DECIMAL`列恒为0。
- 影响：W6之前`execDistributedOrder`构造`SortSpec`未传`Scale`，远端`decSortScaled`以`scale=0`解析形如`12000.00`的排序键直接报错`DECIMAL too many fractional digits`，而旧`sortRowLess`在比较函数内吞掉该错误并返回`false`，排序退化为物理键序，远端只按物理序下发窗口行，coordinator 再归并截断 —— 表现为`ORDER BY <DECIMAL列> LIMIT/OFFSET`在跨节点场景静默返回错误行（真机套件`TC-DML-022`即该形状）。W6改为排序键一次性预解析（`sortRowsBySpec`/`sortKeyLess`）：键解析失败立即返回错误，键类型失配（如`TEXT`排序列取到非字符串）同样报错，不再静默错序；`NULL`键按MySQL语义排序（升序最前、降序最后），等键保持物理序稳定。
- 建议：排序键解析失败此前会静默返回错误结果，升级后同一查询将显式报错，若客户端曾依赖“有结果即可”的行为需按新报错调整；`DECIMAL`排序列建议显式声明精度`(p,s)`，避免落默认4位小数口径；跨节点分页结果一致性以`pkg/db`用例`db_v214w6_decimal_orderlimit_test.go`与`pkg/cluster`用例`v214w6_sort_spec_test.go`为准。

### 1.17 集合运算（`UNION` / `UNION ALL`）边界
- **限制描述**：v2.2.0 W7 落地顶层集合运算，`SELECT ... UNION [ALL|DISTINCT] SELECT ...` 支持任意多段左结合书写，每段可为常量投影或单表 `SELECT`（含 `WHERE` 条件树、`JOIN`、聚合、`ORDER BY` 段内排序）；`UNION` 与 `UNION DISTINCT` 等价（整行去重），`UNION ALL` 保留重复。实现落点：`pkg/sql/ast.go` 的 `SelectStmt.Unions []UnionArm`（`UnionArm{Select, All}`）、`pkg/sql/parser.go` 的顶层 UNION 链解析（尾段 `ORDER BY` / `LIMIT` / `OFFSET` 提升到根语句，仅对合并后的结果集生效）、`pkg/sql/union.go` 的 `execUnionSelect`（在 `execSelect` 入口按 `len(s.Unions) > 0` 前置分派）。输出列名取第一段，`ColTypes` 各段一致才保留，否则置未知类型。去重键复用递归 CTE 的 `rowDedupKey`（`pkg/sql/cte_recursive.go`）。两侧列数不一致报 `The used SELECT statements have a different number of columns`。递归 CTE 内部的 `UNION` 仍由 CTE 解析独占（`inCTE` 计数包裹），不会被顶层 UNION 抢走。
- **影响**：集合运算是**先物化后合并**——每段独立执行得到完整行集，再逐段合并去重，不做流式管道、不做跨段谓词下推，因此内存占用与「各段行数之和」同阶（`UNION ALL` 为结果总行数，`UNION` 另加去重集合的开销，宽表 / 大文本列成本更高），无法在段内 `LIMIT` 提前收敛。顶层 `ORDER BY` 在合并后才执行，不能借用任一段的索引有序性（段内 `ORDER BY` 与顶层 `ORDER BY` 是两件事，前者只决定该段输出顺序、合并后不再保留）。段内聚合与 `GROUP BY` 各自独立求值，不是跨段的全局聚合。跨分片场景下每段都走完整 region 路由与分布式读，段数越多网络往返越多。`EXPLAIN` 展示按根段 + 各段分别输出。
- **建议**：把 `UNION` 两端能用 `WHERE` 区分开的行尽量在段内过滤干净（集合运算不在段间做谓词下推，外层条件不会下推到各段）；确认「无需去重」时一律用 `UNION ALL`，省掉整行去重开销；需要最终顺序时把 `ORDER BY` 写在最后一段之后（顶层位置），不要把期望寄托在段内排序上；列类型不一致的段建议显式 `CAST` 统一；段数多、单段结果大的场景优先改写成单段 `WHERE ... OR ...` 或应用层合并。

### 1.18 `ORDER BY` 表达式与多键排序边界
- **限制描述**：v2.2.0 W7 起 `ORDER BY` 从「仅接裸列名」升级为「接任意标量表达式」，并支持多键：`OrderBy` 新增 `Expr *Expr`，`SelectStmt` 新增 `OrderBys []OrderBy`。解析侧新增 `parseOrderByItem()`——先按裸列引用尝试，若后继 token 不属于 `, EOF ; ) ASC DESC LIMIT OFFSET FOR UNION` 则回退并按 `parseExpr()` 解析表达式，因此 `sal*2`、`age % 10`、`sal-age`、标量函数调用、`CASE WHEN` 等写法均可用。执行侧新增 `pkg/sql/order_expr.go`：`sortRowsByOrderKeys` 预计算每行排序键后 `sort.SliceStable` 多键稳定排序，`orderRowsByItems`（Rel 路径）/ `orderMetaRows`（旧单表、meta 路径）统一入口，`sortGroupResult` 支持表达式键 / 分组键 / 输出列三类聚合排序键，`finishSelect` / `finishRel` 均已改接多键。索引有序快路径、单列索引快路径、`DISTINCT` 相邻去重、分布式排序 / Top 下推均在 `pkg/sql/order_index_fastpath.go` 加 `Expr != nil` 守卫，表达式项一律不走索引有序假设。v2.2.0 W8 起 `ORDER BY` 允许直接书写聚合函数——`ORDER BY SUM(sal)`、`ORDER BY COUNT(*)`、`ORDER BY SUM(sal)*2`、聚合键与普通列键混排多键均可，解析侧不再走 `parseColumnRef()` 的聚合守卫，而是把聚合节点原样挂进 `OrderBy.Expr` 交由执行侧求值。无 `GROUP BY` 的语义按「隐式单组」处理：`SELECT` 列表含聚合、`ORDER BY` 含聚合时按全表单组求值（`SELECT SUM(sal) FROM t ORDER BY COUNT(*)` 正常返回 1 行）；`SELECT` 列表不含聚合却在 `ORDER BY` 使用聚合（`SELECT name FROM t ORDER BY SUM(sal)`）按 SQL 语义非法，返回 `aggregate function in ORDER BY requires GROUP BY`，不再退化成 `unsupported JSON function` 之类实现细节报错。源码见 `pkg/sql/order_expr.go` 的 `exprHasAggFunc` / `orderByHasAggFunc` / `selectListHasAgg` / `dropAggOrderByItems`，守卫插在 `execSelectRel` 入口。仍未覆盖：`information_schema` 虚拟表上的表达式 `ORDER BY` 显式报错；按序号 / 别名定位输出列的 `ORDER BY 1` 形式未单独适配；表达式排序不能下推到 region（见 §1.16 的 `SortSpec` 仅带列 `Kind` / `Scale`）。
- **影响**：表达式排序键在**每行求值一次后缓存**，比较阶段不再重复求值（`sort.SliceStable` 比较器只比已算好的键），因此代价是「行数 × 表达式数量」一次求值 + `n log n` 次键比较，与表达式复杂度同阶。排序键求值出错立即返回错误（不再静默退化为物理序）。表达式项使索引有序性、`DISTINCT` 相邻去重、分布式排序下推全部失效——这类查询退化为在 coordinator 侧全量取回并内存排序，大结果集会显著增加内存与网络开销；`LIMIT` 仍能在排序后截断，但无法像索引有序路径那样提前停止扫描。多键排序为稳定排序，等键行的相对顺序保持输入物理序。聚合结果集的表达式键另有一处实现约束：排序键按「分组结果原始行下标」预计算，比较器必须经下标序列还原原始行再比较（`sortGroupResult` 现按 `idx` 序列排序后重排 `res.Rows`）；若直接用切片位置索引预计算表，首次交换后键序与行内容即错位，表现为静默乱序（2026-12-03 真机 v1.5 首轮回归的 `TC-QRY-113` 即此因，已修复并补 `TestV220W7OrderByExprAggPerm` 回归）。
- **建议**：能用裸列表达的排序保持裸列（继续命中索引有序与分布式排序下推）；表达式排序尽量配合强选择性 `WHERE` 把参与排序的行数压下来，或在应用层排序；小结果集上的复杂表达式排序可直接使用，大表上优先考虑把表达式结果冗余为独立列再排序（当前不支持表达式索引）；多键排序请把区分度最高的键放在最前面，减少后续键比较次数。

### 1.19 用户变量会话语义边界

- **语义口径（v2.3.0 W13-1 起）**：用户变量（`@v`）按连接隔离，跨连接不可见；未设置的变量在表达式里读取报 `user variable not set`（`TC-SES-101` / `TC-PROC-114` 已按此口径转 FAIL 断言）；变量名大小写不敏感（键统一补 `@` 前缀并转小写）；`SET @v = <小数/指数>` 保真，整数落 `INT`、小数落 `DECIMAL`，不再被整数解析吞成 `0`；`SELECT @a + 1` 等表达式可正常求值（`execSelect` 入口统一 `resolveSelectColumnVars`）。
- **边界**：用户变量只存在于连接生命周期内，断连即丢，无持久化与跨节点同步（写转发不携带会话变量）；`SHOW` 类语句没有用户变量回显段（无 `SHOW VARIABLES` 用户变量区）；`PREPARE` 实参按调用时取值，不做绑定期捕获；变量值类型仅覆盖 `INT` / `DECIMAL` / `TEXT` / `BLOB` / `NULL`，无独立的时间类型变量。

### 1.20 按库寻址残留（跨库同名对象）

- **已覆盖（v2.3.0 W14-2 起）**：`SELECT` 主路径与派生查询路径（排序 / 分布式 JOIN / 半连接 / 子查询路由）统一按 `(库, 表)` 寻址（`pkg/sql/db_addr.go`）；`SHOW INDEX` / `SHOW CREATE TABLE` / `EXPLAIN` 同步按库解析；外键新增 `RefDB` 字段，支持 `REFERENCES db.tbl`，`DROP TABLE` / `DROP DATABASE` 会联动解绑跨库外键（`unbindForeignKeysTo`）。
- **已覆盖（v2.4.0 W16-1 起，视图/物化视图与剩余裸名调用）**：`ViewMeta` 新增 `DB` 字段，视图按 `(库, 视图名)` 寻址——不同库可建同名视图，`CREATE VIEW` / `OR REPLACE` 判重、`DROP VIEW`、`SHOW VIEWS`、循环引用检测与依赖校验全部按库匹配，`CREATE VIEW` / `DROP VIEW` 支持 `db.view` 限定名。视图展开出的子查询携带视图创建库（`SelectStmt.DB`），定义内未限定表引用绑定视图库而非查询会话当前库，因此跨库读视图不再串用同会话库同名表；可更新视图写回按视图所属库定位基表（`viewBaseQualified`）。`trigger.go`、`matview*.go`、`csv.go`、`mysqldump_import.go`、`sharding.go`、`ddl_describe.go`、`backup.go` 中残留的裸名 `findTable` 调用已改为 `lookupTableInStmt` / `findTableInDB`，WHERE 条件里显式 `db.tbl` 与 `USE db` 两条路径一致按库解析。回归见 `pkg/sql/view_dbaddr_v240_test.go`。
- **已覆盖（v2.4.0 W16-2 起，物化视图依赖与变更集）**：`MatViewMeta` 新增 `DB` 字段，`Deps` 元素统一为规范键 `库.表名`，dirty 键由裸名改为 `m:mv_dirty:<库>.<表名>`。依赖收集（`collectMatViewDeps`）、依赖集合缓存（`buildMVDependencySet`）、DML 跟踪判定（`tableTrackedByMVs`）、变更记录（`recordMVDirtyKeys` / `markMVDirtyOverflow`）、失效检测与增量读取（`loadMVDirty` / `loadMVDirtyByKey`）、压缩清理（`maybeCompactMVDirty`）全部按 `(库, 表)` 读写，`INSERT` / `UPDATE` / `DELETE` / `DROP TABLE` / `ALTER TABLE` 补上解析后的 `refDB`。跨库同名基表各自维护独立变更集，a 库写入不再驱动 b 库物化视图刷新，增量重算也不会读错行集。同时修复定义失真的隐性缺陷：创建初始快照与刷新重算改用 `cloneSelect` 克隆体执行，`execSelect` 就地剥库前缀不再污染持久化定义。回归见 `pkg/sql/matview_dbaddr_v240_test.go`。
- **已覆盖（v2.4.0 W16-3 起，存量条目库归属迁移）**：新增 `REPAIR VIEW OWNER [TO|FOR|IN] <db>`，把 `ViewMeta.DB` / `MatViewMeta.DB` 为空的存量条目归属到指定库（`repairViewOwner`，冲突预检先于修改，失败不留半迁移；物化视图影子表联动迁移）。只处理 `DB` 为空的条目，显式归属的条目跳过，可重复执行。目标库必须是已存在的库（`default` 恒存在）。回归见 `pkg/sql/view_owner_repair_internal_test.go` 与 `pkg/sql/view_owner_repair_v240_test.go`。
- **仍存在的边界**：`MatViewMeta.DepMVs`（物化视图间依赖）仍存**裸名**——物化视图名称空间当前全局唯一，暂无歧义，若将来支持跨库同名物化视图需一并改为 `库.名`；`REFRESH MATERIALIZED VIEW` 仍按裸名定位物化视图（同上限制）；`REPAIR VIEW OWNER` 是**单节点**目录修复操作，只改写本地 `m:views` / `m:matviews` / `m:tables` 并随事务落盘，不做 DDL 广播——多节点集群需在每个持有该目录的节点上分别执行（跨节点目录一致性由 W18 统一治理）；`ViewMeta.DB` / `MatViewMeta.DB` 为空的存量条目按 `default` 库归属，非 default 库中早期创建的视图与物化视图升级后需执行一次 `REPAIR VIEW OWNER <库名>` 或重建；`default` 库的旧裸名 dirty 键在读取时回退兼容、写入时自动迁移，非 default 库的旧键（v2.4.0 之前未产生）不再兼容。
- **建议**：多库场景下为同名对象显式加库前缀（`db.tbl` / `db.view`）；升级到 v2.4.0 后，若历史非 default 库中存在 v2.4.0 之前创建的视图，执行 `REPAIR VIEW OWNER <库名>` 补归属，并用 `SHOW VIEWS` 核对归属结果。

### 1.21 存储函数 `CREATE OR REPLACE` 语义边界

- **限制描述（v2.4.0 W17-1 起）**：`CREATE OR REPLACE FUNCTION` 已支持。命中同名函数时**整体覆盖**定义——参数列表、返回类型、函数体、复合体标记（`ProcedureMeta.Compound`）全部替换，`Created` 时间戳保留、`Modified` 刷新；未命中同名函数时等同普通 `CREATE FUNCTION`；覆盖动作随事务提交或回滚，`SHOW CREATE FUNCTION` / `SHOW FUNCTION STATUS` / 表达式调用立即按新定义生效，被替换的旧签名（如参数个数变化）不再可调用。
- **影响**：升级脚本可以原地改写函数定义，不必 `DROP` + `CREATE`，避免两者之间「函数临时缺失」的窗口；同名存储过程不会被函数覆盖，反之亦然。
- **仍存在的边界**：`OR REPLACE` 只对 `VIEW` 与 `FUNCTION` 开放，`CREATE OR REPLACE PROCEDURE` / `TRIGGER` / `TABLE` 仍报 `expected VIEW or FUNCTION after OR REPLACE`（过程定义更新需 `DROP PROCEDURE` + 重建）；函数与过程共用 `m:procedures` 目录做同名互斥，`CREATE OR REPLACE FUNCTION <与过程同名>` 报 `name already used by a procedure`；`OR REPLACE` 与 `IF NOT EXISTS` 互斥（同时出现报 `IF NOT EXISTS is not allowed together with OR REPLACE`）；函数名沿用目录**精确匹配**（区分大小写）口径，仅大小写不同的同名函数仍各自成为一条；`DETERMINISTIC` / `SQL SECURITY` / `COMMENT` 等特性词仍未持久化，覆盖后一律按默认口径回显。
- **建议**：需要保留历史定义的变更走 `DROP FUNCTION` + `CREATE FUNCTION`（或先导出 `SHOW CREATE FUNCTION`）；升级/迁移脚本改写函数时用 `CREATE OR REPLACE FUNCTION` 可保证函数不出现中间态缺失。回归见 `pkg/sql/func_replace_v240_test.go`。

## 2. 性能边界

### 2.1 协议/解析性能边界（v1.13.0 已落地 P1 并发处理；v1.14.0 落地 P0 只读并行 + P1 组提交定时窗口）

- **限制描述**：v1.3.0 已将全局会话锁消除为会话级细粒度锁，v1.5.0 起 Python/JDBC 驱动支持客户端 pipeline 批量流水线执行；v1.12.0 完成协议解析两项 P1 优化（① 全量对话边界 bufio 读覆层，mysqlConn 外层 bufio.Reader 减少逐字节读系统调用；② COM_QUERY 多语句在线切分执行，splitSQLStatements 安全跳过引号/注释内分号，多结果以 `serverStatusMoreResults=0x0008` 状态位串行返回，单语句行为完全兼容）；v1.13.0 完成服务端多连接并发处理：协议读侧 REPLSession 改造为 reader goroutine 预读 + 有界 channel + 主循环顺序执行，消除单连接逐命令串行读等待，每连接独立 goroutine 使多连接请求可并行进入执行层；会话级隔离保持（connSession 独立 SQL 会话），既有 server/mysqlproto 测试与单节点部署零回归。E5 脚本侧 bench_oltp.py / bench_tpcc.py 事务内语句启用客户端 pipeline 批量发送（整事务一次往返），并新增连接超时防护（--timeout 默认 120s、连接级异常自动重建并计数）。
- **影响**：E5 受控复测（干净数据重置 + 3 轮取中位数，8 连接）：OLTP read 0.40 / write 0.40 / read-write 0.40 TPS（errs=0 / reconnects=0）；TPC-C 5 仓 tpmC 78.00 / tpm_total 164.50（errs=0 / reconnects=0，较 v1.12.0 的 41.00 / 88.50 提升约 90%）。说明：OLTP read 侧仍受引擎聚合/范围查询执行开销制约（SUM/GROUP BY/ORDER BY 范围查询单条约 560ms、COUNT 全表约 580ms、点查约 3ms；SQL 执行层 v1.12→v1.13 零改动，属既有引擎特征），单连接 pipeline 与串行对照无差异证明瓶颈在服务端执行而非网络往返；v1.12.0 记录的 read 1.33 TPS 与当前受控复测不一致，以本次为准。TPC-C 高并发连接超时问题已修复：客户端默认超时提升至 120s 且连接级异常自动重建，3 轮复测 errs=0 / reconnects=0。
- **v1.14.0 更新**：落地 P0 只读 SELECT 并行（REPLSession 批内连续 autocommit 只读 SELECT 经 worker pool 并发执行、按序重组、批尾统一 Flush，开关 `ro_parallel` 默认 on 可回退）与 P1 WAL 组提交定时窗口（SyncUpTo 窗口内合并 fsync，配置 `group_commit_window_ms` 默认 0.5ms、0=关闭回退 v1.13.0 被动攒批）。E6 受控复测（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read 0.43 / write 0.43 / read-write 0.43 TPS（较 v1.13.0 +7.5%），TPC-C tpmC 85.50（较 v1.13.0 +9.6%，3 轮原始 80.00 / 85.50 / 114.50，errs=0）。边界：read 模式仍受引擎聚合/范围查询执行开销制约（执行内核未并行，P3 写语句并行不在 v1.14.0 范围）；组提交窗口对延迟敏感单写事务附加 ≤0.5ms 同步等待（可配 0 关闭）；tpmC 轮 3 出现 114.50 高值，波动来源待查（候选 GC / RocksDB compaction / Python GIL 释放时序）。详见 [docs/experiments/E6_v1140_ro_parallel_wal_groupcommit.md](docs/experiments/E6_v1140_ro_parallel_wal_groupcommit.md)。
- **v1.15.0 更新**：落地 SQL 执行层四项优化——W1 Scan 快路径（txn 无未提交写时快照直透，跳过全量物化+重建排序）、W2 COUNT(*)/COUNT(1) 快速路径（无 WHERE/GROUP 等时走存储层 RangeCounter 逐 region 计数求和）、W3 SELECT 列投影下推（按需解码列，JOIN/子查询/星号保守全列回退）、W4 ORDER BY 索引顺序扫描免排序 + DISTINCT 相邻去重免排序（单列二级索引/主键 + 运行时 O(n) 已序验证）。E5 受控复测（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read 0.38 / write 0.40 / read-write 0.40 TPS（errs=0，与 v1.14.0 持平、无回归），TPC-C tpmC 81.50（3 轮原始 63.50 / 81.50 / 102.00，errs=0，与 v1.14.0 的 85.50 持平）。单语句专项压测（PEP 249 驱动，N=7-9 取中位数，sbtest 10,000 行）：COUNT(*) 全表 **580ms → 5.18ms（约 103-112 倍）**、全表扫描多列 613.51ms（基线 780-900ms，约 1.27-1.47 倍）、全表扫描单列 532.33ms（约 1.47-1.69 倍）、点查 2.09-3.25ms（基线 ~3ms，持平）、范围聚合 525.36ms（基线 ~560ms，约 1.07 倍）；ORDER BY 主键 548.51ms 与 DISTINCT 619.88ms 均与无排序/无去重投影持平（免排序生效），ORDER BY 二级索引 764.39ms 为索引扫描+批量回表开销但免去全量 sort。边界：OLTP 事务级吞吐仍受全局会话锁与单机端侧网络往返制约（个位数 TPS 量级）；ORDER BY 二级索引快速路径在 10k 行量级显示索引+回表开销高于排序收益，仅在更大数据量/索引覆盖场景收益为正；免排序/DISTINCT 相邻去重仅限单列裸列场景，多列/表达式 ORDER BY 仍走原路径。详见 [docs/experiments/E5_standard_bench_alignment.md](docs/experiments/E5_standard_bench_alignment.md)。
- **v1.17.0 更新**：落地显式事务写路径优化三项——D1.1 UPDATE 快照刷新锁外化（`snapshot_lock_external`，显式事务 UPDATE 锁内快照刷新移到锁外，对齐 C2 Begin 锁外化同型改造）、D1.2 autocommit 写 pipeline 深化（`write_pipeline` 默认 off 可热切换，写语句接入连接内 pipeline，减少端侧逐条往返）、D1.3 WAL 组提交主动定时窗口（`group_commit_active_window` 默认 off 回退 v1.16.0 C1 单等待者免窗口，写密集下主动定时刷新合并 fsync，降低 fsync 次数与写放大；不影响 WAL 重放 / 崩溃恢复 / 复制 2PC 顺序）。E5 受控复测（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read **11.85** / write **12.03** / read-write **12.40** TPS（QPS 165.90 / 48.13 / 223.20，errs=0 / reconnects=0），较 v1.16.0（read 10.37 / write 8.33 / read-write 8.15 TPS，QPS 145.13 / 33.33 / 146.70）**write QPS +44%、read-write TPS +52%、read 无回归 +14%**；TPC-C 5 仓 tpmC **776.00** / tpm_total 1720.50（3 轮原始 810.00 / 679.50 / 776.00，errs=0，较 v1.16.0 的 254.00 / 581.00 提升约 3.0-3.1 倍）。**达成 D1 验收目标：write QPS 中位 ≥40（48.13）、TPS write ≥9（12.03）、tpmC ≥300（776.00），其余指标无回归、errs=0 / reconnects=0**。边界：write 模式已脱离吞吐下限（单轮最低 QPS 41.00 仍高于 v1.16.0 中位 33.33）；TPS/QPS 仍受全局会话锁与单机端侧往返制约，数值为单机端侧功能基准；所有优化均有独立 feature flag 可灰度回退。详见 [docs/experiments/E5_standard_bench_alignment.md](docs/experiments/E5_standard_bench_alignment.md)。
- - **v1.17.0 D6 更新**：落地备库常驻读服务（`openxdb replica --mysql-port <port>`，D6.1）与只读强制（D6.2，写语句按 `isWriteStmt` 白名单拒绝）。并发模型：复制应用以 `f.mu` 串行写存储，读路径经 `ReadBarrier` 以 `AppliedLSN` 为界对齐后快照读，存储原子批次 + 快照隔离保证无半批次可见；读侧仅短临界区等待当前批次，不阻塞后续复制、无死锁。边界：备库读可见性以查询开始时的 `AppliedLSN` 为界（随后到达的复制批次不影响当前查询）；复制应用仍为单 goroutine 串行（吞吐上限与主端 binlog dump 速率相关）；备库写入被拒绝，仅支持读。专项回归 6 项验收全通过（常驻查询 / 写拒 / 滞后窗口 / 崩溃恢复二次重启 / 全仓 build+test 全绿 / 主端无回归），详见 [docs/experiments/D6_replica_resident_read.md](docs/experiments/D6_replica_resident_read.md)。
**v1.17.0 D2 回退记录**：D2 会话锁与调度精细化（D2.1 session lock granularity split + D2.2 read-parallel in write txn）因并发伸缩验收未达标（D2.3 复测 16 连接 read TPS 10.80 较 8 连接 11.85 为 -8.9%、read-write 10.28 较基线 12.40 为 -17.1%，未达"16 连接较 8 连接提升 ≥20%"验收目标）已整体回退，恢复 D1 基线行为（等价 cdd62e7）；D2.3 并发伸缩 bench 数据与实验文档（e1ba367）保留作为记录。回退后 E5 受控复测（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read / write / read-write **12.75 / 12.63 / 10.97 TPS**（QPS 178.50 / 50.53 / 197.40，errs=0 / reconnects=0），TPC-C 5 仓 tpmC **709.00** / tpm_total 1568.00，**D1 验收指标复测仍达标（write QPS 中位 ≥40 为 50.53、TPS write ≥9 为 12.63、tpmC ≥300 为 709.00，read / read-write 无回归，errs=0 / reconnects=0）**；全局会话锁制约仍为单机端侧量级。详见 [docs/experiments/D2_3_concurrency_scaling.md](docs/experiments/D2_3_concurrency_scaling.md)。
- **v1.17.0 D5 发版最终复测**：D3 可观测性与诊断闭环（EXPLAIN 节点级耗时/行数估算 + slowlog 阈值区间 TOP N 汇总）与 D4 并发规模与稳定性验证（8 连接写密集 30min 长稳 errs=0、goroutines 恒 2、wal.log 受控 45.6MB、check COUNT 严格等价 2355864；bench 工具参数化）落地。D5 发版前 E5 受控复测（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read / write / read-write **14.15 / 13.40 / 12.60 TPS**（QPS 198.10 / 53.60 / 226.80，errs=0 / reconnects=0），较 v1.16.0（10.37 / 8.33 / 8.15 TPS，QPS 145.13 / 33.33 / 146.70）**write QPS +61%、read-write TPS +55%、read 无回归 +36%**；TPC-C 5 仓 tpmC **774.50** / tpm_total 1746.50（较 v1.16.0 的 254.00 / 581.00 提升约 3.0 倍）。**达成 v1.17.0 验收目标：TPS read ≥11（14.15）/ write ≥9（13.40）/ rw ≥8.5（12.60），QPS read ≥145（198.10）/ write ≥40（53.60）/ rw ≥146（226.80），tpmC ≥300（774.50），errs=0 / reconnects=0**。边界：write 模式已脱离吞吐下限（QPS 中位 53.60，单轮最低 52.87 仍高于 v1.16.0 中位 33.33）；D2 回退后全局会话锁制约仍为单机端侧量级；所有优化均有独立 feature flag 可灰度回退。详见 [docs/experiments/E5_standard_bench_alignment.md](docs/experiments/E5_standard_bench_alignment.md)。
- **v1.16.0 更新**：落地 SQL 执行内核并发模型六项优化——C1 WAL 组提交增强（单等待者免窗口 + 批量刷盘，`group_commit_window_ms` 可回退）、C2 Begin 快照创建锁外化（锁内创建改为锁外，ID/序号仍单调）、C3 ro_parallel 下沉 executor + 显式事务只读并行（`ro_parallel` 默认 on 可回退）、C4 提交应用流水线化/组提交、C5 cgo 扫描拷贝优化（unsafe 边界专项）、C6 连接内语句 pipeline / 快照复用（`snapshot_share`、`pipeline_flush` 独立 flag 默认开）；另落地 **WAL 自动 checkpoint/truncate**（`wal_auto_checkpoint` 默认 on、`wal_checkpoint_interval_ms` 默认 60000、`wal_checkpoint_max_mb` 默认 64；安全位点 safe=min(synced,applied)，截断前 Flush 落 SST，只删已 fsync 且已应用记录；长期运行 wal.log 大小受控、崩溃恢复结果与截断前严格等价，详见 docs/experiments/WAL_auto_checkpoint_truncate.md）。C7 E5 受控复测（每轮 prepare 重置 + 3 轮取中位数，8 连接）：OLTP read **10.37** / write **8.33** / read-write **8.15** TPS（QPS 145.13 / 33.33 / 146.70，errs=0 / reconnects=0），较 v1.15.0（read 0.38 / write 0.40 / read-write 0.40 TPS，QPS 5.37 / 1.53 / 6.30）TPS 提升约 20-27 倍、QPS 提升约 22-27 倍，**达成 v1.16.0 验收目标（TPS≥1.5、QPS≥30）**；TPC-C 5 仓 tpmC **254.00** / tpm_total 581.00（3 轮原始 224.00 / 301.50 / 254.00，errs=0，较 v1.15.0 的 81.50 / 170.50 提升约 3.1-3.4 倍）。边界：write 模式为吞吐下限（QPS 中位 33.33，单轮波动至 29.13 仍满足目标）；所有优化均有独立 feature flag 可灰度回退；TPS/QPS 受全局会话锁与单机端侧往返制约，仍为单机端侧量级。详见 [docs/experiments/C7_e5_controlled_retest.md](docs/experiments/C7_e5_controlled_retest.md)。
- **建议**：将上述数值视为**单机端侧功能基准**，非生产级吞吐承诺；生产负载请先按真实数据量/并发做压测，评估是否需要单机优化或集群扩展。
- **v1.18.0 更新（读路径口径与 D6 结论）**：v1.16.0 SQL 执行内核并发模型优化后 OLTP 升至 read 10.37 / write 8.33 / read-write 8.15 TPS，v1.17.0 写路径优化后达 read 14.15 / write 13.40 / read-write 12.60 TPS、TPC-C tpmC 774.50（口径见 [CHANGELOG](CHANGELOG.md)）。SQL 完整路径当前约 240 QPS（read 17.12 TPS × 14 ops/事务）**不是引擎上限**：同机 RocksDB 裸读 E1 实测 71,003 QPS，热点为 `runtime.cgocall` flat 63.75%、单点 Get 固定开销与调度争用（详见 [docs/storage_engine_selection.md](docs/storage_engine_selection.md) §5/§6）。块缓存调至 256MB 实测 **-1.6% 负收益，已回退**，证明瓶颈在 cgo 往返而非缓存容量。D6.2 已把 routed JOIN 回表与 IN 子查询的逐行/逐值点查改为一次批量读（往返 N→1，N=64 实测 33.3ms → 0.52ms，见 [D6_2 报告](docs/experiments/D6_2_batch_pointget.md)），但单点 Get 固定开销与 cgo 往返成本未消除；跨 region 远端区间聚合（多 `QUERY_REQ` 合并）因需改 ScanRemote 协议，顺延 v1.19.0 与写路径 2PC 请求骨架一并处理（见 [D6_3 评估](docs/experiments/D6_3_snapshot_scan_eval.md)）。边界：以上为单机 8 连接基准口径，非生产级吞吐承诺。
- **v1.18.0 D5 更新（Linux 平台口径与跨平台可比性）**：D5 在 RHEL 9.7 目标机（2 vCPU / 2.8GB / Go 1.22.12 / RocksDB 11.8.1 CGO，源码 HEAD `dac6843`）按与 Windows **完全同口径**（同脚本、8 连接、每轮 prepare 重置、3 轮取中位数）完成受控复测：OLTP read / write / read-write **8.17 / 8.13 / 8.10 TPS**（QPS 114.33 / 32.53 / 145.80），TPC-C 5 仓 tpmC **749.50** / tpm_total 1684.50，14 组采集全部 errs=0 / reconnects=0。对比 Windows v1.17.0 基线（14.15 / 13.40 / 12.60 TPS，tpmC 774.50）：OLTP 达 57.7%–64.3%，TPC-C 达 96.8%。**边界一（平台差异由 CPU 配额解释，非代码路径）**：同机 threads=2 与 threads=8 的 OLTP read TPS 同为约 8.2，而 p50 延迟由 0.24s 升至 0.95s，说明 2 vCPU 下吞吐已饱和、8 连接为 CPU 4 倍超配口径；TPC-C 因客户端 Python 8 线程 GIL 与服务端队列共同限流，跨平台差异被掩盖仅剩 3.2%。**边界二（Linux 数值不作性能对标）**：Linux 数据仅用于同口径功能与稳定性验证，性能基线仍以 Windows 平台为准，跨平台不可直接等值比较。**边界三（复测纪律）**：不重置库表连续压测会使 TPC-C tpmC 衰减 565.00 → 230.50 → 220.00（LSM 写放大/compaction 积压，属库表状态非版本回归），"每轮 prepare 重置"为可比性必要条件；`bench_tpcc.py` 在库内已有历史订单时重跑会以固定起始订单号写入并触发 duplicate primary key: history / order_line（工具限制，重置表后 errs=0）。详见 [docs/experiments/D5_linux_e5_controlled_retest.md](docs/experiments/D5_linux_e5_controlled_retest.md)。

### 2.2 备份/恢复与大批量导入耗时

- **限制描述**：逻辑备份（BACKUP）与 mysqldump 导入为文本/逻辑路径，大表耗时与数据量线性相关；导入为文本规则解析，覆盖常见 dump 语法子集。
- **影响**：超大库备份/导入窗口较长；未知类型在严格模式报错、宽松模式跳过该表；单元格解析失败在宽松模式丢弃该行。
- **建议**：定期备份并验证恢复演练；导入使用 `IMPORT BATCH n` 控制批次与 `IGNORE ERRORS` 策略；关注日志中的跳过/失败计数。

## 3. 单机 → 分布式边界

### 3.1 跨节点写依赖 2PC

- **限制描述**：跨节点写（涉及多个 region/节点）必须走两阶段提交（2PC）协议帧；单节点部署不会进入 2PC 路径（零触发、零回归）。
- **影响**：集群模式下跨节点写有 2PC 的 PREPARE/COMMIT 往返开销；任何 PREPARE 失败或本地提交失败会整体 ABORT 语句。
- **建议**：合理设计 region 布局减少跨节点写事务；评估 2PC 延迟是否符合业务 SLA。跨节点写事务内的保存点语义见 [§1.5](#15-事务保存点savepoint语义与-2pc-边界)：本地保存点生效、远端写集按前缀丢弃（远端 `PREPARE` 发生在 `COMMIT` 阶段）。

### 3.2 单机模式集群语句受限

- **限制描述**：单机（未启用集群）部署下，集群语句如 `BALANCE` 明确报 `cluster not enabled`；region 分配、节点注册等仅在集群模式生效。
- **影响**：单机用户误用集群语句会收到明确报错；不会静默产生无效配置。
- **建议**：单机部署按单机文档使用；需要集群能力时用 `--cluster-addr` 启动并走 ADD NODE / ASSIGN REGION 流程。

### 3.3 复制模式与一致性语义

- **限制描述**：复制模式支持 async / semi-sync / sync（热配置切换）。semi-sync 在 ACK 超时/无从节点时降级为异步（记录 DegradedCount/LSN）；sync 模式无法满足 ACK（无在线从节点或超时）时拒绝伪同步（ErrNoSlave / ErrAckTimeout）。
- **影响**：全同步写入在从节点不可用时会失败，保证不产生"伪同步"假象；半同步降级期间一致性窗口扩大。
- **建议**：按 RPO 要求选择模式；监控 DegradedCount 与复制 LSN 滞后，及时恢复从节点。

### 3.4 HA 脑裂防护 quorum 开关（默认关闭）

- **限制描述**：HA 脑裂防护含 `ha.epochEnabled`（epoch fencing，v1.10.0 起默认开启）与 `ha.quorumEnabled`（多数派仲裁）两个开关。quorum 保持默认关闭：开启后升主需多数派节点确认，单节点/两节点部署无法满足多数派时将拒绝升主。
- **影响**：v1.10.0 单机/测试框架评估结论为直接全量开启会破坏单节点自动升主与两节点主从场景的主节点恢复语义（详见 docs/HA_BRAIN_SPLIT_DESIGN.md §5.5）；保持默认关闭不影响 epoch fencing 的防脑裂效果。v1.18.0 已在 VM 三节点完成 quorum 灰度全链路演练（D4.1 quorum 开启评估 / D4.2 宕机 failover / D4.3 脑裂 + epoch 拒绝 / D4.4 节点恢复回迁），结论维持 `ha.quorumEnabled=off`、`ha.epochEnabled=on`，不给全量开启建议。结构性原因：集群轨尚无一致性协议（无 raft 式日志复制与选举），写提交为归属节点本地提交 + 归属强制路由、副本补齐为异步推送，任何时刻可能存在"单副本可写窗口"与 RPO>0，与开关是否打开无关。详见 [D4.5 HA quorum 灰度报告](docs/D4_5_ha_quorum_gray_report.md) §7.1。
- **行为变化（Phase9）**：重启节点在 region 归属未经集群权威视图确认期间拒绝写入（把原"错误放行"改为"正确拒绝"），代价是秒级写不可用窗口。该门槛由 `ha_epoch_enabled`（默认 `on`）驱动、与 `ha_quorum_enabled` 无关，即默认配置下也生效；仅三种情形触发（重启后归属待权威确认 / 归属已被权威收回 / 曾获授权 `clusterOwnTerm>0`），单节点集群与从未接管 region 的普通节点恒放行，对既有单机与普通部署零回归。**集群部署的重启操作需按报告 §7「重启窗口」一行摘流。**
- **建议**：三节点及以上真实组网灰度验证 quorum 仲裁行为后再评估全量开启；单机/两节点部署维持默认关闭。升级路径：v1.20.0 已完成 M8 代码级收口（C1 提交钩子 / C2 写路径强制路由 / C3 参与面扩展 / C4 持续复制 / C5 分区授权统一）；三独立 IP 真机复跑已于 2026-11-30 完成，T3 真分区 fencing / NEW-1 陈旧主写拒绝 / NEW-2 重启矩阵三项全 PASS（见 [v2.1.0 H7/H3/H6 真机复验报告](docs/REPORT_20261130_v2.1.0_H7H3H6_真机复验.md)）。2PC 未落地前默认值维持 `off`，定稿结论见下条。
- **H3 定稿（2026-12-02，默认值维持 `off`）**：默认值已从「结构体零值兜底」显式化为受测常量 `db.DefaultQuorumEnabled=false`（对应 `db.DefaultEpochEnabled=true`），由 `pkg/db/quorum_default_test.go` 锁定，防止后续重构顺手改动对外部署契约。维持 `off` 的三条理由：① 集群注册表 `1->N` 滚动起集群时，首节点满足不了多数派（N<2），默认开会让「先起一台再扩容」这一正常流程直接拒绝升主；② 两节点拓扑多数派即 2/2，任一节点网络抖动或重启就拒写，可用性低于默认关；③ 集群轨尚无一致性协议（无 raft 式日志复制与选举），写提交为归属节点本地提交 + 异步副本补齐，开关取值对「单副本可写窗口」与 RPO>0 均无改善。**启用条件**：≥3 独立节点真实组网、节点间网络稳定、运维按报告 §7「重启窗口」规范摘流，由部署侧 `SET PERSIST ha_quorum_enabled='on'` 按需开启（建议同时开启 `ha_replica_enabled`）；默认值不随版本变动。

### 3.5 跨 region 多区间读的远端往返（`remote_range_agg`，默认关闭）

- **限制描述**：v1.19.0 之前，跨 region 多区间读（多区间扫描 / 区间合并 / 分区裁剪后的合并扫描）按区间逐个发起 `QUERY_REQ`，跨节点往返次数随区间数线性增长。v1.19.0 新增 `remote_range_agg`（默认 `off`）：执行器按 `DecodeRegionKey` 归类后，把同一归属节点的多个远端区间合并为单次 `QUERY_MULTI`（服务端按 512 行 / 4MB 预算流式分块回传），本地区间保持一次合并扫描。
- **影响**：开关关闭时行为与 v1.18.0 完全一致（不发新帧，可随时灰度回退）；开启后跨节点读往返次数由「区间数」降为「归属节点数」，代价是单个远端请求数据量按节点合并——仍为分块流式回传，不改变内存峰值形态。当前粒度是「每归属节点一次往返」，未做跨节点请求并行聚合的额外优化；远端区间内的排序与 `Offset`/`Limit` 截窗仍由服务端按区间执行，跨区间全局行序由归属侧稳定排序保证（与旧路径逐行等价）。
- **建议**：跨 region 多区间读密集部署可按节点灰度开启并观察远端请求数指标（`incRemote` 按请求次数计）；单机 / 单 region 部署无收益（`clusterEnabled` 为假时直接走本地合并扫描，`beginTS` 置 0）。

### 3.6 归属视图收敛与写授权口径（v1.20.1）

- **限制描述**：region 归属视图由各节点自持（`m:regions`），经复制轨（`applyPush` / `applyRouteSync`）与本地 `ASSIGN REGION` 两条路径写入。v1.20.0 真机 T3 复验暴露两处视图不一致：① `selfOwnsAny()` 曾把「`Node == ""`（未指派）」无条件视为本机归属，导致分区恢复后 node-a 与 node-c 同时报 `self_owns=true`；② 本地 `ASSIGN REGION` 只改 `Node` 不改 `Local`，落盘后可能留下「归属他人却 `local=true`」的矛盾条目。v1.20.1 已收敛：`selfOwnsAny()` 收紧为「`Node == SelfID`」或「`Node == "" && Local == true`」；新增 `reconcileOwnerView()`（学习远端视图落盘前调用，只清内存 `Local` 标记、不触碰物理数据）与 `normalizeRegionOwnerView()`（`persistRegions` 落盘前按 `Node` 归一 `Local`，幂等）。
- **影响**：归属视图现在满足不变量「任一节点视图中不存在 `Node` 非本机且 `Local=true` 的条目」；「未指派但确实持有数据」的既有语义保持不变，单节点与普通集群写入路径零回归。收敛动作不计入拒绝计数，只累计 `OwnerViewConflicts()` 只读口径并在冲突时打印 `owner view conflict converged` 日志（含 rid / table / owner）。归属视图仍非强一致视图，收敛只保证单节点视图自洽，**跨节点视图收敛仍依赖复制轨推送时序**。
- **建议**：升级到 v1.20.1 后观察 `owner view conflict converged` 日志与 `OwnerViewConflicts()` 计数，正常应为 0 或仅在视图切换瞬间小幅增长；持续增长说明复制轨推送与本地 ASSIGN 存在并发竞争，需收集 rid / table / owner 三项信息排障。分区恢复后的双 owner 判定以 `self_owns` + P9 写授权两层为准，不以本地视图单点为唯一依据。

### 3.7 TSO 号段单点与部分读静默返回（NEW-5 / NEW-6）

- **限制描述**：事务号（TSO）号段仅由集群内单个节点统一提供服务，写事务在 PREPARE 阶段必须成功取号；v1.21.0 已落地**号段低水位预取**（剩余号段低于批大小 1/4 时后台补拉，带重试与退避，见 `tso.go` 的 `lowWatermark` / `maybePrefetchLocked` / `prefetchAsync`），但**无租约兜底、无失效切换**，该节点一旦不可达，集群内所有写入立即失败。读侧同样缺少跨区不可达的显式报错：持有目标 region 的节点不可达时，聚合读（如 `SELECT COUNT(*)`）只返回可达分片的局部结果，不报错、不标记结果不完整（部分读静默返回，记为 NEW-6）。v1.21.0 Phase A 三机真机复验实测：停 node-a（TSO 源）后，node-b / node-c 入口写入全部失败，报 `TXN_PREPARE_FAILED: tso unavailable: dial tcp 192.168.100.201:7791`（b 侧 14-17ms、c 侧 9-11ms 快速失败）；同一时段 b / c 的 `SELECT COUNT(*)` 由 54 静默降为 14 且无任何报错。恢复 node-a 后三端 54 → 写 2 行 → 三端 56 一致，数据无丢失。证据见 [D4.5 HA quorum 灰度报告](docs/D4_5_ha_quorum_gray_report.md) §10.5。
- **影响**：TSO 节点是写路径的**硬单点**——其不可达即集群写能力整体归零，客户端只在 PREPARE 阶段拿到错误，已建立的连接与已读数据不受影响，现场易表现为"偶发写失败"而非"集群不可写"。读侧的静默降级更危险：部分结果被当作正常结果返回，业务侧无法据返回值判断完整性，聚合、对账、报表类查询会出现无告警的数值塌陷（54 → 14）。该风险与本限制的开关状态无关，`ha_quorum` 默认关闭时同样存在，也不在 quorum 仲裁覆盖范围内。
- **建议**：生产部署把 TSO 节点与业务查询入口分离监控，对 `tso unavailable` 错误与 TSO 节点存活做独立告警；聚合值明显低于预期时逐节点直连比对 `SELECT COUNT(*)` 做人工校验，不要直接采信单条聚合结果；涉及账务、库存等不可静默丢数的场景，在应用侧增加"总量交叉校验"兜底。**根治方案已排入 v2.1.0 上线门槛**：NEW-5 以「租约兜底 + 失效切换」消除写路径硬单点（号段预取已于 v1.21.0 落地），NEW-6 以「远端不可达显式报错（拒绝返回部分结果）」消除读侧静默降级，排期与验收基准见 `docs/DEV_PLAN_v2.1.0.md`；在此之前保留本条限制。

### 3.8 手动 `BALANCE` 在存在跨节点隐式 region 时报 `region not local`（v2.0.6 复现，已在 v2.0.7 修复）

- **限制描述**：`BALANCE` 的候选采集函数 `localRegionLoad`（`pkg/sql/balance.go`）分两段：显式 region 段遍历路由视图并用 `regionLocal` 过滤归属，隐式 region 段（未显式分片、单 region 的整表）**未做归属过滤**，把归属其它节点的隐式 region 也当作本地候选。`balanceOnce` 按行数排序取 `local[0]` 迁移，一旦选中归属非本机的隐式 region，`migrateRegion` 的 `regionLocal` 校验立即失败并整体返回 `ERROR 1045 (HY000): SQL error: region not local`，一轮均衡零迁移。v2.0.6 三机真机复验实测：201 入口执行 `BALANCE` 连续两次均返回该错误（该节点视图内含归属 node-b 的隐式 region `-9223372036854775802`，table_id 6）；同一时刻 202 入口 `BALANCE` 返回 0 迁移、无报错。
- **影响**：只要集群里存在历史遗留的跨节点隐式 region（多节点建表后由 owner 侧归属，属常见状态），负载最重的那个节点上 `BALANCE` 就可能整体失败，且错误信息不指向具体 region，现场表现为"均衡不可用"。已显式分片的 region 不受影响，自动均衡循环同样走该路径，会按周期反复失败（单轮失败不中断循环，也不产生迁移）。数据本身不受影响，迁移在路由切换前即中止。
- **建议**：需要均衡时逐节点执行 `BALANCE` 并观察返回，遇 `region not local` 先 `SHOW REGION ROUTES` 确认该节点视图中的隐式 region（负 region_id）归属，把非本机归属的表先 `SPLIT REGION` 显式化或 `ASSIGN REGION` 收拢到本机后再均衡。**根治方案**：在 `localRegionLoad` 的隐式段补 `regionLocal` 过滤（与显式段对齐），或让 `balanceOnce` 跳过迁移失败候选继续尝试下一个，已排入后续版本线，本条保留至修复发布。
- **修复状态（v2.0.7，未发布）**：已按根治方案第一条落地——`pkg/sql/balance.go` 的 `localRegionLoad` 隐式段在构造隐式 region ID 后补 `regionLocal(rid)` 过滤，与显式段对齐；本机候选集只保留真正持有的 region。回归用例 `pkg/db/db_m7_test.go::TestM7BalanceSkipsRemoteImplicitRegion`（未切分表 12 行 → `ASSIGN REGION` 给对端 → `BALANCE`）双向验证：回退修复即复现 `region not local` 失败，应用修复通过。升级 v2.0.7 后本节前两句的人工规避（逐节点 `BALANCE` + 手工 `SPLIT REGION` / `ASSIGN REGION` 收拢）不再必要，历史跨节点隐式 region 可原样保留；`balanceOnce` 遇单个 region 迁移失败仍整轮返回错误（仅暴露真实迁移故障，不再是误判）。

### 3.9 手动 `BALANCE` 不保证收敛（v2.0.7 三机复测发现，v2.0.8 补收敛度打点，v2.0.9 已修复）

- **限制描述（v2.0.8 及之前的行为）**：`balanceOnce` 的迁移判据是"本节点 region 数 > 最闲节点 region 数 + 1"，只按 region 计数做差，不看行数分布与历史迁移记录。三机复测（201/202/203）连续 4 轮 `BALANCE` 后，node-a 仍滞留 13 个 region 未向空闲节点摊开；个别轮次返回的迁移条数与 `SHOW REGION ROUTES` 的实际变化也不完全对应。
- **影响**：分片布局可能长期偏斜，热点节点读放大与内存占用高于预期；`BALANCE` 返回成功不等于布局已均衡，运维若只看返回码会误判。
- **建议**：以多轮 `BALANCE` + `SHOW REGION ROUTES` 实际核对为准，不要依赖单轮返回；需要精确布局时用 `SPLIT REGION` / `ASSIGN REGION` 手工收拢。数据一致性不受影响（迁移经 2PC 与路由切换，跨节点迁移数据无损）。升级 v2.0.9 后单条 `BALANCE` 即可摊平中小规模偏斜，人工收拢只保留给超大偏斜与需要精确布局的场景。
- **修复状态（v2.0.9，已修复）**：彻底方案是「单条 `BALANCE` 执行内持续迁移 + 本远端统一计数口径」，改动集中在 `pkg/sql/balance.go`：
  - **单轮内持续迁移**：`balanceOnce` 由「每次执行只迁 1 个 region 就返回」改为执行内循环，每轮取最闲存活节点比较，满足「本节点 region 数 ≤ 最闲节点 region 数 + `balanceConvergedSpread`(=1)」即收敛退出，否则迁出本节点行数最大的 region；循环上限为具名常量 `balanceMaxMigrationsPerRun`，退出原因分 `converged` / `max-migrations` / `migrate-error` / `nothing-to-do` 四类。
  - **计数口径统一**：新增 `balanceRegionCounts`——显式 region 按 `Node` 归属计数（`Node==""` 视作本节点）；隐式整表 region（`tableID|1<<63`）优先取 `Router.ImplicitRegions()` 已学归属，未学到时退回 `implicitRouteOwner()`（在线节点中 ID 字典序最小者）；已切分表（`HasStoredRegions`）跳过隐式条目，避免 `SPLIT` 后旧隐式归属被重复计成 N+1。`regionCountOnNode` 改写为该口径取数，本节点用「含隐式整表 region 的本地负载」、远端用「只数显式路由」的新旧混算（正是 v2.0.8 及之前判据偏差、node-a 滞留 13 region 的直接原因）不再存在。
  - **失败语义**：迁移失败立即中止本轮；若失败发生在路由切换之后（增量广播对端不可达），按 `router.FindRegion` 的实际归属判定该条是否已落定，再计入已迁移条数，保证返回值与真实进度一致；`BALANCE` 失败时 `Result.AffectedRows` 仍携带已完成的迁移条数并同时返回错误。v2.0.8 的 `logBalanceRound` 每轮快照保留，新增 `logBalanceSummary` 汇总本轮实际迁移条数、极差、收敛状态与终止原因。
  - **单轮上限取值（闭式推导）**：设本节点独占 N 个 region、集群 M 个存活节点，收敛要求本节点降到不高于 ⌈N/M⌉；每迁出 1 条，本节点与全局最小值之差最多只减 1，故必需迁移数的硬下界为 k(N,M) = N − ⌈N/M⌉，目标按「最闲优先、并列按节点 ID 升序」交替填谷时实际等于该下界，最坏再多 1 条。三机复现场景 N=14、M=3：k = 14 − 5 = 9（交替填谷 10）。v2.0.9 初版曾取 8（只覆盖 N ≤ 12），连 14/0/0 这个真实复现场景都迁不完、必须靠第二条 `BALANCE` 收尾，故上调为 **32**，等价于覆盖 N ≤ 48。下界一侧的约束：单次迁移 = 全量 region 扫描 + `REGION_PUSH`（数据与路由同批次落盘）+ 路由切换落盘 + 增量广播，属跨节点往返的毫秒~百毫秒级操作，32 条把单条 `BALANCE` 最坏耗时限制在数十次往返（秒级），既不超客户端超时，也不长时间独占 `balanceMu` 阻塞自动均衡 tick 与并发 `BALANCE`。
  - **回归用例**（`pkg/sql/balance_converge_v209_test.go`，`go test ./pkg/sql -run TestV209`）：`TestV209SingleNodeMajorityConvergesInOneRun`（单条语句内多次迁移收敛）、`TestV209ImplicitRegionCountedPerNode`（隐式整表 region 按归属计、已被 `SPLIT` 的表不重复计）、`TestV209MigrateFailureReturnsMigratedCount`（中途失败返回已迁移条数）、`TestV209_14RegionsSingleNodeConverges`（14/0/0 一条 `BALANCE` 迁 9 条到 5/5/4、二次执行 0 条）、`TestV209MigrationLimitIsBounded`（N=上限+20 时迁移数恰为上限 32、偏斜单调递减）。实测摘要：14/0/0 → `migrated=9 limit=32 spread=1 converged=true nodes={node-a=5,node-b=5,node-c=4}`，二次 `migrated=0`；N=52 → `migrated=32 spread=4 reason=max-migrations`（20/16/16），二次 `migrated=2` 收敛到 18/17/17。
  - **B1 修复（v2.0.9，P0，候选重复收录致整轮 `BALANCE` 报 `region not local`）**：`localRegionLoad` 的显式段（遍历 `AllRegions`）与隐式段（遍历表目录补隐式整表 region）各自 `append` 而无 regionID 去重；由于 `UpsertRegion` 会把隐式整表 region 的 ID 真实写进 `r.regions`，而 `RegionsOf` 对该登记条目仍返回 `Explicit=false`，同一隐式 region 会被两段各收一次。首次迁出成功后再选中同 ID 即命中 `regionLocal` 校验，整轮以 `SQL error: region not local` 中止、零迁移（§3.8 的 v2.0.7 修复只解决了"跨节点隐式 region 被当成本地候选"，未处理"同一 region 被重复收录"这条独立成因）。修法：引入 `seen map[storage.ID]bool`，显式段先累计候选总数再判重跳过，隐式段构造 `rid` 后同样先判 `seen`；去重顺序显式段在前，同 ID 优先保留路由视图条目（带 `Node`/`StartKey`/`State`），丢弃隐式段合成的空 `Node` 条目，v2.0.7 的 `regionLocal` 归属过滤保持不变。新增日志 `sql: balance local candidates: candidates=%d unique=%d deduped=%d`，`deduped>0` 即重复候选现场。回归用例 `TestV209LocalRegionLoadDedupesAcrossSegments`。
  - **B3 修复（v2.0.9，P1，`spread` 日志两处打点语义不一致）**：`logBalanceRound` 的 `spread` 为"本节点 region 数 − 最闲节点"，`logBalanceSummary` 的 `spread` 为"全节点极差 max−min"，同名字段两种含义；`converged` 一处硬编码 `<=1`、一处引用 `balanceConvergedSpread` 常量。修法：抽出纯函数 `balanceCountSpan(counts, selfID)` 一次算出 `min/max/spread/local_gap`，两处打点共用同一数据源，`spread` 统一为**全局极差**（收敛判据唯一语义），原"本节点−最闲"迁到 `local_gap` 并补打 `min=`/`max=`，`converged` 统一改为 `spread <= balanceConvergedSpread`（另设 `local_converged` 保留本节点视角）。**运维口径变化**：v2.0.8 及之前按 `spread` 判断收敛度的脚本需同步理解——现在 `spread` 恒为全局极差，判断本节点离最闲节点多远请看 `local_gap`，判断是否收敛看 `converged`。回归用例 `pkg/sql/balance_log_v209_test.go` 三例（含反证：回退旧表达式即报 `round spread = 2, want 6`）。
- **残留边界（v2.0.9 起仍存在）**：
  - **单轮上限 32**：一条 `BALANCE` 至多迁移 32 个 region，三节点下等价于单节点持有 N ≤ 48 的偏斜可一次摊平；更大偏斜只保证每轮把偏斜单调递减（不来回搬），彻底摊平需要多条 `BALANCE` 或等自动均衡按 tick 继续收敛。
  - **仍按 region 数加权**：判据是 region 条数，不含行数/字节数权重，一个大 region 与一个小 region 同权，因此「分布均匀」不等于「负载均匀」；行数加权与迁移历史单调性（防抖、防来回搬）未在本版引入，属后续版本范畴。
  - **单点失败仍整轮中止**：任一 region 迁移失败即中止本轮（返回已迁移条数 + 错误），不会跳过失败候选继续尝试；遇持续失败需先排查归属与连通性，而非依赖多轮重试。
  - **迁移冷却限速（v2.0.9 起）**：同一 region 在 `balanceMigrationCooldownWindow`(5min) 内最多被迁 `balanceMigrationCooldownLimit`(2) 次，超限本轮跳过并打 `sql: balance skip N region(s) in migration cooldown`。该约束只延后收敛、不影响正确性；但在两节点反复争抢同一热 region 的场景，收敛会比纯按极差判定更慢，需结合 `skip-migration-cooldown` 退出原因观察。

### 3.10 `DROP REGION` 只回收路由、不删数据（v2.0.8 新增语句的边界）

- **限制描述**：`DROP REGION <regionID> [FORCE] [EXECUTE]` 用于清理无存活副本的孤儿 region，作用范围仅限路由条目与隐式归属映射，**物理键空间数据一律保留**。语句默认 dry-run（`AffectedRows=0`，只回显 `region_id/table_id/implicit/live_rows/force/action`），须显式追加 `EXECUTE` 才真正执行；该 region 在本节点仍有行数据且未加 `FORCE` 时拒绝执行，`FORCE` 只解除路由、同样不删数据。
- **影响**：不能把 `DROP REGION` 当作"删除表数据"或"腾出磁盘"的手段——被摘掉路由的 region 数据仍占空间；隐式整表 region（`tableID|1<<63`）被 DROP 后，该表下次被访问时会按隐式归属规则重新派生路由，等同"清掉一次性认知"而非永久删除。`FORCE` 会把仍在用的 region 从集群视图中摘除，之后写入该 region 的数据将不可见（数据仍在盘上），属高危操作。
- **建议**：只对确认无存活副本的孤儿 region（例如 `no live copy` 日志中反复出现的 `92233720368547758xx`）使用；先跑不带 `EXECUTE` 的 dry-run 核对 `live_rows` 与 `action`，再决定是否 `FORCE EXECUTE`。需要真正释放数据请走 `DROP TABLE` 或对应表级清理流程。

### 3.11 自动均衡默认开启带来的后台行为（v2.0.9 行为变更）

- **限制描述**：v2.0.9 起**集群模式自动均衡默认开启**（`DefaultAutoBalanceInterval`=3s），由 `db.StartCluster` 调用 `EnableDefaultAutoBalance` 装配，`db.Close` 调 `StopAutoBalance` 停止。除周期 tick 外，`pkg/sql/ha.go` 的 failover 掉线（`failover-down-node:<id>`）与节点回 UP（`node-up:<id>`）也会经 `triggerAutoBalance` 立即触发一次均衡，与 tick 共用 `balanceMu` 串行。v2.0.8 及之前生产路径上没有任何开启点（只留了 `StopAutoBalance`），自动均衡实际从未运行，布局只能靠人工 `BALANCE`。
- **影响**：升级后无需任何操作即会出现后台 region 迁移、路由视图变更与 `sql: balance ...` 日志；此前"只跑手动 `BALANCE`"的运维习惯、以及对路由表稳定性的假设需相应调整（`SHOW REGION ROUTES` 在无人操作时也可能发生变化）。单轮失败不再静默——会打 `WARN balance loop round failed (failures=N migrated=M retry_in=T)` 并按 `balanceLoopBackoff` 指数退避（封顶 `balanceLoopMaxBackoff`=60s）。迁移受 `balanceMigrationCooldownWindow`(5min)/`balanceMigrationCooldownLimit`(2) 限速，仅影响收敛速度。单机部署不派生自动均衡行为。
- **关闭方式**：执行 `SET auto_balance = off`（配置项登记于 `pkg/sql/config.go`，取值 on/off/1/0），关闭后周期循环与事件触发均不启动，行为回到 v2.0.8（仅手动 `BALANCE`）；周期用 `SET auto_balance_interval = <毫秒>`（默认 3000，依附 `auto_balance` 生效）调整。显式配置优先于生产默认装配：一旦该项被显式设置过，后端默认装配不再覆盖其开关与周期。若希望彻底不产生后台迁移，除关闭 `auto_balance` 外，也可只对个别节点手动执行 `BALANCE` 控制时机。
- **边界**：自动均衡与手动 `BALANCE` 共用同一把 `balanceMu` 与同一套判据（region 数极差 ≤ `balanceConvergedSpread`=1），因此 §3.9 的单轮上限 32、按 region 数加权、单点失败整轮中止等残留边界同时适用于后台循环；事件触发只保证"事件到即尝试一次"，不保证单次即收敛。

### 3.12 宕机重指派 / 均衡统计 / 归属广播 / 视图自愈的残留边界（v2.0.9 R2 F3-b 补丁后）

v2.0.9 R2 回改了 D4.5 quorum 灰度复验暴露的 F1（宕机重指派不看负载、均衡重复扫 DOWN 节点）、F2（`failoverDone` 不复位致二次宕机不再重指派；均衡极差/收敛把 DOWN 节点计入；`SHOW NODES` 状态与心跳判定不同源）、F3（迁移落定后不向对端广播权威归属，陈旧 owner 长期残留）三类缺陷。回改后仍有以下边界：

- **重指派判据仍是 region 数**：`failoverTargets` 按 `balanceRegionCounts` 的 region 数升序选目标（负载平手时远端优先、再按节点 ID 升序），并在同一轮内对已分配量自增分摊；不引入行数/字节数权重，也不考虑目标节点的 CPU/磁盘水位。**影响**：大 region 与小 region 被同等看待，重指派后"region 数平衡但数据量/热点不均"仍可能出现。**建议**：以 `SHOW REGION ROUTES` 与各 region 行数实际核对；热点布局需 `ASSIGN REGION` 手工收拢。
- **不可达判定依赖心跳超时**：`regionHoldsLocalTarget` 把远端扫描失败归类为"节点不可达"（`errNodeUnreachable` 错误链）而非"未持有"，均衡侧对不可达目标跳过候选继续；但"是否 DOWN"仍由心跳 `LastSeen` 派生（与 `SHOW NODES` 同源，默认超时口径见 `pkg/cluster`）。**影响**：心跳抖动窗口内，一个实际存活的节点可能被判 DOWN 而在该轮被跳过，重指派/均衡推迟到下一轮；反之刚掉线的节点在超时未到前仍可能被选为目标，该条迁移会失败并按"目标不可达"跳过，不整轮中止。**建议**：跨机房/高延迟部署需按 RTT 调 `heartbeat` 超时，不要用默认值直接套用。
- **`pending_failover` 不计入极差**：v2.0.9 R2 起均衡极差与收敛判定只统计**活节点**，DOWN 节点名下待回迁的 region 数单独打点（日志 `pending_failover=`）。**影响**：DOWN 节点离线期间，其 region 在极差口径中"不存在"；节点回 UP 后真实布局重新可见，极差会跳变一次，后台均衡需再跑若干轮才摊平（受迁移冷却限速）。**建议**：节点回 UP 后观察 `sql: balance round` 的 `spread` / `pending_failover` 而非只看单轮 `converged`。
- **权威归属广播是"尽力补推"，不是强同步**：迁移落定（`migrate-region:<rid>-><node>`）与 failover 落定（`failover-down-node:<id>`）后向全部对端覆盖式推送权威归属，对端不可达时记录待补推（`RouteViewPendingNodes`），待其回 UP 后补推。**影响**：对端长时间离线期间，其本地路由视图仍是旧 owner，从该端发起的读可能被转发到旧 owner 后失败（写路径以权威视图为准，数据副本条数不受广播影响，也不会丢数据）。**建议**：节点长期离线后重新接入，先 `SHOW REGION ROUTES CONSISTENCY` 核对再承载流量。
- **`SHOW REGION ROUTES CONSISTENCY` 只比对、不改写对端**：逐 region 对比"本机展示口径 owner"与"各端上报 owner"，输出 `region_id/table_id/node/expected_owner/actual_owner/detail`，差异按 `owner_mismatch`（两侧都有归属但不同）/ `local_unassigned`（本机未指派、对端已有明确主）/ `missing_on_node`（本机有、对端无此条目）/ `extra_on_node`（对端有、本机无）分类；只做归属比对，不校验数据副本条数/内容，也不改写对端视图。**口径同源（v2.0.9 R2 回改）**：expected 与 `SHOW REGION ROUTES` 展示层、`GET_ROUTE_VIEW` 服务端补记取同一套解析（`Node==""` 一律补成该视图所属节点），避免一边显示 `node-b`、一边把同一空归属渲染成 `-` 而自报差异。自愈侧只对"对端一致指向本机且本机确实持有该 region（`Local=true`）"的空归属做补记并 `persistRegions` 落盘，其余保留缺省待迁移/均衡或人工决策。**影响**：一致性为 0 差异只代表归属认知一致，不代表副本完整；差异需人工处置（`BALANCE` 或 `ASSIGN REGION`，或等待下一轮广播补推）。**建议**：把它当"归属认知体检"而非"数据一致性校验"。
- **F3-b 视图自愈只改归属，不改数据**（v2.0.9 R2 F3-b 新增）：`healRouteViewsFromPeers` 依据"纪元优先 → 同纪元多数票 → NodeID 字典序"裁决权威 owner 后只回写归属并落盘，不搬数据、不改副本条数、不做 `ASSIGN REGION` 级别的强一致收敛；**影响**：自愈跑完 `CONSISTENCY` 可能立刻变 0 行，但某端若确实缺副本（数据面问题），`owner` 一致不等于数据可达，读该端仍可能失败；**建议**：`CONSISTENCY` 归零只作归属结论，副本完整性另用迁移/复制状态核对。
- **自愈节流 10s 且依赖对端可达**：收敛态下按 `routeViewHealInterval`=10s 节流兜底，未收敛/触顶分支每轮必做；`GET_ROUTE_VIEW` 取不到的对端只打 `WARN` 跳过，不阻塞本轮。**影响**：视图不一致最长约持续 10s，对端长期不可达期间其陈旧视图在本机侧无法被"多数票"纠正（只剩 1 票）；**建议**：观察 `sql: route view heal(...)` 日志确认实际收敛时点，别以 `BALANCE` 单轮 `converged` 作为唯一判据。
- **重分配请求是单跳 best-effort**：`BALANCE_REQUEST`(74) 请求对端立即跑一轮既有均衡，对端异步执行、先回执"已受理"；对端未装配回调（旧版本）或不可达时调用方只打 `WARN`，本地视图收敛照常生效。**影响**：回执成功不等于迁移完成，真实结果看对端 `sql: balance round` 摘要；混部旧版本时"请求重分配"这一路实际不生效，只能靠各端自身均衡与广播补推；**建议**：升级需三端同步，混部窗口内以 `CONSISTENCY` + 各端 `BALANCE` 日志双向核对。

### 3.13 周期 catalog 全局对齐与入向拉取的成本与边界（v2.1.1 D1-R / v2.1.2 D1-R-1、D1-R-2）

- **机制**：v2.1.0 的离线追赶只挂在心跳 `DOWN -> UP`（`HandleNodeUp`）上，节点**短重启**（停机时长小于心跳超时、不产生 `DOWN` 事件）回来时无人为它追赶，会长期缺历史库目录。v2.1.1 起每个节点按 `OPENXDB_CATALOG_ALIGN_INTERVAL`（默认 60 秒，单位秒，`0` 关闭）做一轮"尽力而为"对齐：先重放积压 DDL 广播，再把自身库目录中远端缺失的库单向补齐。**v2.1.2 起补齐改为双向、且首帧即对齐**：`catalogAligner.loop` 在进入 ticker 之前先跑一轮 `tick()`（重启后到首个周期之间的可见窗口消失），每轮在出向补齐之后追加一次**入向拉取**（`CATALOG_PULL`），缺库节点自身即可补齐缺口（见本节 D1-R-2 条）。
- **不会发生的事**：不删除任何对端库（出向只补 create，入向只补本地缺失库，两者都不做删除对齐）；不修改已有库/表；单机模式（无远端节点）零触发、零 pending；对端已存在的库在 apply 侧幂等空操作。
- **成本口径**：对齐沿用 D1 的"持执行器锁逐库短连接推送"。pending 为空且库目录未变更时，一轮 tick 只有一次本地读 + 节点遍历，不产生 RPC；一旦存在积压或库目录变更，才按"库数 × 在线远端节点数"产生短连接推送。
- **需要注意的场景**：① 库目录规模很大（数十库）× 节点数较多时，单轮 tick 的 RPC 次数随之上升；② 对端"心跳未超时但响应挂起"时 `IsDown` 判不出来，该轮 tick 会持有执行器锁等待 RPC 返回，期间 SQL 执行被阻塞。两种场景都用 `OPENXDB_CATALOG_ALIGN_INTERVAL` 拉长间隔（或置 `0` 关闭）规避，关闭后行为回到 v2.1.0（纯事件驱动）。
- **可观测性**：进程内 `CatalogAlignRuns()`（已执行轮次）与 `CatalogAlignLast()`（最近一轮触及节点数 / 成功推送条目数 / 首个错误）；对齐不产生 SQL 可见状态，不改变 `SHOW DATABASES` 口径。

- **D1-R-1 已删库可能被落后节点"复活"并扩散（v2.1.1 真机已复现；v2.1.2 已修复，见下条"残余边界"）**：单向"只补 create、不删"的对齐语义下，删除事件在短重启窗口内丢失时，落后节点会把自身（已过期）的库目录当作权威来源向健康节点 create 推送，使已删除的库在全网重新出现。真机复现（192.168.100.203）：203 停机 → 201 执行 `DROP DATABASE victim` → 203 拉起，其本地旧目录被当作权威 create 推给 201/202，`victim` 在三端全部复活；把 203 的 aligner 置 `OPENXDB_CATALOG_ALIGN_INTERVAL=0` 后同样构造，`victim` 三端最终保持 0，反证复活由"落后节点开放 aligner + 单向 create 语义"造成。**影响**：`DROP DATABASE` 在"窗口内曾有节点停机"时不可信任，可能被无限期回滚，且回滚后没有任何报错。**规避**：跨节点删除窗口内先停全部 aligner（`OPENXDB_CATALOG_ALIGN_INTERVAL=0`），删除完成并核对三端一致后再恢复；或删除后对全网显式 `SyncDatabaseCatalogToNode` 并核对 `SHOW DATABASES`。**修复（v2.1.2 D1-R-1）**：新增删除墓碑 `m:db_tombstones`（与库目录删除同事务写入）与建库时刻 `m:db_created_at`；远端 create 命中墓碑（建库时刻 ≤ 删除时刻，或建库时刻未知）一律拒绝 apply，并回推 `drop_database` 使落后节点自我收敛；本地对齐推送前同样按墓碑过滤，命中改推 drop；墓碑按 `DefaultDBTombstoneTTL`（24h）由周期对齐顺带回收。回归见 `pkg/sql/d1_r_tombstone_v212_test.go`。
- **D1-R-1 修复后的残余边界（v2.1.2）**：① **TTL 窗口**——墓碑 24h 后回收，若某节点停机时长超过 TTL 且仍持过期目录，其推回的 create 不再有裁决依据，窗口由"无限期"收敛为 TTL，超长停机节点回 UP 后建议显式核对 `SHOW DATABASES`；② **混部旧版本**——旧节点的 create 载荷无 `DBCreatedAt`（视为未知，保守拒绝）也无 `Source`（无法回推），被拒后旧节点不会自我收敛，需升级或由运维显式 `SyncDatabaseCatalogToNode` 核对；③ **时钟依赖**——裁决比较"建库时刻"与"删除时刻"两个不同节点上的物理时钟，节点时钟大幅回拨超过实际删除-重建间隔时可能误判，生产环境应保持 NTP 同步；④ **删除后重建**——重建需由 `CREATE DATABASE` 走本地路径（会清同名旧墓碑）或携带晚于删除时刻的 `DBCreatedAt`，直接人工推 create 载荷可能被视为过期条目拒绝；⑤ **重启首周期窗口（真机复验后已修复）**——墓碑裁决需要"有人把 stale create 推出来"才会触发，v2.1.2 首个真机版本里 `catalogAligner` 要等首个 ticker 周期（默认 60s）才跑第一轮，短重启节点在重启后那段时间里本地残留库对连到它的客户端仍然可见（实测 201 重启后 15s/30s/45s 采样可见，60s 后消失）。现已改为 `loop()` 首帧先对齐一轮，复验中服务可连接的第 2 秒起即"三端均无该库"。遗留理论窗口：首帧对齐若因其余节点全部不可达而未生效，本节点残留库仍可见，直到下一轮对齐或对端回推。
- **D1-R-2 缺库节点自身无法补齐缺口（v2.1.1 真机已复现；v2.1.2 已修复）**：v2.1.1 的 `AlignCatalogOnce` 只做"本端 → 远端"单向补齐，没有入向拉取；对缺库节点把 `OPENXDB_CATALOG_ALIGN_INTERVAL` 调小（实测 15s）不会让它更快补齐，补齐延迟仍取决于**健康节点**的下一轮 tick。**影响**：运维按"调小间隔"处置缺口会误判为无效，节点短重启后的缺库看起来"怎么调都修不好"。**规避（v2.1.2 之前）**：缺口侧保持默认 60s 即可，要缩短延迟应在**健康节点**上调间隔；或直接 `SyncDatabaseCatalogToNode` 显式补一次。**修复（v2.1.2 D1-R-2）**：新增 `pkg/sql/db_catalog_pull.go`，`AlignCatalogOnce` 在出向补齐之后追加一次**入向拉取**——向在线对端发 `CATALOG_PULL` 索取库目录快照，只补本地缺失库，不删除、不覆盖本地已有库；请求载荷带库名集合摘要 `Digest`（库名排序去重后 sha256，不含 `DBCreatedAt`），回执带 `Digest` / `DigestMatch`，两端摘要一致时只回命中、不回全量条目，**稳定态零条目传输**（不改变"pending 为空不产生 RPC"的成本口径），摘要不一致时回差集条目；轮内顺序固定为**先出向后入向**，入向失败不阻断出向；新增字段向后兼容，旧节点不识别时退化为此前的全量语义。回归见 `pkg/sql/d1_catalog_pull_test.go`（`-run TestD1R2` 6/6 PASS）。**修复后残余边界**：① 全部对端不可达时本轮入向补不齐，需等下一轮（默认 60s）或在节点恢复后补齐；② 入向只补 create、不做删除对齐，删除语义完全由 D1-R-1 墓碑裁决负责；③ 混部旧节点时入向拉取退化为全量快照，条目传输量回到 v2.1.1 水平。

## 4. 文档边界

- **限制描述**：docs/ 下设计文档（T1–T42、M 系列、E 系列）为中文开发记录，供实现追溯与深入阅读；产品手册提供中英文 11 章节面向用户文档。
- **影响**：英文用户深度查阅设计细节需依赖英文产品手册与代码注释；部分早期文档格式为中文技术笔记。
- **建议**：用户场景以 product_manual_en.md / product_manual_zh.md 为准；实现细节以 docs/ 设计文档与源码为准；文档站点（mkdocs）建立后统一导航。

## 5. 其他边界

- **鉴权兼容模式**：无 AUTH 握手时连接以默认 root 用户运行；旧客户端在 `AllowLegacy` 开启时回退受限 guest 模式，严格模式拒绝。建议生产环境配置认证并保持严格模式。
- **TLS 默认策略**：默认明文监听；TLS 经 `SetTLS` / 自签或 CA 证书装配后启用（T36 提供 gen_cert 生成工具），需明文/TLS 共存时配置 `--tls-allow-legacy`（AutoListener 同端口自动识别）；v1.11.0 起支持证书热轮换（`ReloadTLS`，AllowLegacy 模式运行中即时生效）。生产环境建议使用受信任 CA 证书并定期轮换。
- **备份格式**：BACKUP 产物为单文件逻辑备份（version + CRC32），跨版本恢复请先确认 DataFormatVersion 兼容（`openxdb version` 查看）。
- **告警通知通道**：告警引擎内置 logx 通知与 v1.11.0 新增的规则级 webhook 回调（触发/恢复异步 POST JSON 载荷）；钉钉/企业微信等原生渠道未接入，可经 webhook 网关转发。
- **测试规模**：全仓回归 694+ 测试覆盖主要路径，但非商用级验证范围；E5 真实用户验证覆盖 30+ 商业场景检查，生产使用仍需独立验收。
- **Windows 发行包运行时依赖（构建期强制）**：Windows 版 `openxdb.exe` 必须静态链接 MinGW 运行时——`scripts/build.ps1` 已固定把 `-static -static-libgcc -static-libstdc++` 追加进 `CGO_LDFLAGS`，并在构建后用 `objdump -p` 校验导入表，一旦仍含 `libwinpthread-1.dll`（或 `libgcc_s_*.dll`、`libstdc++-6.dll`）即报错退出、不出包。**影响**：若动态链接，exe 会导入 `libwinpthread-1.dll` 等 MinGW 私有 DLL；这类 DLL 不在 Windows 系统目录中，在未安装 MinGW 的机器上进程会在启动阶段直接静默退出、无任何报错输出（表现为"进程飞掉"，用户与应用日志均无痕迹可查）。**建议**：Windows 发行包一律经 `scripts/build.ps1` 构建，不要绕过其校验；手工或交叉构建 Windows 版时切勿省略上述三个链接参数，并自行用 `objdump -p bin\openxdb.exe`（查看 `DLL Name` 项）确认无 MinGW 运行时 DLL。

## 6. v2.1.2 真机回归修复口径

> 来源：`openxdb_test_suite.sh` 于 192.168.100.201（`OX_PORT=3307`）对 v2.1.1 实测，`TOTAL PASS=114 FAIL=0 KNOWN(未实现)=42 DEFECT(缺陷)=4`。本节登记本轮修复后的口径变化与仍然存在的边界。

### 6.1 已修复（原口径失效）

- **显式 `LIMIT 0`**：v2.1.1 及以前 `LIMIT 0` 等价于"无 LIMIT"并返回全部行；v2.1.2 起 `LIMIT 0` 是合法分页值，恒返回 0 行——`SelectStmt.HasLimit` 区分"未写 LIMIT"与"显式 `LIMIT 0`"，不再用 `Limit > 0` 判定分页。
- **全局聚合 + `LIMIT` / `OFFSET`**：v2.1.1 及以前分页作用在聚合输入明细行上（`SELECT COUNT(*) ... OFFSET 1` 的计数被截断）；v2.1.2 起窗口与全局聚合的分页只作用于结果集，GROUP BY 分页位置不变。
- **表名跨库同名**：v2.1.1 及以前表按 `Name` 全局唯一，不同库建同名表报 `table already exists`、新库内 `SHOW TABLES` 为空；v2.1.2 起表元数据按 `(db, name)` 隔离，建表判重、删表、索引、`ALTER`、DML、`SELECT` 与 `RENAME` 判重均按库寻址，`SHOW TABLES` 只列本库表，存量空 `DB` 元数据仍兼容为 `default`。

### 6.2 仍存在的边界（本轮未处理）

- **派生查询路径的库解析**：`execSelect` 主路径已按 `(db, name)` 寻址，但排序 / 分布式 / 半连接等派生辅助函数仍以解析后的裸表名调用 `findTable`，在"会话库与表所属库不一致且库内无同名表"的组合下可能命中他库同名表；后续应统一改为按库寻址。
- **跨库外键**：`DROP TABLE` 的外键联动解绑只处理同库子表，跨库同名父表引用不会自动解绑。
- **唯一索引重复校验（TC-ERR-002）**：源码复核与独立探针均显示校验生效——`CREATE UNIQUE INDEX` 与列级 `UNIQUE` 两条路径在插入重复值、更新为重复值、存量重复建索引三种情形下都报 `duplicate unique key`；2026-12-03 又在 v2.1.4 真机（192.168.100.201:3307）按套件语句序列重放，空表建索引 / 带数据建索引、`ADD COLUMN INT`、`ADD COLUMN VARCHAR(n)`、`ADD`+`DROP COLUMN`、建视图与物化视图、建删触发器前后 6 个时点全部拒绝成功。但套件 v1.4 在 `sx_emp` 上下文执行同一语句仍返回成功（判 `DEFECT`），两者矛盾说明套件侧存在上下文残留或时序因素，须在独立库冷启动条件下专项复核后再定关闭或转缺陷。
- **`SHOW AUDITLOG LIMIT n`**：该语句未接入 parser，`Limit <= 0` 表示"全部"的口径保留——属 SHOW 类语句的条数上限，非 SELECT 的 `LIMIT` 分页语义，不在本轮范围。

### 6.3 v2.3.0 清账（§6.2 各项处置结论）

> 依据：`openxdb_test_suite_v1.13.sh` 于 2026-12-06 在 192.168.100.201 / 202 / 203 三节点串行实测（分别以 leader 与非 leader 角色），均为 `PASS=268 FAIL=0 KNOWN=0 DEFECT=0`；二进制 `md5 dc2a4b41ad4beaabd882fa963b22e821`，三节点一致。

| §6.2 条目 | 处置 | 依据 |
| --- | --- | --- |
| 派生查询路径的库解析 | **已修复** | W14-2（`f16fbf2`）统一为按 `(库, 表)` 寻址，残留边界见 §1.20 |
| 跨库外键（`DROP TABLE` 只解绑同库子表） | **已修复** | W14-2（`f16fbf2`）外键新增 `RefDB`，`DROP TABLE` / `DROP DATABASE` 联动解绑跨库引用 |
| 唯一索引重复校验（`TC-ERR-002`） | **已修复并转 PASS** | W12（`e27baab`）修 `EncodeIndexKey2` 尾部 `p` 导致的小写索引值落在扫描范围外、`nextTableID` 复用造成的残留索引键撞名；W12-FIX（`ade7640`）修事务内同 key 写后 Delete 恒胜；W14-3（`b6b6dc1`）修 2PC 批次按 key 折叠。v1.13 三节点该用例全 PASS、`DEFECT=0` |
| `SHOW AUDITLOG LIMIT n` 未接入 parser | **已实现** | W15-5（`6e23734`）接入 `SHOW AUDITLOG [LIMIT n]`，`Limit <= 0` 仍表示"全部"（SHOW 类条数上限，非 SELECT 分页语义） |
| 非 leader 节点写转发可见性（`TC-TRIG-004` / `008` / `112`、`TC-TXN-006` / `102`） | **已修复并转 PASS** | W14（`b6b6dc1`）三条根因：非 owner 节点事务内 DML 只落 `Session.pendingRemote` 导致远端 region 读不到、autocommit 语句内触发器跨 region 写挂 `pendingRemote` 导致外层 ops 丢弃、UPDATE 非索引列时新旧索引键相同导致 `WriteBatch` 中 Delete 恒胜。v1.13 在 202 / 203 上同步全绿 |

> 遗留观察项（不计入 KNOWN / DEFECT）：v1.13 复测发现 follower 上连续跑套件时仍会出现 `corrupted row` / `duplicate primary key` 的间歇失败，根因是复制未静默（节点间需等待 ≥180 秒），属测试编排而非功能缺口；建议后续在套件内内置"复制静默探测 + 就绪等待"，替代人工等待。

## 7. 测试用例 ID 映射索引

> 当前口径：`openxdb_test_suite_v1.13.sh`（套件版本 v1.13，共 268 条断言）于 2026-12-06 对 v2.3.0 实测，**三节点串行全绿**：192.168.100.201（leader）、192.168.100.202、192.168.100.203 均为 `PASS=268 FAIL=0 KNOWN=0 DEFECT=0`（日志 `suite_201.log` / `suite_202.log` / `suite_203.log`）；二进制 `md5 dc2a4b41ad4beaabd882fa963b22e821`，三节点一致，旧二进制备份 `/usr/local/bin/openxdb.bak.pre_w15`。跑前统一 `SET auto_balance=off` / `SET auto_balance_interval=3600`（执行器进程级配置），跑完恢复 `on` / `3`；follower 上跑套件须等复制静默 ≥180 秒，否则会出现 `corrupted row` / `duplicate primary key` 的间歇失败。原地保留历史说明：v1.10 至 v1.13 各轮的中间口径见本节各工作包段落与 §7.6 末尾全量口径表。
> 历史口径：v2.1.2 首次实测为 `PASS=115 FAIL=2 KNOWN=42 DEFECT=1`（`oxsuite_20261202_171206.log`）；v2.1.4 为 `PASS=149 FAIL=0 KNOWN=13 DEFECT=1`（`oxsuite_20261203_v14b.log`）；v2.2.0 W7 为 `PASS=157 FAIL=0 KNOWN=12 DEFECT=1`（`oxsuite_194830_v15g.log`）；v2.2.0 W9 为 `PASS=166 FAIL=0 KNOWN=10 DEFECT=1`（`oxsuite_w9a.log`）；v2.3.0 W13-1 为 `PASS=200 FAIL=0 KNOWN=1 DEFECT=0`（`TC-SES-101` 转正）；v2.3.0 W13-2 为 `PASS=205 FAIL=0 KNOWN=0 DEFECT=0`（`TC-REG-003` 转正）；v2.3.0 W14 为 `PASS=193 FAIL=0 KNOWN=2 DEFECT=0`（v1.10 口径，非 leader 五条写转发用例转 PASS）；v2.3.0 W15 为 `PASS=268 FAIL=0 KNOWN=0 DEFECT=0`（v1.13）。v2.1.3 / v2.1.4 / v2.2.0 / v2.3.0 各工作包落地后条目陆续转 PASS，已实现的 42 条 KNOWN 已全部从下表移出。
>
> v2.2.0 W10 口径（2026-12-04，本地）：`TC-VIEW-101`、`TC-FUN-113`、`TC-PROC-102`、`TC-TXN-101`、`TC-REG-004` 五项已在源码侧实现，本地 `go build ./...`、`go vet ./...`、`go test ./pkg/sql/ -count=1` 全绿，本节对应行已删除；`TC-REG-003` 因与既有 BLOB hex 口径语义互斥单独保留（见 §7.5）。真机套件 v1.8 升级与三节点回归在 W10 收尾时执行，届时同步上表统计。
> v2.2.0 W10 口径（2026-12-04，真机三节点）：套件升级为 v1.8（`/root/openxdb_test_suite_v1.8.sh`，三节点同文件），5 条 KNOWN 转正并新增 16 条正向断言（`TC-VIEW-102`、`TC-FUN-114` / `115`、`TC-PROC-108` / `109` / `110`、`TC-TXN-102` / `103`、`TC-REG-007` / `008` / `009` 及上述转正项本身）。三节点滚动替换到 W10 构建产物（`md5 21f771580f7de61645985128dfcaf675`，三节点一致，旧二进制备份 `/usr/local/bin/openxdb.bak_v220w10`）后实测：201（leader）`PASS=182 FAIL=0 KNOWN=5 DEFECT=1`（`oxsuite_w10a2.log`）；202 `PASS=179 FAIL=3`（`oxsuite_w10b3.log`）；203 连续两次 `PASS=178 FAIL=4`（`oxsuite_w10c_r1.log` / `oxsuite_w10c_r2.log`）。202 / 203 失败仍固定为 `TC-TRIG-004` / `TC-TRIG-008` / `TC-TXN-006` 三条非 leader 写转发边界，203 另含 `TC-TXN-102`（W10 新增的 `START TRANSACTION` read-your-writes，与 `TC-TXN-006` 同源，202 上通过、203 上稳定失败，属同一节点角色差异而非 W10 回归，未改套件口径）。统计差额 182 - 16 = 166 与 v1.7 主口径完全对齐。
> 首次全量执行时 201 出现 `PASS=113 FAIL=69`，失败集中在 `corrupted row` / `duplicate primary key: sx_emp`，根因是 v1.7 及更早套件在 `sx_emp` 等表上留下的残留数据（见 §7.6 末行观测项），先在三节点逐表 `DROP TABLE IF EXISTS` 后复跑即恢复全绿，同一 W10 二进制无改动，故不判为回归；后续执行全量套件前应先做跨节点 `sx_*` 表清理，而不是只清理被测节点本地。
> > 使用约定：① "对应条目"列指向本文 §1–§6 的现有小节，小节重排须同步本表；② "计划版本 / 工作包"为内部排期口径（排期文档按既有约定不入库），以实际 Release 为准；③ 某条用例转 PASS 后，须同时在对应条目里删掉旧口径并删掉本表行，不要只改统计数。

### 7.1 M1 DDL 建表与结构变更（0 条）

`TC-DDL-101` ~ `TC-DDL-110` 已全部落地：`TC-DDL-107` / `108` / `109` 属 v2.1.3 W2（列级 `AUTO_INCREMENT`、`UNIQUE`、`DEFAULT`，§1.11），`TC-DDL-101` ~ `106`、`110` 属 v2.1.4 W1（类型声明集中归一，§1.12），`TC-DDL-111` 属 v2.1.4 W5（`DESCRIBE` / `SHOW COLUMNS`，§1.13）。本节已无用例行，保留标题仅作为索引完整性占位。

### 7.2 M3 查询能力（0 条）

`TC-QRY-107` 已随 v2.2.0 W9 转正（2026-12-04），本节 0 条。

> v2.2.0 W8 落地状态（2026-12-03）：`TC-QRY-114`（`ORDER BY` 直接书写聚合函数）已实现并从本节 KNOWN 清单移出，能力边界见 §1.18，实现见 `pkg/sql/order_expr.go`（`exprHasAggFunc` / `orderByHasAggFunc` / `selectListHasAgg` / `dropAggOrderByItems`）与 `pkg/sql/executor.go` 的 `execSelectRel` 入口守卫，本地用例见 `pkg/db/db_v220w8_orderby_agg_test.go`（`TestV220W8OrderByAgg*`，含无 `GROUP BY` 隐式单组、`requires GROUP BY` 报错、`WHERE` 聚合、`ROW_NUMBER()` 缺 `OVER`、未知列引用五类断言）。套件 v1.6 起把 `TC-QRY-114` 由 `known_err` 升级为正向强断言，并新增 `TC-QRY-115`（聚合表达式 `SUM(sal)*2` 升序）、`TC-QRY-116`（聚合键 + 列键混排多键）、`TC-QRY-117`（`ORDER BY SUM(sal)` 与 `SELECT SUM(sal) AS s` 同口径）、`TC-QRY-118`（`SELECT` 无聚合却在 `ORDER BY` 用聚合必须报 `requires GROUP BY`）共 4 条。
> 套件 v1.6 实测（2026-12-03）：三节点重启到 `8fa8ced` 构建产物（`md5 ca71e0ec1bb7ffb4cd65d1a4369b60a9`，三节点一致，旧二进制备份 `/usr/local/bin/openxdb.bak_v220w8`）后，连续三次全量回归均为 `PASS=162 FAIL=0 KNOWN=11 DEFECT=1`（`oxsuite_w8a.log`、`oxsuite_w8b.log`、`oxsuite_w8c.log`），W8 目标用例 `TC-QRY-114`~`118` 全部正向 PASS。
> v2.2.0 W9 落地状态（2026-12-04）：`TC-QRY-107`（关联 `EXISTS` 子查询）已实现并从本节 KNOWN 清单移出，提交 `dcabcec`（`feat(sql): 关联 EXISTS 子查询支持（TC-QRY-107）`），实现见 `pkg/sql/subquery_correlated.go`（作用域解析 `subScope`、外层行绑定 `bindOuterRow`、条件树外层列收集 `collectSubOuterCols` / `collectWhereOuterCols` / `collectCondsOuterCols` / `collectCondOuterCols` / `collectExprOuterCols`）、`pkg/sql/distributed_subquery.go`（关联 `EXISTS` 跳过一次性预计算、改走 `existsSubqueryBound` 逐行绑定）、`pkg/sql/executor.go`（`collectSelectCols` 对 `WHERE` / `HAVING` 中 `Cond.Sub` 接入外层列收集），本地用例 `pkg/db/db_v220w9_correlated_exists_test.go`（`TestV220W9`，5 个场景）。关键根因：列投影下推原先只收集本层引用，外层关联列（如 `e.dept_id`）未被投影携带，绑定阶段报 `unknown column`；修复点还包括表达式叶子须取 `Expr.Col`（`Expr.Ref` 仅为限定前缀）。
> 套件 v1.7 口径（2026-12-04）：`TC-QRY-107` 由 `known_err` 升级为正向强断言（期望 `alice bob`），新增 `TC-QRY-119`（`NOT EXISTS` 关联子查询）、`TC-QRY-120`（关联列参与表达式 `d.id+1=e.dept_id+1`）、`TC-QRY-121`（子查询常量非 1）共 3 条。三节点滚动替换到 `dcabcec` 构建产物（`md5 e2d34ea8770f7959a9cadcd4fb611f21`，三节点一致，旧二进制备份 `/usr/local/bin/openxdb.bak_v220w9`）后，201 全量回归 `PASS=166 FAIL=0 KNOWN=10 DEFECT=1`（`oxsuite_w9a.log`）；定向探针另确认表达式关联、常量非 1、`JOIN ON` + 关联 `EXISTS`、未知关联列报错四类语义符合预期。
> 非 leader 节点差异（2026-12-04，首次在 202 / 203 执行全量套件时暴露）：202 / 203 上 `PASS=163 FAIL=3`，失败固定为 `TC-TRIG-004`（`AFTER INSERT` 触发器副作用未写入审计表，`got[0] want[1]`）、`TC-TRIG-008`（随后审计表计数 `got[0] want[1]`，同源）、`TC-TXN-006`（事务内 read-your-writes 读到 `11.00` 而非 `777.00`），同一 SQL 序列在 201 上全部通过。W9 提交仅改动上述 4 个 SQL 层文件（`git diff --stat a7856b2 dcabcec`：4 files changed, 633 insertions(+), 1 deletion(-)），未触及 DML / 触发器 / 事务路径，故不判为 W9 回归；根因指向写转发后本地会话的己写可见性与触发器副作用执行位置，属节点角色差异。后续工作包需用独立探针做 W8 / W9 二进制 A/B 对照后定性，在此之前不改套件口径、不勾 PASS。
> v2.2.0 W7 落地状态（2026-12-03）：`TC-QRY-105`（`UNION` / `UNION ALL`）与 `TC-QRY-106`（`ORDER BY` 接表达式）已实现并从本节 KNOWN 清单移出，能力边界见 §1.17 / §1.18，实现见 `pkg/sql/union.go`、`pkg/sql/order_expr.go`，本地用例见 `pkg/db/db_v220w7_union_orderby_test.go`；套件 v1.5 起把这两条由 `known_err` 升级为正向强断言（`UNION` 去重 / `UNION ALL` 保留重复 / 多段合并 / 列数不一致报错 + `ORDER BY` 列×常数 / 取模多键 / 列间运算 / 聚合结果别名表达式，共 8 条）。
> v2.2.0 W7 缺陷修复（2026-12-03）：真机首轮 v1.5 回归暴露 `TC-QRY-113` 失败，根因是聚合结果集上表达式排序键按原始行下标预计算、比较器却拿到切片位置下标，首次交换后键序与行内容错位（表现为乱序而非报错），已在 `sortGroupResult` 改为按下标序列排序后重排；同时确认 `ORDER BY` 中直接书写聚合函数（`ORDER BY SUM(sal)`）仍被 `parseColumnRef()` 的聚合守卫拒绝，拆为独立用例 `TC-QRY-114` 并登记 KNOWN，排期 W8，不为凑指标改写口径。`TC-QRY-107` 的关联列绑定仍未实现，继续保留 KNOWN。
> 套件 v1.5 实测（2026-12-03）：三节点重启到 `e57cbc2` 构建产物（`md5 95120d9975d47f589a4e42a94d5cae07`，三节点一致）后，连续三次全量回归均为 `PASS=157 FAIL=0 KNOWN=12 DEFECT=1`（`oxsuite_194830_v15g.log`、`oxsuite_*_v15h.log`、`oxsuite_*_v15i.log`），W7 目标用例 `TC-QRY-105` / `106` / `108`~`113` 全部正向 PASS。
> 待观察（不计入 KNOWN / DEFECT，2026-12-03）：其中一次回归（`oxsuite_194748_v15e.log`）在 `TC-DML-014` 断言处读到 `DELETE FROM sx_emp WHERE id=4` 生效后行数仍为 4（其后 `TC-DML-018`~`TC-DML-022`、`TC-QRY-002`/`004`/`005`、`TC-VIEW-002`/`003`/`012` 连锁 FAIL），紧接的复跑即恢复全绿且未再复现。表现为疑似偶发写入丢失 / 副本可见性滞后，属独立于 W7 的既有链路问题，需在后续工作包用单独用例定向复现后再定性，暂不改套件口径。

> v2.1.3 W3 落地状态（2026-12-02）：`TC-QRY-101` ~ `104` 已实现（条件表达式树），口径见 §1.10；`TC-QRY-107` 仅非关联 `EXISTS` 可用，关联列绑定仍未实现，继续保留 KNOWN。（该口径已由 v2.2.0 W9 更新，见本节 W9 落地状态。）
> v2.1.3 W3 后续（2026-12-02）：`HAVING` 与 `CASE WHEN` 分支条件已升级为条件表达式树，用例见 `cond_tree_w3_having_case_test.go`；`NULL` 相关差异（`HAVING` / `CASE WHEN` 的 `NOT` 为二值取反）已在 §1.10 显式记录。

### 7.3 M4 内置函数（0 条）

`TC-FUN-113` 已随 v2.2.0 W10 转正（2026-12-04），本节 0 条。

> v2.2.0 W10 落地状态（2026-12-04）：`TC-FUN-113`（`CREATE FUNCTION`）已实现并移出 KNOWN 清单。parser 在 `CREATE` / `DROP` / `SHOW` 三处分支新增 `FUNCTION`，支持 `CREATE FUNCTION <name>([[IN|OUT|INOUT] <p>] <type>) RETURNS <type> <body>`、`DROP FUNCTION [IF EXISTS]`、`SHOW FUNCTION STATUS [LIKE]`；函数与存储过程共用 `m:procedures` 目录，以 `ProcedureMeta.IsFunction` / `Returns` 字段区分，并做同名互斥（名称已被过程占用时报 `name already used by a procedure`，`CALL` 一个函数报 `name refers to a function, not a procedure`，`SHOW PROCEDURE STATUS` 跳过函数条目）。函数体仅校验包含 `RETURN` 且非空，**用户函数暂不支持在表达式中调用**（`SELECT myfunc(1)` 不在本轮范围）；`SHOW CREATE FUNCTION` 明确拒绝并提示改用 `SHOW FUNCTION STATUS`。能力边界见 §1.3，本地用例见 `pkg/sql/reg_function_v220_test.go`。
> v2.1.4 W4 落地状态（2026-12-03）：`TC-FUN-101` ~ `TC-FUN-112` 已全部实现（含 `CAST`，原计划列在 W5），实现见 `pkg/sql/scalar_func.go`、用例见 `pkg/sql/w4_scalar_func_test.go`，能力边界见 §1.14；`TC-FUN-113`（`CREATE FUNCTION` 语法分支）属 v2.2.0 W8，继续保留。

### 7.4 M5 / M6 / M7 / M8 存储程序与事务（0 条）

`TC-PROC-101`、`TC-PROC-106`、`TC-TRIG-101` 已随 v2.2.0 W11 转正（2026-12-04），本节 0 条。

> v2.2.0 W11 落地状态（2026-12-04）：三项已实现并移出 KNOWN 清单——① `TC-PROC-101`：协议层 `splitSQLStatements` 增加复合体块感知，`CREATE ... PROCEDURE / FUNCTION / TRIGGER` 语句在 `BEGIN ... END`（含嵌套、`END IF`、`CASE ... END` / `END CASE`）深度大于 0 时不再按分号切分，过程体整体下发给 SQL 层（`BEGIN;` 与 `BEGIN WORK;` 不计为块起点，仍按语句边界处理）；② `TC-PROC-106`：根因在过程体解析收尾——过程体原文末尾无分号时（如 `SET o=1`），`procParser.collectUntil` 会把词法层追加的 `tokEOF` 占位 token 收进表达式，导致 `unexpected token in procedure expression`；修复为遇到 `tokEOF` 立即结束收集，`SET <param> = <expr>` 得以求值并经既有 `execCallOut` 回写调用方 `@变量`（`INOUT` 同路径）；③ `TC-TRIG-101`：触发器 `BEGIN ... END` 复合体在协议层切分修正后即可整体保存并由 `execTriggerBody` 逐条执行，`CREATE TRIGGER` 侧无需额外改动。本地用例见 `pkg/mysqlproto/mysqlproto_multistmt_test.go`（11 条复合体切分用例）与 `pkg/sql/w11_proc_trigger_v220_test.go`（`TestW11ProcMultiStatementBody`、`TestW11ProcOutParamSet`、`TestW11ProcOutParamMultiStmt`、`TestW11ProcInoutParam`、`TestW11TriggerCompositeBody`、`TestW11TriggerCompositeMultiStmt`）。
> 边界：触发器/过程体内表达式仍不支持与 `NEW.<col>` 组合的算术运算（如 `VALUES(NEW.id + 1, ...)` 会报 `expected )`），该能力不在 W11 范围，另记能力边界。
> v2.2.0 W11 真机验收（套件 v1.9，2026-12-04，三节点均替换为 W11 二进制 `md5 c2e6d5696b5dc72630c6db0758729e97`）：`TC-PROC-101`、`TC-PROC-106`、`TC-TRIG-101` 在 leader 201 全部转 PASS，本节 KNOWN 由 5 条降至 2 条（仅剩 `TC-SES-101`、`TC-REG-003`）。真机首跑曾出现 `expected keyword END at 73, got ")"`，取证确认根因不在服务端切分：`mysql` CLI 默认不协商 `CLIENT_MULTI_STATEMENTS`，会在**客户端本地**按分号切分，服务端日志里只能看到半截 `CREATE PROCEDURE ... VALUES(912,'a')`；套件 v1.9 因此新增 `CONN_D`（`--delimiter=//`）与 `assert_ok_d`，复合体定义整体下发，并补 `TC-PROC-111/112`（CALL 与两条写入均生效）、`TC-TRIG-111/112/113`（复合触发器触发、副作用、DROP）。`OUT` 参数侧同步修正套件口径：用户变量是会话级，`TC-PROC-113` 改为同连接 `CALL sx_p_out(@r); SELECT @r` 断言回写为 `1`，`TC-PROC-114` 改为反证——独立会话 `SELECT @r` 应报 `user variable not set`。套件 v1.9 变更后三节点统计：201（leader）`PASS=192 FAIL=0 KNOWN=2 DEFECT=1`；202、203 均 `PASS=187 FAIL=5 KNOWN=2 DEFECT=1`，失败项完全一致（`TC-TRIG-004`、`TC-TRIG-008`、`TC-TRIG-112`、`TC-TXN-006`、`TC-TXN-102`），定性见 §7.6。另注：203 无本地 `mysql` 客户端，其口径为从 201 以 `OX_HOST=192.168.100.203` 远程连接执行。

> v2.2.0 W10 落地状态（2026-12-04）：三项已实现并移出 KNOWN 清单——① `TC-VIEW-101`：`CREATE` 分支识别 `OR REPLACE` 组合，重建同名视图时复用既有视图目录条目（边界见 §1.8）；② `TC-PROC-102`：过程/函数入参类型统一走 `parseRoutineParamType`，接受 `VARCHAR(n)` / `CHAR(n)` / `CHARACTER VARYING(n)` / `DECIMAL(p,s)` 等并归一到既有标量类型（`INT` / `TEXT` / `DECIMAL`），仍是归一存储、不保留长度约束（边界见 §1.3）；③ `TC-TXN-101`：`START TRANSACTION [READ WRITE|READ ONLY]` 接入 parser 并映射为 `BEGIN` 语义（边界见 §1.5）。本地用例见 `pkg/sql/reg_view_orreplace_v220_test.go`、`pkg/sql/reg_function_v220_test.go`（`TestW10ProcedureVarcharParam`）、`pkg/sql/reg_txn_v220_test.go`。

> v2.1.4 W6 落地状态（2026-12-03）：`TC-PROC-105`（`SHOW PROCEDURE STATUS`）已实现，实现见 `pkg/sql/show_status.go`（`execShowProcedureStatus`）、解析见 `pkg/sql/parser.go`，用例见 `pkg/sql/show_status_w6_test.go`，能力边界见 §1.15。

### 7.5 M10 / M12 会话与兼容性（0 条）

`TC-SES-101` 已随 v2.3.0 W13-1 转正、`TC-REG-003` 已随 v2.3.0 W13-2 转正（2026-12-06），本节 0 条。

> v2.3.0 W13-1 落地状态（2026-12-06）：`TC-SES-101`（用户变量会话级隔离）已实现并移出 KNOWN 清单——用户变量键归一化（补 `@` 前缀、转小写，大小写不敏感），`SET @v = 小数/指数` 保真（整数落 `INT`、小数落 `DECIMAL`，不再被 `ParseInt` 吞成 `0`），`SELECT @a + 1` 走 `parseExpr`，`execSelect` 入口统一 `resolveSelectColumnVars`；新增 `w131_user_var_test.go` 五组用例；真机三节点 v1.11 回归 `PASS=200 FAIL=0 KNOWN=1 DEFECT=0`，`TC-SES-101` 由 `known_err` 升级为正经断言（跨连接必须报 `user variable not set`）。能力边界见 §1.19。
> v2.3.0 W13-2 落地状态（2026-12-06）：`TC-REG-003`（`BLOB` 普通字符串写入）已实现并移出 KNOWN 清单——普通字符串按 UTF-8 原始字节落库，合法 hex 文本仍按 hex 解释，输出层（MySQL 文本/二进制协议、行协议、CSV、JSON、PARQUET）按原始字节还原（`blobValueFromText` / `blobTextSafe` / `Bytes` / `OutputText`）；真机三节点 v1.12 回归 `PASS=205 FAIL=0 KNOWN=0 DEFECT=0`，本节 KNOWN 清零。能力边界见 §1.4 的 W13-2 补充。

> v2.2.0 W10 落地状态（2026-12-04）：`TC-REG-004`（`X''` 十六进制字面量）已实现并移出 KNOWN 清单——词法层新增独立 token `tokHexString`（校验长度为偶数、字符落在 `0-9a-fA-F`，否则报 `invalid hex literal`；未闭合报 `unterminated hex literal`），字面量层直接产出 `Kind=BLOB` 的值，因此 BLOB 列无需经过 hex 文本校验即可落字节，写入字符列时按原始字节还原（`X'414243'` → `ABC`），读取/导出仍以大写 hex 文本承载，与既有 BLOB 表示一致（边界见 §1.4）。本地用例见 `pkg/sql/reg_blob_v220_test.go`。
> `TC-REG-003` 仍保留：本次核查确认它与既有 BLOB 口径**语义互斥**——BLOB 列现接受「合法 hex 文本」并按 hex 解码（`'0a1b'` → `0A1B`，P1 类型用例、PARQUET 导出、物化视图均依赖该口径），而 `TC-REG-003` 要求「任意普通字符串按原始字节落库」（`'bin'` → `62696E`），两者对同一字面量给出不同字节；同时既有断言要求 `'xyz'` 必须报 `invalid BLOB hex`，与「普通字符串一律当字节」直接冲突。要转正需先定口径（对齐 MySQL 原文存储 / 保留 hex 扩展），并同步改协议渲染、CSV/PARQUET 导出与 §1.4 描述，属语义变更而非语法补齐，故不在 W10 内处理。

> v2.1.4 W6 落地状态（2026-12-03）：`TC-SES-102`（`SHOW STATUS`）已实现，实现见 `pkg/sql/show_status.go`（`execShowStatus`，含 `GLOBAL` / `SESSION` 作用域与 `LIKE` 过滤），用例见 `pkg/sql/show_status_w6_test.go`，能力边界见 §1.15。

### 7.6 与之并行的缺陷项（不计入 KNOWN 条目数）

| 用例 ID | 现象 | 对应条目 | 处置 |
| --- | --- | --- | --- |
| TC-ERR-002 | 唯一索引未拦截重复值 | 6.2 | **已修复，转 PASS（v2.3.0）**：真实根因不是校验缺失，而是三条链路问题——W12（`e27baab`）修索引键编码尾部 `p` 导致的小写索引值落在扫描范围外、`nextTableID` 复用造成的残留索引键撞名；W12-FIX（`ade7640`）修事务内同 key 后写被 Delete 恒胜；W14-3（`b6b6dc1`）修 2PC 批次按 key 折叠。套件 v1.13 三节点该用例全 PASS、`DEFECT=0`。此前"套件仍报成功"的取证细节见本节末历史备注 |
| TC-MDB-003 | 不同库可建同名表被判 FAIL | 6.1 | v2.1.2 已修复，属套件断言滞后；套件 v1.1 起转 PASS |
| TC-MDB-004 | 新库内 `SHOW TABLES` 为空被判 FAIL | 6.1 | 同上，套件 v1.1 起转 PASS |
| TC-DML-022 | 跨节点 `ORDER BY sal DESC LIMIT 1 OFFSET 1` 返回第二物理行 | 1.16 | v2.1.4 W6 已修复：根因为 `SortSpec` 漏传 `DECIMAL` 列 `Scale`，远端排序键解析失败后被比较函数吞错、排序退化为物理键序；现改为键预解析 + 解析失败 fail-fast（`pkg/cluster/server.go` 的 `sortRowsBySpec` / `sortKeyLess`），并用 `pkg/db/db_v214w6_decimal_orderlimit_test.go`（三 region 跨节点）与 `pkg/cluster/v214w6_sort_spec_test.go` 覆盖，口径见 §1.16；套件 v1.2 起转 PASS |
| TC-ERR-007 | `CREATE TABLE sx_bad(c BIGINT)` 被判"应报错" | 1.12 | v2.1.4 W1 起 `BIGINT` 属合法类型别名，该断言已过期；套件 v1.2 改为以非法类型名（`FOO`）验证报错，已转 PASS |
| — | `DROP TABLE` 后同库重建同名表，偶发 `corrupted row` / `duplicate primary key` | 1.16 / 6.2 | 测试环境观测项（2026-12-03）：脏表残留后重建会命中存储层残留数据，重启节点后恢复；套件 v1.4 已为 DDL 段加 `drop_table` 前置清理，暂按环境问题记录，若稳定复现再升级为缺陷。**W10 复核（2026-12-04）**：套件 v1.8 首次在 201 全量执行时 `FAIL=69`，失败面与上述症状完全一致；三节点逐表 `DROP TABLE IF EXISTS sx_*` 后同一二进制复跑 `FAIL=0`，确认是跨节点残留而非 W10 改动导致，处置仍为"执行前跨节点清理"，不改代码 |
| — | 非 leader 节点写转发可见性差异：`TC-TRIG-004`、`TC-TRIG-008`、`TC-TRIG-112`、`TC-TXN-006`、`TC-TXN-102` | 3 / 1.5 | **已修复（v2.3.0 W14，`b6b6dc1`）**：三条根因——非 owner 节点事务内 DML 只落 `Session.pendingRemote` 导致远端 region 读不到己写、autocommit 语句内触发器跨 region 写挂在 `pendingRemote` 上导致外层 ops 被丢弃、UPDATE 非索引列时新旧索引键相同导致 `WriteBatch` 中 Delete 恒胜（改为按 key 折叠写后胜出）；套件 v1.13 在 202 / 203 上同套件全绿，五条用例均转 PASS |

> 历史备注·TC-ERR-002（2026-12-03 取证，结论已被 v2.3.0 覆盖）：套件 v1.4 实测仍报 `DEFECT`（`INSERT INTO sx_emp(id,name) VALUES(501,'alice')` 返回成功），但手工按协议路径重放**不复现**——建 `CREATE UNIQUE INDEX` 后插入重复 `name` 均被正确拒绝（`duplicate unique key`），已覆盖空表建索引 / 带数据建索引、`ADD COLUMN INT`、`ADD COLUMN VARCHAR(n)`、`ADD`+`DROP COLUMN`、建视图与物化视图、建/删触发器前后共 6 个时点，全部 rc=1（探针 `probe_uq.sh` / `probe_alter_uq.sh` / `probe_uq2.sh` / `probe_replay.sh`）。当时倾向"套件上下文残留或时序问题"，v2.3.0 复核确认真实根因在索引键编码与事务内同 key 折叠（见上表）。
> 历史备注·非 leader 写转发可见性（2026-12-04 取证，结论已被 v2.3.0 W14 覆盖）：5 条仅在 202/203 稳定复现，同一 W11 二进制在 leader 201 全部 PASS；当时定性为"写请求转发 leader 后、本连接读路径未观察到提交结果的一致性窗口，属集群读写可见性而非 SQL 语义缺口"，处置为"暂不改套件口径、不转 KNOWN，待 §3 分布式边界专项修复"。W14 复核确认为三条具体实现缺陷（`pendingRemote` 未合入远端读视图、触发器跨 region 写被丢弃、`WriteBatch` 折叠次序），非泛化的可见性窗口。

> 全量口径（套件 v1.4）：149 PASS + 13 KNOWN + 1 DEFECT = 163 行；（套件 v1.5，v2.2.0 W7）：157 PASS + 12 KNOWN + 1 DEFECT = 170 行；（套件 v1.6，v2.2.0 W8）：162 PASS + 11 KNOWN + 1 DEFECT = 174 行；（套件 v1.7，v2.2.0 W9）：166 PASS + 10 KNOWN + 1 DEFECT = 177 行；（套件 v1.8，v2.2.0 W10，leader 201）：182 PASS + 5 KNOWN + 1 DEFECT = 188 行；（套件 v1.9，v2.2.0 W11，leader 201）：192 PASS + 2 KNOWN + 1 DEFECT = 195 行，非 leader 202/203 同套件为 187 PASS + 5 FAIL + 2 KNOWN + 1 DEFECT = 195 行（5 条 FAIL 见 §7.6 写转发可见性差异）。（套件 v1.10，v2.3.0 W14）：193 PASS + 2 KNOWN + 0 DEFECT = 195 行；（套件 v1.11，v2.3.0 W13-1）：200 PASS + 1 KNOWN + 0 DEFECT = 201 行；（套件 v1.12，v2.3.0 W13-2）：205 PASS + 0 KNOWN + 0 DEFECT = 205 行；（套件 v1.13，v2.3.0 W15，**三节点一致**）：268 PASS + 0 KNOWN + 0 DEFECT = 268 行，`FAIL=0`。截至 v2.3.0（套件 v1.13）**KNOWN 与 DEFECT 均已清零**，v2.2.0 W11 时残留的最后 2 条 KNOWN（`TC-SES-101`、`TC-REG-003`）已分别在 W13-1、W13-2 转 PASS；历史 42 条 KNOWN 中 42 条已全部随 v2.1.3 / v2.1.4 / v2.2.0 / v2.3.0 各工作包转 PASS，另有 9 条 DDL 属"残留表导致假 KNOWN"（失败原因是 `table already exists` 而非类型不支持），已在套件 v1.4 通过 `drop_table` 前置修正。

---

*（内容由AI生成，仅供参考）*
