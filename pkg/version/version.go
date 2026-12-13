// Package version 定义 OpenXDB 发布版本号的单一事实源。
//
// 该包不依赖仓库内任何其他包，可被 cmd/openxdb、pkg/mysqlproto、pkg/sql 等
// 任意层引用而不产生依赖环。发版时仅需修改本文件的 Version 常量：
// CLI 版本输出、MySQL 握手版本串（Server Greeting）与 select version()
// 均从该常量派生，避免多处独立常量漂移。
package version

// Version OpenXDB 当前发布版本号（发版唯一改动点）。
// v2.1.0 已发布（韧性/一致性收敛线：H1~H8 与 D1~D5，库目录跨节点同步、SHOW 兼容补齐、
// HA 隔离与自愈）；v2.1.1 未单独发版，其内容（D1-R 周期性 catalog 全局对齐）与
// D1-R-1 删除墓碑与权威裁决、D1-R-2 入向目录拉取合并为 v2.1.2 一次交付；
// v2.1.3（W2/W3 列级约束与条件表达式树）、v2.1.4（W1/W4/W5/W6 类型别名、标量函数、
// 列清单入口与 SHOW STATUS）、v2.2.0（W7~W12 集合运算、聚合排序、关联子查询、语法
// 补齐、复合体与索引修复）、v2.3.0（W13~W15 会话变量隔离、BLOB 口径、跨节点读己写与
// 派生路径按库寻址、用户函数表达式调用与 JSON 通配）、v2.4.0（W16 视图与物化视图按库
// 寻址与存量归属迁移、W17 函数原地覆盖/流程控制函数体/JSON 通配路径写入）依次落地；
// v2.6.0 系列（P2 写路径接线：binlog v3 + 多数派提交确认 + 未提交尾截断）当前为预发布
// 阶段，P3 选举与故障注入矩阵（I1~I6）、P4 默认翻转尚未完成，故本快照标记为
// v2.6.0-rc.2 预发布版本（R1~R7 一致性缺陷修复入库并推送双远端、故障注入骨架
// 入库、三节点真机复测通过；P3 四开关默认仍全关，I1~I6 基线口径矩阵与 RPO=0
// 未重验），不得据此认定正式 v2.6.0 已发布；
// 发版前须与 tag 一致；握手串与 select version() 随常量派生，无需另改。
const Version = "v2.6.0-rc.2"

// MySQLServerPrefix MySQL 兼容版本串前缀（mysql CLI 依赖该前缀识别服务端版本）。
const MySQLServerPrefix = "8.0.36-OpenXDB "

// ServerVersion 服务器版本串：8.0.36-OpenXDB v2.6.0-rc.2。
// 握手包与 select version() 共用该串，保证两处口径恒定一致。
const ServerVersion = MySQLServerPrefix + Version
