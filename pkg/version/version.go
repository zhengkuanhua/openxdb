// Package version 定义 OpenXDB 发布版本号的单一事实源。
//
// 该包不依赖仓库内任何其他包，可被 cmd/openxdb、pkg/mysqlproto、pkg/sql 等
// 任意层引用而不产生依赖环。发版时仅需修改本文件的 Version 常量：
// CLI 版本输出、MySQL 握手版本串（Server Greeting）与 select version()
// 均从该常量派生，避免多处独立常量漂移。
package version

// Version OpenXDB 当前发布版本号（发版唯一改动点）。
// v2.1.0 已发布（韧性/一致性收敛线：H1~H8 与 D1~D5，库目录跨节点同步、SHOW 兼容补齐、
// HA 隔离与自愈）；v2.1.1 未单独发版，其内容（D1-R 周期性 catalog 全局对齐）与本版
// D1-R-1 删除墓碑与权威裁决、D1-R-2 入向目录拉取合并为 v2.1.2 一次交付，
// 发版前须与 tag 一致；握手串与 select version() 随常量派生，无需另改。
const Version = "v2.1.2"

// MySQLServerPrefix MySQL 兼容版本串前缀（mysql CLI 依赖该前缀识别服务端版本）。
const MySQLServerPrefix = "8.0.36-OpenXDB "

// ServerVersion 服务器版本串：8.0.36-OpenXDB v2.1.2。
// 握手包与 select version() 共用该串，保证两处口径恒定一致。
const ServerVersion = MySQLServerPrefix + Version
