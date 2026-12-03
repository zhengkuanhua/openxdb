// Copyright (c) 2024-2026 OpenXDB Contributors
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published
// by the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package sql

import (
	"strings"
	"sync"
)

// v2.1.0 H5：MySQL 会话信息函数（DATABASE / SCHEMA / USER /
// CURRENT_USER / SESSION_USER / SYSTEM_USER）。
//
// 背景：D7.2 起无参标量函数求值仅登记 VERSION()，MySQL 客户端与 ORM 在
// 握手后普遍会探测 DATABASE() / USER()（如 Connector/J 的会话初始化、
// GORM/MyBatis 的连接校验、Navicat 的库信息展示），缺失时直接得到
// unsupported scalar function，连接初始化的体验与 MySQL 明显偏离。
//
// 设计取舍：
//   - 求值位置与 VERSION() 完全一致（execSelect 无 FROM 分支、finishSelect
//     投影、finishRel 投影三个投影点统一经 evalScalarFuncWithSession），
//     不引入新的执行路径，也不参与 WHERE/ORDER BY 表达式求值；
//   - 会话用户由执行入口（ExecuteTextAsSession）每条语句写入 Session，
//     SQL 层不保存凭据、不复制鉴权库（权限判定仍由 checkPrivilege(user)
//     独立完成），会话信息函数只反映"当前语句以谁的身份执行"；
//   - 与数据无关、仅随会话变化的函数不参与 M9 查询缓存（见
//     selectHasSessionInfoFunc 与 ExecuteTextAsSession 的缓存准入条件），
//     避免缓存命中把 A 会话的 USER() 返回给 B 会话；
//   - 返回值形态按 MySQL 客户端习惯：DATABASE()/SCHEMA() 恒返回有效库名
//     （OpenXDB 连接即属 default 库，无"无当前库"连接态，故不返回 NULL）；
//     USER() 系列返回 "user@host"，OpenXDB 无客户端主机维度，host 固定为
//     "%"（边界与取舍见 KNOWN_LIMITATIONS §1.9）。

const (
	// sessionUserHost 会话信息函数的 host 部分：OpenXDB 无客户端主机维度，
	// 账号模型只有用户名（见 authz.go / GRANT 语法），统一取 MySQL 通配
	// 主机 "%"，与 MySQL 客户端 "user@host" 的展示习惯保持一致。
	sessionUserHost = "%"
	// sessionGuestUser 未鉴权降级用户（user 为空串，见 authz.go 说明）在
	// 会话信息函数中的展示名：与权限语义一致地显式暴露为 guest，不伪装成
	// root，也不返回空串（空串会让客户端误判为"会话未就绪"）。
	sessionGuestUser = "guest"
)

// isSessionInfoFunc 判定函数名是否为已登记的会话信息函数（大小写不敏感）。
// v2.1.4 W4 起 CONNECTION_ID() 并入本组：同为"随会话变化、与数据无关"的
// 无参函数，共用投影求值路径与缓存准入判定。
func isSessionInfoFunc(name string) bool {
	switch strings.ToUpper(name) {
	case "DATABASE", "SCHEMA", "USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER",
		"CONNECTION_ID":
		return true
	}
	return false
}

// isVolatileNoArgFunc 判定无参函数是否"随会话或时钟变化"（易变函数）。
// 这类函数出现在投影列时禁止参与 M9 查询缓存：一旦被缓存复用，会把
// A 会话的 USER()/CONNECTION_ID() 或旧时间戳返回给其它语句。
// VERSION() 在同一进程内恒定，属常量函数，不在本组。
func isVolatileNoArgFunc(name string) bool {
	switch strings.ToUpper(name) {
	case "NOW", "CURRENT_TIMESTAMP", "CURDATE", "CURRENT_DATE":
		return true
	}
	return isSessionInfoFunc(name)
}

// evalSessionInfoFunc 求值会话信息函数；handled=false 表示非本组函数，
// 由调用方继续走 evalScalarFunc（VERSION 等与数据无关的标量函数）。
// sess 为 nil（防御：内部构造的上下文缺失场景）时按默认库 + guest 求值，
// 与零值会话语义一致，不会 panic。
func evalSessionInfoFunc(sess *Session, name string) (Value, bool) {
	switch strings.ToUpper(name) {
	case "DATABASE", "SCHEMA":
		// MySQL：DATABASE() 与 SCHEMA() 完全等价（同一函数的两个名字）。
		return Value{Kind: "TEXT", S: sessionCurrentDB(sess)}, true
	case "USER", "SESSION_USER", "SYSTEM_USER":
		// MySQL：SESSION_USER() 与 USER() 等价；SYSTEM_USER() 在 MySQL 8
		// 返回建立连接的账号，本实现无独立系统账号概念，统一返回当前账号。
		return Value{Kind: "TEXT", S: sessionAccount(sess)}, true
	case "CURRENT_USER":
		// MySQL：CURRENT_USER() 返回"鉴权时生效的账号"，与 USER() 的差别
		// 仅在 SQL SECURITY DEFINER 视图/存储过程切换身份时出现；OpenXDB
		// 无 DEFINER 上下文切换，二者恒等（见 KNOWN_LIMITATIONS §1.9）。
		return Value{Kind: "TEXT", S: sessionAccount(sess)}, true
	case "CONNECTION_ID":
		// v2.1.4 W4：连接标识。取值为进程内单调递增的会话序号，只保证
		// "同一会话内稳定、不同会话不相同"，不保证与 MySQL 的自增步长
		// 或复连接后复用同一 ID 的行为一致（边界见 KNOWN_LIMITATIONS §4）。
		return Value{Kind: "INT", I: sessionConnID(sess)}, true
	}
	return Value{}, false
}

// sessionConnID 返回会话连接 ID；nil 会话或尚未分配时返回 0。
func sessionConnID(sess *Session) int64 {
	if sess == nil {
		return 0
	}
	return sess.connID
}

// connIDSeq / connIDMu 连接 ID 分配器。用互斥锁而非 atomic：分配频率为
// 每连接一次（远低于语句频率），不值得引入 sync/atomic 依赖与 32 位平台
// 上的对齐约束。
var (
	connIDMu  sync.Mutex
	connIDSeq int64
)

// AssignConnID 为会话分配并返回连接 ID（v2.1.4 W4，幂等）。
// 由执行入口在语句执行前调用；重复调用返回首次分配的 ID，保证同一会话
// 的多条语句看到一致结果。0 为保留值，分配从 1 开始。
func (s *Session) AssignConnID() int64 {
	if s == nil {
		return 0
	}
	connIDMu.Lock()
	defer connIDMu.Unlock()
	if s.connID == 0 {
		connIDSeq++
		s.connID = connIDSeq
	}
	return s.connID
}

// evalScalarFuncWithSession 无参标量函数统一求值入口：先按会话信息函数
// 求值，未命中回退 evalScalarFunc（VERSION 等）。三个投影点（无 FROM 常量
// 投影 / finishSelect / finishRel）一律经本函数，保证新增函数全路径生效。
func evalScalarFuncWithSession(sess *Session, name string) (Value, error) {
	if v, ok := evalSessionInfoFunc(sess, name); ok {
		return v, nil
	}
	return evalScalarFunc(name)
}

// sessionCurrentDB 会话当前库，与 USE（execUse 写 CurrentDB）及 SHOW TABLES
// （空串按 default 归一）同源，保证 DATABASE() 与元数据视角一致。
// 并发说明：CurrentDB 由连接内语句串行读写（见 Session 并发模型注释），
// 与 execShowTables 的读取方式一致，无需额外加锁。
func sessionCurrentDB(sess *Session) string {
	if sess == nil || sess.CurrentDB == "" {
		return defaultDB
	}
	return sess.CurrentDB
}

// sessionAccount 当前语句执行身份，形如 "user@%"（MySQL 客户端习惯）。
func sessionAccount(sess *Session) string {
	u := sessionUser(sess)
	if u == "" {
		u = sessionGuestUser
	}
	return u + "@" + sessionUserHost
}

// sessionUser 读取会话用户（语句级，见 ExecuteTextAsSession 写入）。
func sessionUser(sess *Session) string {
	if sess == nil {
		return ""
	}
	sess.userMu.RLock()
	defer sess.userMu.RUnlock()
	return sess.curUser
}

// SetCurrentUser 记录本次语句的执行用户，供会话信息函数求值。
// 由执行入口在权限校验后写入；不替代 checkPrivilege 的身份参数，
// 也不做鉴权（凭据校验在 pkg/server 连接握手层）。
func (s *Session) SetCurrentUser(user string) {
	if s == nil {
		return
	}
	s.userMu.Lock()
	s.curUser = user
	s.userMu.Unlock()
}

// selectHasSessionInfoFunc 判定 SELECT 投影是否含会话信息函数：命中时该
// 语句不参与 M9 查询缓存（返回值随会话身份/当前库变化，缓存键只有规范化
// SQL 文本，跨会话复用会串号）。仅扫顶层投影列——解析层只允许这些函数
// 出现在投影位置（见 parser.parseScalarFuncColumn 的注册分支），子查询/
// WHERE/ORDER BY 中不会出现，故无需递归。
func selectHasSessionInfoFunc(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	for i := range s.Columns {
		if s.Columns[i].Func != "" && isVolatileNoArgFunc(s.Columns[i].Func) {
			return true
		}
	}
	return false
}
