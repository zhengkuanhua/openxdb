package mysqlproto

import (
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"strings"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// MySQL 命令常量。
const (
	comQuit             = 0x01
	comInitDB           = 0x02
	comQuery            = 0x03
	comFieldList        = 0x04
	comPing             = 0x0e
	comBinlogDump       = 0x12
	comChangeUser       = 0x11
	comRegisterSlave    = 0x15
	comStmtPrepare      = 0x16
	comStmtExecute      = 0x17
	comStmtSendLongData = 0x18
	comStmtClose        = 0x19
	comStmtReset        = 0x1a
	comSetOption        = 0x1b
)

// mysqlConn 单个 MySQL 协议连接：持有独立 SQL 会话与预处理语句表。
type mysqlConn struct {
	pc     *packetConn
	engine *sql.Engine
	user   string
	sess   *sql.Session

	stmts      map[uint32]string            // stmt id → SQL 文本
	stmtTypes  map[uint32][]byte            // stmt id → PREPARE 时登记的参数类型（每参数 2 字节）
	longData   map[uint32]map[uint16][]byte // stmt id → 参数序号 → COM_STMT_SEND_LONG_DATA 累积数据
	nextStmtID uint32
	inTx       bool
	autoCommit bool // MySQL 兼容：SET autocommit=0 后进入隐式事务模式
	// moreResults 多语句（COM_QUERY 分号切分）执行中：非最后一条语句的
	// 响应（OK/EOF）需携带 SERVER_MORE_RESULTS_EXISTS(0x0008)，提示客户端
	// 结果流中仍有后续结果（行为对齐 MySQL 多语句协议）。
	moreResults bool
	// clientCaps 客户端 HandshakeResponse 声明的能力位（H7 修复）。
	// MySQL 8.0 客户端即使服务端未宣告也会置 CLIENT_DEPRECATE_EOF，并要求
	// 结果集按"列定义后无 EOF、末尾以 0xfe OK 包收尾"解析；服务端若继续
	// 无条件发传统 EOF，客户端会把列定义后的 EOF 当成结果集结束，
	// 表现为 mysql 客户端 -e 查询零输出。
	clientCaps uint32
	// secure 连接是否已由 TLS 保护：只有安全连接才允许以明文回传密码，
	// 非安全连接必须走 RSA 公钥路径（caching_sha2_password 协议要求）。
	secure bool
	// srv 持有服务器引用：COM_CHANGE_USER 重新认证时复用 authenticate 流程。
	srv *MySQLServer
	// scramble 握手阶段下发的 20 字节 challenge（H7：AuthSwitch 与 RSA 密码
	// 异或还原均需同一 challenge，故随连接保存）。
	scramble []byte
}

// debugWire 线级诊断开关：环境变量 OPENXDB_DEBUG_WIRE 非空时记录每个客户端命令。
var debugWire = os.Getenv("OPENXDB_DEBUG_WIRE") != ""

// serveCommands 进入命令循环，直到连接关闭或致命错误。
// 返回值决定调用方是否打印错误日志。
func (c *mysqlConn) serveCommands() error {
	for {
		payload, err := c.pc.readPacket()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if len(payload) == 0 {
			continue
		}
		cmd := payload[0]
		// 线级诊断（OPENXDB_DEBUG_WIRE=1 时输出）：记录客户端命令字节与首段内容，
		// 用于排查 mysql CLI 零输出等客户端侧静默失败（H7）。
		if debugWire && c.srv != nil && c.srv.Logf != nil {
			n := len(payload) - 1
			if n > 48 {
				n = 48
			}
			c.srv.Logf("mysql wire: cmd=0x%02x len=%d body=%q", cmd, len(payload), payload[1:1+n])
		}
		switch cmd {
		case comQuit:
			return nil
		case comPing:
			if err := c.pc.writePacket(okPacket(0, 0, c.status())); err != nil {
				return err
			}
		case comInitDB:
			// D2 修复：mysql CLI 以 `mysql <db>` 或 `USE <db>` 建连时会发 COM_INIT_DB，
			// 旧实现"接受并忽略"导致会话 CurrentDB 恒为 default，进而使
			// SHOW TABLES / 无前缀表名解析全部落在 default 库（真机表现为
			// 任意库下 SHOW TABLES 都列出全量表）。此处转交 SQL 层 USE 语句，
			// 复用其库存在性校验与错误码语义（未知库返回 ERR 而非静默 OK）。
			if dbName := strings.TrimSpace(string(payload[1:])); dbName != "" {
				if err := c.handleQuery("USE `" + strings.ReplaceAll(dbName, "`", "``") + "`"); err != nil {
					return err
				}
				continue
			}
			if err := c.pc.writePacket(okPacket(0, 0, c.status())); err != nil {
				return err
			}
		case comQuery:
			if err := c.handleQuery(string(payload[1:])); err != nil {
				return err
			}
		case comFieldList:
			// 空列定义列表（客户端少见依赖该命令）。
			if err := c.pc.writePacket(c.eofOrOKPacket()); err != nil {
				return err
			}
		case comStmtPrepare:
			if err := c.handleStmtPrepare(string(payload[1:])); err != nil {
				return err
			}
		case comStmtExecute:
			if err := c.handleStmtExecute(payload[1:]); err != nil {
				return err
			}
		case comStmtClose:
			c.handleStmtClose(payload[1:])
		case comStmtReset:
			c.handleStmtReset(payload[1:])
		case comStmtSendLongData:
			c.handleStmtSendLongData(payload[1:])
		case comSetOption:
			if err := c.pc.writePacket(c.eofOrOKPacket()); err != nil {
				return err
			}
		case comRegisterSlave:
			if err := c.handleRegisterSlave(payload[1:]); err != nil {
				return err
			}
		case comBinlogDump:
			if err := c.handleBinlogDump(payload[1:]); err != nil {
				return err
			}
		case comChangeUser:
			if err := c.handleChangeUser(payload[1:]); err != nil {
				return err
			}
		default:
			if err := c.pc.writePacket(errPacket(fmt.Errorf("OpenXDB: unknown command 0x%02x", cmd))); err != nil {
				return err
			}
		}
	}
}

// execTrace 执行 SQL；OPENXDB_DEBUG_WIRE 开启时打印 SQL 与耗时，用于协议联调排障。
func (c *mysqlConn) execTrace(sqlText string) (*sql.Result, error) {
	if os.Getenv("OPENXDB_DEBUG_WIRE") != "" {
		startT := time.Now()
		res, err := c.engine.ExecuteAsSession(sqlText, c.user, c.sess)
		log.Printf("[openxdb-mysql] QUERY %s cost=%v err=%v", sqlText, time.Since(startT), err)
		return res, err
	}
	return c.engine.ExecuteAsSession(sqlText, c.user, c.sess)
}

// handleChangeUser COM_CHANGE_USER：重新认证并切换用户。
// 认证成功后按 MySQL 语义重置连接状态（新会话、清空预处理语句与长参数）。
func (c *mysqlConn) handleChangeUser(p []byte) error {
	user, authResp, db, charset, plugin, err := parseChangeUserPayload(p)
	if err != nil {
		return c.pc.writePacket(errPacket(err))
	}
	// 免鉴权模式（verify 未装配）：直接切换用户。
	if c.srv == nil || c.srv.verify == nil {
		c.applyNewUser(user)
		return c.pc.writePacket(okPacket(0, 0, c.status()))
	}
	hr := &handshakeResponse{
		capability: capProtocol41 | capSecureConnection | capPluginAuth | capPluginAuthLenenc,
		username:   user,
		authResp:   authResp,
		database:   db,
		charset:    charset,
		pluginName: plugin,
	}
	if err := c.srv.authenticate(c, hr); err != nil {
		// 认证失败：保持原用户与连接状态不变。
		return c.pc.writePacket(errPacket(err))
	}
	c.applyNewUser(user)
	return c.pc.writePacket(okPacket(0, 0, c.status()))
}

// applyNewUser 切换用户并重置连接级状态（MySQL COM_CHANGE_USER 语义）。
func (c *mysqlConn) applyNewUser(user string) {
	c.user = user
	c.sess = c.engine.NewSession()
	c.stmts = map[uint32]string{}
	c.stmtTypes = map[uint32][]byte{}
	c.longData = map[uint32]map[uint16][]byte{}
	c.inTx = false
	c.autoCommit = true
}

// parseChangeUserPayload 解析 COM_CHANGE_USER 负载：
// user\0 | auth-response(lenenc) | db\0 | charset(1) | plugin\0。
// auth-response 在无 lenenc 能力时按 1 字节长度前缀兼容解析。
func parseChangeUserPayload(p []byte) (user string, authResp []byte, db string, charset byte, plugin string, err error) {
	user, off, err := readNulString(p, 0)
	if err != nil {
		return "", nil, "", 0, "", fmt.Errorf("OpenXDB: change user parse username: %w", err)
	}
	if off < len(p) {
		if p[off] < 0xfb {
			// 1 字节长度前缀（兼容无 CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA 客户端）。
			n := int(p[off])
			off++
			if off+n > len(p) {
				return "", nil, "", 0, "", io.ErrUnexpectedEOF
			}
			authResp = p[off : off+n]
			off += n
		} else {
			var n int
			authResp, n, err = readLenencBytes(p, off)
			if err != nil {
				return "", nil, "", 0, "", fmt.Errorf("OpenXDB: change user parse auth: %w", err)
			}
			off = n
		}
	}
	if off < len(p) {
		db, off, err = readNulString(p, off)
		if err != nil {
			return "", nil, "", 0, "", fmt.Errorf("OpenXDB: change user parse db: %w", err)
		}
	}
	if off < len(p) {
		charset = p[off]
		off++
	}
	if off < len(p) {
		plugin, _, err = readNulString(p, off)
		if err != nil {
			return "", nil, "", 0, "", fmt.Errorf("OpenXDB: change user parse plugin: %w", err)
		}
	}
	return user, authResp, db, charset, plugin, nil
}

// handleQuery 执行 COM_QUERY：有列则文本结果集，否则 OK 包。
func (c *mysqlConn) handleQuery(query string) error {
	// Connector/J 连接初始化探测：SELECT @@session.xxx AS xxx, ...
	// lexer 不支持 @@ 双 @ 系统变量，直接拦截返回固定兼容值（T41）。
	// Connector/J 初始化探测：只读状态查询返回 0/0，其余系统变量探测返回固定 18 列。
	if isTxReadOnlyProbe(query) {
		return c.writeTxReadOnlyProbeResult()
	}
	if isSysVarProbe(query) {
		return c.writeSysVarProbeResult()
	}
	// Connector/J 初始化还发 "select @@version_comment limit 1"，单列探测，固定兼容值响应。
	if isVersionCommentProbe(query) {
		return c.writeVersionCommentResult()
	}
	// Connector/J 连接初始化阶段的无害 SET（字符集/autocommit/sql_mode 等），
	// OpenXDB 内部统一 UTF-8 且事务语义自洽，直接 OK（T41）。
	if isConnInitSet(query) {
		if v, ok := parseAutoCommit(query); ok {
			c.autoCommit = v == 1
			// autocommit 从 0 切回 1：MySQL 语义为提交当前隐式事务。
			if c.autoCommit && c.inTx {
				if _, err := c.engine.ExecuteAsSession("COMMIT", c.user, c.sess); err == nil {
					c.inTx = false
				}
			}
		}
		return c.pc.writePacket(okPacket(0, 0, c.status()))
	}
	// 多语句切分执行（P1-B）：splitSQLStatements 跳过引号/注释内分号，
	// 非最后一条语句的响应携带 SERVER_MORE_RESULTS_EXISTS(0x0008)。
	// 单语句场景切分后仅一段，行为与原实现完全一致（兼容性不变）。
	stmts := splitSQLStatements(query)
	if len(stmts) == 0 {
		return c.pc.writePacket(okPacket(0, 0, c.status()))
	}
	last := len(stmts) - 1
	for i, st := range stmts {
		c.moreResults = i < last
		if err := c.execOneQuery(st); err != nil {
			c.moreResults = false
			return err
		}
	}
	c.moreResults = false
	return nil
}

// execOneQuery 执行单条 SQL 并写响应（原 handleQuery 主逻辑）。
func (c *mysqlConn) execOneQuery(query string) error {
	// MySQL autocommit=0 隐式事务：DML/DDL 前自动开启会话事务。
	if !c.autoCommit && !c.inTx && isImplicitTxTrigger(query) {
		if _, err := c.engine.ExecuteAsSession("BEGIN", c.user, c.sess); err != nil {
			return c.pc.writePacket(errPacket(err))
		}
		c.inTx = true
	}
	res, err := c.execTrace(query)
	if err != nil {
		// 调试：解析/执行失败时打印原始 SQL，便于定位驱动发送的异常语句。
		log.Printf("[openxdb-mysql] query failed: %v; sql=%q", err, query)
		// autocommit=0 下 COMMIT/ROLLBACK 无活动事务时幂等成功（MySQL 语义）。
		if !c.autoCommit && isTxnControlStmt(query) && strings.Contains(err.Error(), "no active transaction") {
			return c.pc.writePacket(okPacket(0, 0, c.status()))
		}
		return c.pc.writePacket(errPacket(err))
	}
	c.syncTxnFlag(query)
	if res == nil {
		return c.pc.writePacket(okPacket(0, 0, c.status()))
	}
	if len(res.Columns) > 0 {
		rows := make([][][]byte, 0, len(res.Rows))
		for _, r := range res.Rows {
			row := make([][]byte, 0, len(r))
			for _, v := range r {
				if v.Kind == "NULL" {
					// 文本协议 NULL 列：nil 由 textRow 编码为 0xfb NULL marker。
					row = append(row, nil)
					continue
				}
				// v2.3.0 W13-2：BLOB 按原始字节下发（内部 hex 承载不对外暴露）。
				row = append(row, v.Bytes())
			}
			rows = append(rows, row)
		}
		return c.writeResultSetTyped(res.Columns, res.ColTypes, rows)
	}
	return c.pc.writePacket(okPacket(uint64(res.AffectedRows), 0, c.status()))
}

// splitSQLStatements 按分号切分 SQL 为多条语句，跳过单引号/双引号/反引号
// 字符串与 -- 、# 、/* */ 注释内的分号；返回去除首尾空白后的非空语句列表。
// 单语句输入返回 1 段；纯空白/纯注释输入返回空列表。
//
// v2.2.0 W11（TC-PROC-101 / TC-PROC-106 / TC-TRIG-101）：客户端下发
// CREATE [OR REPLACE] PROCEDURE / FUNCTION / TRIGGER 复合体时不一定带
// DELIMITER（mysql CLI 的 `-e`、驱动多语句均按裸分号发送），因此块内分号
// 必须保留、不得切分。此处对这类语句做块感知：进入复合体定义后按
// BEGIN ... END 嵌套深度与 CASE ... END 深度判断分号是否属于块内，
// 直到 END 收口后的第一个顶层分号才切分。非复合体语句走原路径，行为不变。
func splitSQLStatements(sqlText string) []string {
	var stmts []string
	start := 0
	i := 0
	n := len(sqlText)
	// routineBody：当前语句是否已确认为复合体定义（CREATE ... PROCEDURE/FUNCTION/TRIGGER）。
	routineBody := false
	// sawCreate：当前语句首个词是否为 CREATE（限定复合体只从 CREATE 起头识别）。
	sawCreate := false
	// wordCount：当前语句已扫描的词数，用于限定只在语句头部识别复合体关键字。
	wordCount := 0
	// depth：BEGIN ... END 嵌套深度；caseDepth：CASE ... END 深度（语句式与表达式共用）。
	depth := 0
	caseDepth := 0
	// pendingEndCase：刚扫描到 END CASE 的收口词 END，随后的 CASE 属收口词
	// 本身（不再开启新的 CASE 深度）。
	pendingEndCase := false
	for i < n {
		ch := sqlText[i]
		switch {
		case ch == '\'':
			i = skipSQLQuoted(sqlText, i, '\'')
		case ch == '"':
			i = skipSQLQuoted(sqlText, i, '"')
		case ch == '`':
			i = skipSQLQuoted(sqlText, i, '`')
		case ch == '-' && i+1 < n && sqlText[i+1] == '-' &&
			(i+2 >= n || isSQLCommentSpace(sqlText[i+2])):
			i = skipSQLLineComment(sqlText, i+2)
		case ch == '#':
			i = skipSQLLineComment(sqlText, i+1)
		case ch == '/' && i+1 < n && sqlText[i+1] == '*':
			i = skipSQLBlockComment(sqlText, i+2)
		case ch == ';':
			// 复合体块内的分号属于过程体/触发器体原文，保留不切分。
			if depth > 0 || caseDepth > 0 {
				i++
				continue
			}
			if stmt := strings.TrimSpace(sqlText[start:i]); stmt != "" {
				stmts = append(stmts, stmt)
			}
			i++
			start = i
			routineBody = false
			sawCreate = false
			wordCount = 0
			depth = 0
			caseDepth = 0
		case isSQLWordByte(ch):
			j := i
			for j < n && isSQLWordByte(sqlText[j]) {
				j++
			}
			word := strings.ToUpper(sqlText[i:j])
			wordCount++
			if !routineBody {
				if wordCount == 1 {
					sawCreate = word == "CREATE"
				}
				// 语句头部（CREATE [OR REPLACE] 之后）出现三个复合体关键字之一即进入块感知。
				if sawCreate && wordCount <= 4 &&
					(word == "PROCEDURE" || word == "FUNCTION" || word == "TRIGGER") {
					routineBody = true
				}
			} else {
				if word != "CASE" {
					pendingEndCase = false
				}
				switch word {
				case "BEGIN":
					// BEGIN; 为事务语句而非块起点，不参与深度计数。
					if k := skipSQLBlankAndComments(sqlText, j); k < n && sqlText[k] == ';' {
						break
					}
					depth++
				case "CASE":
					if pendingEndCase {
						// END CASE 的收口词 CASE：关闭一个 CASE 深度而不是新开。
						pendingEndCase = false
						if caseDepth > 0 {
							caseDepth--
						}
						break
					}
					caseDepth++
				case "END":
					switch peekSQLWord(sqlText, skipSQLBlankAndComments(sqlText, j)) {
					case "IF", "LOOP", "WHILE", "REPEAT", "FOR":
						// IF / LOOP / WHILE / REPEAT / FOR 块收口：不影响 BEGIN 深度。
					case "CASE":
						// CASE ... END CASE 收口，CASE 词由后续扫描消费。
						pendingEndCase = true
					default:
						// CASE 表达式 CASE ... END 优先收口；否则收口最近的 BEGIN 块。
						if caseDepth > 0 {
							caseDepth--
						} else if depth > 0 {
							depth--
						}
					}
				}
			}
			i = j
		default:
			i++
		}
	}
	if stmt := strings.TrimSpace(sqlText[start:n]); stmt != "" {
		stmts = append(stmts, stmt)
	}
	return stmts
}

// skipSQLQuoted 跳过以 quote 开头的引号段（支持反斜杠转义与引号内
// 同类引号双写转义，单引号/双引号/反引号通用）；返回段后首个位置。
func skipSQLQuoted(s string, i int, quote byte) int {
	i++
	n := len(s)
	for i < n {
		if s[i] == '\\' && i+1 < n && quote != '`' {
			i += 2
			continue
		}
		if s[i] == quote {
			if i+1 < n && s[i+1] == quote {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return n
}

// skipSQLLineComment 跳过 -- / # 行注释至换行；返回换行后位置（含换行，
// 由后续普通扫描处理空白）。
func skipSQLLineComment(s string, i int) int {
	n := len(s)
	for i < n && s[i] != '\n' {
		i++
	}
	return i
}

// skipSQLBlockComment 跳过 /* ... */ 块注释（不嵌套）；返回注释后位置。
func skipSQLBlockComment(s string, i int) int {
	n := len(s)
	for i+1 < n && !(s[i] == '*' && s[i+1] == '/') {
		i++
	}
	if i+1 >= n {
		return n
	}
	return i + 2
}

// isSQLCommentSpace 判断 -- 后字符是否为 MySQL 要求的空白。
func isSQLCommentSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

// isSQLWordByte 判断 b 是否可作为一个 SQL 词（关键字 / 标识符 / 数字字面量）
// 的组成字节；非 ASCII 字节（UTF-8 多字节标识符）一并视为词内字节。
func isSQLWordByte(b byte) bool {
	if b == '_' || b == '$' || b >= 0x80 {
		return true
	}
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

// skipSQLBlankAndComments 跳过连续空白与 -- / # 行注释、/* */ 块注释，
// 返回其后首个有效字节位置（供块感知判断下一个词）。
func skipSQLBlankAndComments(s string, i int) int {
	n := len(s)
	for i < n {
		switch {
		case s[i] == ' ' || s[i] == '\t' || s[i] == '\r' || s[i] == '\n':
			i++
		case s[i] == '-' && i+1 < n && s[i+1] == '-' &&
			(i+2 >= n || isSQLCommentSpace(s[i+2])):
			i = skipSQLLineComment(s, i+2)
		case s[i] == '#':
			i = skipSQLLineComment(s, i+1)
		case s[i] == '/' && i+1 < n && s[i+1] == '*':
			i = skipSQLBlockComment(s, i+2)
		default:
			return i
		}
	}
	return n
}

// peekSQLWord 读取 s 从 i 起的词并大写返回；非词首（空白 / 分号 / EOF 等）返回空串。
func peekSQLWord(s string, i int) string {
	if i >= len(s) || !isSQLWordByte(s[i]) {
		return ""
	}
	j := i
	for j < len(s) && isSQLWordByte(s[j]) {
		j++
	}
	return strings.ToUpper(s[i:j])
}

// handleStmtPrepare COM_STMT_PREPARE：登记 SQL 文本并返回 PREPARE OK。
func (c *mysqlConn) handleStmtPrepare(sqlText string) error {
	c.nextStmtID++
	id := c.nextStmtID
	numParams := countPlaceholders(sqlText)
	c.stmts[id] = sqlText
	// PREPARE OK 参数列统一声明 VAR_STRING（0xfd）；登记类型供 EXECUTE 沿用。
	types := make([]byte, 0, numParams*2)
	for i := 0; i < numParams; i++ {
		types = append(types, mysqlTypeVarString, 0x00)
	}
	c.stmtTypes[id] = types
	return c.writePrepareOK(id, 0, numParams)
}

// handleStmtClose COM_STMT_CLOSE：删除本地登记，无响应。
func (c *mysqlConn) handleStmtClose(p []byte) {
	if len(p) < 4 {
		return
	}
	id := binary.LittleEndian.Uint32(p[0:4])
	delete(c.stmts, id)
}

// handleStmtReset COM_STMT_RESET：重置语句（本地无状态，直接 OK）。
func (c *mysqlConn) handleStmtReset(p []byte) error {
	if len(p) < 4 {
		return nil
	}
	_ = binary.LittleEndian.Uint32(p[0:4])
	// MySQL 语义：RESET 清除 long data 与已绑定参数。
	delete(c.longData, binary.LittleEndian.Uint32(p[0:4]))
	return c.pc.writePacket(okPacket(0, 0, c.status()))
}

// handleStmtSendLongData COM_STMT_SEND_LONG_DATA：接收预处理语句长参数分块，
// 数据按 (stmt, param) 累积追加，EXECUTE 时整体作为参数值（协议无响应）。
func (c *mysqlConn) handleStmtSendLongData(p []byte) {
	if len(p) < 6 {
		return
	}
	id := binary.LittleEndian.Uint32(p[0:4])
	paramID := binary.LittleEndian.Uint16(p[4:6])
	if _, ok := c.stmts[id]; !ok {
		// 未知语句：按 MySQL 行为静默丢弃。
		return
	}
	if c.longData == nil {
		c.longData = make(map[uint32]map[uint16][]byte)
	}
	if c.longData[id] == nil {
		c.longData[id] = make(map[uint16][]byte)
	}
	buf := c.longData[id][paramID]
	buf = append(buf, p[6:]...)
	c.longData[id][paramID] = buf
}

// handleStmtExecute COM_STMT_EXECUTE：解析二进制参数、展开占位符并执行。
func (c *mysqlConn) handleStmtExecute(p []byte) error {
	if len(p) < 9 {
		return c.pc.writePacket(errPacket(fmt.Errorf("OpenXDB: malformed COM_STMT_EXECUTE")))
	}
	id := binary.LittleEndian.Uint32(p[0:4])
	sqlText, ok := c.stmts[id]
	if !ok {
		return c.pc.writePacket(errPacket(fmt.Errorf("OpenXDB: statement %d not found", id)))
	}
	if os.Getenv("OPENXDB_DEBUG_WIRE") != "" {
		fmt.Printf("[wire] EXECUTE id=%d len=%d hex=%x\n", id, len(p), p)
	}
	off := 9 // stmt_id 4 + flags 1 + iteration_count 4
	numParams := countPlaceholders(sqlText)
	if numParams > 0 {
		if off+(numParams+7)/8+1 > len(p) {
			return c.pc.writePacket(errPacket(fmt.Errorf("OpenXDB: malformed COM_STMT_EXECUTE params")))
		}
		nullBitmap := p[off : off+(numParams+7)/8]
		off += (numParams + 7) / 8
		newBound := p[off]
		off++
		var types []byte
		if newBound&0x01 != 0 {
			// 客户端重发了参数类型：记录之，供后续 EXECUTE 复用。
			if off+numParams*2 > len(p) {
				return c.pc.writePacket(errPacket(fmt.Errorf("OpenXDB: malformed COM_STMT_EXECUTE types")))
			}
			types = p[off : off+numParams*2]
			c.stmtTypes[id] = types
			off += numParams * 2
		} else {
			// 未重发类型：沿用上次客户端发送的类型。
			types = c.stmtTypes[id]
			if len(types) < numParams*2 {
				return c.pc.writePacket(errPacket(fmt.Errorf("OpenXDB: statement %d types not registered", id)))
			}
		}
		var ld map[uint16][]byte
		if c.longData != nil {
			ld = c.longData[id]
		}
		args, err := parseBinaryParams(p, off, numParams, nullBitmap, types, ld)
		if err != nil {
			if os.Getenv("OPENXDB_DEBUG_WIRE") != "" {
				fmt.Printf("[wire] EXECUTE FAIL id=%d sql=%s hex=%x err=%v\n", id, sqlText, p, err)
			}
			return c.pc.writePacket(errPacket(err))
		}
		sqlText = expandPlaceholders(sqlText, args)
		// MySQL 语义：EXECUTE 后清除 long data 缓冲，客户端需重新发送。
		delete(c.longData, id)
	}
	// MySQL autocommit=0 隐式事务：DML/DDL 前自动开启会话事务。
	if !c.autoCommit && !c.inTx && isImplicitTxTrigger(sqlText) {
		if _, err := c.engine.ExecuteAsSession("BEGIN", c.user, c.sess); err != nil {
			return c.pc.writePacket(errPacket(err))
		}
		c.inTx = true
	}
	res, err := c.execTrace(sqlText)
	if err != nil {
		// autocommit=0 下 COMMIT/ROLLBACK 无活动事务时幂等成功（MySQL 语义）。
		if !c.autoCommit && isTxnControlStmt(sqlText) && strings.Contains(err.Error(), "no active transaction") {
			return c.pc.writePacket(okPacket(0, 0, c.status()))
		}
		return c.pc.writePacket(errPacket(err))
	}
	c.syncTxnFlag(sqlText)
	if res == nil {
		return c.pc.writePacket(okPacket(0, 0, c.status()))
	}
	if len(res.Columns) > 0 {
		return c.writeBinaryResultSetTyped(res.Columns, res.ColTypes, res.Rows)
	}
	return c.pc.writePacket(okPacket(uint64(res.AffectedRows), 0, c.status()))
}

// ---- 参数解析与占位符展开 ----

// parseBinaryParams 解析 COM_STMT_EXECUTE 二进制参数值为 SQL 文本字面量。
// longData 为 COM_STMT_SEND_LONG_DATA 累积的参数缓冲：命中时 EXECUTE 包中不携带
// 该参数值，直接使用累积数据（MySQL 协议语义）。
func parseBinaryParams(p []byte, off, n int, nullBitmap, types []byte, longData map[uint16][]byte) ([]string, error) {
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		if nullBitmap[i/8]&(1<<(uint(i)%8)) != 0 {
			args = append(args, "NULL")
			continue
		}
		// 长参数：客户端 EXECUTE 不携带值字节，用累积缓冲整体作为参数值。
		if longData != nil {
			if buf, ok := longData[uint16(i)]; ok {
				args = append(args, quoteString(string(buf)))
				continue
			}
		}
		typ := types[i*2]
		unsigned := types[i*2+1] == 0x80
		switch {
		case typ == 1 || typ == 2 || typ == 3 || typ == 8 || typ == 9 || typ == 13 || typ == 16:
			// TINYINT/SMALLINT/INT/LONGLONG/MEDIUMINT/YEAR/BIT
			size := 1
			switch typ {
			case 1, 16:
				size = 1
			case 2, 13:
				size = 2
			case 3, 9:
				size = 4
			case 8:
				size = 8
			}
			if off+size > len(p) {
				return nil, fmt.Errorf("OpenXDB: param %d truncated", i)
			}
			var v int64
			if size == 8 {
				v = int64(binary.LittleEndian.Uint64(p[off : off+8]))
			} else {
				// 小端低位在前：原字节放低 size 字节，高位补零。
				b := make([]byte, 8)
				copy(b, p[off:off+size])
				v = int64(binary.LittleEndian.Uint64(b))
				// 符号扩展
				if !unsigned && size < 8 && p[off+size-1]&0x80 != 0 {
					v -= 1 << (size * 8)
				}
			}
			off += size
			if unsigned && v < 0 {
				args = append(args, fmt.Sprintf("%d", uint64(v)))
			} else {
				args = append(args, fmt.Sprintf("%d", v))
			}
		case typ == 4 || typ == 5:
			// FLOAT/DOUBLE
			size := 4
			if typ == 5 {
				size = 8
			}
			if off+size > len(p) {
				return nil, fmt.Errorf("OpenXDB: param %d truncated", i)
			}
			if size == 4 {
				args = append(args, fmt.Sprintf("%g", float64(math.Float32frombits(binary.LittleEndian.Uint32(p[off:off+4])))))
			} else {
				args = append(args, fmt.Sprintf("%g", math.Float64frombits(binary.LittleEndian.Uint64(p[off:off+8]))))
			}
			off += size
		case typ == 0 || typ == 15 || typ == 245 || typ == 246 || typ == 249 || typ == 250 || typ == 251 || typ == 252 || typ == 253 || typ == 254 || typ == 255:
			// DECIMAL/STRING/VARCHAR/JSON/TINY/MEDIUM/LONG BLOB/BLOB/GEOMETRY：lenenc 字符串。
			b, n2, err := readLenencBytes(p, off)
			if err != nil {
				return nil, fmt.Errorf("OpenXDB: param %d string truncated", i)
			}
			off = n2
			args = append(args, quoteString(string(b)))
		case typ == 10 || typ == 14:
			// DATE/NEWDATE：二进制日期结构（4 字节）。
			lit, n2, err := parseBinaryDate(p, off, 10)
			if err != nil {
				return nil, err
			}
			off = n2
			args = append(args, lit)
		case typ == 7 || typ == 12:
			// DATETIME/TIMESTAMP：二进制日期结构。
			lit, n2, err := parseBinaryDate(p, off, int(typ))
			if err != nil {
				return nil, err
			}
			off = n2
			args = append(args, lit)
		case typ == 11:
			// TIME：二进制时间结构（0/8/12 字节）。
			lit, n2, err := parseBinaryTime(p, off)
			if err != nil {
				return nil, err
			}
			off = n2
			args = append(args, lit)
		case typ == 6:
			// NULL 类型：null bitmap 未置位时同样视为 NULL。
			args = append(args, "NULL")
		default:
			return nil, fmt.Errorf("OpenXDB: unsupported param type %d", typ)
		}
	}
	return args, nil
}

// parseBinaryDate 解析二进制日期结构为 SQL 字面量。
// 长度字段：0（date=0）；4（date）；7（datetime/timestamp 无微秒）；11（含微秒）。
func parseBinaryDate(p []byte, off, typ int) (string, int, error) {
	if off >= len(p) {
		return "", off, fmt.Errorf("OpenXDB: date param truncated")
	}
	length := int(p[off])
	off++
	if length == 0 {
		return "NULL", off, nil
	}
	if off+length > len(p) {
		return "", off, fmt.Errorf("OpenXDB: date param truncated")
	}
	if typ == 10 { // DATE
		year := int(p[off]) | int(p[off+1])<<8
		month := int(p[off+2])
		day := int(p[off+3])
		return fmt.Sprintf("'%04d-%02d-%02d'", year, month, day), off + 4, nil
	}
	// DATETIME/TIMESTAMP
	year := int(p[off]) | int(p[off+1])<<8
	month := int(p[off+2])
	day := int(p[off+3])
	hour := int(p[off+4])
	min := int(p[off+5])
	sec := int(p[off+6])
	s := fmt.Sprintf("'%04d-%02d-%02d %02d:%02d:%02d", year, month, day, hour, min, sec)
	if length == 11 {
		micro := int(p[off+7]) | int(p[off+8])<<8 | int(p[off+9])<<16 | int(p[off+10])<<24
		s += fmt.Sprintf(".%06d", micro)
	}
	return s + "'", off + length, nil
}

// parseBinaryTime 解析二进制时间结构为 SQL 字面量。
// 结构：length(1) + days(4, 有符号) + hour(1) + minute(1) + second(1) [+ micro(4)]。
// length：0（零时间）；8（无微秒）；12（含微秒）。days 为负表示负时间。
func parseBinaryTime(p []byte, off int) (string, int, error) {
	if off >= len(p) {
		return "", off, fmt.Errorf("OpenXDB: time param truncated")
	}
	length := int(p[off])
	off++
	if length == 0 {
		return "'00:00:00'", off, nil
	}
	if length != 8 && length != 12 {
		return "", off, fmt.Errorf("OpenXDB: bad time param length %d", length)
	}
	if off+length > len(p) {
		return "", off, fmt.Errorf("OpenXDB: time param truncated")
	}
	days := int32(binary.LittleEndian.Uint32(p[off : off+4]))
	hour := int(p[off+4])
	min := int(p[off+5])
	sec := int(p[off+6])
	sign := ""
	totalHours := int(days)*24 + hour
	if days < 0 {
		sign = "-"
		// days 为负：hour/min/sec 仍为正的绝对值部分。
		totalHours = -int(days)*24 - hour
	}
	s := fmt.Sprintf("'%s%d:%02d:%02d", sign, totalHours, min, sec)
	if length == 12 {
		micro := int(p[off+7]) | int(p[off+8])<<8 | int(p[off+9])<<16 | int(p[off+10])<<24
		s += fmt.Sprintf(".%06d", micro)
	}
	return s + "'", off + length - 1, nil
}

// quoteString 转义字符串为 SQL 单引号字面量。
func quoteString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `''`)
	return "'" + s + "'"
}

// countPlaceholders 统计 SQL 中引号外的 ? 数量（单引号字符串内跳过，” 转义支持）。
func countPlaceholders(sqlText string) int {
	n := 0
	inQuote := false
	for i := 0; i < len(sqlText); i++ {
		ch := sqlText[i]
		if inQuote {
			if ch == '\\' {
				i++
				continue
			}
			if ch == '\'' {
				if i+1 < len(sqlText) && sqlText[i+1] == '\'' {
					i++
					continue
				}
				inQuote = false
			}
			continue
		}
		switch ch {
		case '\'':
			inQuote = true
		case '?':
			n++
		}
	}
	return n
}

// expandPlaceholders 将 SQL 中引号外的 ? 依次替换为参数字面量。
func expandPlaceholders(sqlText string, args []string) string {
	if len(args) == 0 {
		return sqlText
	}
	var sb strings.Builder
	argIdx := 0
	inQuote := false
	for i := 0; i < len(sqlText); i++ {
		ch := sqlText[i]
		if inQuote {
			sb.WriteByte(ch)
			if ch == '\\' && i+1 < len(sqlText) {
				i++
				sb.WriteByte(sqlText[i])
				continue
			}
			if ch == '\'' {
				if i+1 < len(sqlText) && sqlText[i+1] == '\'' {
					i++
					sb.WriteByte(sqlText[i])
					continue
				}
				inQuote = false
			}
			continue
		}
		switch ch {
		case '\'':
			inQuote = true
			sb.WriteByte(ch)
		case '?':
			if argIdx < len(args) {
				sb.WriteString(args[argIdx])
				argIdx++
			} else {
				sb.WriteByte('?')
			}
		default:
			sb.WriteByte(ch)
		}
	}
	return sb.String()
}

// isSysVarProbe 判断是否为 Connector/J 连接初始化的系统变量探测查询：
// 形如 SELECT @@session.xxx AS xxx, ...（可能带 /* mysql-connector... */ 注释前缀）。
// 这类查询仅用于驱动探测服务器变量，OpenXDB 用固定兼容值响应。
func isSysVarProbe(query string) bool {
	up := strings.ToUpper(query)
	// 跳过前导块注释（如 Connector/J 版本注释）。
	for {
		idx := strings.Index(up, "/*")
		if idx != 0 {
			break
		}
		end := strings.Index(up[idx+2:], "*/")
		if end < 0 {
			return false
		}
		up = strings.TrimSpace(up[idx+2+end+2:])
	}
	up = strings.ReplaceAll(up, " ", "")
	return strings.HasPrefix(up, "SELECT@@SESSION.") || strings.HasPrefix(up, "SELECT@@GLOBAL.")
}

// isVersionCommentProbe 判断是否为 Connector/J 初始化发的 "select @@version_comment limit 1"。
func isVersionCommentProbe(query string) bool {
	up := strings.ToUpper(strings.ReplaceAll(query, " ", ""))
	return strings.HasPrefix(up, "SELECT@@VERSION_COMMENT")
}

// writeVersionCommentResult 响应 @@version_comment 探测（单列单行）。
func (c *mysqlConn) writeVersionCommentResult() error {
	return c.writeResultSet([]string{"version_comment"}, [][][]byte{{[]byte("OpenXDB v1.0.0 (RocksDB)")}})
}

// connInitSetKeys Connector/J 连接初始化阶段可能发送的无害 SET 变量白名单。
// 命中即视为连接级初始化，直接 OK；其余 SET 仍走 SQL 引擎（如 query_cache 等）。
var connInitSetKeys = []string{
	"NAMES", "CHARACTER_SET_CLIENT", "CHARACTER_SET_CONNECTION",
	"CHARACTER_SET_RESULTS", "CHARACTER_SET_SERVER", "COLLATION_CONNECTION",
	"COLLATION_SERVER", "AUTOCOMMIT", "SQL_MODE", "TIME_ZONE",
	"TX_ISOLATION", "TRANSACTION_ISOLATION", "WAIT_TIMEOUT",
	"INTERACTIVE_TIMEOUT", "NET_WRITE_TIMEOUT", "NET_READ_TIMEOUT",
	"MAX_ALLOWED_PACKET", "LOWER_CASE_TABLE_NAMES", "FOREIGN_KEY_CHECKS",
	"UNIQUE_CHECKS", "INNODB_STRICT_MODE", "SQL_SAFE_UPDATES",
	"INIT_CONNECT", "GROUP_CONCAT_MAX_LEN", "OPTIMIZER_SWITCH",
	"SQL_NOTES", "SQL_WARNINGS", "SESSION_TRACK_SCHEMA",
	"SESSION_TRACK_STATE_CHANGE", "SESSION_TRACK_TRANSACTION_INFO",
}

// isConnInitSet 判断是否为 Connector/J 连接初始化阶段的无害 SET 语句。
func isConnInitSet(query string) bool {
	up := strings.ToUpper(strings.TrimSpace(query))
	if !strings.HasPrefix(up, "SET ") {
		return false
	}
	rest := strings.TrimSpace(up[4:])
	// SET NAMES <charset> 无等号，直接命中。
	if strings.HasPrefix(rest, "NAMES ") || rest == "NAMES" {
		return true
	}
	// 支持逗号分隔多赋值（如 SET autocommit=1, sql_mode='...'）：逐个判断。
	for _, item := range strings.Split(rest, ",") {
		item = strings.TrimSpace(item)
		name := item
		if eq := strings.IndexByte(item, '='); eq >= 0 {
			name = strings.TrimSpace(item[:eq])
		}
		found := false
		for _, k := range connInitSetKeys {
			if name == k {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// txReadOnlyProbeColumns 只读状态探测查询的列（Connector/J 8.0.13 发送
// SELECT @@session.transaction_read_only AS transaction_read_only, @@session.tx_read_only AS tx_read_only）。
var txReadOnlyProbeColumns = []string{"transaction_read_only", "tx_read_only"}

// parseAutoCommit 解析 SET autocommit=<0|1>（容忍空格与大小写），返回 (值, 是否命中)。
func parseAutoCommit(query string) (int, bool) {
	up := strings.ToUpper(strings.TrimSpace(query))
	if !strings.HasPrefix(up, "SET ") {
		return 0, false
	}
	rest := strings.TrimSpace(up[4:])
	// 仅处理单赋值；多赋值里的 autocommit 由 isConnInitSet 吞掉，此处无法精确解析。
	if strings.Contains(rest, ",") {
		for _, item := range strings.Split(rest, ",") {
			item = strings.TrimSpace(item)
			if v, ok := parseSingleAutoCommit(item); ok {
				return v, ok
			}
		}
		return 0, false
	}
	return parseSingleAutoCommit(rest)
}

// parseSingleAutoCommit 解析单个 autocommit=0/1 赋值项。
func parseSingleAutoCommit(item string) (int, bool) {
	name := item
	if eq := strings.IndexByte(item, '='); eq >= 0 {
		name = strings.TrimSpace(item[:eq])
	}
	if name != "AUTOCOMMIT" {
		return 0, false
	}
	if eq := strings.IndexByte(item, '='); eq >= 0 {
		val := strings.TrimSpace(item[eq+1:])
		if val == "0" {
			return 0, true
		}
		if val == "1" {
			return 1, true
		}
	}
	return 0, false
}

// isTxnControlStmt 判断是否为事务控制语句（BEGIN/START TRANSACTION/COMMIT/ROLLBACK/END）。
func isTxnControlStmt(query string) bool {
	up := strings.ToUpper(strings.TrimSpace(query))
	for _, p := range []string{"BEGIN", "START TRANSACTION", "COMMIT", "ROLLBACK", "END"} {
		if up == p || strings.HasPrefix(up, p+" ") || strings.HasPrefix(up, p+"\t") || strings.HasPrefix(up, p+"\r") || strings.HasPrefix(up, p+"\n") {
			return true
		}
	}
	return false
}

// isTxnBegin 判断语句是否为开启事务的控制语句。
func isTxnBegin(query string) bool {
	up := strings.ToUpper(strings.TrimSpace(query))
	return strings.HasPrefix(up, "BEGIN ") || up == "BEGIN" || strings.HasPrefix(up, "START TRANSACTION")
}

// isImplicitTxTrigger 判断语句是否为需要隐式事务的写语句（MySQL autocommit=0 语义）。
func isImplicitTxTrigger(query string) bool {
	up := strings.ToUpper(strings.TrimSpace(query))
	for {
		// 跳过前导注释（/* */ 或 -- 或 #）。
		if strings.HasPrefix(up, "/*") {
			if end := strings.Index(up[2:], "*/"); end >= 0 {
				up = strings.TrimSpace(up[2+end+2:])
				continue
			}
			return false
		}
		if strings.HasPrefix(up, "--") || strings.HasPrefix(up, "#") {
			return false
		}
		break
	}
	for _, p := range []string{"INSERT", "UPDATE", "DELETE", "REPLACE", "CREATE", "DROP", "ALTER", "TRUNCATE", "RENAME", "LOAD"} {
		if strings.HasPrefix(up, p) && (len(up) == len(p) || up[len(p)] == ' ' || up[len(p)] == '\t') {
			return true
		}
	}
	return false
}

// syncTxnFlag 语句执行成功后按类型同步协议层事务标志（executor 内部已维护 sess.inTx）。
func (c *mysqlConn) syncTxnFlag(query string) {
	if isTxnControlStmt(query) {
		if isTxnBegin(query) {
			c.inTx = true
		} else {
			c.inTx = false
		}
	}
}

// isTxReadOnlyProbe 判断是否为只读状态探测查询（跳过前导注释）。
func isTxReadOnlyProbe(query string) bool {
	up := strings.ToUpper(strings.TrimSpace(query))
	for {
		idx := strings.Index(up, "/*")
		if idx != 0 {
			break
		}
		end := strings.Index(up[idx+2:], "*/")
		if end < 0 {
			return false
		}
		up = strings.TrimSpace(up[idx+2+end+2:])
	}
	up = strings.ReplaceAll(up, " ", "")
	if !strings.HasPrefix(up, "SELECT@@SESSION.") && !strings.HasPrefix(up, "SELECT@@GLOBAL.") {
		return false
	}
	return strings.Contains(up, "TRANSACTION_READ_ONLY") || strings.Contains(up, "TX_READ_ONLY")
}

// writeTxReadOnlyProbeResult 写出只读状态探测结果：transaction_read_only=0, tx_read_only=0。
func (c *mysqlConn) writeTxReadOnlyProbeResult() error {
	row := [][]byte{[]byte("0"), []byte("0")}
	return c.writeResultSet(txReadOnlyProbeColumns, [][][]byte{row})
}

// sysVarProbeColumns 系统变量探测查询的固定列（与 Connector/J 8.0.13 初始化查询对应）。
var sysVarProbeColumns = []string{
	"auto_increment_increment", "character_set_client", "character_set_connection",
	"character_set_results", "character_set_server", "collation_server",
	"collation_connection", "init_connect", "interactive_timeout", "license",
	"lower_case_table_names", "max_allowed_packet", "net_write_timeout",
	"sql_mode", "system_time_zone", "time_zone", "transaction_isolation",
	"wait_timeout",
}

// writeSysVarProbeResult 写出系统变量探测的固定结果集（单行）。
func (c *mysqlConn) writeSysVarProbeResult() error {
	row := [][]byte{
		[]byte("1"), []byte("utf8mb4"), []byte("utf8mb4"), []byte("utf8mb4"),
		[]byte("utf8mb4"), []byte("utf8mb4_general_ci"), []byte("utf8mb4_general_ci"),
		[]byte(""), []byte("28800"), []byte("Apache-2.0"), []byte("0"),
		[]byte("4194304"), []byte("60"), []byte("STRICT_TRANS_TABLES"),
		[]byte("CST"), []byte("SYSTEM"), []byte("REPEATABLE-READ"), []byte("28800"),
	}
	return c.writeResultSet(sysVarProbeColumns, [][][]byte{row})
}
