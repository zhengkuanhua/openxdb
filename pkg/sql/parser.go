package sql

import (
	"strconv"
	"strings"
)

// parser 递归下降解析器（M1 子集，见开发手册 §4.1）。
type parser struct {
	toks []token
	pos  int
	src  string
	// inCTE v2.2.0 W7：正在解析 CTE 定义体。该体内的 UNION 由 parseCTE 接管
	// （作为递归 anchor/recursive 分隔符），顶层集合运算解析须让位。
	inCTE int
	// inUnionArm v2.2.0 W7：正在解析某个 UNION 段。段内的 UNION 由外层循环
	// 平铺收集，段自身不再递归处理，避免集合链退化成嵌套结构。
	inUnionArm bool
	// allowAggExpr v2.2.0 W8：ORDER BY 项解析期间允许直接书写聚合函数
	// （ORDER BY SUM(sal)）。仅在该上下文置位，WHERE/GROUP BY 等位置仍报
	// "function %s() only allowed in SELECT list"。
	allowAggExpr bool
}

// Parse 解析单条 SQL 语句（结尾分号可选）。
func Parse(sql string) (Stmt, error) {
	toks, err := lex(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks, src: sql}
	stmt, err := p.parseStmt()
	if err != nil {
		return nil, err
	}
	// 允许一个可选的收尾分号，然后必须是 EOF
	if p.cur().kind == tokSemicolon {
		p.next()
	}
	if p.cur().kind != tokEOF {
		return nil, errf("unexpected token %q at %d", p.cur().text, p.cur().pos)
	}
	return stmt, nil
}

func (p *parser) cur() token { return p.toks[p.pos] }
func (p *parser) next() {
	if p.pos < len(p.toks)-1 {
		p.pos++
	}
}

func (p *parser) expect(k tokKind, what string) (token, error) {
	if p.cur().kind != k {
		return token{}, errf("expected %s at %d, got %q", what, p.cur().pos, p.cur().text)
	}
	t := p.cur()
	p.next()
	return t, nil
}

func (p *parser) expectKeyword(kw string) error {
	if p.cur().kind != tokKeyword || p.cur().text != kw {
		return errf("expected keyword %s at %d, got %q", kw, p.cur().pos, p.cur().text)
	}
	p.next()
	return nil
}

// acceptWord 按大小写不敏感文本匹配当前 token（关键字与标识符均可），
// 匹配则消费并返回 true。用于 CHECK / OPTION 这类未登记为关键字的词。
func (p *parser) acceptWord(want string) bool {
	if !strings.EqualFold(p.cur().text, want) {
		return false
	}
	p.next()
	return true
}

// expectName 读取一个对象名（标识符或关键字均可，如 information_schema.tables
// 中的 TABLES 是关键字），返回消费掉的 token。
func (p *parser) expectName(what string) (token, error) {
	if p.cur().kind != tokIdent && p.cur().kind != tokKeyword {
		return token{}, errf("expected %s at %d, got %q", what, p.cur().pos, p.cur().text)
	}
	t := p.cur()
	p.next()
	// 关键字作表名时恢复原文大小写（如 CREATE TABLE user）。
	if t.kind == tokKeyword && t.raw != "" {
		t.text = t.raw
	}
	return t, nil
}

func (p *parser) parseStmt() (Stmt, error) {
	// USE 未注册进关键字表（避免与列名/表名冲突），按标识符文本匹配。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "USE") {
		return p.parseUse()
	}
	// v1.19.0 D4：SAVEPOINT / RELEASE 同样未注册进关键字表（避免与列名/
	// 表名冲突），与 USE 一致按标识符文本匹配；关键字大小写不敏感。
	if p.cur().kind == tokIdent {
		switch {
		case strings.EqualFold(p.cur().text, "SAVEPOINT"):
			return p.parseSavepoint()
		case strings.EqualFold(p.cur().text, "RELEASE"):
			return p.parseReleaseSavepoint()
		case strings.EqualFold(p.cur().text, "START"):
			// v2.2.0 W10（TC-TXN-101）：START TRANSACTION 同样未注册进关键字表。
			return p.parseStartTransaction()
		case strings.EqualFold(p.cur().text, "REPAIR"):
			// v2.4.0 W16-3：REPAIR VIEW OWNER 未注册进关键字表（避免与列名/
			// 表名冲突），按标识符文本分派。
			return p.parseRepair()
		}
	}
	if p.cur().kind != tokKeyword {
		return nil, errf("expected statement at %d, got %q", p.cur().pos, p.cur().text)
	}
	switch p.cur().text {
	case "CREATE":
		return p.parseCreate()
	case "DROP":
		return p.parseDrop()
	case "INSERT":
		return p.parseInsert()
	case "REPLACE":
		// M10 UPSERT：REPLACE INTO 语义与 INSERT 同构（冲突时删旧插新）
		return p.parseInsertInto(true)
	case "SELECT":
		return p.parseSelect()
	case "WITH":
		return p.parseSelect()
	case "UPDATE":
		return p.parseUpdate()
	case "DELETE":
		return p.parseDelete()
	case "BEGIN":
		p.next()
		return &BeginStmt{}, nil
	case "START":
		// v2.2.0 W10（TC-TXN-101）：START TRANSACTION 与 BEGIN 等价。
		return p.parseStartTransaction()
	case "COMMIT":
		p.next()
		return &CommitStmt{}, nil
	case "ROLLBACK":
		return p.parseRollback()
	case "EXPORT":
		return p.parseExport()
	case "IMPORT":
		return p.parseImport()
	case "PREPARE":
		return p.parsePrepare()
	case "EXECUTE":
		return p.parseExecute()
	case "DEALLOCATE":
		return p.parseDeallocate()
	case "SHOW":
		return p.parseShow()
	case "EXPLAIN":
		return p.parseExplain()
	// v2.1.4 W5（TC-DDL-111）：DESCRIBE / DESC <t> 与 SHOW COLUMNS FROM <t> 等价。
	case "DESCRIBE", "DESC":
		return p.parseDescribe()
	case "ADD":
		return p.parseAddNode()
	case "ASSIGN":
		return p.parseAssignRegion()
	case "SPLIT":
		return p.parseSplitRegion()
	case "BALANCE":
		p.next()
		return &BalanceStmt{}, nil
	case "ALTER":
		return p.parseAlter()
	case "REFRESH":
		// M15 物化视图：REFRESH MATERIALIZED VIEW [CONCURRENTLY] <name>
		return p.parseRefreshMatView()
	case "SET":
		return p.parseSet()
	case "CALL":
		// M15-3：CALL <procedure> [( <arg>, ... )]
		return p.parseCall()
	case "BACKUP":
		return p.parseBackup()
	case "RESTORE":
		return p.parseRestore()
	case "GRANT":
		return p.parseGrant()
	case "REVOKE":
		return p.parseRevoke()
	}
	return nil, errf("unsupported statement %q at %d", p.cur().text, p.cur().pos)
}

// parseRepair 解析维护类语句（v2.4.0 W16-3）：
//
//	REPAIR VIEW OWNER [TO|FOR|IN] <db>   存量视图/物化视图库归属迁移
//
// 库名省略 TO/FOR/IN 时直接书写；库名允许关键字形式（expectName），
// 例如 db 名为 user。REPAIR 未注册进关键字表，由 parseStmt 按标识符分派。
func (p *parser) parseRepair() (Stmt, error) {
	p.next() // 消费 REPAIR
	if !p.acceptWord("VIEW") {
		return nil, errf("expected VIEW after REPAIR at %d, got %q", p.cur().pos, p.cur().text)
	}
	if !p.acceptWord("OWNER") {
		return nil, errf("expected OWNER after REPAIR VIEW at %d, got %q", p.cur().pos, p.cur().text)
	}
	for _, w := range []string{"TO", "FOR", "IN"} {
		if p.acceptWord(w) {
			break
		}
	}
	nameTok, err := p.expectName("database name")
	if err != nil {
		return nil, err
	}
	db := strings.TrimSpace(nameTok.text)
	if db == "" || strings.Contains(db, ".") {
		return nil, errf("expected database name at %d, got %q", nameTok.pos, nameTok.text)
	}
	return &RepairViewOwnerStmt{DB: db}, nil
}

// parseStartTransaction 解析 START TRANSACTION [READ WRITE | READ ONLY]（v2.2.0 W10 / TC-TXN-101）。
//
// 语义与 BEGIN 等价（会话级显式事务）；READ WRITE / READ ONLY 只做语法兼容，
// 不改变执行行为。START 未注册进关键字表，由 parseStmt 按标识符文本分派。
func (p *parser) parseStartTransaction() (Stmt, error) {
	p.next() // 消费 START
	if !p.acceptWord("TRANSACTION") {
		return nil, errf("expected keyword TRANSACTION after START at %d, got %q", p.cur().pos, p.cur().text)
	}
	if p.acceptWord("READ") {
		if !p.acceptWord("WRITE") && !p.acceptWord("ONLY") {
			return nil, errf("expected keyword WRITE or ONLY after READ at %d, got %q", p.cur().pos, p.cur().text)
		}
	}
	return &BeginStmt{}, nil
}

// parseSet SET [PERSIST] <name> = <value>：会话变量设置（M9 查询缓存开关等；
// M16-1 起支持 PERSIST，应用后写入持久化配置文件）。
// 值支持标识符（on/off/true/false）、数字（1/0）与字符串字面量。
func (p *parser) parseSet() (Stmt, error) {
	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}
	s := &SetStmt{}
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "PERSIST") {
		s.Persist = true
		p.next()
	}
	// P2-13：SET [SESSION] TRANSACTION ISOLATION LEVEL <level>
	// （SESSION 为会话级默认；不带 SESSION 为语句级，仅影响下一事务）。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "TRANSACTION") {
		return p.parseSetIsolation(s, false)
	}
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "SESSION") &&
		p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokIdent &&
		strings.EqualFold(p.toks[p.pos+1].text, "TRANSACTION") {
		p.next() // 消费 SESSION
		return p.parseSetIsolation(s, true)
	}
	// M18-C：SET @var = value 用户变量赋值（值可为数字/字符串/标识符）
	if p.cur().kind == tokVar {
		s.Var = p.cur().text
		p.next()
		if _, err := p.expect(tokEq, "="); err != nil {
			return nil, err
		}
		switch p.cur().kind {
		case tokNumber:
			// W13-1：数字字面量按 MySQL 口径取值——整数存 INT，带小数点/指数的
			// 存 DECIMAL（此前 ParseInt 失败会静默写入 0，SET @d=1.5 读出为 0）。
			txt := userVarNumberText(p.cur().text)
			if n, perr := strconv.ParseInt(txt, 10, 64); perr == nil {
				s.VarVal = IntVal(n)
			} else {
				sc := userVarDecimalScale(txt)
				scaled, _, derr := parseDecimalScaled(txt, sc)
				if derr != nil {
					return nil, errf("invalid numeric value %q for user variable at %d", txt, p.cur().pos)
				}
				s.VarVal = decValScaled(scaled, sc)
			}
			p.next()
		case tokString:
			s.VarVal = StrVal(p.cur().text)
			p.next()
		case tokIdent, tokKeyword:
			t := strings.ToLower(p.cur().text)
			if t == "true" || t == "on" {
				s.VarVal = IntVal(1)
			} else if t == "false" || t == "off" {
				s.VarVal = IntVal(0)
			} else {
				s.VarVal = StrVal(t)
			}
			p.next()
		default:
			return nil, errf("expected value at %d, got %q", p.cur().pos, p.cur().text)
		}
		return s, nil
	}
	if p.cur().kind != tokIdent {
		return nil, errf("expected variable name at %d, got %q", p.cur().pos, p.cur().text)
	}
	s.Name = strings.ToLower(p.cur().text)
	p.next()
	if _, err := p.expect(tokEq, "="); err != nil {
		return nil, err
	}
	switch p.cur().kind {
	case tokIdent, tokKeyword:
		s.Value = strings.ToLower(p.cur().text)
		p.next()
	case tokNumber:
		s.Value = p.cur().text
		p.next()
	case tokString:
		s.Value = p.cur().text
		p.next()
	default:
		return nil, errf("expected value at %d, got %q", p.cur().pos, p.cur().text)
	}
	return s, nil
}

// parseSetIsolation 解析 SET [SESSION] TRANSACTION ISOLATION LEVEL <level>
// （P2-13）。sessionScope==true 表示会话级默认；否则为语句级（仅影响下一事务）。
func (p *parser) parseSetIsolation(s *SetStmt, sessionScope bool) (Stmt, error) {
	if err := p.expectIdentFold("TRANSACTION"); err != nil {
		return nil, err
	}
	if err := p.expectIdentFold("ISOLATION"); err != nil {
		return nil, err
	}
	if err := p.expectIdentFold("LEVEL"); err != nil {
		return nil, err
	}
	lvl, err := p.parseIsoLevel()
	if err != nil {
		return nil, err
	}
	s.IsoSet = true
	s.IsoLevel = lvl
	if sessionScope {
		s.IsoScope = "SESSION"
	}
	return s, nil
}

// expectIdentFold 消费一个与 want 大小写无关的标识符 token（非关键字，
// 用于 TRANSACTION / ISOLATION / LEVEL 等未列入关键字表的词）。
func (p *parser) expectIdentFold(want string) error {
	if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, want) {
		return errf("expected %s at %d, got %q", want, p.cur().pos, p.cur().text)
	}
	p.next()
	return nil
}

// parseIsoLevel 解析隔离级别字面量：
// SERIALIZABLE | REPEATABLE READ | READ COMMITTED | READ UNCOMMITTED（不支持）。
func (p *parser) parseIsoLevel() (IsoLevel, error) {
	if p.cur().kind != tokIdent {
		return 0, errf("expected isolation level at %d, got %q", p.cur().pos, p.cur().text)
	}
	switch strings.ToUpper(p.cur().text) {
	case "SERIALIZABLE":
		p.next()
		return IsoSerializable, nil
	case "REPEATABLE":
		p.next()
		if err := p.expectIdentFold("READ"); err != nil {
			return 0, err
		}
		return IsoSnapshot, nil
	case "READ":
		p.next()
		if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "UNCOMMITTED") {
			return 0, errf("unsupported isolation level READ UNCOMMITTED at %d", p.cur().pos)
		}
		if err := p.expectIdentFold("COMMITTED"); err != nil {
			return 0, err
		}
		return IsoReadCommitted, nil
	default:
		return 0, errf("unsupported isolation level %q at %d", p.cur().text, p.cur().pos)
	}
}

// parseAlter ALTER TABLE（M9 在线 DDL）：
//
//	ALTER TABLE t ADD COLUMN c TYPE
//	ALTER TABLE t DROP COLUMN c
//	ALTER TABLE t RENAME COLUMN c TO c2
//	ALTER TABLE t RENAME TO t2
//	ALTER TABLE t ADD INDEX i (c)
//	ALTER TABLE t DROP INDEX i
func (p *parser) parseAlter() (Stmt, error) {
	if err := p.expectKeyword("ALTER"); err != nil {
		return nil, err
	}
	// M11：ALTER USER '<name>' IDENTIFIED BY '<pwd>'
	if p.cur().kind == tokKeyword && p.cur().text == "USER" {
		return p.parseAlterUser()
	}
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}
	tbl, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	s := &AlterTableStmt{Table: tbl.text}
	// M18-A：ALTER TABLE 表名支持 db.tbl 库前缀限定（保留全名，executor 规范化）。
	for p.cur().kind == tokDot {
		p.next()
		t, err := p.expect(tokIdent, "table name after dot")
		if err != nil {
			return nil, err
		}
		s.Table = s.Table + "." + t.text
	}
	if p.cur().kind != tokKeyword {
		// MODIFY 不在关键字表（避免与表名/列名冲突），按标识符文本匹配（同 SHOW USERS 模式）。
		if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "MODIFY") {
			return p.parseAlterModify(s)
		}
		return nil, errf("expected ALTER action at %d, got %q", p.cur().pos, p.cur().text)
	}
	switch p.cur().text {
	case "ADD":
		p.next()
		if p.cur().kind == tokKeyword && p.cur().text == "COLUMN" {
			p.next()
			col, err := p.expect(tokIdent, "column name")
			if err != nil {
				return nil, err
			}
			typ, err := p.expect(tokIdent, "column type")
			if err != nil {
				return nil, err
			}
			ctyp, ok := canonicalColumnType(typ.text)
			if !ok {
				return nil, errf("unsupported column type %q at %d", typ.text, typ.pos)
			}
			s.Action = "ADD_COLUMN"
			s.Column = ColumnDef{Name: col.text, Type: ctyp}
			if err := p.parseColumnTypeParams(&s.Column); err != nil {
				return nil, err
			}
			return s, nil
		}
		if p.cur().kind == tokKeyword && p.cur().text == "INDEX" {
			p.next()
			idx, err := p.expect(tokIdent, "index name")
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(tokLParen, "("); err != nil {
				return nil, err
			}
			col, err := p.expect(tokIdent, "index column")
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(tokRParen, ")"); err != nil {
				return nil, err
			}
			s.Action = "ADD_INDEX"
			s.Name = idx.text
			s.Col = col.text
			return s, nil
		}
		return nil, errf("expected COLUMN or INDEX after ADD at %d, got %q", p.cur().pos, p.cur().text)
	case "DROP":
		p.next()
		if p.cur().kind == tokKeyword && p.cur().text == "INDEX" {
			p.next()
			idx, err := p.expect(tokIdent, "index name")
			if err != nil {
				return nil, err
			}
			s.Action = "DROP_INDEX"
			s.Name = idx.text
			return s, nil
		}
		if err := p.expectKeyword("COLUMN"); err != nil {
			return nil, err
		}
		col, err := p.expect(tokIdent, "column name")
		if err != nil {
			return nil, err
		}
		s.Action = "DROP_COLUMN"
		s.Col = col.text
		return s, nil
	case "RENAME":
		p.next()
		if p.cur().kind == tokKeyword && p.cur().text == "COLUMN" {
			p.next()
			old, err := p.expect(tokIdent, "column name")
			if err != nil {
				return nil, err
			}
			if err := p.expectKeyword("TO"); err != nil {
				return nil, err
			}
			nw, err := p.expect(tokIdent, "new column name")
			if err != nil {
				return nil, err
			}
			s.Action = "RENAME_COLUMN"
			s.Col = old.text
			s.NewName = nw.text
			return s, nil
		}
		if p.cur().kind == tokKeyword && p.cur().text == "TO" {
			p.next()
			nw, err := p.expect(tokIdent, "new table name")
			if err != nil {
				return nil, err
			}
			s.Action = "RENAME_TABLE"
			s.NewName = nw.text
			return s, nil
		}
		return nil, errf("expected COLUMN or TO after RENAME at %d, got %q", p.cur().pos, p.cur().text)
	}
	return nil, errf("unsupported ALTER action %q at %d", p.cur().text, p.cur().pos)
}

// parseAlterModify T39：ALTER TABLE t MODIFY [COLUMN] c TYPE——列级类型变更。
// 类型归一化与 CREATE TABLE 一致（INTEGER→INT、VARCHAR/CHAR→TEXT、TIMESTAMP→DATE、STRING→TEXT），
// 可选精度参数（varchar(10)/decimal(12,2) 等）解析接受、暂不强制长度约束。
func (p *parser) parseAlterModify(s *AlterTableStmt) (Stmt, error) {
	p.next() // 消费 MODIFY
	if p.cur().kind == tokKeyword && p.cur().text == "COLUMN" {
		p.next()
	}
	col, err := p.expect(tokIdent, "column name")
	if err != nil {
		return nil, err
	}
	typTok, err := p.expect(tokIdent, "column type")
	if err != nil {
		return nil, err
	}
	typ, ok := canonicalColumnType(typTok.text)
	if !ok {
		return nil, errf("unsupported column type %q at %d", typTok.text, typTok.pos)
	}
	// 精度解析按 def.Type 判定 DECIMAL 小数位，故先落列类型再解析参数。
	s.Column.Type = typ
	if err := p.parseColumnTypeParams(&s.Column); err != nil {
		return nil, err
	}
	s.Action = "MODIFY_COLUMN"
	s.Col = col.text
	s.NewType = typ
	return s, nil
}

// canonicalColumnType 把 DDL 声明类型归一为内核存储类型（v2.1.4 W1 类型白名单）。
// 归一目标仍为 INT/TEXT/DATE/DECIMAL/BLOB 五种存储类型，新纳入的类型按语义映射：
//   BIGINT/SMALLINT/TINYINT/MEDIUMINT/BOOLEAN/BOOL -> INT
//   VARCHAR/CHAR/STRING/JSON -> TEXT
//   TIMESTAMP/DATETIME -> DATE（时分秒按 DATE 语义截断）
//   FLOAT/DOUBLE/REAL/NUMERIC -> DECIMAL（小数位由 decimal(p,s) 或默认 4 位决定）
//   BINARY/VARBINARY -> BLOB
// 返回 false 表示该类型名不在白名单。
func canonicalColumnType(raw string) (string, bool) {
	switch strings.ToUpper(raw) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT", "BOOLEAN", "BOOL":
		return "INT", true
	case "TEXT", "STRING", "VARCHAR", "CHAR", "JSON", "CLOB":
		return "TEXT", true
	case "DATE", "TIMESTAMP", "DATETIME":
		return "DATE", true
	case "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL":
		return "DECIMAL", true
	case "BLOB", "BINARY", "VARBINARY":
		return "BLOB", true
	}
	return "", false
}

// parseColumnTypeParams 解析列类型精度参数：varchar(10)/char(2)/decimal(12,2)/int(11)
// ——解析接受、暂不强制长度约束；decimal(p,s) 的 s 写入 ColumnDef.Scale 并校验 [0,maxDecScale]。
// v2.1.4 W1：CREATE TABLE / ALTER TABLE ADD COLUMN / ALTER TABLE MODIFY 三路共用同一套
// 类型归一（canonicalColumnType）与精度解析，避免 ALTER 路径漏归一（TC-DDL-110）。
func (p *parser) parseColumnTypeParams(def *ColumnDef) error {
	if p.cur().kind != tokLParen {
		return nil
	}
	p.next()
	nTok, err := p.expect(tokNumber, "type precision")
	if err != nil {
		return err
	}
	n, _ := parseInt10(nTok.text)
	def.Params = append(def.Params, int(n))
	if p.cur().kind == tokComma {
		p.next()
		mTok, err := p.expect(tokNumber, "type scale")
		if err != nil {
			return err
		}
		m, _ := parseInt10(mTok.text)
		def.Params = append(def.Params, int(m))
		// v1.12.0 DECIMAL 高精度：decimal(p,s) 的 s 生效为列小数位。
		if def.Type == "DECIMAL" {
			if m < 0 || m > maxDecScale {
				return errf("DECIMAL scale %d out of range [0,%d] at %d", m, maxDecScale, mTok.pos)
			}
			def.Scale = int(m)
		}
	}
	_, err = p.expect(tokRParen, ")")
	return err
}

// parseAlterUser ALTER USER '<name>' IDENTIFIED BY '<pwd>'（重置密码）。
func (p *parser) parseAlterUser() (Stmt, error) {
	if err := p.expectKeyword("USER"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokString, "user name")
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("IDENTIFIED"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("BY"); err != nil {
		return nil, err
	}
	pwdTok, err := p.expect(tokString, "password")
	if err != nil {
		return nil, err
	}
	return &AlterUserStmt{Name: nameTok.text, Password: pwdTok.text}, nil
}

// parseBackup BACKUP TO '<path>'：生成完整逻辑备份快照文件。
func (p *parser) parseBackup() (Stmt, error) {
	if err := p.expectKeyword("BACKUP"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("TO"); err != nil {
		return nil, err
	}
	pathTok, err := p.expect(tokString, "backup file path string")
	if err != nil {
		return nil, err
	}
	s := &BackupStmt{Path: pathTok.text}
	// P2-12：可选 CONCURRENCY <k>（k>=1）指定分片并行扫描并发度。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "CONCURRENCY") {
		p.next()
		kTok, err := p.expect(tokNumber, "concurrency number")
		if err != nil {
			return nil, err
		}
		k, err := strconv.Atoi(kTok.text)
		if err != nil || k < 1 {
			return nil, errf("invalid concurrency %q: must be integer >= 1", kTok.text)
		}
		s.Concurrency = k
	}
	return s, nil
}

// parseRestore RESTORE FROM '<path>' [TO LSN <n>]：
// 恢复备份快照；可选 TO LSN 从备份点回放 binlog 到指定 LSN（PITR 基础）。
func (p *parser) parseRestore() (Stmt, error) {
	if err := p.expectKeyword("RESTORE"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	pathTok, err := p.expect(tokString, "restore file path string")
	if err != nil {
		return nil, err
	}
	s := &RestoreStmt{Path: pathTok.text}
	if p.cur().kind == tokKeyword && p.cur().text == "TO" {
		p.next()
		if err := p.expectKeyword("LSN"); err != nil {
			return nil, err
		}
		lsnTok, err := p.expect(tokNumber, "lsn number")
		if err != nil {
			return nil, err
		}
		lsn, err := strconv.ParseUint(lsnTok.text, 10, 64)
		if err != nil {
			return nil, errf("invalid lsn %q", lsnTok.text)
		}
		s.ToLSN = lsn
		s.HasToLSN = true
	}
	return s, nil
}

// parsePrivList 解析逗号分隔的权限名列表（SELECT/INSERT/UPDATE/DELETE/ALL）。
// 权限 token 为关键字（大写），返回大写权限名切片。
func (p *parser) parsePrivList() ([]string, error) {
	var privs []string
	for {
		if p.cur().kind != tokKeyword {
			return nil, errf("expected privilege at %d, got %q", p.cur().pos, p.cur().text)
		}
		priv := p.cur().text
		switch priv {
		case "SELECT", "INSERT", "UPDATE", "DELETE", "ALL":
			privs = append(privs, priv)
		default:
			return nil, errf("unsupported privilege %q at %d", priv, p.cur().pos)
		}
		p.next()
		if p.cur().kind != tokComma {
			return privs, nil
		}
		p.next()
	}
}

// parseCreateRole CREATE ROLE '<role>'：创建角色（M17 RBAC）。
func (p *parser) parseCreateRole() (Stmt, error) {
	if err := p.expectKeyword("ROLE"); err != nil {
		return nil, err
	}
	// T41：CREATE ROLE [IF NOT EXISTS] '<role>'
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	roleTok, err := p.expect(tokString, "role name")
	if err != nil {
		return nil, err
	}
	return &CreateRoleStmt{Name: roleTok.text, IfNotExists: ifNot}, nil
}

// parseCreateDatabase T39：CREATE DATABASE [IF NOT EXISTS] <name>。
// DATABASE 为关键字（lexer 保留），由 parseCreate 的 DATABASE 分支转入。
// 语法与 MySQL 对齐：库名非引号标识符，支持可选 IF NOT EXISTS 静默跳过。
func (p *parser) parseCreateDatabase() (Stmt, error) {
	if err := p.expectKeyword("DATABASE"); err != nil {
		return nil, err
	}
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "database name")
	if err != nil {
		return nil, err
	}
	return &CreateDatabaseStmt{Name: nameTok.text, IfNotExists: ifNot}, nil
}

// parseDropRole DROP ROLE [IF EXISTS] '<role>'：删除角色（M17 RBAC）。
func (p *parser) parseDropRole() (Stmt, error) {
	if err := p.expectKeyword("ROLE"); err != nil {
		return nil, err
	}
	s := &DropRoleStmt{}
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	roleTok, err := p.expect(tokString, "role name")
	if err != nil {
		return nil, err
	}
	s.Name = roleTok.text
	return s, nil
}

// parseGrant GRANT <priv[,priv...]> ON <object> TO [ROLE] '<target>'。
// 支持四种范围：表级 GRANT SELECT ON users TO 'alice'；
// 库级 GRANT SELECT ON DATABASE default TO 'alice'；
// 列级 GRANT SELECT ON users (id, name) TO 'alice'；
// 角色挂载 GRANT ROLE <role> TO 'alice'（Scope=ROLE）；
// 角色授权 GRANT SELECT ON users TO ROLE 'analyst'（ToRole=true）。
func (p *parser) parseGrant() (Stmt, error) {
	if err := p.expectKeyword("GRANT"); err != nil {
		return nil, err
	}
	s := &GrantStmt{}
	// GRANT ROLE <role> TO '<user>'：角色挂载（ROLE 为关键字，不走权限列表）。
	if p.cur().kind == tokKeyword && p.cur().text == "ROLE" {
		p.next()
		roleTok, err := p.expect(tokIdent, "role name")
		if err != nil {
			return nil, err
		}
		s.Role = roleTok.text
		if err := p.expectKeyword("TO"); err != nil {
			return nil, err
		}
		userTok, err := p.expect(tokString, "user name")
		if err != nil {
			return nil, err
		}
		s.User = userTok.text
		s.Scope = "ROLE"
		return s, nil
	}
	privs, err := p.parsePrivList()
	if err != nil {
		return nil, err
	}
	s.Privileges = privs
	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}
	// 库级：ON DATABASE <db>
	if p.cur().kind == tokKeyword && p.cur().text == "DATABASE" {
		p.next()
		dbTok, err := p.expect(tokIdent, "database name")
		if err != nil {
			return nil, err
		}
		s.Database = dbTok.text
		s.Scope = "DATABASE"
	} else {
		// 表级/列级：ON <table> [(col, ...)]
		tblTok, err := p.expect(tokIdent, "table name")
		if err != nil {
			return nil, err
		}
		s.Table = tblTok.text
		if p.cur().kind == tokLParen {
			p.next()
			for {
				colTok, err := p.expect(tokIdent, "column name")
				if err != nil {
					return nil, err
				}
				s.Columns = append(s.Columns, colTok.text)
				if p.cur().kind == tokComma {
					p.next()
					continue
				}
				if _, err := p.expect(tokRParen, ")"); err != nil {
					return nil, err
				}
				break
			}
			s.Scope = "COLUMN"
		} else {
			s.Scope = "TABLE"
		}
	}
	if err := p.expectKeyword("TO"); err != nil {
		return nil, err
	}
	// TO ROLE '<role>'：向角色授权（对象为表或库）。
	if p.cur().kind == tokKeyword && p.cur().text == "ROLE" {
		p.next()
		roleTok, err := p.expect(tokString, "role name")
		if err != nil {
			return nil, err
		}
		s.Role = roleTok.text
		s.ToRole = true
		return s, nil
	}
	userTok, err := p.expect(tokString, "user name")
	if err != nil {
		return nil, err
	}
	s.User = userTok.text
	return s, nil
}

// parseRevoke REVOKE <priv[,priv...]> ON <table> FROM '<user>'。
func (p *parser) parseRevoke() (Stmt, error) {
	if err := p.expectKeyword("REVOKE"); err != nil {
		return nil, err
	}
	s := &RevokeStmt{}
	// REVOKE ROLE <role> FROM '<user>'：回收角色挂载。
	if p.cur().kind == tokKeyword && p.cur().text == "ROLE" {
		p.next()
		roleTok, err := p.expect(tokIdent, "role name")
		if err != nil {
			return nil, err
		}
		s.Role = roleTok.text
		if err := p.expectKeyword("FROM"); err != nil {
			return nil, err
		}
		userTok, err := p.expect(tokString, "user name")
		if err != nil {
			return nil, err
		}
		s.User = userTok.text
		s.Scope = "ROLE"
		return s, nil
	}
	privs, err := p.parsePrivList()
	if err != nil {
		return nil, err
	}
	s.Privileges = privs
	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}
	// 库级：ON DATABASE <db>
	if p.cur().kind == tokKeyword && p.cur().text == "DATABASE" {
		p.next()
		dbTok, err := p.expect(tokIdent, "database name")
		if err != nil {
			return nil, err
		}
		s.Database = dbTok.text
		s.Scope = "DATABASE"
	} else {
		// 表级/列级：ON <table> [(col, ...)]
		tblTok, err := p.expect(tokIdent, "table name")
		if err != nil {
			return nil, err
		}
		s.Table = tblTok.text
		if p.cur().kind == tokLParen {
			p.next()
			for {
				colTok, err := p.expect(tokIdent, "column name")
				if err != nil {
					return nil, err
				}
				s.Columns = append(s.Columns, colTok.text)
				if p.cur().kind == tokComma {
					p.next()
					continue
				}
				if _, err := p.expect(tokRParen, ")"); err != nil {
					return nil, err
				}
				break
			}
			s.Scope = "COLUMN"
		} else {
			s.Scope = "TABLE"
		}
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	// FROM ROLE '<role>'：从角色回收授权。
	if p.cur().kind == tokKeyword && p.cur().text == "ROLE" {
		p.next()
		roleTok, err := p.expect(tokString, "role name")
		if err != nil {
			return nil, err
		}
		s.Role = roleTok.text
		s.ToRole = true
		return s, nil
	}
	userTok, err := p.expect(tokString, "user name")
	if err != nil {
		return nil, err
	}
	s.User = userTok.text
	return s, nil
}

// parseAddNode ADD NODE '<addr>'：注册远端节点（地址字符串，如 '127.0.0.1:7791'）。
func (p *parser) parseAddNode() (Stmt, error) {
	if err := p.expectKeyword("ADD"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("NODE"); err != nil {
		return nil, err
	}
	addrTok, err := p.expect(tokString, "node address string")
	if err != nil {
		return nil, err
	}
	return &AddNodeStmt{Addr: addrTok.text}, nil
}

// parseAssignRegion ASSIGN REGION <regionID> TO NODE '<nodeID>'：指派 region 归属节点。
func (p *parser) parseAssignRegion() (Stmt, error) {
	if err := p.expectKeyword("ASSIGN"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("REGION"); err != nil {
		return nil, err
	}
	ridTok, err := p.expect(tokNumber, "region id")
	if err != nil {
		return nil, err
	}
	rid, err := strconv.ParseUint(ridTok.text, 10, 64)
	if err != nil {
		return nil, errf("invalid region id %q", ridTok.text)
	}
	if err := p.expectKeyword("TO"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("NODE"); err != nil {
		return nil, err
	}
	nodeTok, err := p.expect(tokString, "node id string")
	if err != nil {
		return nil, err
	}
	return &AssignRegionStmt{RegionID: uint64(rid), NodeID: nodeTok.text}, nil
}

// parseSplitRegion SPLIT REGION <regionID>：手动分裂 region（沿数据中点）。
func (p *parser) parseSplitRegion() (Stmt, error) {
	if err := p.expectKeyword("SPLIT"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("REGION"); err != nil {
		return nil, err
	}
	ridTok, err := p.expect(tokNumber, "region id")
	if err != nil {
		return nil, err
	}
	rid, err := strconv.ParseUint(ridTok.text, 10, 64)
	if err != nil {
		return nil, errf("invalid region id %q", ridTok.text)
	}
	return &SplitRegionStmt{RegionID: rid}, nil
}

// parseDropRegion DROP REGION <regionID> [FORCE]：回收孤儿 region 的路由/归属。
// v2.0.8 Q3：FORCE 允许在本节点仍有行数据时清除路由（数据保留不删）。
func (p *parser) parseDropRegion() (Stmt, error) {
	if err := p.expectKeyword("REGION"); err != nil {
		return nil, err
	}
	ridTok, err := p.expect(tokNumber, "region id")
	if err != nil {
		return nil, err
	}
	rid, err := strconv.ParseUint(ridTok.text, 10, 64)
	if err != nil {
		return nil, errf("invalid region id %q", ridTok.text)
	}
	s := &DropRegionStmt{RegionID: rid}
	// FORCE / EXECUTE 未登记为关键字，按文本匹配即可（与列级 NOT 等同类处理）；
	// 两者均允许，顺序不限，便于运维按 FORCE EXECUTE / EXECUTE FORCE 两种写法书写。
	for {
		switch {
		case strings.EqualFold(p.cur().text, "FORCE"):
			p.next()
			s.Force = true
		case strings.EqualFold(p.cur().text, "EXECUTE"):
			p.next()
			s.Execute = true
		default:
			return s, nil
		}
	}
}

// parseIfNotExists 解析 CREATE 系列可选的 IF NOT EXISTS（T41）。
// 与 DROP 系列的 IF EXISTS 模式一致，仅中间多一个 NOT（NOT 未登记为关键字，
// 与列级 NOT NULL 同按文本匹配）。
func (p *parser) parseIfNotExists() (bool, error) {
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return false, err
		}
		if !strings.EqualFold(p.cur().text, "NOT") {
			return false, errf("expected NOT after IF at %d, got %q", p.cur().pos, p.cur().text)
		}
		p.next()
		if err := p.expectKeyword("EXISTS"); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (p *parser) parseCreate() (Stmt, error) {
	if err := p.expectKeyword("CREATE"); err != nil {
		return nil, err
	}
	// v2.2.0 W10（TC-VIEW-101）：CREATE OR REPLACE VIEW。OR REPLACE 是 MySQL 视图语法，
	// v2.4.0 W17-1 起同时支持 CREATE OR REPLACE FUNCTION（同名覆盖）；其余对象出现
	// OR REPLACE 直接报语法错误。
	if strings.EqualFold(p.cur().text, "OR") && p.pos+1 < len(p.toks) &&
		strings.EqualFold(p.toks[p.pos+1].text, "REPLACE") {
		p.next() // OR
		p.next() // REPLACE
		if strings.EqualFold(p.cur().text, "FUNCTION") {
			st, err := p.parseCreateFunction()
			if err != nil {
				return nil, err
			}
			cf, ok := st.(*CreateFunctionStmt)
			if !ok {
				return nil, errf("expected CREATE FUNCTION after OR REPLACE at %d", p.cur().pos)
			}
			if cf.IfNotExists {
				return nil, errf("IF NOT EXISTS is not allowed together with OR REPLACE at %d", p.cur().pos)
			}
			cf.OrReplace = true
			return cf, nil
		}
		if !strings.EqualFold(p.cur().text, "VIEW") {
			return nil, errf("expected VIEW or FUNCTION after OR REPLACE at %d, got %q", p.cur().pos, p.cur().text)
		}
		st, err := p.parseCreateView()
		if err != nil {
			return nil, err
		}
		cv, ok := st.(*CreateViewStmt)
		if !ok {
			return nil, errf("expected CREATE VIEW after OR REPLACE at %d", p.cur().pos)
		}
		if cv.IfNotExists {
			return nil, errf("IF NOT EXISTS is not allowed together with OR REPLACE at %d", p.cur().pos)
		}
		cv.OrReplace = true
		return cv, nil
	}
	switch p.cur().text {
	case "INDEX":
		return p.parseCreateIndex()
	case "UNIQUE":
		// M10 UPSERT：CREATE UNIQUE INDEX（唯一索引，UPSERT 冲突键来源之一）
		return p.parseCreateIndex()
	case "MATERIALIZED":
		// M15：CREATE MATERIALIZED VIEW <name> AS <SELECT>
		return p.parseCreateMatView()
	case "VIEW":
		return p.parseCreateView()
	case "USER":
		// M11：CREATE USER '<name>' IDENTIFIED BY '<pwd>'
		return p.parseCreateUser()
	case "TABLE":
		// 已有 TABLE 分支
	case "TRIGGER":
		// M15-2：CREATE TRIGGER <name> BEFORE|AFTER <event> ON <table> FOR EACH ROW <body>
		return p.parseCreateTrigger()
	case "PROCEDURE":
		// M15-3：CREATE PROCEDURE <name> [( [IN] <param> <TYPE> [, ...] )] BEGIN <body> END
		return p.parseCreateProcedure()
	case "FUNCTION":
		// v2.2.0 W10（TC-FUN-113）：CREATE FUNCTION <name>(...) RETURNS <TYPE> <body>
		return p.parseCreateFunction()
	case "ROLE":
		// M17：CREATE ROLE '<role>'
		return p.parseCreateRole()
	case "DATABASE":
		// T39：CREATE DATABASE [IF NOT EXISTS] <name>——多库元数据登记
		return p.parseCreateDatabase()
	default:
		return nil, errf("expected TABLE, INDEX, VIEW, MATERIALIZED VIEW, USER, TRIGGER, PROCEDURE, ROLE or DATABASE at %d, got %q", p.cur().pos, p.cur().text)
	}
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}
	// T41：CREATE TABLE [IF NOT EXISTS] <name> ...（表已存在时静默跳过）
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expectName("table name")
	if err != nil {
		return nil, err
	}
	name := nameTok.text
	// M18-C：CREATE TABLE information_schema.x 支持点号限定名（executor 拒绝写）。
	for p.cur().kind == tokDot {
		p.next()
		seg, err := p.expectName("table name after dot")
		if err != nil {
			return nil, err
		}
		name += "." + seg.text
	}
	stmt := &CreateTableStmt{Name: name, IfNotExists: ifNot}
	// T41：CTAS——CREATE TABLE [IF NOT EXISTS] <name> AS <SELECT>
	if p.cur().kind == tokKeyword && p.cur().text == "AS" {
		p.next()
		selStmt, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		sel, ok := selStmt.(*SelectStmt)
		if !ok {
			return nil, errf("expected SELECT after AS at %d", p.cur().pos)
		}
		stmt.Select = sel
		return p.finishCreateTable(stmt)
	}
	if _, err := p.expect(tokLParen, "("); err != nil {
		return nil, err
	}
	for {
		col, err := p.expect(tokIdent, "column name")
		if err != nil {
			return nil, err
		}
		typTok, err := p.expect(tokIdent, "column type")
		if err != nil {
			return nil, err
		}
		typ, ok := canonicalColumnType(typTok.text)
		if !ok {
			return nil, errf("unsupported column type %q at %d", typTok.text, typTok.pos)
		}
		def := ColumnDef{Name: col.text, Type: typ}
		if err := p.parseColumnTypeParams(&def); err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, def)
		switch p.cur().kind {
		case tokComma:
			p.next()
			// 逗号后可以是表级 PRIMARY KEY (col) / FOREIGN KEY / UNIQUE KEY / KEY 约束（含 CONSTRAINT 前缀）
			if p.isTableLevelStart() {
				done, err := p.parseTableLevelTail(stmt)
				if err != nil {
					return nil, err
				}
				if done {
					return p.finishCreateTable(stmt)
				}
				return nil, errf("expected ) at %d", p.cur().pos)
			}
		case tokRParen:
			p.next()
			if stmt.PK == "" && len(stmt.Columns) > 0 {
				stmt.PK = stmt.Columns[0].Name
			}
			return p.finishCreateTable(stmt)
		default:
			// 列尾属性统一解析（v2.1.3 W2）：NOT NULL / NULL / AUTO_INCREMENT /
			// PRIMARY KEY / UNIQUE [KEY] / DEFAULT <字面量> / REFERENCES ...，
			// 以及仅语法接受的 COMMENT / COLLATE / CHARSET / ON UPDATE。
			done, err := p.parseColumnTail(stmt, &def, col.text)
			if err != nil {
				return nil, err
			}
			if done {
				return p.finishCreateTable(stmt)
			}
			continue
		}
	}
}

// wordIs 判断当前 token 是否为指定单词（标识符与关键字均大小写不敏感匹配）。
func (p *parser) wordIs(w string) bool {
	k := p.cur().kind
	if k != tokIdent && k != tokKeyword {
		return false
	}
	return strings.EqualFold(p.cur().text, w)
}

// parseColumnTail 解析列定义尾部属性，直到列分隔符（逗号或右括号）。
// 返回 done=true 表示整条 CREATE TABLE 已收尾（右括号已消费），调用方直接
// finishCreateTable；done=false 表示当前列结束，外层继续解析下一列。
//
// v2.1.3 W2：把原先散落的三段"列尾属性 + 收尾"逻辑收敛到一处，并新增列级
// UNIQUE 与 DEFAULT，避免每加一个属性都要复制一段逗号/右括号/表级约束处理。
func (p *parser) parseColumnTail(stmt *CreateTableStmt, def *ColumnDef, colName string) (bool, error) {
	for p.cur().kind != tokComma && p.cur().kind != tokRParen {
		switch {
		case p.wordIs("NOT"):
			p.next()
			if !p.wordIs("NULL") {
				return false, errf("expected NULL after NOT at %d, got %q", p.cur().pos, p.cur().text)
			}
			p.next()
		case p.wordIs("NULL"):
			// 显式可空：内核无 NULL 语义，仅语法接受（可空性由主键决定）。
			p.next()
		case p.wordIs("AUTO_INCREMENT"):
			def.AutoIncrement = true
			p.next()
		case p.wordIs("PRIMARY"):
			if err := p.expectKeyword("PRIMARY"); err != nil {
				return false, err
			}
			if err := p.expectKeyword("KEY"); err != nil {
				return false, err
			}
			stmt.PK = colName
		case p.wordIs("UNIQUE"):
			// 列级 UNIQUE [KEY]：建表时物化为唯一索引（v2.1.3 W2）。
			def.Unique = true
			p.next()
			if p.wordIs("KEY") {
				p.next()
			}
		case p.wordIs("DEFAULT"):
			p.next()
			v, err := p.parseColumnDefault()
			if err != nil {
				return false, err
			}
			def.Default = v
		case p.wordIs("REFERENCES"):
			fk, err := p.parseRefClause(ForeignKey{Columns: []string{colName}})
			if err != nil {
				return false, err
			}
			stmt.ForeignKeys = append(stmt.ForeignKeys, fk)
		case p.wordIs("COMMENT"):
			p.next()
			if _, err := p.expect(tokString, "column comment"); err != nil {
				return false, err
			}
		case p.wordIs("COLLATE") || p.wordIs("CHARSET"):
			p.next()
			if _, err := p.expectName("charset or collation name"); err != nil {
				return false, err
			}
		case p.wordIs("ON"):
			// ON UPDATE CURRENT_TIMESTAMP：仅语法接受（自动更新时间戳未实现）。
			p.next()
			if _, err := p.expectName("ON UPDATE clause"); err != nil {
				return false, err
			}
			for !p.wordIs("CURRENT_TIMESTAMP") && p.cur().kind != tokComma && p.cur().kind != tokRParen {
				p.next()
			}
			if p.wordIs("CURRENT_TIMESTAMP") {
				p.next()
				if p.cur().kind == tokLParen {
					p.next()
					if _, err := p.expect(tokRParen, ")"); err != nil {
						return false, err
					}
				}
			}
		default:
			return false, errf("expected , or ) at %d, got %q", p.cur().pos, p.cur().text)
		}
	}
	// 回写：属性修改的是局部 def 副本，必须同步回 stmt.Columns 末尾列定义。
	stmt.Columns[len(stmt.Columns)-1] = *def
	switch p.cur().kind {
	case tokComma:
		p.next()
		if p.isTableLevelStart() {
			done, err := p.parseTableLevelTail(stmt)
			if err != nil {
				return false, err
			}
			if done {
				return true, nil
			}
			return false, errf("expected ) at %d", p.cur().pos)
		}
		return false, nil
	case tokRParen:
		p.next()
		if stmt.PK == "" && len(stmt.Columns) > 0 {
			stmt.PK = stmt.Columns[0].Name
		}
		return true, nil
	}
	return false, errf("expected , or ) at %d, got %q", p.cur().pos, p.cur().text)
}

// parseColumnDefault 解析 DEFAULT 后的默认值：字面量（整数/小数/字符串）、
// CURRENT_TIMESTAMP[(n)] 与 DEFAULT NULL。表达式默认值 DEFAULT (expr) 暂不
// 支持，跳过括号内容按"未声明"处理；返回 nil 表示该列无显式默认值。
func (p *parser) parseColumnDefault() (*Value, error) {
	if p.cur().kind == tokLParen {
		depth := 0
		for {
			switch p.cur().kind {
			case tokLParen:
				depth++
			case tokRParen:
				depth--
			case tokEOF:
				return nil, errf("unterminated DEFAULT expression at %d", p.cur().pos)
			}
			p.next()
			if depth == 0 {
				return nil, nil
			}
		}
	}
	if p.wordIs("CURRENT_TIMESTAMP") || p.wordIs("NOW") {
		p.next()
		if p.cur().kind == tokLParen {
			p.next()
			if _, err := p.expect(tokRParen, ")"); err != nil {
				return nil, err
			}
		}
		// 求值时机在插入缺省填充（buildRow），避免建表时刻固化时间。
		return &Value{Kind: "CURRENT_TIMESTAMP"}, nil
	}
	v, err := p.parseValue()
	if err != nil {
		return nil, err
	}
	if v.Kind == "NULL" {
		// 内核无 NULL 语义：DEFAULT NULL 等价于未声明，缺省插入回退类型零值。
		return nil, nil
	}
	return &v, nil
}

// parseCreateUser CREATE USER '<name>' IDENTIFIED BY '<pwd>'。
func (p *parser) parseCreateUser() (Stmt, error) {
	if err := p.expectKeyword("USER"); err != nil {
		return nil, err
	}
	// T41：CREATE USER [IF NOT EXISTS] '<name>' IDENTIFIED BY '<pwd>'
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokString, "user name")
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("IDENTIFIED"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("BY"); err != nil {
		return nil, err
	}
	pwdTok, err := p.expect(tokString, "password")
	if err != nil {
		return nil, err
	}
	return &CreateUserStmt{Name: nameTok.text, Password: pwdTok.text, IfNotExists: ifNot}, nil
}

// isTableLevelStart 判断当前 token 是否为表级约束起点
// （PRIMARY/FOREIGN/UNIQUE/KEY 关键字，或未注册的 CONSTRAINT 标识符）。
func (p *parser) isTableLevelStart() bool {
	if p.cur().kind == tokKeyword {
		switch p.cur().text {
		case "PRIMARY", "FOREIGN", "UNIQUE", "KEY":
			return true
		}
	}
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "CONSTRAINT") {
		return true
	}
	return false
}

func (p *parser) parsePrimaryKey(stmt *CreateTableStmt) error {
	if err := p.expectKeyword("PRIMARY"); err != nil {
		return err
	}
	if err := p.expectKeyword("KEY"); err != nil {
		return err
	}
	if _, err := p.expect(tokLParen, "("); err != nil {
		return err
	}
	var cols []string
	for {
		pkTok, err := p.expect(tokIdent, "primary key column")
		if err != nil {
			return err
		}
		cols = append(cols, pkTok.text)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return err
	}
	// 校验列存在
	for _, col := range cols {
		found := false
		for _, c := range stmt.Columns {
			if c.Name == col {
				found = true
				break
			}
		}
		if !found {
			return errf("primary key column %q not in column list", col)
		}
	}
	stmt.PK = cols[0]
	// 仅复合主键（多列）才写 PKCols；单列主键保持空，走 pkBytes 原路径（BLOB 主键需 hex 解码）。
	if len(cols) > 1 {
		stmt.PKCols = cols
	}
	return nil
}

// parseTableLevelTail 解析表级约束尾部（逗号分隔的 PRIMARY KEY / FOREIGN KEY）。
// 调用时 cur 位于表级约束首关键字；循环直到消费右括号并返回 done=true。
// finishCreateTable 统一 CREATE TABLE 收尾：吞 MySQL 表选项（ENGINE 等）并兜底主键。
func (p *parser) finishCreateTable(stmt *CreateTableStmt) (*CreateTableStmt, error) {
	if err := p.parseTableOptions(); err != nil {
		return nil, err
	}
	if stmt.PK == "" && len(stmt.Columns) > 0 {
		stmt.PK = stmt.Columns[0].Name
	}
	return stmt, nil
}

// parseTableOptions 吞掉 MySQL 建表表选项（CREATE TABLE ... ) ENGINE=InnoDB 等）。
// OpenXDB 无存储引擎概念，仅保证可解析（BenchmarkSQL 官方 MySQL schema 必需）。
// 通用形式：<key> [=] <value>，循环吞到语句结尾（; / EOF）交给 Parse 收尾。
func (p *parser) parseTableOptions() error {
	// MySQL 表选项区域允许 token：选项键/值（标识符、关键字、数字、字符串字面量）、
	// 等号（ENGINE=InnoDB）与逗号（选项间分隔）。循环吞到语句终止符（; / EOF）为止。
	for {
		switch p.cur().kind {
		case tokIdent, tokKeyword, tokNumber, tokString, tokEq, tokComma:
			p.next()
		default:
			return nil
		}
	}
}

func (p *parser) parseTableLevelTail(stmt *CreateTableStmt) (bool, error) {
	for {
		// MySQL DDL 兼容：CONSTRAINT <name> 前缀（跳过约束名）
		if (p.cur().kind == tokIdent || p.cur().kind == tokKeyword) && strings.EqualFold(p.cur().text, "CONSTRAINT") {
			p.next()
			if _, err := p.expectName("constraint name"); err != nil {
				return false, err
			}
			continue
		}
		if p.cur().kind == tokKeyword && p.cur().text == "PRIMARY" {
			if err := p.parsePrimaryKey(stmt); err != nil {
				return false, err
			}
		} else if p.cur().kind == tokKeyword && p.cur().text == "FOREIGN" {
			fk, err := p.parseForeignKey()
			if err != nil {
				return false, err
			}
			stmt.ForeignKeys = append(stmt.ForeignKeys, fk)
		} else if p.cur().kind == tokKeyword && p.cur().text == "UNIQUE" {
			// M18：表级 UNIQUE (col) 约束（information_schema.statistics 数据源之一）。
			if err := p.parseUniqueConstraint(stmt); err != nil {
				return false, err
			}
		} else if p.cur().kind == tokKeyword && p.cur().text == "KEY" {
			// TPC-C/MySQL DDL 兼容：KEY [<name>] (col,...) 普通（非唯一）二级索引。
			if err := p.parseKeyConstraint(stmt); err != nil {
				return false, err
			}
		} else {
			return false, errf("expected PRIMARY KEY, FOREIGN KEY, UNIQUE or KEY at %d, got %q", p.cur().pos, p.cur().text)
		}
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		if p.cur().kind == tokRParen {
			p.next()
			return true, nil
		}
		return false, errf("expected , or ) at %d, got %q", p.cur().pos, p.cur().text)
	}
}

// parseUniqueConstraint 表级唯一约束：UNIQUE [KEY [<name>]] (col,...) → IndexMeta
// （M18 information_schema.statistics；TPC-C DDL 兼容多列与 UNIQUE KEY <name> 形式）。
func (p *parser) parseUniqueConstraint(stmt *CreateTableStmt) error {
	if err := p.expectKeyword("UNIQUE"); err != nil {
		return err
	}
	// 可选 KEY 关键字与索引名
	if p.cur().kind == tokKeyword && p.cur().text == "KEY" {
		p.next()
		if p.cur().kind == tokIdent {
			p.next()
		}
	}
	if _, err := p.expect(tokLParen, "("); err != nil {
		return err
	}
	var cols []string
	for {
		col, err := p.expect(tokIdent, "column name")
		if err != nil {
			return err
		}
		cols = append(cols, col.text)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return err
	}
	// 校验列存在（列定义必须先于表级约束）。
	for _, col := range cols {
		found := false
		for _, c := range stmt.Columns {
			if c.Name == col {
				found = true
				break
			}
		}
		if !found {
			return errf("unknown column in UNIQUE constraint: %s", col)
		}
	}
	stmt.Indexes = append(stmt.Indexes, IndexMeta{Name: cols[0], Col: cols[0], Cols: cols, Unique: true})
	return nil
}

// parseKeyConstraint 表级普通索引：KEY [<name>] (col,...) → IndexMeta
// （TPC-C/MySQL DDL 兼容；非唯一索引仅登记元数据，查询走全表扫描）。
func (p *parser) parseKeyConstraint(stmt *CreateTableStmt) error {
	if err := p.expectKeyword("KEY"); err != nil {
		return err
	}
	// 可选索引名
	if p.cur().kind == tokIdent {
		p.next()
	}
	if _, err := p.expect(tokLParen, "("); err != nil {
		return err
	}
	var cols []string
	for {
		col, err := p.expect(tokIdent, "column name")
		if err != nil {
			return err
		}
		cols = append(cols, col.text)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return err
	}
	// 校验列存在（列定义必须先于表级约束）。
	for _, col := range cols {
		found := false
		for _, c := range stmt.Columns {
			if c.Name == col {
				found = true
				break
			}
		}
		if !found {
			return errf("unknown column in KEY constraint: %s", col)
		}
	}
	stmt.Indexes = append(stmt.Indexes, IndexMeta{Name: cols[0], Col: cols[0], Cols: cols, Unique: false})
	return nil
}

// parseForeignKey FOREIGN KEY (col,...) REFERENCES tbl (col,...) [ON DELETE ...]
func (p *parser) parseForeignKey() (ForeignKey, error) {
	var fk ForeignKey
	if err := p.expectKeyword("FOREIGN"); err != nil {
		return fk, err
	}
	if err := p.expectKeyword("KEY"); err != nil {
		return fk, err
	}
	if _, err := p.expect(tokLParen, "("); err != nil {
		return fk, err
	}
	for {
		ct, err := p.expect(tokIdent, "column name")
		if err != nil {
			return fk, err
		}
		fk.Columns = append(fk.Columns, ct.text)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return fk, err
	}
	return p.parseRefClause(fk)
}

// parseRefClause REFERENCES tbl (col,...) [ON DELETE CASCADE|RESTRICT] 公共子句
// （表级 FOREIGN KEY 与列级 REFERENCES 复用）。
func (p *parser) parseRefClause(fk ForeignKey) (ForeignKey, error) {
	if err := p.expectKeyword("REFERENCES"); err != nil {
		return fk, err
	}
	rt, err := p.expect(tokIdent, "referenced table")
	if err != nil {
		return fk, err
	}
	fk.RefTable = rt.text
	// W14-2：REFERENCES 支持 db.tbl 库限定（跨库外键）。未限定库名时父表按
	// 子表所在库解析（executor 侧口径），不再跨库回退同名表。
	if p.cur().kind == tokDot {
		p.next()
		seg, err := p.expect(tokIdent, "referenced table after dot")
		if err != nil {
			return fk, err
		}
		if p.cur().kind == tokDot {
			return fk, errf("foreign key referenced table must be db.table at %d", p.cur().pos)
		}
		fk.RefDB = rt.text
		fk.RefTable = seg.text
	}
	if _, err := p.expect(tokLParen, "("); err != nil {
		return fk, err
	}
	for {
		ct, err := p.expect(tokIdent, "referenced column")
		if err != nil {
			return fk, err
		}
		fk.RefColumns = append(fk.RefColumns, ct.text)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return fk, err
	}
	// P0-3：ON DELETE / ON UPDATE 动作子句（顺序任意、可各出现一次），
	// 动作支持 CASCADE / RESTRICT / SET NULL；缺省 RESTRICT（NO ACTION 语义）。
	fk.OnDelete = "RESTRICT"
	fk.OnUpdate = "RESTRICT"
	seenDelete := false
	seenUpdate := false
	for p.cur().kind == tokKeyword && p.cur().text == "ON" {
		p.next()
		onDelete := true
		if p.cur().kind == tokKeyword && p.cur().text == "DELETE" {
			p.next()
			if seenDelete {
				return fk, errf("duplicate ON DELETE at %d", p.cur().pos)
			}
			seenDelete = true
		} else if p.cur().kind == tokKeyword && p.cur().text == "UPDATE" {
			p.next()
			if seenUpdate {
				return fk, errf("duplicate ON UPDATE at %d", p.cur().pos)
			}
			seenUpdate = true
			onDelete = false
		} else {
			return fk, errf("expected DELETE or UPDATE after ON at %d, got %q", p.cur().pos, p.cur().text)
		}
		action := ""
		if p.cur().kind == tokKeyword && (p.cur().text == "CASCADE" || p.cur().text == "RESTRICT") {
			action = p.cur().text
			p.next()
		} else if p.cur().kind == tokKeyword && p.cur().text == "SET" {
			p.next()
			if err := p.expectKeyword("NULL"); err != nil {
				return fk, err
			}
			action = "SET NULL"
		} else {
			return fk, errf("expected CASCADE, RESTRICT or SET NULL at %d, got %q", p.cur().pos, p.cur().text)
		}
		if onDelete {
			fk.OnDelete = action
		} else {
			fk.OnUpdate = action
		}
	}
	return fk, nil
}

// isWord 判断当前 token 是否为指定词（标识符或关键字，大小写不敏感）。
// v1.19.0 D4：事务子语句的可选修饰词（WORK / TO / SAVEPOINT）用此匹配，
// 避免把它们注册成全局关键字而影响列名解析。
func (p *parser) isWord(w string) bool {
	t := p.cur()
	if t.kind != tokIdent && t.kind != tokKeyword {
		return false
	}
	return strings.EqualFold(t.text, w)
}

// parseSavepointName 读取保存点名（标识符或关键字均可，保留原始大小写；
// 保存点名的同名判定由事务层按大小写不敏感处理）。
func (p *parser) parseSavepointName() (string, error) {
	name, err := p.expectName("savepoint name")
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(name.text) == "" {
		return "", errf("expected savepoint name at %d", name.pos)
	}
	return name.text, nil
}

// parseRollback 解析 ROLLBACK 语句族（v1.19.0 D4）：
//
//	ROLLBACK                              整事务回滚
//	ROLLBACK WORK                         整事务回滚（WORK 可省略）
//	ROLLBACK TO <name>                    回滚到保存点
//	ROLLBACK TO SAVEPOINT <name>          回滚到保存点（SAVEPOINT 可省略）
//	ROLLBACK WORK TO [SAVEPOINT] <name>   同上（WORK 与 SAVEPOINT 均可省略）
func (p *parser) parseRollback() (Stmt, error) {
	if err := p.expectKeyword("ROLLBACK"); err != nil {
		return nil, err
	}
	if p.isWord("WORK") {
		p.next()
	}
	if p.isWord("TO") {
		p.next()
		if p.isWord("SAVEPOINT") {
			p.next()
		}
		name, err := p.parseSavepointName()
		if err != nil {
			return nil, err
		}
		return &RollbackToSavepointStmt{Name: name}, nil
	}
	return &RollbackStmt{}, nil
}

// parseSavepoint 解析 SAVEPOINT <name>（v1.19.0 D4）。
func (p *parser) parseSavepoint() (Stmt, error) {
	if !p.isWord("SAVEPOINT") {
		return nil, errf("expected SAVEPOINT at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	name, err := p.parseSavepointName()
	if err != nil {
		return nil, err
	}
	return &SavepointStmt{Name: name}, nil
}

// parseReleaseSavepoint 解析 RELEASE SAVEPOINT <name>（v1.19.0 D4）。
// SAVEPOINT 关键字在 MySQL 中必须显式给出，此处保持同样要求。
func (p *parser) parseReleaseSavepoint() (Stmt, error) {
	if !p.isWord("RELEASE") {
		return nil, errf("expected RELEASE at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	if !p.isWord("SAVEPOINT") {
		return nil, errf("expected SAVEPOINT at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	name, err := p.parseSavepointName()
	if err != nil {
		return nil, err
	}
	return &ReleaseSavepointStmt{Name: name}, nil
}

// parseUse USE <db>（T39）：切换会话级默认库；库名合法性由 executor 校验。
func (p *parser) parseUse() (Stmt, error) {
	if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "USE") {
		return nil, errf("expected USE at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	db, err := p.expectName("database name")
	if err != nil {
		return nil, err
	}
	return &UseStmt{Name: db.text}, nil
}

func (p *parser) parseDrop() (Stmt, error) {
	if err := p.expectKeyword("DROP"); err != nil {
		return nil, err
	}
	switch p.cur().text {
	case "DATABASE":
		// DROP DATABASE [IF EXISTS] <name>（T39）：级联删除库内所有表。
		p.next()
		s := &DropDatabaseStmt{}
		if p.cur().kind == tokKeyword && p.cur().text == "IF" {
			p.next()
			if err := p.expectKeyword("EXISTS"); err != nil {
				return nil, err
			}
			s.IfExists = true
		}
		db, err := p.expectName("database name")
		if err != nil {
			return nil, err
		}
		s.Name = db.text
		return s, nil
	case "INDEX":
		return p.parseDropIndex()
	case "MATERIALIZED":
		// M15：DROP MATERIALIZED VIEW [IF EXISTS] <name>
		return p.parseDropMatView()
	case "VIEW":
		return p.parseDropView()
	case "USER":
		// M11 用户管理：DROP USER [IF EXISTS] '<name>'
		return p.parseDropUser()
	case "TRIGGER":
		// M15-2：DROP TRIGGER [IF EXISTS] <name>
		return p.parseDropTrigger()
	case "PROCEDURE":
		// M15-3：DROP PROCEDURE [IF EXISTS] <name>
		return p.parseDropProcedure()
	case "FUNCTION":
		// v2.2.0 W10（TC-FUN-113）：DROP FUNCTION [IF EXISTS] <name>
		return p.parseDropFunction()
	case "ROLE":
		// M17：DROP ROLE [IF EXISTS] '<role>'
		return p.parseDropRole()
	case "REGION":
		// v2.0.8 Q3：DROP REGION <regionID> [FORCE]
		return p.parseDropRegion()
	case "TABLE":
	default:
		return nil, errf("expected TABLE, INDEX, VIEW, MATERIALIZED VIEW, USER, TRIGGER, PROCEDURE, ROLE or REGION at %d, got %q", p.cur().pos, p.cur().text)
	}
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}
	s := &DropTableStmt{}
	// DROP TABLE [IF EXISTS] <name>
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	nameTok, err := p.expectName("table name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	// M18-A：DROP TABLE information_schema.x 支持限定名（executor 拒绝）。
	if p.cur().kind == tokDot {
		p.next()
		seg, err := p.expectName("table name after dot")
		if err != nil {
			return nil, err
		}
		s.Name += "." + seg.text
	}
	return s, nil
}

// parseDropUser DROP USER [IF EXISTS] '<name>'。
func (p *parser) parseDropUser() (Stmt, error) {
	if err := p.expectKeyword("USER"); err != nil {
		return nil, err
	}
	s := &DropUserStmt{}
	// DROP USER [IF EXISTS] <name>
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	nameTok, err := p.expect(tokString, "user name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	return s, nil
}

// parseCreateView CREATE VIEW <name> AS <SELECT>：收集视图名并解析定义。
func (p *parser) parseCreateView() (Stmt, error) {
	if err := p.expectKeyword("VIEW"); err != nil {
		return nil, err
	}
	// T41：CREATE VIEW [IF NOT EXISTS] <name> AS <SELECT>
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "view name")
	if err != nil {
		return nil, err
	}
	// v2.4.0 W16-1：CREATE VIEW db.view 支持库限定名（执行层按 (库, 名) 寻址）。
	viewName := nameTok.text
	if p.cur().kind == tokDot {
		p.next()
		seg, err := p.expectName("view name after dot")
		if err != nil {
			return nil, err
		}
		viewName += "." + seg.text
	}
	if p.cur().kind != tokKeyword || p.cur().text != "AS" {
		return nil, errf("expected AS at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	selStmt, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	sel, ok := selStmt.(*SelectStmt)
	if !ok {
		return nil, errf("expected SELECT after AS at %d", p.cur().pos)
	}
	// v1.19.0 A2：视图定义尾部可选 WITH [CASCADED|LOCAL] CHECK OPTION。
	// 缺省 CASCADED；单独出现 CHECK OPTION（缺 WITH）按语法错误拒绝。
	checkOpt := ""
	{
		tok := p.cur()
		if tok.text == "WITH" {
			p.next()
			switch p.cur().text {
			case "CASCADED":
				checkOpt = "CASCADED"
				p.next()
			case "LOCAL":
				checkOpt = "LOCAL"
				p.next()
			}
			if !p.acceptWord("CHECK") {
				return nil, errf("expected CHECK at %d, got %q", p.cur().pos, p.cur().text)
			}
			if !p.acceptWord("OPTION") {
				return nil, errf("expected OPTION at %d, got %q", p.cur().pos, p.cur().text)
			}
			if checkOpt == "" {
				checkOpt = "CASCADED"
			}
		} else if tok.text == "CHECK" {
			return nil, errf("expected WITH before CHECK OPTION at %d", tok.pos)
		}
	}
	return &CreateViewStmt{Name: viewName, Select: sel, IfNotExists: ifNot, CheckOption: checkOpt}, nil
}

// parseDropView DROP VIEW [IF EXISTS] <name>。
func (p *parser) parseDropView() (Stmt, error) {
	if err := p.expectKeyword("VIEW"); err != nil {
		return nil, err
	}
	s := &DropViewStmt{}
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	nameTok, err := p.expect(tokIdent, "view name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	// v2.4.0 W16-1：DROP VIEW db.view 支持库限定名。
	if p.cur().kind == tokDot {
		p.next()
		seg, err := p.expectName("view name after dot")
		if err != nil {
			return nil, err
		}
		s.Name += "." + seg.text
	}
	return s, nil
}

// remaining 返回从当前位置到语句末尾的原始 SQL 文本（用于截取触发器体）。
func (p *parser) remaining() string {
	if p.pos >= len(p.toks) {
		return ""
	}
	start := p.toks[p.pos].pos
	if start < 0 || start >= len(p.src) {
		return ""
	}
	return p.src[start:]
}

// parseCreateTrigger 解析 CREATE TRIGGER <name> BEFORE|AFTER INSERT|UPDATE|DELETE
// ON <table> FOR EACH ROW <body>（M15-2）。body 为剩余 SQL 原文，由执行层校验。
func (p *parser) parseCreateTrigger() (Stmt, error) {
	if err := p.expectKeyword("TRIGGER"); err != nil {
		return nil, err
	}
	// T41：CREATE TRIGGER [IF NOT EXISTS] <name> BEFORE/AFTER ...
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "trigger name")
	if err != nil {
		return nil, err
	}
	// timing：BEFORE / AFTER（必填）
	var timing string
	if p.cur().kind == tokKeyword && (p.cur().text == "BEFORE" || p.cur().text == "AFTER") {
		timing = p.cur().text
		p.next()
	} else {
		return nil, errf("expected BEFORE or AFTER at %d, got %q", p.cur().pos, p.cur().text)
	}
	// event：INSERT / UPDATE / DELETE（必填）
	var event string
	if p.cur().kind == tokKeyword && (p.cur().text == "INSERT" || p.cur().text == "UPDATE" || p.cur().text == "DELETE") {
		event = p.cur().text
		p.next()
	} else {
		return nil, errf("expected INSERT, UPDATE or DELETE at %d, got %q", p.cur().pos, p.cur().text)
	}
	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}
	tableTok, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	// v1.8.0 触发粒度：FOR EACH ROW 行级；FOR EACH STATEMENT / 无子句语句级。
	// 兼容旧语法要求 FOR EACH ROW；无 FOR EACH 子句时默认语句级（宽容解析）。
	rowLevel := false
	if p.cur().kind == tokKeyword && p.cur().text == "FOR" {
		p.next()
		if err := p.expectKeyword("EACH"); err != nil {
			return nil, err
		}
		if p.cur().kind == tokKeyword && p.cur().text == "ROW" {
			rowLevel = true
			p.next()
		} else if p.cur().kind == tokKeyword && p.cur().text == "STATEMENT" {
			p.next()
		} else {
			return nil, errf("expected ROW or STATEMENT after FOR EACH at %d, got %q", p.cur().pos, p.cur().text)
		}
	}
	// v1.19.0 D3 执行顺序依赖：[FOLLOWS|PRECEDES <trigger>]（可选，至多一个）。
	// FOLLOWS/PRECEDES 未纳入保留字表，按大小写不敏感的标识符识别，避免扩大
	// 保留字面影响既有语句解析。
	isDepKeyword := func(t token) bool {
		if t.kind != tokKeyword && t.kind != tokIdent {
			return false
		}
		u := strings.ToUpper(t.text)
		return u == "FOLLOWS" || u == "PRECEDES"
	}
	var follows, precedes string
	for p.cur().kind != tokEOF && isDepKeyword(p.cur()) {
		kw := strings.ToUpper(p.cur().text)
		p.next()
		depTok, err := p.expect(tokIdent, "trigger name")
		if err != nil {
			return nil, err
		}
		if kw == "FOLLOWS" {
			follows = depTok.text
		} else {
			precedes = depTok.text
		}
	}
	// v1.19.0 D3：BEGIN…END 复合块体——取 BEGIN 至收尾 END 的原文（与
	// CREATE PROCEDURE 同口径），交给过程体解释器；单语句体保持原有接收方式。
	if p.cur().kind == tokKeyword && p.cur().text == "BEGIN" {
		bodyStart := p.cur().pos
		last := p.toks[len(p.toks)-2]
		if last.kind != tokKeyword || last.text != "END" {
			return nil, errf("expected keyword END at %d, got %q", last.pos, last.text)
		}
		bodyEnd := last.pos + len(last.text)
		if bodyEnd > len(p.src) {
			bodyEnd = len(p.src)
		}
		body := strings.TrimSpace(p.src[bodyStart:bodyEnd])
		if body == "" {
			return nil, errf("trigger body required at %d", bodyStart)
		}
		p.pos = len(p.toks) - 1
		return &CreateTriggerStmt{
			Name:        nameTok.text,
			Timing:      timing,
			Event:       event,
			Table:       tableTok.text,
			Body:        body,
			IfNotExists: ifNot,
			RowLevel:    rowLevel,
			Follows:     follows,
			Precedes:    precedes,
		}, nil
	}
	body := strings.TrimSpace(p.remaining())
	if body == "" {
		return nil, errf("trigger body required at %d", p.cur().pos)
	}
	body = strings.TrimSuffix(body, ";")
	body = strings.TrimSpace(body)
	// v2.3.0 W15-2：单语句体 SET NEW.<col> = <expr> / SET OLD.<col> = <expr> 是触发器
	// 行上下文赋值，通用 SET 语句只接受会话变量语义；这里规范成 BEGIN … END 复合体，
	// 交给过程体解释器按 procSetRow 执行（与显式复合体触发器同一路径）。
	rowSetBody := isTriggerRowSetBody(body)
	if rowSetBody {
		body = "BEGIN " + body + "; END"
	}
	// 语法语义：触发器体必须是完整 SQL 语句（稍后由执行层 Parse 复核）。
	if !rowSetBody {
		if _, err := Parse(body); err != nil {
			return nil, errf("invalid trigger body at %d: %v", nameTok.pos, err)
		}
	}
	// 消耗剩余 token（body 已整体接收）
	p.pos = len(p.toks) - 1
	return &CreateTriggerStmt{Name: nameTok.text, Timing: timing, Event: event, Table: tableTok.text, Body: body, IfNotExists: ifNot, RowLevel: rowLevel, Follows: follows, Precedes: precedes}, nil
}

// isTriggerRowSetBody 判断单语句触发器体是否为 SET NEW.<col> = … / SET OLD.<col> = …
// 形式（v2.3.0 W15-2）。仅识别关键字前缀，表达式合法性交给过程体解释器。
func isTriggerRowSetBody(body string) bool {
	s := strings.TrimSpace(body)
	if len(s) < 5 || !strings.EqualFold(s[:3], "SET") {
		return false
	}
	rest := strings.TrimLeft(s[3:], " \t\r\n")
	up := strings.ToUpper(rest)
	for _, prefix := range []string{"NEW", "OLD"} {
		if strings.HasPrefix(up, prefix) {
			tail := strings.TrimLeft(rest[len(prefix):], " \t\r\n")
			return strings.HasPrefix(tail, ".") || strings.HasPrefix(tail, " .")
		}
	}
	return false
}

// parseCreateProcedure 解析 CREATE PROCEDURE <name> [( [IN] <param> <TYPE> [, ...] )]
// BEGIN <stmt>; [<stmt>; ...] END（M15-3 存储过程）。
// 参数列表可选；IN 关键字可省略（默认 IN）。过程体为 BEGIN ... END 包裹的
// 一条或多条语句，以原始 SQL 文本保存（内部语句由分号分隔，含参数/变量
// 引用 @name）。收尾 END 取整个语句的最后一个非 EOF token，因此不受过程体
// 内 CASE ... END 表达式影响。
func (p *parser) parseCreateProcedure() (Stmt, error) {
	if err := p.expectKeyword("PROCEDURE"); err != nil {
		return nil, err
	}
	// T41：CREATE PROCEDURE [IF NOT EXISTS] <name> ...
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "procedure name")
	if err != nil {
		return nil, err
	}
	stmt := &CreateProcedureStmt{Name: nameTok.text, IfNotExists: ifNot}
	// 可选参数列表：( [IN] <param> <TYPE> [, ...] )
	if p.cur().kind == tokLParen {
		p.next()
		if p.cur().kind != tokRParen {
			for {
				mode := "IN"
				if mt := strings.ToUpper(p.cur().text); mt == "IN" || mt == "OUT" || mt == "INOUT" {
					mode = mt
					p.next()
				}
				paramTok, err := p.expect(tokIdent, "parameter name")
				if err != nil {
					return nil, err
				}
				typ, err := p.parseRoutineParamType()
				if err != nil {
					return nil, err
				}
				stmt.Params = append(stmt.Params, ParamMeta{Name: paramTok.text, Type: typ, Mode: mode})
				if p.cur().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return nil, err
		}
	}
	if err := p.expectKeyword("BEGIN"); err != nil {
		return nil, err
	}
	// 过程体：BEGIN 之后到收尾 END（最后一个非 EOF token）之间的原文。
	if p.cur().kind == tokEOF {
		return nil, errf("procedure body required at %d", p.cur().pos)
	}
	bodyStart := p.cur().pos
	last := p.toks[len(p.toks)-2]
	if last.kind != tokKeyword || last.text != "END" {
		return nil, errf("expected keyword END at %d, got %q", last.pos, last.text)
	}
	body := strings.TrimSpace(p.src[bodyStart:last.pos])
	if body == "" {
		return nil, errf("procedure body required at %d", nameTok.pos)
	}
	stmt.Body = body
	p.pos = len(p.toks) - 1
	// 创建期预校验：体可解析（@变量引用以占位字面量代入，运行时再验证）。
	if err := validateProcedureBody(body); err != nil {
		return nil, errf("invalid procedure body at %d: %v", nameTok.pos, err)
	}
	return stmt, nil
}

// parseCreateFunction 解析 CREATE FUNCTION（v2.2.0 W10 / TC-FUN-113）。
//
// 语法：
//
//	CREATE FUNCTION [IF NOT EXISTS] <name> ( [<param> <TYPE> [, ...]] ) RETURNS <TYPE>
//	    [<characteristics>] ( BEGIN <body> END | RETURN <expr> )
//
// 参数只支持 IN 语义（MySQL 函数不支持 OUT / INOUT，遇到直接报错）；特性词
// （DETERMINISTIC / NO SQL / READS SQL DATA / MODIFIES SQL DATA /
// SQL SECURITY DEFINER|INVOKER / COMMENT '<text>'）接受但不影响执行。
// W10 只登记元数据并做函数体最小校验，不做体表达式的求值与缓存优化。
func (p *parser) parseCreateFunction() (Stmt, error) {
	// FUNCTION 未登记为关键字，由 CREATE 分派处在当前 token 上直接进入。
	if !strings.EqualFold(p.cur().text, "FUNCTION") {
		return nil, errf("expected keyword FUNCTION at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "function name")
	if err != nil {
		return nil, err
	}
	stmt := &CreateFunctionStmt{Name: nameTok.text, IfNotExists: ifNot}
	// 参数列表：( [IN] <param> <TYPE> [, ...] )
	if p.cur().kind == tokLParen {
		p.next()
		if p.cur().kind != tokRParen {
			for {
				if p.cur().kind == tokIdent || p.cur().kind == tokKeyword {
					switch strings.ToUpper(p.cur().text) {
					case "IN":
						p.next()
					case "OUT", "INOUT":
						return nil, errf("function parameter cannot be %s at %d", strings.ToUpper(p.cur().text), p.cur().pos)
					}
				}
				paramTok, err := p.expect(tokIdent, "parameter name")
				if err != nil {
					return nil, err
				}
				typ, err := p.parseRoutineParamType()
				if err != nil {
					return nil, err
				}
				stmt.Params = append(stmt.Params, ParamMeta{Name: paramTok.text, Type: typ, Mode: "IN"})
				if p.cur().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return nil, err
		}
	}
	// RETURNS <TYPE>
	if !p.acceptWord("RETURNS") {
		return nil, errf("expected keyword RETURNS at %d, got %q", p.cur().pos, p.cur().text)
	}
	retType, err := p.parseRoutineParamType()
	if err != nil {
		return nil, err
	}
	stmt.Returns = retType
	// 可选特性词：接受并忽略，不影响 W10 的元数据登记与校验口径。
chars:
	for {
		if p.cur().kind != tokIdent && p.cur().kind != tokKeyword {
			break chars
		}
		switch strings.ToUpper(p.cur().text) {
		case "DETERMINISTIC":
			p.next()
		case "NOT":
			p.next()
			if !p.acceptWord("DETERMINISTIC") {
				return nil, errf("expected keyword DETERMINISTIC at %d, got %q", p.cur().pos, p.cur().text)
			}
		case "NO":
			p.next()
			if !p.acceptWord("SQL") {
				return nil, errf("expected keyword SQL after NO at %d, got %q", p.cur().pos, p.cur().text)
			}
		case "READS":
			p.next()
			if !p.acceptWord("SQL") {
				return nil, errf("expected keyword SQL after READS at %d, got %q", p.cur().pos, p.cur().text)
			}
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "DATA") {
				return nil, errf("expected DATA after READS SQL at %d, got %q", p.cur().pos, p.cur().text)
			}
			p.next()
		case "MODIFIES":
			p.next()
			if !p.acceptWord("SQL") {
				return nil, errf("expected keyword SQL after MODIFIES at %d, got %q", p.cur().pos, p.cur().text)
			}
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "DATA") {
				return nil, errf("expected DATA after MODIFIES SQL at %d, got %q", p.cur().pos, p.cur().text)
			}
			p.next()
		case "SQL":
			p.next()
			if !p.acceptWord("SECURITY") {
				return nil, errf("expected keyword SECURITY after SQL at %d, got %q", p.cur().pos, p.cur().text)
			}
			if p.cur().kind == tokEOF {
				return nil, errf("expected DEFINER or INVOKER at %d", p.cur().pos)
			}
			switch strings.ToUpper(p.cur().text) {
			case "DEFINER", "INVOKER":
				p.next()
			default:
				return nil, errf("expected DEFINER or INVOKER at %d, got %q", p.cur().pos, p.cur().text)
			}
		case "COMMENT":
			p.next()
			if _, err := p.expect(tokString, "comment string"); err != nil {
				return nil, err
			}
		default:
			break chars
		}
	}
	// 函数体：BEGIN ... END 复合体，或单语句 RETURN <expr>。
	if p.cur().kind == tokEOF {
		return nil, errf("function body required at %d", nameTok.pos)
	}
	if strings.EqualFold(p.cur().text, "BEGIN") {
		// v2.3.0 W15-4：标记复合体，SHOW CREATE FUNCTION 重建时补回 BEGIN/END。
		stmt.Compound = true
		p.next()
		if p.cur().kind == tokEOF {
			return nil, errf("function body required at %d", p.cur().pos)
		}
		bodyStart := p.cur().pos
		last := p.toks[len(p.toks)-2]
		if last.kind != tokKeyword || !strings.EqualFold(last.text, "END") {
			return nil, errf("expected keyword END at %d, got %q", last.pos, last.text)
		}
		stmt.Body = strings.TrimSpace(p.src[bodyStart:last.pos])
	} else {
		if !strings.EqualFold(p.cur().text, "RETURN") {
			return nil, errf("expected RETURN or BEGIN in function body at %d, got %q", p.cur().pos, p.cur().text)
		}
		last := p.toks[len(p.toks)-2]
		stmt.Body = strings.TrimSpace(p.src[p.cur().pos : last.pos+len(last.text)])
	}
	p.pos = len(p.toks) - 1
	if stmt.Body == "" {
		return nil, errf("function body required at %d", nameTok.pos)
	}
	if err := validateFunctionBody(stmt.Body); err != nil {
		return nil, errf("invalid function body at %d: %v", nameTok.pos, err)
	}
	return stmt, nil
}

// parseDropFunction 解析 DROP FUNCTION [IF EXISTS] <name>（v2.2.0 W10 / TC-FUN-113）。
func (p *parser) parseDropFunction() (Stmt, error) {
	// FUNCTION 未登记为关键字，由 DROP 分派处在当前 token 上直接进入。
	if !strings.EqualFold(p.cur().text, "FUNCTION") {
		return nil, errf("expected keyword FUNCTION at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	s := &DropFunctionStmt{}
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	nameTok, err := p.expect(tokIdent, "function name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	return s, nil
}

// parseRoutineParamType 解析存储过程 / 存储函数的参数与返回值类型声明
// （v2.2.0 W10 / TC-PROC-102），归一为元数据口径 "INT" | "TEXT" | "DECIMAL"。
//
// 支持写法：
//
//	INT/INTEGER/BIGINT/SMALLINT/TINYINT/MEDIUMINT     -> INT
//	TEXT/VARCHAR(n)/CHAR(n)/CHARACTER VARYING/STRING -> TEXT
//	LONGTEXT/MEDIUMTEXT/TINYTEXT                     -> TEXT
//	DECIMAL[(p[,s])]/NUMERIC[(p[,s])]                -> DECIMAL
//
// 长度 / 精度括号会被消费但不参与元数据（参数与返回值类型仅用于展示，
// 运行时不做强类型校验）。
func (p *parser) parseRoutineParamType() (string, error) {
	typTok, err := p.expect(tokIdent, "parameter type")
	if err != nil {
		return "", err
	}
	upper := strings.ToUpper(typTok.text)
	var canon string
	switch upper {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT":
		canon = "INT"
	case "TEXT", "STRING", "LONGTEXT", "MEDIUMTEXT", "TINYTEXT":
		canon = "TEXT"
	case "VARCHAR", "CHAR", "CHARACTER":
		canon = "TEXT"
		if upper == "CHARACTER" {
			// CHARACTER VARYING 视作 VARCHAR；其它用法（如 CHARACTER SET）不支持。
			if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "VARYING") {
				p.next()
			}
		}
	case "DECIMAL", "NUMERIC":
		canon = "DECIMAL"
	default:
		return "", errf("unsupported parameter type %q at %d (expected INT, TEXT, VARCHAR(n) or DECIMAL)", typTok.text, typTok.pos)
	}
	// 可选长度 / 精度括号：(n) 或 (p,s)，仅消费，不参与元数据。
	switch upper {
	case "VARCHAR", "CHAR", "CHARACTER", "DECIMAL", "NUMERIC":
		if p.cur().kind == tokLParen {
			depth := 0
			for {
				switch p.cur().kind {
				case tokLParen:
					depth++
				case tokRParen:
					depth--
				case tokEOF:
					return "", errf("unterminated type length at %d", p.cur().pos)
				}
				p.next()
				if depth == 0 {
					break
				}
			}
		}
	}
	return canon, nil
}

// parseDropProcedure 解析 DROP PROCEDURE [IF EXISTS] <name>（M15-3）。
func (p *parser) parseDropProcedure() (Stmt, error) {
	if err := p.expectKeyword("PROCEDURE"); err != nil {
		return nil, err
	}
	s := &DropProcedureStmt{}
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	nameTok, err := p.expect(tokIdent, "procedure name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	return s, nil
}

// parseCall 解析 CALL <name> [( <value> [, <value> ...] )]（M15-3）。
// 无参过程可省略括号；实参列表与过程定义参数一一对应（个数由执行层校验）。
func (p *parser) parseCall() (Stmt, error) {
	if err := p.expectKeyword("CALL"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "procedure name")
	if err != nil {
		return nil, err
	}
	stmt := &CallStmt{Name: nameTok.text}
	if p.cur().kind == tokLParen {
		p.next()
		if p.cur().kind != tokRParen {
			for {
				arg, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				stmt.Args = append(stmt.Args, arg)
				if p.cur().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return nil, err
		}
	}
	return stmt, nil
}

// parseDropTrigger 解析 DROP TRIGGER [IF EXISTS] <name>（M15-2）。
func (p *parser) parseDropTrigger() (Stmt, error) {
	if err := p.expectKeyword("TRIGGER"); err != nil {
		return nil, err
	}
	s := &DropTriggerStmt{}
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	nameTok, err := p.expect(tokIdent, "trigger name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	return s, nil
}

// parseCreateMatView 解析 CREATE MATERIALIZED VIEW <name> AS <SELECT>（M15）。
func (p *parser) parseCreateMatView() (Stmt, error) {
	if err := p.expectKeyword("MATERIALIZED"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("VIEW"); err != nil {
		return nil, err
	}
	// T41：CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> AS <SELECT>
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "materialized view name")
	if err != nil {
		return nil, err
	}
	if p.cur().kind != tokKeyword || p.cur().text != "AS" {
		return nil, errf("expected AS at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	selStmt, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	sel, ok := selStmt.(*SelectStmt)
	if !ok {
		return nil, errf("expected SELECT after AS at %d", p.cur().pos)
	}
	return &CreateMatViewStmt{Name: nameTok.text, Select: sel, IfNotExists: ifNot}, nil
}

// parseDropMatView 解析 DROP MATERIALIZED VIEW [IF EXISTS] <name>（M15）。
func (p *parser) parseDropMatView() (Stmt, error) {
	if err := p.expectKeyword("MATERIALIZED"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("VIEW"); err != nil {
		return nil, err
	}
	s := &DropMatViewStmt{}
	if p.cur().kind == tokKeyword && p.cur().text == "IF" {
		if err := p.expectKeyword("IF"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		s.IfExists = true
	}
	nameTok, err := p.expect(tokIdent, "materialized view name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	return s, nil
}

// parseRefreshMatView 解析 REFRESH MATERIALIZED VIEW <name> [CONCURRENTLY]（M15）。
// CONCURRENTLY 为兼容语法，语义忽略（实现始终全量重算）。
func (p *parser) parseRefreshMatView() (Stmt, error) {
	if err := p.expectKeyword("REFRESH"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("MATERIALIZED"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("VIEW"); err != nil {
		return nil, err
	}
	s := &RefreshMatViewStmt{}
	// CONCURRENTLY 兼容标准位置（名称前）：REFRESH MATERIALIZED VIEW CONCURRENTLY <name>
	if p.cur().kind == tokKeyword && p.cur().text == "CONCURRENTLY" {
		p.next()
		s.Concurrently = true
	}
	nameTok, err := p.expect(tokIdent, "materialized view name")
	if err != nil {
		return nil, err
	}
	s.Name = nameTok.text
	// 亦兼容名称后的 CONCURRENTLY 写法
	if p.cur().kind == tokKeyword && p.cur().text == "CONCURRENTLY" {
		p.next()
		s.Concurrently = true
	}
	return s, nil
}

// parseCreateIndex CREATE [UNIQUE] INDEX [idx] ON tbl (col)
func (p *parser) parseCreateIndex() (Stmt, error) {
	unique := false
	if p.cur().kind == tokKeyword && p.cur().text == "UNIQUE" {
		p.next()
		unique = true
	}
	if err := p.expectKeyword("INDEX"); err != nil {
		return nil, err
	}
	// T41：CREATE [UNIQUE] INDEX [IF NOT EXISTS] <idx> ON tbl (col)
	ifNot, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "index name")
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}
	tableTok, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(tokLParen, "("); err != nil {
		return nil, err
	}
	colTok, err := p.expect(tokIdent, "index column")
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return nil, err
	}
	return &CreateIndexStmt{Name: nameTok.text, Table: tableTok.text, Col: colTok.text, Unique: unique, IfNotExists: ifNot}, nil
}

// parseDropIndex DROP INDEX [idx] ON tbl
func (p *parser) parseDropIndex() (Stmt, error) {
	if err := p.expectKeyword("INDEX"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "index name")
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}
	tableTok, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	return &DropIndexStmt{Name: nameTok.text, Table: tableTok.text}, nil
}

func (p *parser) parseInsert() (Stmt, error) {
	return p.parseInsertInto(false)
}

// parseInsertInto 解析 INSERT [INTO] / REPLACE [INTO] 的公共部分；
// replace=true 时按 REPLACE INTO 语义（冲突删旧插新，不支持 ON DUPLICATE 子句）。
func (p *parser) parseInsertInto(replace bool) (Stmt, error) {
	if replace {
		if err := p.expectKeyword("REPLACE"); err != nil {
			return nil, err
		}
	} else {
		if err := p.expectKeyword("INSERT"); err != nil {
			return nil, err
		}
	}
	if err := p.expectKeyword("INTO"); err != nil {
		return nil, err
	}
	nameTok, err := p.expectName("table name")
	if err != nil {
		return nil, err
	}
	stmt := &InsertStmt{Table: nameTok.text, Replace: replace}
	// M18-A：INSERT INTO information_schema.x 支持限定名（executor 拒绝）。
	if p.cur().kind == tokDot {
		p.next()
		seg, err := p.expectName("table name after dot")
		if err != nil {
			return nil, err
		}
		stmt.Table += "." + seg.text
	}
	// 可选 (col, ...)
	if p.cur().kind == tokLParen {
		p.next()
		for {
			col, err := p.expect(tokIdent, "column name")
			if err != nil {
				return nil, err
			}
			stmt.Columns = append(stmt.Columns, col.text)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			if _, err := p.expect(tokRParen, ")"); err != nil {
				return nil, err
			}
			break
		}
	}
	// T42：INSERT INTO ... SELECT——VALUES 之外识别 SELECT 关键字，解析完整
	// SELECT 语句（兼容 CTE/DISTINCT/表达式/聚合/JOIN/WHERE/GROUP BY/ORDER BY/LIMIT），
	// 结果集按列清单逐行灌入目标表（REPLACE INTO ... SELECT 同样支持）。
	if p.cur().kind == tokKeyword && p.cur().text == "SELECT" {
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		selStmt, ok := sel.(*SelectStmt)
		if !ok {
			return nil, errf("invalid SELECT source for INSERT")
		}
		stmt.Select = selStmt
	} else {
		if err := p.expectKeyword("VALUES"); err != nil {
			return nil, err
		}
		for {
			if _, err := p.expect(tokLParen, "("); err != nil {
				return nil, err
			}
			var row []Value
			var rowExpr []*Expr
			for {
				// v2.3.0 W15-2：VALUES 单元格先按字面量解析（保持既有路径零变化），
				// 若字面量后紧跟运算符（NEW.v * 2）、或本就不是字面量（函数调用），
				// 回退位置改按完整表达式解析，结果登记到 RowExprs 由执行层求值。
				save := p.pos
				v, verr := p.parseValue()
				cellExpr := (*Expr)(nil)
				if verr != nil || (p.cur().kind != tokComma && p.cur().kind != tokRParen) {
					p.pos = save
					ex, eerr := p.parseExpr()
					if eerr != nil {
						return nil, eerr
					}
					cellExpr = ex
					v = Value{Kind: "NULL"}
					if ex.Op == "" && ex.Col == "" && ex.Ref == "" && ex.Val != nil {
						v = *ex.Val
						cellExpr = nil
					}
				}
				row = append(row, v)
				rowExpr = append(rowExpr, cellExpr)
				if p.cur().kind == tokComma {
					p.next()
					continue
				}
				if _, err := p.expect(tokRParen, ")"); err != nil {
					return nil, err
				}
				break
			}
			stmt.Rows = append(stmt.Rows, row)
			// RowExprs 只在出现过表达式时建立，并与 Rows 逐行对齐（前面纯字面量
			// 的行补 nil 表达式行），保证执行层按行下标一一对应。
			hasExpr := false
			for _, ce := range rowExpr {
				if ce != nil {
					hasExpr = true
					break
				}
			}
			if stmt.RowExprs != nil || hasExpr {
				for len(stmt.RowExprs) < len(stmt.Rows)-1 {
					idx := len(stmt.RowExprs)
					stmt.RowExprs = append(stmt.RowExprs, make([]*Expr, len(stmt.Rows[idx])))
				}
				stmt.RowExprs = append(stmt.RowExprs, rowExpr)
			}
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	// M10 UPSERT：INSERT ... ON DUPLICATE KEY UPDATE col=val[, ...]
	// （REPLACE 无此子句；无唯一/主键冲突时等价普通 INSERT；SELECT 源同样适用）
	if !replace && p.cur().kind == tokKeyword && p.cur().text == "ON" {
		p.next()
		if err := p.expectKeyword("DUPLICATE"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("KEY"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("UPDATE"); err != nil {
			return nil, err
		}
		sets, err := p.parseSetItems()
		if err != nil {
			return nil, err
		}
		stmt.OnDup = &OnDuplicateUpdate{Sets: sets}
	}
	return stmt, nil
}

// parseSetItems 解析逗号分隔的 SET 赋值项列表（col=expr）。
// 赋值右侧支持完整表达式（col = col + ? / col = a * b / col = 1），
// 纯字面量/参数填 Val 保持旧执行路径，非字面量填 Expr。
func (p *parser) parseSetItems() ([]SetItem, error) {
	var sets []SetItem
	for {
		colTok, err := p.expect(tokIdent, "column name")
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(tokEq, "="); err != nil {
			return nil, err
		}
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		item := SetItem{Col: colTok.text}
		if expr.Op == "" && expr.Col == "" && expr.Ref == "" && expr.Val != nil {
			item.Val = *expr.Val
		} else {
			item.Expr = expr
		}
		sets = append(sets, item)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	return sets, nil
}

// parseFromClause 解析 FROM 后的表引用：子查询 (SELECT ...) [AS] alias |
// 表名 [AS] alias（支持 schema.table 限定名，information_schema 保留全名）。
func (p *parser) parseFromClause(stmt *SelectStmt) error {
	if p.cur().kind == tokLParen {
		p.next()
		sub, err := p.parseSelect()
		if err != nil {
			return err
		}
		subSel, ok := sub.(*SelectStmt)
		if !ok {
			return errf("invalid subquery in FROM")
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return err
		}
		alias, err := p.parseOptAlias()
		if err != nil {
			return err
		}
		if alias == "" {
			return errf("subquery in FROM requires alias")
		}
		stmt.Subquery = subSel
		stmt.SubAlias = alias
		return nil
	}
	nameTok, err := p.expectName("table name")
	if err != nil {
		return err
	}
	stmt.From = nameTok.text
	// M18-A：FROM 支持 schema.table 限定名（保留全名，供 information_schema
	// 虚拟表识别；普通 default.xxx 由 executor 规范化剥去 schema）。
	// 支持多段限定名（如 default.information_schema.tables 三段）。
	for p.cur().kind == tokDot {
		p.next()
		tbl, err := p.expectName("table name after dot")
		if err != nil {
			return err
		}
		stmt.From = stmt.From + "." + tbl.text
	}
	alias, err := p.parseOptAlias()
	if err != nil {
		return err
	}
	stmt.FromAlias = alias
	return nil
}

func (p *parser) parseSelect() (Stmt, error) {
	stmt := &SelectStmt{Limit: 0}
	// M10 CTE：WITH name AS (SELECT ...) [, ...] 前缀（可嵌套，子查询 FROM 亦可带 WITH）
	if p.cur().kind == tokKeyword && p.cur().text == "WITH" {
		p.next()
		// v1.19.0 D5：WITH RECURSIVE 前缀（可选）。带该前缀时定义体内允许
		// anchor UNION [ALL] recursive 两段式；不带前缀时行为与 M10 完全一致。
		recursive := false
		if p.cur().kind == tokKeyword && p.cur().text == "RECURSIVE" {
			recursive = true
			p.next()
		}
		for {
			nameTok, err := p.expect(tokIdent, "CTE name")
			if err != nil {
				return nil, err
			}
			// v1.19.0 D5：可选列名列表 name (col, ...)。
			var cteCols []string
			if p.cur().kind == tokLParen {
				p.next()
				for {
					colTok, err := p.expectName("CTE column name")
					if err != nil {
						return nil, err
					}
					cteCols = append(cteCols, colTok.text)
					if p.cur().kind == tokComma {
						p.next()
						continue
					}
					break
				}
				if _, err := p.expect(tokRParen, ")"); err != nil {
					return nil, err
				}
			}
			if err := p.expectKeyword("AS"); err != nil {
				return nil, err
			}
			if _, err := p.expect(tokLParen, "("); err != nil {
				return nil, err
			}
			// v2.2.0 W7：CTE 定义体内的 UNION 由下方递归 anchor/recursive 拆分
			// 逻辑接管，此处屏蔽顶层集合运算解析。
			p.inCTE++
			sub, err := p.parseSelect()
			p.inCTE--
			if err != nil {
				return nil, err
			}
			subSel, ok := sub.(*SelectStmt)
			if !ok {
				return nil, errf("invalid CTE definition")
			}
			cte := CTE{Name: nameTok.text, Select: subSel, Columns: cteCols}
			// v1.19.0 D5：UNION [ALL] 拆分 anchor / 递归项。各子句解析循环均在
			// 关键字处终止，anchor 段解析结束后当前 token 即为 UNION。
			if p.cur().kind == tokKeyword && p.cur().text == "UNION" {
				if !recursive {
					return nil, errf("UNION in CTE requires WITH RECURSIVE")
				}
				p.next()
				unionAll := false
				if p.cur().kind == tokKeyword && p.cur().text == "ALL" {
					unionAll = true
					p.next()
				} else if p.cur().kind == tokKeyword && p.cur().text == "DISTINCT" {
					// UNION DISTINCT 与 UNION 同义（显式去重）。
					p.next()
				}
				p.inCTE++
				recSub, err := p.parseSelect()
				p.inCTE--
				if err != nil {
					return nil, err
				}
				recSel, ok := recSub.(*SelectStmt)
				if !ok {
					return nil, errf("invalid recursive CTE definition")
				}
				if p.cur().kind == tokKeyword && p.cur().text == "UNION" {
					return nil, errf("recursive CTE " + nameTok.text + " supports a single UNION")
				}
				cte.Recursive = true
				cte.UnionAll = unionAll
				cte.RecursiveSelect = recSel
			}
			if _, err := p.expect(tokRParen, ")"); err != nil {
				return nil, err
			}
			stmt.CTEs = append(stmt.CTEs, cte)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, err
	}
	// T40：SELECT DISTINCT（投影行去重，先于 ORDER BY/LIMIT）。
	if p.cur().kind == tokKeyword && p.cur().text == "DISTINCT" {
		stmt.Distinct = true
		p.next()
	}
	for {
		sc, err := p.parseSelectColumn()
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, sc)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	// M18-C：FROM 可选（SELECT @var / 常量投影无 FROM；有 FROM 时解析表引用）。
	if p.cur().kind == tokKeyword && p.cur().text == "FROM" {
		p.next()
		if err := p.parseFromClause(stmt); err != nil {
			return nil, err
		}
	}
	// JOIN 子句（可多个）
	for p.cur().kind == tokKeyword && (p.cur().text == "JOIN" || p.cur().text == "INNER" || p.cur().text == "LEFT") {
		jc, err := p.parseJoin()
		if err != nil {
			return nil, err
		}
		stmt.Joins = append(stmt.Joins, jc)
	}
	// WHERE
	if p.cur().kind == tokKeyword && p.cur().text == "WHERE" {
		p.next()
		w, err := p.parseWhere()
		if err != nil {
			return nil, err
		}
		stmt.Where = &w
	}
	// GROUP BY
	if p.cur().kind == tokKeyword && p.cur().text == "GROUP" {
		if err := p.expectKeyword("GROUP"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		for {
			ref, col, err := p.parseColumnRef()
			if err != nil {
				return nil, err
			}
			stmt.GroupBy = append(stmt.GroupBy, qualifiedName(ref, col))
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	// HAVING（P0-4）：可独立于 GROUP BY 使用（全局聚合过滤），条件作用于聚合结果。
	if p.cur().kind == tokKeyword && p.cur().text == "HAVING" {
		p.next()
		h, err := p.parseHaving()
		if err != nil {
			return nil, err
		}
		stmt.Having = &h
	}
	// ORDER BY
	if p.cur().kind == tokKeyword && p.cur().text == "ORDER" {
		if err := p.expectKeyword("ORDER"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		// v2.2.0 W7：每个 ORDER BY 项既可以是裸列名 / 限定列名（走既有索引序免
		// 排序与单列快路径），也可以是任意表达式（算术 / 内置函数 / CASE / 括号）。
		first := true
		for {
			ob, err := p.parseOrderByItem()
			if err != nil {
				return nil, err
			}
			if first {
				stmt.OrderBy = ob
				first = false
			}
			stmt.OrderBys = append(stmt.OrderBys, *ob)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	// LIMIT [OFFSET n]（M12-2 支持 OFFSET 分页：LIMIT n OFFSET m）
	if p.cur().kind == tokKeyword && p.cur().text == "LIMIT" {
		p.next()
		nTok, err := p.expect(tokNumber, "limit number")
		if err != nil {
			return nil, err
		}
		n, err := parseInt10(nTok.text)
		if err != nil {
			return nil, err
		}
		stmt.Limit = int(n)
		stmt.HasLimit = true
		if p.cur().kind == tokKeyword && p.cur().text == "OFFSET" {
			p.next()
			mTok, err := p.expect(tokNumber, "offset number")
			if err != nil {
				return nil, err
			}
			m, err := parseInt10(mTok.text)
			if err != nil {
				return nil, err
			}
			stmt.Offset = int(m)
		}
	}
	// FOR UPDATE（MySQL TPC-C 事务语句语法；OpenXDB 无行锁，仅吞掉保证可解析）
	if p.cur().kind == tokKeyword && p.cur().text == "FOR" {
		if err := p.expectKeyword("FOR"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("UPDATE"); err != nil {
			return nil, err
		}
		stmt.ForUpdate = true
	}
	// v2.2.0 W7：SELECT ... UNION [ALL|DISTINCT] SELECT ...（独立集合运算）。
	// 排除两种上下文：CTE 定义体（inCTE>0，UNION 是递归 anchor/recursive 分隔符，
	// 由 parseCTE 统一接管）、集合段体内（inUnionArm，整条链由本循环平铺收集）。
	if p.inCTE == 0 && !p.inUnionArm &&
		p.cur().kind == tokKeyword && p.cur().text == "UNION" {
		for p.cur().kind == tokKeyword && p.cur().text == "UNION" {
			p.next()
			all := false
			if p.cur().kind == tokKeyword && p.cur().text == "ALL" {
				all = true
				p.next()
			} else if p.cur().kind == tokKeyword && p.cur().text == "DISTINCT" {
				p.next()
			}
			p.inUnionArm = true
			armStmt, err := p.parseSelect()
			p.inUnionArm = false
			if err != nil {
				return nil, err
			}
			arm, ok := armStmt.(*SelectStmt)
			if !ok {
				return nil, errf("invalid UNION operand")
			}
			stmt.Unions = append(stmt.Unions, UnionArm{Select: arm, All: all})
		}
		// 尾段之后的 ORDER BY / LIMIT / OFFSET 作用于整个集合结果（MySQL 语义：
		// 不加括号时末段排序即整体排序），从尾段搬到本层，尾段只保留其投影。
		last := stmt.Unions[len(stmt.Unions)-1].Select
		if last.OrderBy != nil || len(last.OrderBys) > 0 || last.HasLimit || last.Offset > 0 {
			stmt.OrderBy = last.OrderBy
			stmt.OrderBys = last.OrderBys
			stmt.Limit = last.Limit
			stmt.HasLimit = last.HasLimit
			stmt.Offset = last.Offset
			last.OrderBy = nil
			last.OrderBys = nil
			last.Limit = 0
			last.HasLimit = false
			last.Offset = 0
		}
	}
	return stmt, nil
}

// parseOptAlias 解析可选 [AS] alias；返回别名，无则 ""。
func (p *parser) parseOptAlias() (string, error) {
	if p.cur().kind == tokKeyword && p.cur().text == "AS" {
		p.next()
		tok, err := p.expect(tokIdent, "alias")
		if err != nil {
			return "", err
		}
		return tok.text, nil
	}
	if p.cur().kind == tokIdent {
		a := p.cur().text
		p.next()
		return a, nil
	}
	return "", nil
}

// parseJoin 解析 JOIN 子句：[[INNER|LEFT [OUTER]] JOIN] 右表 [(SELECT...)] [AS] alias [ON conds]。
func (p *parser) parseJoin() (JoinClause, error) {
	var jc JoinClause
	switch p.cur().text {
	case "INNER":
		p.next()
		if err := p.expectKeyword("JOIN"); err != nil {
			return jc, err
		}
		jc.Type = "INNER"
	case "LEFT":
		p.next()
		if p.cur().kind == tokKeyword && p.cur().text == "OUTER" {
			p.next()
		}
		if err := p.expectKeyword("JOIN"); err != nil {
			return jc, err
		}
		jc.Type = "LEFT"
	default:
		if err := p.expectKeyword("JOIN"); err != nil {
			return jc, err
		}
		jc.Type = "INNER"
	}
	if p.cur().kind == tokLParen {
		p.next()
		sub, err := p.parseSelect()
		if err != nil {
			return jc, err
		}
		subSel, ok := sub.(*SelectStmt)
		if !ok {
			return jc, errf("invalid subquery in JOIN")
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return jc, err
		}
		jc.Subquery = subSel
		alias, err := p.parseOptAlias()
		if err != nil {
			return jc, err
		}
		if alias == "" {
			return jc, errf("subquery in JOIN requires alias")
		}
		jc.Alias = alias
	} else {
		nameTok, err := p.expect(tokIdent, "join table name")
		if err != nil {
			return jc, err
		}
		jc.Table = nameTok.text
		alias, err := p.parseOptAlias()
		if err != nil {
			return jc, err
		}
		if alias == "" {
			jc.Alias = jc.Table
		} else {
			jc.Alias = alias
		}
	}
	if p.cur().kind == tokKeyword && p.cur().text == "ON" {
		p.next()
		// 兼容 MySQL 的 ON (cond) 括号包裹写法（TPC-C JOIN 条件带括号）。
		// parenBudget 记录本 ON 子句自身消费的括号数：只有确实打开过括号时才把
		// 结尾的 ) 视为本 ON 的闭合符，避免误吞外层括号（如 CTE 定义体 / 派生表
		// 收尾的 )），否则 `... JOIN t ON a.x = t.y)` 会丢失 CTE 闭合括号。
		parenBudget := 0
		if p.cur().kind == tokLParen {
			p.next()
			parenBudget++
		}
		for {
			c, err := p.parseCond()
			if err != nil {
				return jc, err
			}
			jc.On = append(jc.On, c)
			if p.cur().kind == tokRParen && parenBudget > 0 {
				p.next()
				parenBudget--
			}
			if p.cur().kind == tokKeyword && p.cur().text == "AND" {
				p.next()
				continue
			}
			break
		}
	}
	return jc, nil
}

// isOrderByItemEnd v2.2.0 W7：列引用解析完成后紧跟这些 token，说明该项就是
// 裸列名/限定列名（而不是表达式的第一个原子），可保留 Ref/Col 走索引序免排序。
func isOrderByItemEnd(t token) bool {
	switch t.kind {
	case tokComma, tokEOF, tokSemicolon, tokRParen:
		return true
	case tokKeyword:
		switch t.text {
		case "ASC", "DESC", "LIMIT", "OFFSET", "FOR", "UNION":
			return true
		}
	}
	return false
}

// isAggFuncName 判断函数名是否为分组聚合函数（v2.2.0 W8）。
// 窗口排名函数不在其列：它们依赖 OVER 子句，不能作为普通排序键出现。
func isAggFuncName(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MAX", "MIN":
		return true
	}
	return false
}

// parseAggFuncExpr 解析 ORDER BY 表达式位置上的聚合函数调用（v2.2.0 W8）。
// 结果用 Expr{Fn, Args, Raw} 承载，与标量函数同一节点形态；COUNT(*) 的 Args 为空
// （与 SelectColumn{Agg:"COUNT"} 的空参数语义一致）。
func (p *parser) parseAggFuncExpr(name string) (*Expr, error) {
	p.next() // 函数名
	p.next() // (
	if name == "COUNT" && p.cur().kind == tokStar {
		p.next()
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return nil, err
		}
		return &Expr{Fn: "COUNT", Raw: "COUNT(*)"}, nil
	}
	args := make([]*Expr, 0, 1)
	raws := make([]string, 0, 1)
	for {
		a, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, a)
		raws = append(raws, a.Raw)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return nil, err
	}
	return &Expr{Fn: name, Args: args, Raw: name + "(" + strings.Join(raws, ", ") + ")"}, nil
}

// parseOrderDir 解析可选的 ASC / DESC（ASC 为默认方向，缺省不写即升序）。
func (p *parser) parseOrderDir(ob *OrderBy) {
	if p.cur().kind != tokKeyword {
		return
	}
	switch p.cur().text {
	case "ASC":
		p.next()
	case "DESC":
		ob.Desc = true
		p.next()
	}
}

// parseOrderByItem 解析一个 ORDER BY 项（v2.2.0 W7）。
// 先按列引用解析（保持裸列名/限定列名既有语义：单列快路径、索引序免排序），
// 列引用未闭合（后面还有运算符/函数实参等）或直接解析失败时回退到表达式解析，
// 把结果写入 OrderBy.Expr。位置回退用 parser.pos 快照，避免半途消费 token。
func (p *parser) parseOrderByItem() (*OrderBy, error) {
	save := p.pos
	// v2.2.0 W8：ORDER BY 项允许直接书写聚合函数（ORDER BY SUM(sal)）。
	// 聚合值不来自输出列，执行层由 groupRel 额外计算隐藏聚合列参与排序。
	prevAgg := p.allowAggExpr
	p.allowAggExpr = true
	defer func() { p.allowAggExpr = prevAgg }()
	if ref, col, err := p.parseColumnRef(); err == nil && isOrderByItemEnd(p.cur()) {
		ob := &OrderBy{Ref: ref, Col: col}
		p.parseOrderDir(ob)
		return ob, nil
	}
	p.pos = save
	expr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	ob := &OrderBy{Expr: expr}
	p.parseOrderDir(ob)
	return ob, nil
}

// isWindowFuncName 判定聚合/窗口函数名：这些函数按 MySQL 语义只允许出现在
// SELECT 列表，其它表达式位置需显式报错（v2.3.0 W15-3 起作为位置校验的单一来源）。
func isWindowFuncName(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MAX", "MIN", "ROW_NUMBER", "RANK", "DENSE_RANK":
		return true
	}
	return false
}

// parseColumnRef 解析列引用：col | t.col，返回 (限定名, 裸列名)。
func (p *parser) parseColumnRef() (string, string, error) {
	tok, err := p.expect(tokIdent, "column name")
	if err != nil {
		return "", "", err
	}
	// 聚合/窗口函数只允许出现在 SELECT 列表；WHERE/GROUP BY/ORDER BY 等位置显式报错
	if p.cur().kind == tokLParen {
		if isWindowFuncName(tok.text) {
			return "", "", errf("function %s() only allowed in SELECT list", tok.text)
		}
	}
	if p.cur().kind == tokDot {
		p.next()
		col, err := p.expect(tokIdent, "column name after dot")
		if err != nil {
			return "", "", err
		}
		return tok.text, col.text, nil
	}
	return "", tok.text, nil
}

func qualifiedName(ref, col string) string {
	if ref == "" {
		return col
	}
	return ref + "." + col
}

// isAtomUserVar 判断表达式是否为"纯用户变量原子"（SELECT @a 这种，
// 无运算符、无函数调用），用于投影列保留 Var 直取路径。
func isAtomUserVar(x *Expr) bool {
	return x != nil && x.Op == "" && x.Fn == "" && x.Left == nil && x.Right == nil &&
		x.Val != nil && x.Val.Kind == "VAR"
}

func (p *parser) parseSelectColumn() (SelectColumn, error) {
	if p.cur().kind == tokStar {
		p.next()
		return SelectColumn{Raw: "*", Name: "*"}, nil
	}
	// W13-1：SELECT @var 及以用户变量为原子参与算术表达式的列
	//（SELECT @a / SELECT @a+1 / SELECT @a*2）。纯变量保持 Var 直取路径
	//（evalSelect 常量投影直读会话值），复合表达式交给通用 parseExpr 填 Expr。
	if p.cur().kind == tokVar {
		expr, err := p.parseExpr()
		if err != nil {
			return SelectColumn{}, err
		}
		sc := SelectColumn{Raw: expr.Raw, Name: expr.Raw}
		if isAtomUserVar(expr) {
			sc.Var = expr.Val.S
		} else {
			sc.Expr = expr
		}
		if err := p.parseSelectAlias(&sc); err != nil {
			return SelectColumn{}, err
		}
		return sc, nil
	}
	// CASE WHEN 表达式（P2）
	if p.cur().kind == tokKeyword && p.cur().text == "CASE" {
		cc, err := p.parseCaseWhen()
		if err != nil {
			return SelectColumn{}, err
		}
		sc := SelectColumn{Raw: "CASE", Name: "CASE", Case: cc}
		if err := p.parseSelectAlias(&sc); err != nil {
			return SelectColumn{}, err
		}
		return sc, nil
	}
	// v2.1.0 H5：USER / DATABASE 在词法层已登记为关键字（CREATE USER、
	// CREATE DATABASE 语法用），因此 SELECT USER() / DATABASE() 走不到下方
	// ident 分支。此处按"关键字名 + 左括号"识别为无参标量函数；无括号时
	// 保持原有关键字报错语义不变（如 SELECT USER FROM t 仍报 expected
	// select column），避免把关键字放宽成列标识符。
	if p.cur().kind == tokKeyword && p.peekKind() == tokLParen {
		upper := strings.ToUpper(p.cur().text)
		if isSessionInfoFunc(upper) {
			return p.parseScalarFuncColumn(upper)
		}
		// v2.1.4 W4：部分内置函数名同时被既有语法占用为关键字（REPLACE 与
		// REPLACE INTO 同名；CAST 本身也登记为关键字），"关键字 + 左括号"形态
		// 按函数调用解析为表达式列，不带括号时仍保持原有关键字语义。
		if upper == "CAST" || isScalarFuncName(upper) || isJSONFuncName(upper) {
			expr, err := p.parseExpr()
			if err != nil {
				return SelectColumn{}, err
			}
			sc := SelectColumn{Raw: expr.Raw, Expr: expr, Name: expr.Raw}
			if err := p.parseSelectAlias(&sc); err != nil {
				return SelectColumn{}, err
			}
			return sc, nil
		}
	}
	if p.cur().kind == tokIdent {
		first := p.cur().text
		// 聚合/窗口函数：COUNT/SUM/AVG/MAX/MIN/ROW_NUMBER/RANK/DENSE_RANK(...)
		if p.peekKind() == tokLParen {
			upper := strings.ToUpper(first)
			switch upper {
			case "COUNT", "SUM", "AVG", "MAX", "MIN", "ROW_NUMBER", "RANK", "DENSE_RANK":
				return p.parseAggSelectColumn(upper)
			case "VERSION":
				// D7.2：无参标量内置函数 version()，executor 直接求值。
				return p.parseScalarFuncColumn("VERSION")
			case "DATABASE", "SCHEMA", "USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER":
				// v2.1.0 H5：MySQL 会话信息函数（数据库名 / 当前账号），
				// 无参且不依赖行上下文，executor 按会话求值（与 VERSION 同一
				// 投影路径，见 session_func.go）。含义与无 schema 概念下的
				// 返回值约定见 KNOWN_LIMITATIONS §1.9。
				return p.parseScalarFuncColumn(upper)
			case "NOW", "CURDATE", "CURRENT_DATE", "CURRENT_TIMESTAMP", "CONNECTION_ID":
				// v2.1.4 W4：时间与会话函数（NOW / CURDATE / CONNECTION_ID 等），
				// 无参且按会话或时钟求值，与会话信息函数共用同一投影路径
				// （evalScalarFuncWithSession，见 session_func.go）。返回值随
				// 会话/时钟变化，故与 USER() 一样不参与 M9 查询缓存。
				return p.parseScalarFuncColumn(upper)
			}
			// v1.19.0 D6：JSON 函数列交给下方通用 parseExpr 解析（Expr 承载 Fn 节点），
			// 以便与算术表达式、别名等组合；v2.1.4 W4 起同一路径覆盖通用标量
			// 函数族（scalar_func.go）。v2.3.0 W15-1 起未知函数名也下放到同一条
			// parseExpr 路径：用户定义函数登记在执行期目录（m:procedures）里，
			// parser 侧不可见，只能由执行层区分"用户函数"与"未支持函数"
			// （报错文本保持不变，见 evalFuncCall）。
		}
		// 普通列或算术表达式（T40）：parseExpr 从当前 ident 开始，
		// 纯列引用保持既有 Ref/Col 路径（索引/点查优化），复杂表达式填 Expr。
		expr, err := p.parseExpr()
		if err != nil {
			return SelectColumn{}, err
		}
		sc := SelectColumn{}
		if expr.isPlainColumn() {
			sc = SelectColumn{Raw: expr.Raw, Ref: expr.Ref, Col: expr.Col, Name: expr.Raw}
		} else {
			sc = SelectColumn{Raw: expr.Raw, Expr: expr, Name: expr.Raw}
		}
		if err := p.parseSelectAlias(&sc); err != nil {
			return SelectColumn{}, err
		}
		return sc, nil
	}
	// T40：数字 / 字符串 / ( / + / - 开头的算术表达式列（如 SELECT 1+2, (k+1)*2, -k, 'text'）
	// P0-3：NULL 已注册为关键字，作为表达式原子同样支持（SELECT NULL / SELECT -NULL）
	if p.cur().kind == tokNumber || p.cur().kind == tokString || p.cur().kind == tokLParen || p.cur().kind == tokPlus || p.cur().kind == tokMinus || (p.cur().kind == tokKeyword && p.cur().text == "NULL") {
		expr, err := p.parseExpr()
		if err != nil {
			return SelectColumn{}, err
		}
		sc := SelectColumn{Raw: expr.Raw, Expr: expr, Name: expr.Raw}
		if err := p.parseSelectAlias(&sc); err != nil {
			return SelectColumn{}, err
		}
		return sc, nil
	}
	return SelectColumn{}, errf("expected select column at %d, got %q", p.cur().pos, p.cur().text)
}

// parseAggSelectColumn 解析聚合/窗口函数列（COUNT/SUM/AVG/MAX/MIN 及无参排名窗口）。
// 聚合参数支持算术表达式（T40）：纯列引用保持 Ref/Col 语义，复杂表达式填 Expr。
func (p *parser) parseAggSelectColumn(upper string) (SelectColumn, error) {
	p.next() // ident（函数名）
	// 无参排名窗口函数：ROW_NUMBER() / RANK() / DENSE_RANK()，必须带 OVER
	if upper == "ROW_NUMBER" || upper == "RANK" || upper == "DENSE_RANK" {
		p.next() // (
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return SelectColumn{}, err
		}
		sc := SelectColumn{Raw: upper + "()", Agg: upper, Name: upper + "()"}
		if p.cur().kind == tokKeyword && p.cur().text == "OVER" {
			if err := p.parseWindowSpec(&sc); err != nil {
				return SelectColumn{}, err
			}
		} else {
			return SelectColumn{}, errf("window function %s() requires OVER clause", upper)
		}
		if err := p.parseSelectAlias(&sc); err != nil {
			return SelectColumn{}, err
		}
		return sc, nil
	}
	p.next() // (
	// P0-4：聚合参数 DISTINCT（COUNT(DISTINCT col/expr) 等）。
	distinct := false
	if p.cur().kind == tokKeyword && p.cur().text == "DISTINCT" {
		distinct = true
		p.next()
	}
	if upper == "COUNT" && p.cur().kind == tokStar {
		if distinct {
			return SelectColumn{}, errf("COUNT(DISTINCT *) is not valid")
		}
		p.next()
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return SelectColumn{}, err
		}
		sc := SelectColumn{Raw: "COUNT(*)", Agg: "COUNT", Name: "COUNT(*)"}
		if p.cur().kind == tokKeyword && p.cur().text == "OVER" {
			if err := p.parseWindowSpec(&sc); err != nil {
				return SelectColumn{}, err
			}
		}
		if err := p.parseSelectAlias(&sc); err != nil {
			return SelectColumn{}, err
		}
		return sc, nil
	}
	// 聚合参数：算术表达式（T40），纯列引用保持 Ref/Col；DISTINCT 前缀（P0-4）。
	arg, err := p.parseExpr()
	if err != nil {
		return SelectColumn{}, err
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return SelectColumn{}, err
	}
	argRaw := arg.Raw
	if distinct {
		argRaw = "DISTINCT " + argRaw
	}
	raw := upper + "(" + argRaw + ")"
	sc := SelectColumn{Raw: raw, Agg: upper, Name: raw, Distinct: distinct}
	if arg.isPlainColumn() {
		sc.Ref, sc.Col = arg.Ref, arg.Col
	} else {
		sc.Expr = arg
	}
	if p.cur().kind == tokKeyword && p.cur().text == "OVER" {
		if err := p.parseWindowSpec(&sc); err != nil {
			return SelectColumn{}, err
		}
	}
	if err := p.parseSelectAlias(&sc); err != nil {
		return SelectColumn{}, err
	}
	return sc, nil
}

// ---- T40：算术表达式解析（递归下降，优先级 * / % 高于 + -，一元负 NEG） ----

// parseScalarFuncColumn 解析无参标量内置函数列（D7.2：VERSION()）。
// 返回带 Func 标记的 SelectColumn，executor 直接求值（不依赖行上下文）。
func (p *parser) parseScalarFuncColumn(upper string) (SelectColumn, error) {
	p.next() // ident（函数名）
	if _, err := p.expect(tokLParen, "("); err != nil {
		return SelectColumn{}, err
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return SelectColumn{}, err
	}
	sc := SelectColumn{Raw: upper + "()", Func: upper, Name: upper + "()"}
	if err := p.parseSelectAlias(&sc); err != nil {
		return SelectColumn{}, err
	}
	return sc, nil
}

// parseJSONFuncExpr 解析 JSON 函数调用表达式（v1.19.0 D6）。
// 语法：NAME '(' [expr [',' expr]*] ')'，实参可嵌套函数并保留原始文本。
func (p *parser) parseJSONFuncExpr() (*Expr, error) {
	name := strings.ToUpper(p.cur().text)
	p.next() // 函数名
	if _, err := p.expect(tokLParen, "("); err != nil {
		return nil, err
	}
	args := make([]*Expr, 0, 4)
	raws := make([]string, 0, 4)
	if p.cur().kind != tokRParen {
		for {
			arg, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
			raws = append(raws, arg.Raw)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return nil, err
	}
	return &Expr{Fn: name, Args: args, Raw: name + "(" + strings.Join(raws, ", ") + ")"}, nil
}

// parseCastExpr 解析 CAST(expr AS type[(p[,s])])（v2.1.4 W4，TC-FUN-111）。
// 目标类型在解析层归一为规范文本（如 INT / TEXT / DECIMAL(12,2)）并作为
// 第二实参字面量挂在 Fn 节点上，求值时由 castFunc 拆分后走既有强转逻辑
// （coerceValueScaled），既复用函数调用路径又保留 DECIMAL(p,s) 精度参数。
func (p *parser) parseCastExpr() (*Expr, error) {
	p.next() // CAST
	if _, err := p.expect(tokLParen, "("); err != nil {
		return nil, err
	}
	arg, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("AS"); err != nil {
		return nil, err
	}
	if p.cur().kind != tokIdent && p.cur().kind != tokKeyword {
		return nil, errf("expected type in CAST at %d, got %q", p.cur().pos, p.cur().text)
	}
	spec := strings.ToUpper(p.cur().text)
	p.next()
	if p.cur().kind == tokLParen {
		p.next()
		parts := make([]string, 0, 2)
		for {
			tok, terr := p.expect(tokNumber, "type parameter")
			if terr != nil {
				return nil, terr
			}
			parts = append(parts, tok.text)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return nil, err
		}
		spec += "(" + strings.Join(parts, ",") + ")"
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return nil, err
	}
	typeVal := Value{Kind: "TEXT", S: spec}
	raw := "CAST(" + arg.Raw + " AS " + spec + ")"
	return &Expr{Fn: "CAST", Args: []*Expr{arg, &Expr{Val: &typeVal, Raw: spec}}, Raw: raw}, nil
}

// parseExpr 解析算术表达式。表达式结束时不消费后续 token（由调用方决定边界）。
func (p *parser) parseExpr() (*Expr, error) {
	return p.parseExprAddSub()
}

// parseExprAddSub 加减层（左结合）。
func (p *parser) parseExprAddSub() (*Expr, error) {
	left, err := p.parseExprMulDiv()
	if err != nil {
		return nil, err
	}
	for {
		var op string
		switch p.cur().kind {
		case tokPlus:
			op = "+"
		case tokMinus:
			op = "-"
		default:
			return left, nil
		}
		p.next()
		right, err := p.parseExprMulDiv()
		if err != nil {
			return nil, err
		}
		left = &Expr{Op: op, Left: left, Right: right, Raw: left.Raw + op + right.Raw}
	}
}

// parseExprMulDiv 乘除取模层（左结合）。
func (p *parser) parseExprMulDiv() (*Expr, error) {
	left, err := p.parseExprUnary()
	if err != nil {
		return nil, err
	}
	for {
		var op string
		switch p.cur().kind {
		case tokStar:
			op = "*"
		case tokSlash:
			op = "/"
		case tokMod:
			op = "%"
		default:
			return left, nil
		}
		p.next()
		right, err := p.parseExprUnary()
		if err != nil {
			return nil, err
		}
		left = &Expr{Op: op, Left: left, Right: right, Raw: left.Raw + op + right.Raw}
	}
}

// parseExprUnary 一元层：负号（NEG）/ 正号（忽略）。
func (p *parser) parseExprUnary() (*Expr, error) {
	switch p.cur().kind {
	case tokMinus:
		p.next()
		sub, err := p.parseExprUnary()
		if err != nil {
			return nil, err
		}
		return &Expr{Op: "NEG", Right: sub, Raw: "-" + sub.Raw}, nil
	case tokPlus:
		p.next()
		return p.parseExprUnary()
	default:
		return p.parseExprPrimary()
	}
}

// parseExprPrimary 表达式原子：数字/字符串字面量、括号表达式、列引用（限定/裸）。
func (p *parser) parseExprPrimary() (*Expr, error) {
	switch p.cur().kind {
	case tokNumber:
		text := p.cur().text
		p.next()
		if strings.Contains(text, ".") {
			// v1.12.0 高精度：纯小数按字面量实际位数保留；科学计数走 scale=4 兼容路径。
			if !strings.ContainsAny(text, "eE") {
				ds := decimalLiteralScale(text)
				scaled, canon, err := parseDecimalScaled(text, ds)
				if err != nil {
					return nil, err
				}
				v := Value{Kind: "DECIMAL", I: scaled, S: canon, DS: ds}
				return &Expr{Val: &v, Raw: text}, nil
			}
			scaled, canon, err := parseDecimal(text)
			if err != nil {
				return nil, err
			}
			v := Value{Kind: "DECIMAL", I: scaled, S: canon}
			return &Expr{Val: &v, Raw: text}, nil
		}
		n, err := parseInt10(text)
		if err != nil {
			return nil, err
		}
		v := IntVal(n)
		return &Expr{Val: &v, Raw: text}, nil
	case tokHexString:
		hv := p.cur().text
		p.next()
		raw, err := decodeHex(hv)
		if err != nil {
			return nil, errf("invalid hex literal")
		}
		bv := Value{Kind: "BLOB", S: encodeHex(raw)}
		return &Expr{Val: &bv, Raw: "X'" + hv + "'"}, nil
	case tokString:
		s := p.cur().text
		p.next()
		v := StrVal(s)
		return &Expr{Val: &v, Raw: "'" + s + "'"}, nil
	case tokLParen:
		p.next()
		sub, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return nil, err
		}
		sub.Raw = "(" + sub.Raw + ")"
		return sub, nil
	case tokIdent:
		// P1-10：NULL 字面量（lexer 未注册关键字，按标识符落入此处）。
		if strings.EqualFold(p.cur().text, "NULL") {
			p.next()
			v := Value{Kind: "NULL"}
			return &Expr{Val: &v, Raw: "NULL"}, nil
		}
		// v1.8.0：NEW./OLD. 行引用同样可能出现在表达式位置（如 SET col = NEW.id、
		// WHERE NEW.id = 1、CASE WHEN NEW.id ...）。先于列引用识别，生成 TRIGREF
		// 字面量；列存在性/事件语义由创建期校验与执行期物化负责。
		if (strings.EqualFold(p.cur().text, "NEW") || strings.EqualFold(p.cur().text, "OLD")) &&
			p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokDot &&
			p.pos+2 < len(p.toks) && p.toks[p.pos+2].kind == tokIdent {
			prefix := strings.ToUpper(p.cur().text)
			p.next()
			p.next()
			col := p.cur().text
			p.next()
			v := Value{Kind: "TRIGREF", S: prefix + "." + col}
			return &Expr{Val: &v, Raw: prefix + "." + col}, nil
		}
		// v1.19.0 D6：JSON 函数调用（表达式位置，可在 WHERE / UPDATE SET / CASE /
		// 其它函数实参中嵌套使用）。先于列引用识别，避免被当成裸列名。
		// v2.1.4 W4：同一 Fn 节点承载通用标量函数（CONCAT / UPPER / ROUND /
		// IFNULL 等，见 scalar_func.go）；CAST(expr AS type) 因含 AS 关键字
		// 需独立解析，其余函数统一走 parseJSONFuncExpr 的实参解析逻辑。
		if p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokLParen {
			name := strings.ToUpper(p.cur().text)
			if name == "CAST" {
				return p.parseCastExpr()
			}
			// v2.2.0 W8：ORDER BY 上下文允许聚合函数出现在表达式位置。
			if p.allowAggExpr && isAggFuncName(name) {
				return p.parseAggFuncExpr(name)
			}
			// M10 聚合/窗口函数只允许出现在 SELECT 列表：落在 WHERE / GROUP BY
			// 等表达式位置时，沿用 parseColumnRef 的旧报错口径，避免被 W15-1 的
			// 通用函数调用解析吞掉后改报执行层的 not supported。
			if isWindowFuncName(name) {
				return nil, errf("function %s() only allowed in SELECT list", p.cur().text)
			}
			// v2.3.0 W15-1：ident + "(" 一律按函数调用解析（含 JSON 函数、
			// 通用标量函数与用户定义函数）。用户函数登记在执行期目录，parser
			// 无法预判名字合法性，未知名字由执行层报 `function %q not supported`。
			return p.parseJSONFuncExpr()
		}
		ref, col, err := p.parseColumnRef()
		if err != nil {
			return nil, err
		}
		if ref != "" {
			return &Expr{Ref: ref, Col: col, Raw: ref + "." + col}, nil
		}
		return &Expr{Col: col, Raw: col}, nil
	case tokVar:
		// M18-C：表达式中的用户变量（如 k+@n）由 executor 在查询前替换。
		v := p.cur().text
		p.next()
		return &Expr{Val: &Value{Kind: "VAR", S: v}, Raw: v}, nil
	case tokKeyword:
		// P0-3：NULL 已注册为关键字（SET NULL），表达式层仍按字面量支持
		if strings.EqualFold(p.cur().text, "NULL") {
			p.next()
			v := Value{Kind: "NULL"}
			return &Expr{Val: &v, Raw: "NULL"}, nil
		}
		// v2.1.4 W4：REPLACE / CAST 等名字同时是既有语法关键字，"关键字 + 左
		// 括号"形态在表达式位置按内置函数调用解析（与 ident 分支同一套入口）。
		if p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokLParen {
			name := strings.ToUpper(p.cur().text)
			if name == "CAST" {
				return p.parseCastExpr()
			}
			if p.allowAggExpr && isAggFuncName(name) {
				return p.parseAggFuncExpr(name)
			}
			if isJSONFuncName(name) || isScalarFuncName(name) {
				return p.parseJSONFuncExpr()
			}
		}
		return nil, errf("expected expression at %d, got %q", p.cur().pos, p.cur().text)
	}
	return nil, errf("expected expression at %d, got %q", p.cur().pos, p.cur().text)
}

// parseSelectAlias 解析 SELECT 列可选的 [AS] alias（覆盖输出列名）。
func (p *parser) parseSelectAlias(sc *SelectColumn) error {
	if p.cur().kind == tokKeyword && p.cur().text == "AS" {
		p.next()
		tok, err := p.expect(tokIdent, "alias")
		if err != nil {
			return err
		}
		sc.Alias = tok.text
		sc.Name = tok.text
	}
	return nil
}

// parseWindowSpec 解析 OVER 子句（M10 窗口函数）：
// OVER ( [PARTITION BY col [, col ...]] [ORDER BY col [, col ...] [ASC|DESC]] [frame] )
// frame 为 P0-5 显式窗口帧（ROWS|RANGE ...）；无显式框架，默认为
// ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW。
func (p *parser) parseWindowSpec(sc *SelectColumn) error {
	if err := p.expectKeyword("OVER"); err != nil {
		return err
	}
	if p.cur().kind != tokLParen {
		return errf("expected ( after OVER at %d, got %q", p.cur().pos, p.cur().text)
	}
	p.next()
	ws := &WindowSpec{}
	if p.cur().kind == tokKeyword && p.cur().text == "PARTITION" {
		if err := p.expectKeyword("PARTITION"); err != nil {
			return err
		}
		if err := p.expectKeyword("BY"); err != nil {
			return err
		}
		for {
			ref, col, err := p.parseColumnRef()
			if err != nil {
				return err
			}
			ws.PartitionBy = append(ws.PartitionBy, qualifiedName(ref, col))
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	if p.cur().kind == tokKeyword && p.cur().text == "ORDER" {
		if err := p.expectKeyword("ORDER"); err != nil {
			return err
		}
		if err := p.expectKeyword("BY"); err != nil {
			return err
		}
		// T39：窗口 ORDER BY 多列——ORDER BY col1, col2 [ASC|DESC] 任意组合。
		// 首列同步写入 ws.OrderBy 保持既有单列路径兼容（排序/帧计算按 OrderBys 消费）。
		for {
			ref, col, err := p.parseColumnRef()
			if err != nil {
				return err
			}
			ob := &OrderBy{Ref: ref, Col: col}
			if p.cur().kind == tokKeyword {
				switch p.cur().text {
				case "ASC":
					p.next()
				case "DESC":
					ob.Desc = true
					p.next()
				}
			}
			ws.OrderBy = ob
			ws.OrderBys = append(ws.OrderBys, *ob)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	// P0-5：显式窗口帧 ROWS|RANGE ...
	if p.cur().kind == tokKeyword && (p.cur().text == "ROWS" || p.cur().text == "RANGE") {
		frame, err := p.parseWindowFrame()
		if err != nil {
			return err
		}
		ws.Frame = frame
	}
	// T39：RANGE 帧按 ORDER BY 键值域计算窗口，仅支持单列排序（MySQL 语义一致）。
	if ws.Frame != nil && ws.Frame.Type == "RANGE" && len(ws.OrderBys) > 1 {
		return errf("RANGE frame requires single ORDER BY column at %d", p.cur().pos)
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return err
	}
	sc.Window = ws
	return nil
}

// parseWindowFrame 解析显式窗口帧（P0-5）：
//   ROWS|RANGE <frame-extent>
//   frame-extent := <frame-bound> | BETWEEN <frame-bound> AND <frame-bound>
//   frame-bound := UNBOUNDED PRECEDING | UNBOUNDED FOLLOWING
//                | CURRENT ROW | n PRECEDING | n FOLLOWING
// 单边界简写补齐另一端：UNBOUNDED PRECEDING / n PRECEDING / CURRENT ROW → 终点 CURRENT ROW；
// UNBOUNDED FOLLOWING / n FOLLOWING → 起点 CURRENT ROW。
func (p *parser) parseWindowFrame() (*WindowFrame, error) {
	frameType := p.cur().text // ROWS 或 RANGE（关键字）
	p.next()
	f := &WindowFrame{Type: frameType}
	var err error
	if p.cur().kind == tokKeyword && p.cur().text == "BETWEEN" {
		p.next()
		f.Start, err = p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("AND"); err != nil {
			return nil, err
		}
		f.End, err = p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
	} else {
		f.Start, err = p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		switch f.Start.Kind {
		case "UNBOUNDED_PRECEDING", "PRECEDING", "CURRENT_ROW":
			f.End = &WindowFrameBound{Kind: "CURRENT_ROW"}
		case "FOLLOWING", "UNBOUNDED_FOLLOWING":
			// ROWS n FOLLOWING / ROWS UNBOUNDED FOLLOWING 等价
			// BETWEEN CURRENT ROW AND n/UNBOUNDED FOLLOWING。
			endBound := f.Start
			f.Start = &WindowFrameBound{Kind: "CURRENT_ROW"}
			f.End = endBound
		}
	}
	// 标准 SQL 边界方向限制：起点不能是 UNBOUNDED FOLLOWING，终点不能是 UNBOUNDED PRECEDING。
	if f.Start.Kind == "UNBOUNDED_FOLLOWING" {
		return nil, errf("UNBOUNDED FOLLOWING cannot be the window frame start at %d", p.cur().pos)
	}
	if f.End.Kind == "UNBOUNDED_PRECEDING" {
		return nil, errf("UNBOUNDED PRECEDING cannot be the window frame end at %d", p.cur().pos)
	}
	return f, nil
}

// parseWindowFrameBound 解析单个帧边界。
func (p *parser) parseWindowFrameBound() (*WindowFrameBound, error) {
	if p.cur().kind == tokKeyword {
		switch p.cur().text {
		case "UNBOUNDED":
			p.next()
			switch {
			case p.cur().kind == tokKeyword && p.cur().text == "PRECEDING":
				p.next()
				return &WindowFrameBound{Kind: "UNBOUNDED_PRECEDING"}, nil
			case p.cur().kind == tokKeyword && p.cur().text == "FOLLOWING":
				p.next()
				return &WindowFrameBound{Kind: "UNBOUNDED_FOLLOWING"}, nil
			}
			return nil, errf("expected PRECEDING or FOLLOWING after UNBOUNDED at %d, got %q", p.cur().pos, p.cur().text)
		case "CURRENT":
			p.next()
			if err := p.expectKeyword("ROW"); err != nil {
				return nil, err
			}
			return &WindowFrameBound{Kind: "CURRENT_ROW"}, nil
		}
	}
	if p.cur().kind == tokNumber {
		n := p.cur().text
		p.next()
		var kind string
		if p.cur().kind != tokKeyword {
			return nil, errf("expected PRECEDING or FOLLOWING after frame offset at %d, got %q", p.cur().pos, p.cur().text)
		}
		switch p.cur().text {
		case "PRECEDING":
			kind = "PRECEDING"
		case "FOLLOWING":
			kind = "FOLLOWING"
		default:
			return nil, errf("expected PRECEDING or FOLLOWING after frame offset at %d, got %q", p.cur().pos, p.cur().text)
		}
		p.next()
		iv, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return nil, errf("invalid window frame offset %q", n)
		}
		return &WindowFrameBound{Kind: kind, Offset: iv}, nil
	}
	return nil, errf("expected UNBOUNDED | CURRENT ROW | n PRECEDING/FOLLOWING in window frame at %d, got %q", p.cur().pos, p.cur().text)
}

// tryParseTupleIn 尝试解析行值 IN：(col,...) IN ((v,...),(v,...))。
// 成功返回 nil 并消费全部 token；失败返回错误（调用方回退 pos 后走常规括号表达式路径）。
func (p *parser) tryParseTupleIn(c *Cond) error {
	p.next() // 左括号
	var cols []string
	for {
		col, err := p.expect(tokIdent, "column name")
		if err != nil {
			return err
		}
		cols = append(cols, col.text)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return err
	}
	if p.cur().kind != tokKeyword || p.cur().text != "IN" {
		return errf("expected IN after tuple at %d", p.cur().pos)
	}
	p.next()
	if _, err := p.expect(tokLParen, "("); err != nil {
		return err
	}
	var tuples [][]Value
	for {
		if _, err := p.expect(tokLParen, "("); err != nil {
			return err
		}
		var vals []Value
		for {
			v, err := p.parseValue()
			if err != nil {
				return err
			}
			vals = append(vals, v)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return err
		}
		tuples = append(tuples, vals)
		if p.cur().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if _, err := p.expect(tokRParen, ")"); err != nil {
		return err
	}
	c.Op = "TUPLE_IN"
	c.TupleLeft = cols
	c.TupleVals = tuples
	return nil
}

// parseWhere 解析 WHERE 条件组。
//
// v2.1.3 W3：由"AND 平面循环"改为递归下降，优先级（低→高）：
// OR < AND < NOT < 括号条件组 < 单条件。
// 纯 AND 场景仍产出历史平面表示（Root 为空），确保索引选择、下推与各优化
// 路径零回归；一旦出现 OR/NOT/嵌套，则由 Root 承载完整语义，Conds 退化为
// 叶子快照（仅供下推取必要条件）。
func (p *parser) parseWhere() (Where, error) {
	var w Where
	node, err := p.parseCondTree(p.parseCond)
	if err != nil {
		return w, err
	}
	if node == nil {
		return w, nil
	}
	w.setRoot(node)
	if w.IsFlat() {
		// 纯 AND：退化为历史表示（Root=nil，Conds=全部条件）。
		w.Root = nil
	}
	return w, nil
}

// parseCondTree 以 leaf 为叶子解析器解析条件表达式树：WHERE / HAVING / CASE WHEN
// 共用同一套递归下降（OR < AND < NOT < 括号条件组 < 叶子）。
// 叶子差异由 leaf 注入：WHERE 用 parseCond，HAVING 用 parseHavingCond（聚合左操作数）。
func (p *parser) parseCondTree(leaf func() (Cond, error)) (*CondNode, error) {
	return p.parseTreeOr(leaf)
}

// parseTreeOr 解析 OR 层（优先级最低）。
func (p *parser) parseTreeOr(leaf func() (Cond, error)) (*CondNode, error) {
	left, err := p.parseTreeAnd(leaf)
	if err != nil {
		return nil, err
	}
	if left == nil {
		return nil, nil
	}
	parts := []*CondNode{left}
	for p.isCondWord("OR") {
		p.next()
		right, err := p.parseTreeAnd(leaf)
		if err != nil {
			return nil, err
		}
		if right == nil {
			return nil, errf("expected condition after OR at %d", p.cur().pos)
		}
		parts = append(parts, right)
	}
	return OrNode(parts...), nil
}

// parseTreeAnd 解析 AND 层。BETWEEN 的 AND 由叶子解析器内部消费，不会走到这里。
func (p *parser) parseTreeAnd(leaf func() (Cond, error)) (*CondNode, error) {
	left, err := p.parseTreeNot(leaf)
	if err != nil {
		return nil, err
	}
	if left == nil {
		return nil, nil
	}
	parts := []*CondNode{left}
	for p.isCondWord("AND") {
		p.next()
		right, err := p.parseTreeNot(leaf)
		if err != nil {
			return nil, err
		}
		if right == nil {
			return nil, errf("expected condition after AND at %d", p.cur().pos)
		}
		parts = append(parts, right)
	}
	return AndNode(parts...), nil
}

// parseTreeNot 解析 NOT 层与括号条件组（优先级最高）。
//
// NOT IN / NOT LIKE / NOT BETWEEN / NOT EXISTS 属否定谓词形态，交给叶子解析器
// 以 Negated 标记处理——保持 Op 为肯定形态，索引下推与范围扫描可原样复用。
func (p *parser) parseTreeNot(leaf func() (Cond, error)) (*CondNode, error) {
	if p.isCondWord("NOT") && !p.notStartsPredicate() {
		p.next()
		child, err := p.parseTreeNot(leaf)
		if err != nil {
			return nil, err
		}
		if child == nil {
			return nil, errf("expected condition after NOT at %d", p.cur().pos)
		}
		return NotNode(child), nil
	}
	// 括号条件组：(cond OR cond)。解析失败或未闭合时回退，交给叶子解析器
	// 处理 (col1, col2) IN (...) 等以左括号开头的历史形态。
	if p.cur().kind == tokLParen {
		save := p.pos
		p.next()
		inner, err := p.parseTreeOr(leaf)
		if err == nil && inner != nil && p.cur().kind == tokRParen {
			p.next()
			return inner, nil
		}
		p.pos = save
	}
	c, err := leaf()
	if err != nil {
		return nil, err
	}
	return LeafNode(&c), nil
}

// isCondWord 判断当前 token 是否为指定条件关键字（大小写不敏感）。
func (p *parser) isCondWord(word string) bool {
	t := p.cur()
	if t.kind != tokKeyword && t.kind != tokIdent {
		return false
	}
	return strings.EqualFold(t.text, word)
}

// notStartsPredicate NOT 后是否紧跟 IN/LIKE/BETWEEN/EXISTS（否定谓词形态）。
func (p *parser) notStartsPredicate() bool {
	if p.pos+1 >= len(p.toks) {
		return false
	}
	t := p.toks[p.pos+1]
	if t.kind != tokKeyword && t.kind != tokIdent {
		return false
	}
	switch strings.ToUpper(t.text) {
	case "IN", "LIKE", "BETWEEN", "EXISTS":
		return true
	}
	return false
}

// parseHaving 解析 HAVING 条件组（至少一个条件）。
//
// v2.1.3 W3 后续：与 WHERE 共用 parseCondTree 递归下降，支持 OR / NOT / 括号
// 条件组，叶子由 parseHavingCond 解析（聚合左操作数优先）。纯 AND 场景仍产出
// 历史平面表示（Root=nil、Conds=全部条件），求值走原 AND 循环零回归。
func (p *parser) parseHaving() (Where, error) {
	var w Where
	node, err := p.parseCondTree(p.parseHavingCond)
	if err != nil {
		return w, err
	}
	if node == nil {
		return w, errf("expected condition after HAVING at %d", p.cur().pos)
	}
	w.setRoot(node)
	if w.IsFlat() {
		// 纯 AND：退化为历史表示（Root=nil，Conds=全部条件）。
		w.Root = nil
	}
	return w, nil
}

// parseHavingCond 解析 HAVING 单条件。左操作数优先识别聚合调用
// （COUNT/SUM/AVG/MAX/MIN，支持表达式参数与 DISTINCT，如 HAVING SUM(a+b) > 5、
// COUNT(DISTINCT grp) >= 2）；否则回落为普通条件（parseCond：
// 列/算术表达式/CASE 左，支持 = != < > <= >= BETWEEN IN LIKE 与子查询）。
func (p *parser) parseHavingCond() (Cond, error) {
	var c Cond
	if p.cur().kind == tokIdent {
		up := strings.ToUpper(p.cur().text)
		switch up {
		case "COUNT", "SUM", "AVG", "MAX", "MIN", "ROW_NUMBER", "RANK", "DENSE_RANK":
			if p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokLParen {
				sc, err := p.parseAggSelectColumn(up)
				if err != nil {
					return c, err
				}
				if sc.Window != nil {
					return c, errf("window function not allowed in HAVING: %s", sc.Raw)
				}
				c.LeftAgg = &sc
				if err := p.parseHavingRight(&c); err != nil {
					return c, err
				}
				return c, nil
			}
		}
	}
	return p.parseCond()
}

// parseHavingRight 解析 HAVING 聚合左操作数之后的运算符与右值
// （= != < > <= >= BETWEEN IN LIKE；右值支持字面量/算术表达式/列引用）。
func (p *parser) parseHavingRight(c *Cond) error {
	switch p.cur().kind {
	case tokEq:
		c.Op = "="
		p.next()
	case tokNe:
		c.Op = "!="
		p.next()
	case tokLt:
		c.Op = "<"
		p.next()
	case tokGt:
		c.Op = ">"
		p.next()
	case tokLe:
		c.Op = "<="
		p.next()
	case tokGe:
		c.Op = ">="
		p.next()
	case tokKeyword:
		switch p.cur().text {
		case "BETWEEN":
			c.Op = "BETWEEN"
			p.next()
			v, err := p.parseValue()
			if err != nil {
				return err
			}
			c.Val = v
			if err := p.expectKeyword("AND"); err != nil {
				return err
			}
			v2, err := p.parseValue()
			if err != nil {
				return err
			}
			c.Val2 = v2
			return nil
		case "IN":
			c.Op = "IN"
			p.next()
			if _, err := p.expect(tokLParen, "("); err != nil {
				return err
			}
			for {
				v, err := p.parseValue()
				if err != nil {
					return err
				}
				c.InList = append(c.InList, v)
				if p.cur().kind == tokComma {
					p.next()
					continue
				}
				break
			}
			if _, err := p.expect(tokRParen, ")"); err != nil {
				return err
			}
			return nil
		case "LIKE":
			c.Op = "LIKE"
			p.next()
			v, err := p.parseValue()
			if err != nil {
				return err
			}
			c.Val = v
			return nil
		default:
			return errf("expected comparison operator at %d, got %q", p.cur().pos, p.cur().text)
		}
	default:
		return errf("expected comparison operator at %d, got %q", p.cur().pos, p.cur().text)
	}
	// 右值：字面量 / 算术表达式 / 列引用（与 parseCond 一致）。
	if p.cur().kind == tokIdent || p.cur().kind == tokNumber ||
		p.cur().kind == tokPlus || p.cur().kind == tokMinus || p.cur().kind == tokLParen {
		rexpr, err := p.parseExpr()
		if err != nil {
			return err
		}
		if rexpr.isPlainColumn() {
			c.RightRef = qualifiedName(rexpr.Ref, rexpr.Col)
		} else if rexpr.isLiteral() {
			c.Val = *rexpr.Val
		} else {
			c.RightExpr = rexpr
		}
		return nil
	}
	v, err := p.parseValue()
	if err != nil {
		return err
	}
	c.Val = v
	return nil
}

// parseCond 解析单个条件：左列（或 CASE 表达式）op 右值（支持 BETWEEN/IN/LIKE 与列引用右值）。
func (p *parser) parseCond() (Cond, error) {
	var c Cond
	// v2.1.3 W3：否定谓词前缀 NOT IN / NOT LIKE / NOT BETWEEN / NOT EXISTS。
	// 以 Negated 标记而非取反 Op，保持索引下推可复用肯定形态。
	if p.cur().kind == tokKeyword && strings.EqualFold(p.cur().text, "NOT") {
		c.Negated = true
		p.next()
	}
	// TPC-C 兼容：行值 IN——(col1, col2) IN ((v1,v2),(v3,v4))。
	// 仅当左括号内是"标识符,标识符,..."列列表且后随 IN 时进入本分支。
	if p.cur().kind == tokLParen {
		save := p.pos
		if p.tryParseTupleIn(&c) == nil {
			return c, nil
		}
		p.pos = save
	}
	// M12-3 分布式子查询：EXISTS (SELECT ...) 独立条件（无左操作数）。
	if p.cur().kind == tokKeyword && p.cur().text == "EXISTS" {
		p.next()
		if _, err := p.expect(tokLParen, "("); err != nil {
			return c, err
		}
		if p.cur().kind != tokKeyword || p.cur().text != "SELECT" {
			return c, errf("expected SELECT in EXISTS at %d, got %q", p.cur().pos, p.cur().text)
		}
		sub, err := p.parseSelect()
		if err != nil {
			return c, err
		}
		subSel, ok := sub.(*SelectStmt)
		if !ok {
			return c, errf("invalid subquery in EXISTS")
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return c, err
		}
		c.Op = "EXISTS"
		c.Sub = subSel
		return c, nil
	}
	if p.cur().kind == tokKeyword && p.cur().text == "CASE" {
		cc, err := p.parseCaseWhen()
		if err != nil {
			return c, err
		}
		c.LeftCase = cc
	} else {
		// T40：左操作数可为列引用或算术表达式（如 k+1 > 5）；
		// 纯列引用保持 Ref/Col 语义（索引/点查优化路径不变）。
		lexpr, err := p.parseExpr()
		if err != nil {
			return c, err
		}
		if lexpr.isPlainColumn() {
			c.Ref, c.Col = lexpr.Ref, lexpr.Col
		} else {
			c.LeftExpr = lexpr
		}
	}
	// v2.1.3 W3：a NOT IN / a NOT LIKE / a NOT BETWEEN 形态。
	if p.cur().kind == tokKeyword && strings.EqualFold(p.cur().text, "NOT") {
		c.Negated = !c.Negated
		p.next()
	}
	switch p.cur().kind {
	case tokEq:
		c.Op = "="
		p.next()
	case tokNe:
		c.Op = "!="
		p.next()
	case tokLt:
		c.Op = "<"
		p.next()
	case tokGt:
		c.Op = ">"
		p.next()
	case tokLe:
		c.Op = "<="
		p.next()
	case tokGe:
		c.Op = ">="
		p.next()
	case tokKeyword:
		switch p.cur().text {
		case "BETWEEN":
			c.Op = "BETWEEN"
			p.next()
			v, err := p.parseValue()
			if err != nil {
				return c, err
			}
			c.Val = v
			if err := p.expectKeyword("AND"); err != nil {
				return c, err
			}
			v2, err := p.parseValue()
			if err != nil {
				return c, err
			}
			c.Val2 = v2
			return c, nil
		case "IN":
			c.Op = "IN"
			p.next()
			if _, err := p.expect(tokLParen, "("); err != nil {
				return c, err
			}
			if p.cur().kind == tokKeyword && p.cur().text == "SELECT" {
				sub, err := p.parseSelect()
				if err != nil {
					return c, err
				}
				subSel, ok := sub.(*SelectStmt)
				if !ok {
					return c, errf("invalid subquery in IN")
				}
				c.Sub = subSel
			} else {
				for {
					v, err := p.parseValue()
					if err != nil {
						return c, err
					}
					c.InList = append(c.InList, v)
					if p.cur().kind == tokComma {
						p.next()
						continue
					}
					break
				}
			}
			if _, err := p.expect(tokRParen, ")"); err != nil {
				return c, err
			}
			return c, nil
		case "IS":
			// v2.1.3 W3：IS NULL / IS NOT NULL 谓词（三值语义下区别于 = NULL）。
			p.next()
			c.Op = "IS NULL"
			if p.cur().kind == tokKeyword && strings.EqualFold(p.cur().text, "NOT") {
				p.next()
				c.Op = "IS NOT NULL"
			}
			if p.cur().kind != tokKeyword || !strings.EqualFold(p.cur().text, "NULL") {
				return c, errf("expected NULL after IS at %d, got %q", p.cur().pos, p.cur().text)
			}
			p.next()
			return c, nil
		case "LIKE":
			c.Op = "LIKE"
			p.next()
			v, err := p.parseValue()
			if err != nil {
				return c, err
			}
			c.Val = v
			return c, nil
		default:
			return c, errf("expected comparison operator at %d, got %q", p.cur().pos, p.cur().text)
		}
	default:
		return c, errf("expected comparison operator at %d, got %q", p.cur().pos, p.cur().text)
	}
	// 右值：标量子查询 (SELECT ...) / 列引用（JOIN ON 场景）/ 字面量
	// M12-3 标量子查询：比较运算符右侧出现 "(" 且后随 SELECT 时解析为子查询。
	if p.cur().kind == tokLParen && p.pos+1 < len(p.toks) &&
		p.toks[p.pos+1].kind == tokKeyword && p.toks[p.pos+1].text == "SELECT" {
		p.next() // 吃掉 (
		sub, err := p.parseSelect()
		if err != nil {
			return c, err
		}
		subSel, ok := sub.(*SelectStmt)
		if !ok {
			return c, errf("invalid subquery in scalar comparison")
		}
		if _, err := p.expect(tokRParen, ")"); err != nil {
			return c, err
		}
		c.Sub = subSel
		return c, nil
	}
	if p.cur().kind == tokIdent || p.cur().kind == tokLParen ||
		p.cur().kind == tokNumber || p.cur().kind == tokPlus || p.cur().kind == tokMinus {
		// T40：右值可为列引用或算术表达式（如 k = v*2, k+1 > 5）；
		// 纯列引用保持 RightRef 语义（JOIN ON 场景）。
		rexpr, err := p.parseExpr()
		if err != nil {
			return c, err
		}
		if rexpr.isPlainColumn() {
			c.RightRef = qualifiedName(rexpr.Ref, rexpr.Col)
		} else if rexpr.isLiteral() {
			// 纯字面量回落为旧路径常量，保持 matchWhere / 索引点查快速路径语义。
			c.Val = *rexpr.Val
		} else {
			c.RightExpr = rexpr
		}
		return c, nil
	}
	v, err := p.parseValue()
	if err != nil {
		return c, err
	}
	c.Val = v
	return c, nil
}

// parseCaseWhen CASE WHEN <cond> [AND <cond>...] THEN <val> [WHEN ...] [ELSE <val>] END。
// 分支条件复用 parseCond（支持 = != < > <= >= BETWEEN IN LIKE 及嵌套 CASE 左表达式）。
func (p *parser) parseCaseWhen() (*CaseWhenClause, error) {
	if err := p.expectKeyword("CASE"); err != nil {
		return nil, err
	}
	cc := &CaseWhenClause{}
	for {
		if p.cur().kind == tokKeyword && p.cur().text == "WHEN" {
			p.next()
			conds, err := p.parseWhenConds()
			if err != nil {
				return nil, err
			}
			if err := p.expectKeyword("THEN"); err != nil {
				return nil, err
			}
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			cc.Branches = append(cc.Branches, CaseBranch{Conds: conds, Then: v})
			continue
		}
		if p.cur().kind == tokKeyword && p.cur().text == "ELSE" {
			p.next()
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			cc.Else = v
			cc.HasElse = true
			if err := p.expectKeyword("END"); err != nil {
				return nil, err
			}
			return cc, nil
		}
		if p.cur().kind == tokKeyword && p.cur().text == "END" {
			p.next()
			return cc, nil
		}
		return nil, errf("expected WHEN, ELSE or END in CASE at %d, got %q", p.cur().pos, p.cur().text)
	}
}

// parseWhenConds 解析 WHEN 分支条件组（至少一个条件）。
//
// v2.1.3 W3 后续：与 WHERE 共用 parseCondTree 递归下降，支持 OR / NOT / 括号
// 条件组；纯 AND 场景保持历史平面表示，求值路径零回归。
func (p *parser) parseWhenConds() (Where, error) {
	var w Where
	node, err := p.parseCondTree(p.parseCond)
	if err != nil {
		return w, err
	}
	if node == nil {
		return w, errf("expected condition after WHEN at %d", p.cur().pos)
	}
	w.setRoot(node)
	if w.IsFlat() {
		// 纯 AND：退化为历史表示（Root=nil，Conds=全部条件）。
		w.Root = nil
	}
	return w, nil
}

func (p *parser) parseValue() (Value, error) {
	switch p.cur().kind {
	case tokNumber:
		text := p.cur().text
		p.next()
		if strings.Contains(text, ".") {
			// v1.12.0 高精度：纯小数按字面量实际位数保留；科学计数走 scale=4 兼容路径。
			if !strings.ContainsAny(text, "eE") {
				ds := decimalLiteralScale(text)
				scaled, canon, err := parseDecimalScaled(text, ds)
				if err != nil {
					return Value{}, err
				}
				return Value{Kind: "DECIMAL", I: scaled, S: canon, DS: ds}, nil
			}
			// DECIMAL 字面量（如 12.34 / -0.5）
			scaled, canon, err := parseDecimal(text)
			if err != nil {
				return Value{}, err
			}
			return Value{Kind: "DECIMAL", I: scaled, S: canon}, nil
		}
		n, err := parseInt10(text)
		if err != nil {
			return Value{}, err
		}
		return IntVal(n), nil
	case tokHexString:
		hv := p.cur().text
		p.next()
		raw, err := decodeHex(hv)
		if err != nil {
			return Value{}, errf("invalid hex literal")
		}
		return Value{Kind: "BLOB", S: encodeHex(raw)}, nil
	case tokString:
		s := p.cur().text
		p.next()
		return StrVal(s), nil
	case tokKeyword, tokIdent:
		if strings.EqualFold(p.cur().text, "NULL") {
			p.next()
			return Value{Kind: "NULL"}, nil
		}
		// v1.8.0：NEW./OLD. 行引用（触发器体；列存在性由执行层物化期校验）。
		if (strings.EqualFold(p.cur().text, "NEW") || strings.EqualFold(p.cur().text, "OLD")) &&
			p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokDot &&
			p.pos+2 < len(p.toks) && p.toks[p.pos+2].kind == tokIdent {
			prefix := strings.ToUpper(p.cur().text)
			p.next()
			p.next()
			col := p.cur().text
			p.next()
			return Value{Kind: "TRIGREF", S: prefix + "." + col}, nil
		}
		return Value{}, errf("expected value at %d, got %q", p.cur().pos, p.cur().text)
	case tokVar:
		// M18-C：WHERE/值位置引用用户变量 @var（executor 在查询前替换为会话值）。
		v := p.cur().text
		p.next()
		return Value{Kind: "VAR", S: v}, nil
	}
	return Value{}, errf("expected value at %d, got %q", p.cur().pos, p.cur().text)
}

func (p *parser) parseUpdate() (Stmt, error) {
	if err := p.expectKeyword("UPDATE"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	stmt := &UpdateStmt{Table: nameTok.text}
	// M18-A：UPDATE 表名支持 db.tbl 库前缀限定（保留全名，executor 规范化）。
	for p.cur().kind == tokDot {
		p.next()
		t, err := p.expect(tokIdent, "table name after dot")
		if err != nil {
			return nil, err
		}
		stmt.Table = stmt.Table + "." + t.text
	}
	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}
	sets, err := p.parseSetItems()
	if err != nil {
		return nil, err
	}
	stmt.Sets = sets
	if p.cur().kind == tokKeyword && p.cur().text == "WHERE" {
		p.next()
		w, err := p.parseWhere()
		if err != nil {
			return nil, err
		}
		stmt.Where = &w
	}
	return stmt, nil
}

func (p *parser) parseDelete() (Stmt, error) {
	if err := p.expectKeyword("DELETE"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	stmt := &DeleteStmt{Table: nameTok.text}
	// M18-A：DELETE 表名支持 db.tbl 库前缀限定（保留全名，executor 规范化）。
	for p.cur().kind == tokDot {
		p.next()
		t, err := p.expect(tokIdent, "table name after dot")
		if err != nil {
			return nil, err
		}
		stmt.Table = stmt.Table + "." + t.text
	}
	if p.cur().kind == tokKeyword && p.cur().text == "WHERE" {
		p.next()
		w, err := p.parseWhere()
		if err != nil {
			return nil, err
		}
		stmt.Where = &w
	}
	return stmt, nil
}

// peekKind 返回下一 token 类型（不消费）。
func (p *parser) peekKind() tokKind {
	if p.pos+1 < len(p.toks) {
		return p.toks[p.pos+1].kind
	}
	return tokEOF
}

// peekIdentIs 预读下一个 token 是否为指定文本的标识符（不移动游标）。
func (p *parser) peekIdentIs(word string) bool {
	if p.pos+1 >= len(p.toks) {
		return false
	}
	t := p.toks[p.pos+1]
	return t.kind == tokIdent && strings.EqualFold(t.text, word)
}

// parseShowVariablesTail 解析 SHOW [SESSION|GLOBAL] VARIABLES [LIKE '<pattern>'] 的尾部。
// LIKE 通配符 % 与 _ 按 MySQL 语义换算为正则（% → .*、_ → .）。
func (p *parser) parseShowVariablesTail(global bool) (Stmt, error) {
	stmt := &ShowVariablesStmt{Global: global}
	if strings.EqualFold(p.cur().text, "LIKE") {
		p.next()
		pat, err := p.expect(tokString, "like pattern")
		if err != nil {
			return nil, err
		}
		stmt.Like = pat.text
		stmt.HasLike = true
	}
	return stmt, nil
}

// parseShowLikeTail 解析 SHOW ... [LIKE '<pattern>'] 的尾部（v2.1.4 W6）：
// SHOW STATUS / SHOW PROCEDURE STATUS 共用，仅支持 LIKE 过滤；
// WHERE 等 MySQL 扩展语法不在本版范围，出现时由调用方后续兜底报未识别 token。
func (p *parser) parseShowLikeTail() (string, bool, error) {
	if !strings.EqualFold(p.cur().text, "LIKE") {
		return "", false, nil
	}
	p.next()
	pat, err := p.expect(tokString, "like pattern")
	if err != nil {
		return "", false, err
	}
	return pat.text, true, nil
}

// parseShow SHOW TABLES | SHOW INDEX FROM t | SHOW SLOWQUERIES | SHOW NODES | SHOW REGION ROUTES | SHOW STATS
func (p *parser) parseShow() (Stmt, error) {
	if err := p.expectKeyword("SHOW"); err != nil {
		return nil, err
	}
	// v2.1.4 W5（TC-DDL-111）：SHOW FULL COLUMNS / SHOW FULL FIELDS 的 FULL 修饰词在此消费，
	// 其余 SHOW 分支不受影响（FULL 只在 COLUMNS/FIELDS 前被当作修饰词）。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "FULL") &&
		(p.peekIdentIs("COLUMNS") || p.peekIdentIs("FIELDS")) {
		p.next()
	}
	switch strings.ToUpper(p.cur().text) {
	case "TABLES":
		p.next()
		// v2.1.0 D5：SHOW TABLES [FROM|IN <db>] —— 指定库列举，缺省沿用会话当前库。
		stmt := &ShowTablesStmt{}
		if p.cur().kind == tokKeyword && (strings.EqualFold(p.cur().text, "FROM") || strings.EqualFold(p.cur().text, "IN")) {
			p.next()
			nameTok, err := p.expect(tokIdent, "database name")
			if err != nil {
				return nil, err
			}
			stmt.Database = nameTok.text
		}
		return stmt, nil
	case "STATS":
		p.next()
		return &ShowStatsStmt{}, nil
	case "STATUS":
		// v2.1.4 W6（TC-SES-102）：SHOW STATUS [LIKE '<pattern>']，缺省作用域为 SESSION。
		p.next()
		like, hasLike, err := p.parseShowLikeTail()
		if err != nil {
			return nil, err
		}
		return &ShowStatusStmt{Like: like, HasLike: hasLike}, nil
	case "SLOWQUERIES":
		p.next()
		// D3.2：SHOW SLOWQUERIES [SUMMARY [TOP <n>]]
		stmt := &ShowSlowQueriesStmt{TopN: 0}
		if p.cur().kind == tokIdent && p.cur().text == "SUMMARY" {
			p.next()
			stmt.Summary = true
			if p.cur().kind == tokIdent && p.cur().text == "TOP" {
				p.next()
				nTok, err := p.expect(tokNumber, "top n")
				if err != nil {
					return nil, err
				}
				n, err := parseInt10(nTok.text)
				if err != nil {
					return nil, err
				}
				stmt.TopN = int(n)
			}
		}
		return stmt, nil
	case "AUDITLOG":
		// v2.3.0 W15-5：SHOW AUDITLOG [LIMIT n]——查看内存审计记录（新->旧）。
		// AUDITLOG 不在关键字表（词法上是标识符），此处按折叠文本匹配；
		// LIMIT 缺省返回全部内存记录（execShowAuditLog 内 n<=0 即全量）。
		p.next()
		stmt := &ShowAuditLogStmt{}
		if p.cur().kind == tokKeyword && p.cur().text == "LIMIT" {
			p.next()
			nTok, err := p.expect(tokNumber, "limit number")
			if err != nil {
				return nil, err
			}
			n, err := strconv.Atoi(nTok.text)
			if err != nil {
				return nil, errf("invalid limit %q", nTok.text)
			}
			stmt.Limit = n
		}
		return stmt, nil
	case "NODES":
		p.next()
		return &ShowNodesStmt{}, nil
	case "ORPHAN", "ORPHANS":
		// v2.6.0 B1（F-B1c）：SHOW ORPHAN REPLICAS / SHOW ORPHANS 同义。
		// 词法上 ORPHAN/ORPHANS 不是关键字，此处按折叠文本匹配；REPLICAS 后缀
		// 可省略（单机运维手打更短），两者都只读本机账本。
		p.next()
		if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "REPLICAS") {
			p.next()
		}
		return &ShowOrphanReplicasStmt{}, nil
	case "REGION":
		p.next()
		if err := p.expectKeyword("ROUTES"); err != nil {
			return nil, err
		}
		// v2.0.9 R2 F3（P10）：SHOW REGION ROUTES CONSISTENCY —— 归属视图一致性核对。
		// CONSISTENCY 不在关键字表中（词法上是标识符），故不按 tokKeyword 判定，
		// 直接按折叠文本匹配，避免词性差异导致子句解析漏判。
		if strings.EqualFold(p.cur().text, "CONSISTENCY") {
			p.next()
			return &ShowRegionRoutesStmt{Consistency: true}, nil
		}
		return &ShowRegionRoutesStmt{}, nil
	case "INDEX", "INDEXES":
		// D7.3：SHOW INDEXES 为 SHOW INDEX 的 MySQL 复数同义词（SHOW INDEXES FROM t）。
		p.next()
		if err := p.expectKeyword("FROM"); err != nil {
			return nil, err
		}
		nameTok, err := p.expect(tokIdent, "table name")
		if err != nil {
			return nil, err
		}
		return &ShowIndexStmt{Table: nameTok.text}, nil
	case "CREATE":
		// D7.4：SHOW CREATE TABLE <t>：重建建表语句（供 mysqldump/第三方工具）。
		p.next()
		// v2.3.0 W15-4：SHOW CREATE FUNCTION <name> 由“不支持”转为已实现；
		// v2.2.0 W10（TC-FUN-113）时期该分支给出明确不支持提示，现按名回显创建语句。
		if strings.EqualFold(p.cur().text, "FUNCTION") {
			p.next()
			nameTok, err := p.expect(tokIdent, "function name")
			if err != nil {
				return nil, err
			}
			name := nameTok.text
			// 容忍 db.<name> 限定写法：只取函数名（函数命名空间为全局，与
			// SHOW FUNCTION STATUS 的列口径一致）。
			if p.cur().kind == tokDot {
				p.next()
				sub, err := p.expect(tokIdent, "function name")
				if err != nil {
					return nil, err
				}
				name = sub.text
			}
			return &ShowCreateFunctionStmt{Name: name}, nil
		}
		if err := p.expectKeyword("TABLE"); err != nil {
			return nil, err
		}
		nameTok, err := p.expect(tokIdent, "table name")
		if err != nil {
			return nil, err
		}
		return &ShowCreateStmt{Table: nameTok.text}, nil
	case "COLUMNS", "FIELDS":
		// v2.1.4 W5（TC-DDL-111）：SHOW [FULL] COLUMNS FROM|IN <t> 与 DESCRIBE <t> 等价。
		p.next()
		if !strings.EqualFold(p.cur().text, "FROM") && !strings.EqualFold(p.cur().text, "IN") {
			return nil, errf("expected FROM or IN after SHOW COLUMNS at %d, got %q", p.cur().pos, p.cur().text)
		}
		p.next()
		nameTok, err := p.expect(tokIdent, "table name")
		if err != nil {
			return nil, err
		}
		return &DescribeStmt{Table: nameTok.text}, nil
	case "VIEWS":
		p.next()
		return &ShowViewsStmt{}, nil
	case "TRIGGERS":
		// M15-2：SHOW TRIGGERS [FROM <table>]
		p.next()
		table := ""
		if p.cur().kind == tokKeyword && p.cur().text == "FROM" {
			p.next()
			nameTok, err := p.expect(tokIdent, "table name")
			if err != nil {
				return nil, err
			}
			table = nameTok.text
		}
		return &ShowTriggersStmt{Table: table}, nil
	case "PROCEDURES":
		// M15-3：SHOW PROCEDURES
		p.next()
		return &ShowProceduresStmt{}, nil
	case "PROCEDURE":
		// v2.1.4 W6（TC-PROC-105）：SHOW PROCEDURE STATUS [LIKE '<pattern>']。
		// 单数 PROCEDURE 后必须紧跟 STATUS；复数 SHOW PROCEDURES（M15-3）由上面分支处理。
		p.next()
		if !(p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "STATUS")) {
			return nil, errf("expected keyword STATUS after SHOW PROCEDURE at %d, got %q", p.cur().pos, p.cur().text)
		}
		p.next()
		like, hasLike, err := p.parseShowLikeTail()
		if err != nil {
			return nil, err
		}
		return &ShowProcedureStatusStmt{Like: like, HasLike: hasLike}, nil
	case "FUNCTION":
		// v2.2.0 W10（TC-FUN-113）：SHOW FUNCTION STATUS [LIKE '<pattern>']
		// 仅支持 STATUS 形式；SHOW CREATE FUNCTION 不在支持范围。
		p.next()
		if !(p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "STATUS")) {
			return nil, errf("expected keyword STATUS after SHOW FUNCTION at %d, got %q", p.cur().pos, p.cur().text)
		}
		p.next()
		like, hasLike, err := p.parseShowLikeTail()
		if err != nil {
			return nil, err
		}
		return &ShowFunctionStatusStmt{Like: like, HasLike: hasLike}, nil
	case "ROLES":
		// M17：SHOW ROLES
		p.next()
		return &ShowRolesStmt{}, nil
	case "GRANTS":
		// M17：SHOW GRANTS [FOR '<user>']
		p.next()
		user := ""
		if p.cur().kind == tokKeyword && p.cur().text == "FOR" {
			p.next()
			userTok, err := p.expect(tokString, "user name")
			if err != nil {
				return nil, err
			}
			user = userTok.text
		}
		return &ShowGrantsStmt{User: user}, nil
	}
	// SHOW [SESSION|GLOBAL] VARIABLES [LIKE '<pattern>']：VARIABLES/SESSION/GLOBAL
	// 均不在关键字表，按标识符文本匹配，避免与表名 variables 冲突。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "VARIABLES") {
		p.next()
		return p.parseShowVariablesTail(false)
	}
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "SESSION") {
		// SHOW SESSION VARIABLES：SESSION 单独出现时退回原 SHOW 语义（不吞标识符）。
		if p.peekIdentIs("VARIABLES") {
			p.next()
			p.next()
			return p.parseShowVariablesTail(false)
		}
		// v2.1.4 W6（TC-SES-102）：SHOW SESSION STATUS [LIKE '<pattern>']。
		if p.peekIdentIs("STATUS") {
			p.next()
			p.next()
			like, hasLike, err := p.parseShowLikeTail()
			if err != nil {
				return nil, err
			}
			return &ShowStatusStmt{Like: like, HasLike: hasLike}, nil
		}
	}
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "GLOBAL") {
		if p.peekIdentIs("VARIABLES") {
			p.next()
			p.next()
			return p.parseShowVariablesTail(true)
		}
		// v2.1.4 W6（TC-SES-102）：SHOW GLOBAL STATUS [LIKE '<pattern>']。
		if p.peekIdentIs("STATUS") {
			p.next()
			p.next()
			like, hasLike, err := p.parseShowLikeTail()
			if err != nil {
				return nil, err
			}
			return &ShowStatusStmt{Global: true, Like: like, HasLike: hasLike}, nil
		}
	}
	// SHOW DATABASES：DATABASES 不在关键字表（DATABASE 为单数保留字），
	// 按标识符文本匹配，避免与表名 databases 冲突。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "DATABASES") {
		p.next()
		return &ShowDatabasesStmt{}, nil
	}
	// SHOW USERS：USERS 不在关键字表（避免与表名 users 冲突），按标识符文本匹配。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "USERS") {
		p.next()
		return &ShowUsersStmt{}, nil
	}
	// M16-1：SHOW CONFIG / SHOW PERSISTED CONFIG（CONFIG/PERSISTED 不在关键字表，
	// 按标识符文本匹配，避免与表名 config 冲突）。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "CONFIG") {
		p.next()
		return &ShowConfigStmt{}, nil
	}
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "PERSISTED") {
		p.next()
		if !(p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "CONFIG")) {
			return nil, errf("expected keyword CONFIG at %d, got %q", p.pos, p.cur().text)
		}
		p.next()
		return &ShowConfigStmt{Persisted: true}, nil
	}
	// 日志告警体系：SHOW ALERTS / SHOW ALERT STATUS（ALERTS/ALERT/STATUS 不在关键字表）。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "ALERTS") {
		p.next()
		return &ShowAlertsStmt{}, nil
	}
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "ALERT") {
		p.next()
		// T37 监控告警：SHOW ALERT RULES（规则与阈值配置查看）。
		if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "RULES") {
			p.next()
			return &ShowAlertRulesStmt{}, nil
		}
		if !(p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "STATUS")) {
			return nil, errf("expected keyword STATUS or RULES at %d, got %q", p.pos, p.cur().text)
		}
		p.next()
		return &ShowAlertStatusStmt{}, nil
	}
	// SHOW MASTER STATUS：复制协议位点入口（MASTER/STATUS 不在关键字表）。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "MASTER") {
		p.next()
		if !(p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "STATUS")) {
			return nil, errf("expected keyword STATUS at %d, got %q", p.pos, p.cur().text)
		}
		p.next()
		return &ShowMasterStatusStmt{}, nil
	}
	// SHOW BINLOG EVENTS [FROM <lsn>] [LIMIT <n>]：BINLOG/EVENTS 不在关键字表。
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "BINLOG") {
		p.next()
		if !(p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "EVENTS")) {
			return nil, errf("expected keyword EVENTS at %d, got %q", p.pos, p.cur().text)
		}
		p.next()
		stmt := &ShowBinlogEventsStmt{}
		if p.cur().kind == tokKeyword && p.cur().text == "FROM" {
			p.next()
			lsnTok, err := p.expect(tokNumber, "lsn number")
			if err != nil {
				return nil, err
			}
			lsn, err := strconv.ParseUint(lsnTok.text, 10, 64)
			if err != nil {
				return nil, errf("invalid lsn %q", lsnTok.text)
			}
			stmt.From = &lsn
		}
		if p.cur().kind == tokKeyword && p.cur().text == "LIMIT" {
			p.next()
			nTok, err := p.expect(tokNumber, "limit number")
			if err != nil {
				return nil, err
			}
			n, err := strconv.Atoi(nTok.text)
			if err != nil {
				return nil, errf("invalid limit %q", nTok.text)
			}
			stmt.Limit = n
		}
		return stmt, nil
	}
	// SHOW BACKUP STATUS（BR 方向②）：BACKUP/STATUS 可能为关键字，统一按
	// 文本匹配（与 SHOW BINLOG EVENTS / SHOW CONFIG 同风格，兼容关键字表）。
	if strings.EqualFold(p.cur().text, "BACKUP") {
		p.next()
		if !strings.EqualFold(p.cur().text, "STATUS") {
			return nil, errf("expected keyword STATUS at %d, got %q", p.pos, p.cur().text)
		}
		p.next()
		return &ShowBackupStatusStmt{}, nil
	}
	return nil, errf("expected TABLES, INDEX, SLOWQUERIES, NODES, REGION ROUTES, VIEWS or USERS after SHOW at %d, got %q", p.cur().pos, p.cur().text)
}

// parseDescribe DESCRIBE <t> / DESC <t>（v2.1.4 W5，TC-DDL-111）：
// 表名按标识符读取，输出列清单（与 SHOW COLUMNS FROM <t> 共用一个 AST）。
func (p *parser) parseDescribe() (Stmt, error) {
	// DESCRIBE / DESC 已在分派层识别，这里统一前进一格。
	p.next()
	nameTok, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	return &DescribeStmt{Table: nameTok.text}, nil
}

// parseExplain EXPLAIN <SELECT>（不实际执行查询）。DESCRIBE 之外的 EXPLAIN <t> 见下方表名兜底。
func (p *parser) parseExplain() (Stmt, error) {
	if err := p.expectKeyword("EXPLAIN"); err != nil {
		return nil, err
	}
	// v2.1.4 W5（TC-DDL-111）：MySQL 允许 EXPLAIN <t> 等价 DESCRIBE <t>，表名入口直落列清单。
	if p.cur().kind == tokIdent {
		tok := p.cur()
		p.next()
		return &DescribeStmt{Table: tok.text}, nil
	}
	if p.cur().kind != tokKeyword || p.cur().text != "SELECT" {
		return nil, errf("expected SELECT after EXPLAIN at %d, got %q", p.cur().pos, p.cur().text)
	}
	sel, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	selStmt, ok := sel.(*SelectStmt)
	if !ok {
		return nil, errf("EXPLAIN requires a SELECT statement")
	}
	return &ExplainStmt{Select: selStmt}, nil
}

// parseExport EXPORT TABLE t [(cols)] TO 'path'
func (p *parser) parseExport() (Stmt, error) {
	if err := p.expectKeyword("EXPORT"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "table name")
	if err != nil {
		return nil, err
	}
	stmt := &ExportStmt{Table: nameTok.text}
	if p.cur().kind == tokLParen {
		p.next()
		for {
			col, err := p.expect(tokIdent, "column name")
			if err != nil {
				return nil, err
			}
			stmt.Columns = append(stmt.Columns, col.text)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			if _, err := p.expect(tokRParen, ")"); err != nil {
				return nil, err
			}
			break
		}
	}
	if err := p.expectKeyword("TO"); err != nil {
		return nil, err
	}
	pathTok, err := p.expect(tokString, "file path string")
	if err != nil {
		return nil, err
	}
	stmt.Path = pathTok.text
	// M19：可选 FORMAT CSV|JSON|PARQUET（缺省 CSV，保持向后兼容）
	if p.cur().kind == tokKeyword && p.cur().text == "FORMAT" {
		p.next()
		fmtTok, err := p.expect(tokIdent, "export format")
		if err != nil {
			return nil, err
		}
		stmt.Format = strings.ToUpper(fmtTok.text)
		switch stmt.Format {
		case "CSV", "JSON", "PARQUET":
		default:
			return nil, errf("unsupported export format: %s", stmt.Format)
		}
	}
	return stmt, nil
}

// parsePrepare PREPARE <name> FROM '<sql-text>'（M18 prepared statement）。
func (p *parser) parsePrepare() (Stmt, error) {
	if err := p.expectKeyword("PREPARE"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "prepared statement name")
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	sqlTok, err := p.expect(tokString, "prepared SQL text")
	if err != nil {
		return nil, err
	}
	return &PrepareStmt{Name: strings.ToLower(nameTok.text), SQL: sqlTok.text}, nil
}

// parseExecute EXECUTE <name> [USING @a, @b]（M18 prepared statement）。
func (p *parser) parseExecute() (Stmt, error) {
	if err := p.expectKeyword("EXECUTE"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "prepared statement name")
	if err != nil {
		return nil, err
	}
	s := &ExecuteStmt{Name: strings.ToLower(nameTok.text)}
	if p.cur().kind == tokKeyword && p.cur().text == "USING" {
		p.next()
		for {
			switch p.cur().kind {
			case tokVar:
				s.Args = append(s.Args, p.cur().text)
				p.next()
			case tokNumber:
				s.Args = append(s.Args, p.cur().text)
				p.next()
			case tokString:
				// 字符串参数保留引号形态，便于 executor 区分字面量类型并转义
				s.Args = append(s.Args, "'"+p.cur().text+"'")
				p.next()
			default:
				return nil, errf("expected variable or literal in USING at %d", p.cur().pos)
			}
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}
	return s, nil
}

// parseDeallocate DEALLOCATE PREPARE <name>（M18 prepared statement）。
func (p *parser) parseDeallocate() (Stmt, error) {
	if err := p.expectKeyword("DEALLOCATE"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("PREPARE"); err != nil {
		return nil, err
	}
	nameTok, err := p.expect(tokIdent, "prepared statement name")
	if err != nil {
		return nil, err
	}
	return &DeallocateStmt{Name: strings.ToLower(nameTok.text)}, nil
}

// parseImport IMPORT MYSQLDUMP FROM 'path' [选项...] 或 IMPORT INTO t FROM 'path' [BATCH n] [IGNORE ERRORS]
//
// P2-13 mysqldump 全选项（仅 MYSQLDUMP）：
//
//	NO DATA | NO CREATE INFO | NO DROP TABLES | COMPLETE INSERT | EXTENDED INSERT |
//	INSERT IGNORE | REPLACE | HEX BLOB | SET NAMES <charset> | BATCH n |
//	CONCURRENCY k | IGNORE ERRORS
func (p *parser) parseImport() (Stmt, error) {
	if err := p.expectKeyword("IMPORT"); err != nil {
		return nil, err
	}
	// DropTables 默认 true：--add-drop-table 先删后建为导入默认重建语义
	stmt := &ImportStmt{DropTables: true}
	// M14：IMPORT MYSQLDUMP FROM 'path' —— mysqldump 兼容导入（解析 CREATE TABLE/INSERT 灌入）
	if p.cur().kind == tokIdent && strings.EqualFold(p.cur().text, "MYSQLDUMP") {
		p.next()
		stmt.Format = "MYSQLDUMP"
		if err := p.expectKeyword("FROM"); err != nil {
			return nil, err
		}
		pathTok, err := p.expect(tokString, "file path string")
		if err != nil {
			return nil, err
		}
		stmt.Path = pathTok.text
	} else {
		// 旧语法：IMPORT INTO t FROM 'path'
		if err := p.expectKeyword("INTO"); err != nil {
			return nil, err
		}
		nameTok, err := p.expect(tokIdent, "table name")
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("FROM"); err != nil {
			return nil, err
		}
		pathTok, err := p.expect(tokString, "file path string")
		if err != nil {
			return nil, err
		}
		stmt.Table = nameTok.text
		stmt.Path = pathTok.text
	}
	// 可选后缀：BATCH <n>（逐批提交行数）/ IGNORE ERRORS（坏行计数跳过）/
	// CONCURRENCY <k>（P2-12：仅 MYSQLDUMP 支持表级并行导入并发度，CSV 单表无意义）/
	// P2-13 mysqldump 全选项（NO DATA 等，仅 MYSQLDUMP 支持）。
	for p.cur().kind == tokIdent || p.cur().kind == tokKeyword {
		switch strings.ToUpper(p.cur().text) {
		case "BATCH":
			p.next()
			nTok, err := p.expect(tokNumber, "batch row count")
			if err != nil {
				return nil, err
			}
			n, err := strconv.ParseInt(nTok.text, 10, 64)
			if err != nil || n <= 0 {
				return nil, &SQLError{Msg: "invalid BATCH count: " + nTok.text}
			}
			stmt.Batch = int(n)
		case "CONCURRENCY":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "CONCURRENCY is only supported for IMPORT MYSQLDUMP"}
			}
			nTok, err := p.expect(tokNumber, "concurrency level")
			if err != nil {
				return nil, err
			}
			n, err := strconv.ParseInt(nTok.text, 10, 64)
			if err != nil || n <= 0 {
				return nil, &SQLError{Msg: "invalid CONCURRENCY level: " + nTok.text}
			}
			stmt.Concurrency = int(n)
		case "IGNORE":
			p.next()
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "ERRORS") {
				return nil, &SQLError{Msg: "expected keyword ERRORS after IGNORE"}
			}
			p.next()
			stmt.IgnoreErrors = true
		case "NO":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "NO options are only supported for IMPORT MYSQLDUMP"}
			}
			if p.cur().kind != tokIdent {
				return nil, &SQLError{Msg: "expected DATA/CREATE/DROP after NO"}
			}
			switch strings.ToUpper(p.cur().text) {
			case "DATA":
				p.next()
				stmt.NoData = true
			case "CREATE":
				p.next()
				if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "INFO") {
					return nil, &SQLError{Msg: "expected keyword INFO after NO CREATE"}
				}
				p.next()
				stmt.NoCreateInfo = true
			case "DROP":
				p.next()
				if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "TABLES") {
					return nil, &SQLError{Msg: "expected keyword TABLES after NO DROP"}
				}
				p.next()
				stmt.DropTables = false
			default:
				return nil, &SQLError{Msg: "expected DATA/CREATE INFO/DROP TABLES after NO"}
			}
		case "COMPLETE":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "COMPLETE INSERT is only supported for IMPORT MYSQLDUMP"}
			}
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "INSERT") {
				return nil, &SQLError{Msg: "expected keyword INSERT after COMPLETE"}
			}
			p.next()
			stmt.CompleteInsert = true
		case "EXTENDED":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "EXTENDED INSERT is only supported for IMPORT MYSQLDUMP"}
			}
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "INSERT") {
				return nil, &SQLError{Msg: "expected keyword INSERT after EXTENDED"}
			}
			p.next()
			stmt.ExtendedInsert = true
		case "INSERT":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "INSERT IGNORE is only supported for IMPORT MYSQLDUMP"}
			}
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "IGNORE") {
				return nil, &SQLError{Msg: "expected keyword IGNORE after INSERT"}
			}
			p.next()
			stmt.InsertIgnore = true
		case "REPLACE":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "REPLACE is only supported for IMPORT MYSQLDUMP"}
			}
			stmt.Replace = true
		case "HEX":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "HEX BLOB is only supported for IMPORT MYSQLDUMP"}
			}
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "BLOB") {
				return nil, &SQLError{Msg: "expected keyword BLOB after HEX"}
			}
			p.next()
			stmt.HexBlob = true
		case "SET":
			p.next()
			if stmt.Format != "MYSQLDUMP" {
				return nil, &SQLError{Msg: "SET NAMES is only supported for IMPORT MYSQLDUMP"}
			}
			if p.cur().kind != tokIdent || !strings.EqualFold(p.cur().text, "NAMES") {
				return nil, &SQLError{Msg: "expected keyword NAMES after SET"}
			}
			p.next()
			csTok, err := p.expect(tokIdent, "charset name")
			if err != nil {
				return nil, err
			}
			stmt.SetNamesCharset = csTok.text
		default:
			return nil, &SQLError{Msg: "unexpected token after IMPORT: " + p.cur().text}
		}
	}
	return stmt, nil
}
