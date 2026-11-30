package mysqlproto

// v2.1.0 D2 回归：COM_INIT_DB 生效性端到端测试。
// 缺陷：旧实现"接受并忽略"COM_INIT_DB，会话 CurrentDB 恒为 default，
// 真机表现（mysql CLI `mysql -D <db>` 建连）为 SHOW TABLES 跨库混列、
// 无前缀表名解析错库。修复后 COM_INIT_DB 转交 SQL 层 USE，未知库返回 ERR。
// SQL 层的库归属与 SHOW VARIABLES 已由 pkg/sql 用例覆盖，此处只验协议链路。

import (
	"net"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/db"
)

// startProtoServer 起一个真实监听的本协议服务，返回地址。
func startProtoServer(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := db.Init(dir); err != nil {
		t.Fatalf("db init: %v", err)
	}
	d, err := db.Open(dir)
	if err != nil {
		t.Fatalf("db open: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	srv := New(d.SQL)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go srv.ServeListener(ln)
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String()
}

// initDB 发送 COM_INIT_DB 并返回服务端首包（0x00=OK，0xff=ERR）。
func initDB(t *testing.T, c *Client, name string) []byte {
	t.Helper()
	p := append([]byte{comInitDB}, []byte(name)...)
	if err := c.pc.writePacket(p); err != nil {
		t.Fatalf("write COM_INIT_DB(%q): %v", name, err)
	}
	resp, err := c.pc.readPacket()
	if err != nil {
		t.Fatalf("read COM_INIT_DB(%q) resp: %v", name, err)
	}
	if len(resp) == 0 {
		t.Fatalf("COM_INIT_DB(%q): empty response", name)
	}
	return resp
}

// tableSet 取 SHOW TABLES 的表名集合。
// 注：OpenXDB 的 SHOW TABLES 在 MySQL 单列基础上扩展了 columns/pk/indexes
// 统计列（首列为表名），此处只按首列取表名，不约束扩展列。
func tableSet(t *testing.T, c *Client) map[string]bool {
	t.Helper()
	cols, rows, err := c.Query("SHOW TABLES")
	if err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	if len(cols) < 1 {
		t.Fatalf("SHOW TABLES columns: %v", cols)
	}
	out := map[string]bool{}
	for _, r := range rows {
		out[r[0]] = true
	}
	return out
}

// TestD2InitDBSwitch 建两库各一表，COM_INIT_DB 切换后 SHOW TABLES 只列当前库；
// 语义应与 SQL 层 USE 完全一致。
func TestD2InitDBSwitch(t *testing.T) {
	addr := startProtoServer(t)
	c, err := Dial(addr, "root", "x")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })

	if _, _, err := c.Query("CREATE DATABASE d2a"); err != nil {
		t.Fatalf("create d2a: %v", err)
	}
	if _, _, err := c.Query("CREATE DATABASE d2b"); err != nil {
		t.Fatalf("create d2b: %v", err)
	}
	if _, _, err := c.Query("USE d2a"); err != nil {
		t.Fatalf("use d2a: %v", err)
	}
	if _, _, err := c.Query("CREATE TABLE ta (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create ta: %v", err)
	}
	if _, _, err := c.Query("USE d2b"); err != nil {
		t.Fatalf("use d2b: %v", err)
	}
	if _, _, err := c.Query("CREATE TABLE tb (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create tb: %v", err)
	}

	// 切回 d2a：协议层切换（模拟 mysql CLI `-D d2a`）。
	if resp := initDB(t, c, "d2a"); resp[0] != 0x00 {
		t.Fatalf("COM_INIT_DB(d2a): want OK, got 0x%02x %q", resp[0], errMessage(resp))
	}
	inA := tableSet(t, c)
	if !inA["ta"] || inA["tb"] {
		t.Fatalf("after COM_INIT_DB(d2a): want only ta, got %v", inA)
	}

	// 切到 d2b。
	if resp := initDB(t, c, "d2b"); resp[0] != 0x00 {
		t.Fatalf("COM_INIT_DB(d2b): want OK, got 0x%02x %q", resp[0], errMessage(resp))
	}
	inB := tableSet(t, c)
	if !inB["tb"] || inB["ta"] {
		t.Fatalf("after COM_INIT_DB(d2b): want only tb, got %v", inB)
	}

	// 跨库访问必须显式带库前缀（db.tbl），与当前库无关。
	if _, _, err := c.Query("SELECT COUNT(*) FROM d2a.ta"); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM d2a.ta: %v", err)
	}
	// 已知限制（不在本轮 D2 验收范围，D1/后续版本处理）：OpenXDB 的无前缀表名
	// 解析仍是全局名索引，d2b 下 SELECT ... FROM ta 会命中 d2a.ta 而非报错，
	// 与 MySQL「非限定名只在当前库解析」存在偏差。本轮 D2 已按库隔离的是
	// 建表归属与 SHOW TABLES 可见性（见本用例上半部分与 pkg/sql 用例）。
}

// TestD2InitDBUnknownDatabase 未知库必须返回 ERR（不得静默 OK），
// 且连接在错误后仍可继续使用。
func TestD2InitDBUnknownDatabase(t *testing.T) {
	addr := startProtoServer(t)
	c, err := Dial(addr, "root", "x")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })

	resp := initDB(t, c, "no_such_db_xyz")
	if resp[0] != 0xff {
		t.Fatalf("COM_INIT_DB(unknown): want ERR(0xff), got 0x%02x", resp[0])
	}
	if msg := errMessage(resp); msg == "" {
		t.Fatalf("COM_INIT_DB(unknown): empty error message")
	}
	// 错误不污染会话：后续查询正常。
	_, rows, err := c.Query("SELECT 1")
	if err != nil {
		t.Fatalf("SELECT 1 after failed COM_INIT_DB: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("SELECT 1 after failed COM_INIT_DB = %v", rows)
	}
}

// TestD2InitDBEmptyName 空库名（payload 无 body）按 MySQL 语义返回 OK 且不改库。
func TestD2InitDBEmptyName(t *testing.T) {
	addr := startProtoServer(t)
	c, err := Dial(addr, "root", "x")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })

	resp := initDB(t, c, "")
	if resp[0] != 0x00 {
		t.Fatalf("COM_INIT_DB(empty): want OK, got 0x%02x %q", resp[0], errMessage(resp))
	}
	// 会话仍可用。
	if _, _, err := c.Query("SELECT 1"); err != nil {
		t.Fatalf("SELECT 1 after empty COM_INIT_DB: %v", err)
	}
}
