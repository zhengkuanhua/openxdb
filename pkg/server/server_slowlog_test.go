package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zhengkuanhua/openxdb/pkg/db"
)

// waitSlowLogContains 轮询等待慢查询落盘文件中出现 needle（deadline 15s）。
// 根因：慢日志落盘是执行路径上的副作用（打开/追加/关闭文件），全仓高并发
// 跑测试时 I/O 抖动会拉长写入可见时间，"写完之后紧邻一次 os.ReadFile"的
// 一次性断言会偶发读到空文件或旧内容，即 TestM13ServerSlowQueryView 的既有
// flaky 表现（单跑恒 PASS、整包偶发失败）。此处只把观测改为带超时轮询收敛，
// 不改动慢日志产品侧写入语义。
func waitSlowLogContains(t *testing.T, path, needle string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var last string
	for {
		if b, err := os.ReadFile(path); err == nil {
			last = string(b)
			if strings.Contains(last, needle) {
				return last
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("slow.log 未在 15s 内出现 %q，最后内容: %q", needle, last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitSlowQueryViewContains 轮询 SHOW SLOWQUERIES 直到包含 needle（deadline 15s），
// 与落盘观测同理：内存环形记录的就绪时机在高负载下同样会被拉长。
func waitSlowQueryViewContains(t *testing.T, s *Server, needle string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var last string
	for {
		last = mustResp(t, s, "SHOW SLOWQUERIES")
		if strings.Contains(last, needle) {
			return last
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("SHOW SLOWQUERIES 未在 15s 内出现 %q，最后输出: %q", needle, last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// newTestSQLServer 装配 SQL 引擎的测试服务器（模拟 cmd start 装配：
// s.SQL = d.SQL，慢查询落盘路径可后续 SetSlowLog 指定）。
func newTestSQLServer(t *testing.T) (*Server, func()) {
	t.Helper()
	dir := tempDirSafe(t)
	if err := db.Init(dir); err != nil {
		t.Fatalf("db.Init: %v", err)
	}
	d, err := db.Open(dir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	s := New(d.Txn)
	s.SQL = d.SQL
	return s, func() { _ = d.Close() }
}

// TestM13ServerSlowQueryView 经 server 行协议：SET 阈值即时生效、
// SHOW SLOWQUERIES 查看内存记录、slow.log 落盘内容。
func TestM13ServerSlowQueryView(t *testing.T) {
	s, closeFn := newTestSQLServer(t)
	defer closeFn()

	logPath := filepath.Join(tempDirSafe(t), "slow.log")
	mustResp(t, s, "CREATE TABLE big (id INT PRIMARY KEY, name TEXT)")
	// 造 500 行数据，保证 SELECT 跨阈值
	// （v1.16.0 C6 共享快照使 200 行全表扫描降至 ~1ms 阈值临界，偶发不记录，
	// 抬高数据量使慢查询判定稳定）。
	vals := make([]string, 500)
	for i := range vals {
		vals[i] = fmt.Sprintf("(%d, 'x')", i)
	}
	mustResp(t, s, "INSERT INTO big VALUES "+strings.Join(vals, ", "))
	s.SQL.SetSlowLog(logPath, true) // 模拟服务启动装配落盘路径
	mustResp(t, s, "SET slow_query_threshold = 1")
	mustResp(t, s, "SET slow_query_log = on")
	if !s.SQL.SlowLogEnabled() {
		t.Fatal("slow log not enabled via SET")
	}

	if got := mustResp(t, s, "SELECT * FROM big"); strings.Contains(got, "ERR") {
		t.Fatalf("SELECT failed: %q", got)
	}

	out := waitSlowQueryViewContains(t, s, "SELECT * FROM big")
	if !strings.Contains(out, "root") {
		t.Fatalf("SHOW SLOWQUERIES missing record: %q", out)
	}

	waitSlowLogContains(t, logPath, "SELECT * FROM big")
}

// TestM13ServerSlowQueryDisable SET slow_query_log = off 停止落盘（内存仍可查）。
func TestM13ServerSlowQueryDisable(t *testing.T) {
	s, closeFn := newTestSQLServer(t)
	defer closeFn()

	logPath := filepath.Join(tempDirSafe(t), "slow.log")
	mustResp(t, s, "CREATE TABLE big (id INT PRIMARY KEY, name TEXT)")
	vals := make([]string, 500)
	for i := range vals {
		vals[i] = fmt.Sprintf("(%d, 'x')", i)
	}
	mustResp(t, s, "INSERT INTO big VALUES "+strings.Join(vals, ", "))
	s.SQL.SetSlowLog(logPath, true)
	mustResp(t, s, "SET slow_query_threshold = 1")

	mustResp(t, s, "SELECT * FROM big")
	data1, _ := os.ReadFile(logPath)
	if !strings.Contains(string(data1), "SELECT * FROM big") {
		t.Fatalf("first entry missing: %q", string(data1))
	}

	mustResp(t, s, "SET slow_query_log = off")
	mustResp(t, s, "SELECT * FROM big")
	data2, _ := os.ReadFile(logPath)
	if strings.Count(string(data2), "SELECT * FROM big") != 1 {
		t.Fatalf("slow log should stop after off: %q", string(data2))
	}
}
