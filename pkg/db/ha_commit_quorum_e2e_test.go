package db_test

// v2.6.0 P2：多数派提交确认的接线端到端冒烟。
// 只验证"打开开关后真实写入链路不破、region 日志确实切到 v3"这两件最容易漏的事；
// 真正的多数派确认与未提交尾截断由 cluster/db 单测与本轮的三机验证覆盖。

import (
	"path/filepath"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/db"
	"github.com/zhengkuanhua/openxdb/pkg/replication"
)

// TestCommitQuorumEnableKeepsWritesWorking 开启 ha_commit_quorum 后：
// region 日志变为 v3、普通写入仍能提交并读回、关闭后开关状态归零。
func TestCommitQuorumEnableKeepsWritesWorking(t *testing.T) {
	d, _, _ := openNodeWithDir(t, "node-a")
	t.Cleanup(func() { _ = d.Close() })

	if d.CommitQuorumEnabled() {
		t.Fatalf("commit quorum must stay off by default (零回归)")
	}

	if err := d.SetCommitQuorum(true); err != nil {
		t.Fatalf("SetCommitQuorum(true): %v", err)
	}
	if !d.CommitQuorumEnabled() {
		t.Fatalf("CommitQuorumEnabled() = false after enable")
	}
	ver, err := replication.BinlogFileVersion(filepath.Join(d.Dir, db.RegionBinlogFile))
	if err != nil {
		t.Fatalf("BinlogFileVersion: %v", err)
	}
	if ver != replication.BinVersionTerm() {
		t.Fatalf("region binlog version = %d, want v%d", ver, replication.BinVersionTerm())
	}

	// 写路径：开关打开后 DDL / DML 都必须照常提交。
	mustSQL(t, d, "CREATE TABLE cq_t (id INT PRIMARY KEY, v INT)")
	for i := 1; i <= 5; i++ {
		mustSQL(t, d, "INSERT INTO cq_t VALUES ("+itoa(i)+", "+itoa(i*10)+")")
	}
	res, err := d.SQL.Execute("SELECT id FROM cq_t ORDER BY id")
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	if len(res.Rows) != 5 {
		t.Fatalf("rows = %d, want 5", len(res.Rows))
	}

	if err := d.SetCommitQuorum(false); err != nil {
		t.Fatalf("SetCommitQuorum(false): %v", err)
	}
	if d.CommitQuorumEnabled() {
		t.Fatalf("CommitQuorumEnabled() = true after disable")
	}
	// 关闭后既有 v3 文件应保持可读可写（不降级、不重建）。
	ver, err = replication.BinlogFileVersion(filepath.Join(d.Dir, db.RegionBinlogFile))
	if err != nil || ver != replication.BinVersionTerm() {
		t.Fatalf("after disable version = %d err=%v, want v%d", ver, err, replication.BinVersionTerm())
	}
	mustSQL(t, d, "INSERT INTO cq_t VALUES (6, 60)")
}

// itoa 避免为一行字符串拼接引入 strconv 依赖噪音。
func itoa(n int) string {
	if n < 10 {
		return string(rune('0' + n))
	}
	var buf [8]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
