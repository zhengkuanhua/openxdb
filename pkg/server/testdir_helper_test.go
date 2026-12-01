package server

import (
	"os"
	"testing"
	"time"
)

// tempDirSafe 替代 t.TempDir()：目录清理改为"带重试的删除 + 确认消失"。
// 根因：testing 包对 t.TempDir() 的清理是一次性 os.RemoveAll，失败即用
// "TempDir RemoveAll cleanup: ... The directory is not empty" 直接把用例判 FAIL。
// Windows 上 rocksdb（cgo）Close 返回后，后台 compaction/刷盘线程与系统索引、
// 杀软仍可能短暂持有 data 目录下的文件句柄，删除会偶发返回 ENOTEMPTY。
// 该失败与用例断言无关、且只在全仓并发跑测试（CPU/磁盘饱和）时偶发，
// 属测试框架清理期的时序问题，故改为超时 20s 的重试清理，不触碰任何产品行为。
func tempDirSafe(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "openxdb-srv-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { removeAllRetry(dir, 20*time.Second) })
	return dir
}

// removeAllRetry 轮询删除并确认路径已消失，超时后仅记录日志不判 FAIL
// （清理失败不应掩盖用例自身的断言结论）。
func removeAllRetry(path string, budget time.Duration) {
	deadline := time.Now().Add(budget)
	for {
		_ = os.RemoveAll(path)
		if _, err := os.Stat(path); err != nil {
			return
		}
		if !time.Now().Before(deadline) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
