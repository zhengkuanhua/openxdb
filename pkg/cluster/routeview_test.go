package cluster

// v2.6.0 A-6：归属视图拉取的超时保护回归用例。
//
// 现场缺陷（20261217 15:07-15:35 三机真机）：node-b 隔离恢复、网络已通的情况下，
// 三端 SQL 全部卡死，任何 count 查询都要挂到客户端 45s 超时，只有重启进程才恢复。
// 根因是 requestRouteView 只有 dial 超时，writeFrame/readFrame 没有 deadline：对端
// accept 之后不回包时调用方会永久阻塞；而视图自愈是在 balanceMu 内被调用的，锁一旦
// 永久持有，所有需要该锁的 SQL 路径就全部排队挂死。
//
// 本用例起一个"只 accept 不回包"的服务端，要求 FetchRouteView 在有限时间内返回错误，
// 而不是把调用方永久挂住。

import (
	"net"
	"testing"
	"time"
)

func TestFetchRouteViewHonoursDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	block := make(chan struct{})
	defer close(block)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			// 故意不读不写：模拟"对端 accept 之后被长任务占住、不回包"。
			go func(c net.Conn) {
				defer c.Close()
				<-block
			}(c)
		}
	}()

	m := NewManager("node-a")
	m.mu.Lock()
	m.nodes["node-b"] = &NodeInfo{ID: "node-b", Addr: ln.Addr().String(), State: StateUp}
	m.mu.Unlock()

	start := time.Now()
	if _, err := m.FetchRouteView("node-b"); err == nil {
		t.Fatalf("expected timeout error, got nil")
	}
	elapsed := time.Since(start)
	// 留足调度余量：只要不是"永久阻塞"，落在 2 倍超时内即可。
	if elapsed > 2*routeViewFetchTimeout {
		t.Fatalf("FetchRouteView blocked for %v, want <= %v (deadline not enforced)",
			elapsed, 2*routeViewFetchTimeout)
	}
	if elapsed < routeViewFetchTimeout/2 {
		t.Fatalf("FetchRouteView returned too early (%v), want about %v",
			elapsed, routeViewFetchTimeout)
	}
}
