package mysqlproto

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"net"
	"sync/atomic"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// bufConn 全量对话边界读覆层：读路径经 bufio.Reader 缓冲，减少逐字节
// 系统调用（packetConn.readPacket 的 io.ReadFull 均走此缓冲）；写路径
// 仍直接写底层 conn，避免引入 Flush 时序风险。
type bufConn struct {
	net.Conn
	r *bufio.Reader
}

// Read 从缓冲读取（覆写内嵌 net.Conn 的 Read）。
func (c *bufConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// bufReadSize 读缓冲大小：64KiB 覆盖典型协议包（最大 16MB-1 的分片重组
// 由 packetConn 循环处理，此处仅降低 syscall 频次）。
const bufReadSize = 64 << 10

// MySQLServer MySQL wire protocol 服务端：与行协议（pkg/server）独立监听，
// 共享同一 SQL 引擎与会话模型。
type MySQLServer struct {
	engine *sql.Engine

	// tlsConfig 非 nil 时监听层强制 TLS（客户端需 ssl-mode=REQUIRED）；
	// 明文连接走 RSA 公钥加密密码路径，同样安全。
	tlsConfig *tls.Config

	// verify 认证校验（user, password → 是否通过）。
	// 未设置时放行所有连接（与行协议默认无鉴权一致，执行身份 root）。
	verify verifyFn

	rsa *rsaKeyPair

	connID atomic.Uint32

	// Logf 连接级日志出口（nil 时静默）。
	Logf func(format string, a ...any)
}

// New 创建 MySQL 协议服务器。
func New(engine *sql.Engine) *MySQLServer {
	s := &MySQLServer{engine: engine}
	if rsa, err := newRSAKeyPair(); err == nil {
		s.rsa = rsa
	}
	return s
}

// SetVerify 装配认证校验函数（main 注入 Engine.AuthenticateUser）。
func (s *MySQLServer) SetVerify(fn verifyFn) { s.verify = fn }

// SetTLS 装配监听层 TLS 配置。
func (s *MySQLServer) SetTLS(cfg *tls.Config) { s.tlsConfig = cfg }

// Serve 监听 addr 并提供 MySQL 协议服务，直至监听器关闭。
func (s *MySQLServer) Serve(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.ServeListener(ln)
}

// ServeListener 在既有监听器上提供 MySQL 协议服务（测试用随机端口）。
func (s *MySQLServer) ServeListener(ln net.Listener) error {
	if s.tlsConfig != nil {
		ln = tls.NewListener(ln, s.tlsConfig)
	}
	defer ln.Close()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go s.handleConn(conn)
	}
}

// handleConn 处理单个 MySQL 连接：握手 → 认证 → 命令循环。
func (s *MySQLServer) handleConn(conn net.Conn) {
	defer conn.Close()
	// 安全连接判定：监听层由 tls.NewListener 包装时，连接已是 *tls.Conn。
	// 只有安全连接才允许客户端以明文回传密码（caching_sha2 协议），
	// 明文连接必须走 RSA 公钥路径。
	_, secure := conn.(*tls.Conn)
	// P1-A 全量对话边界 bufio 读覆层：握手/命令/载荷读取全部经缓冲。
	conn = &bufConn{Conn: conn, r: bufio.NewReaderSize(conn, bufReadSize)}
	pc := &packetConn{rw: conn}
	id := s.connID.Add(1)
	scramble, err := genScramble()
	if err != nil {
		return
	}
	if err := pc.writePacket(s.handshakeV10(id, scramble)); err != nil {
		return
	}
	payload, err := pc.readPacket()
	if err != nil {
		return
	}
	hr, err := parseHandshakeResponse(payload)
	if err != nil {
		_ = pc.writePacket(errPacket(err))
		return
	}
	if hr.capability&capProtocol41 == 0 {
		_ = pc.writePacket(errPacket(fmt.Errorf("OpenXDB: client must support protocol 4.1+")))
		return
	}
	user := "root"
	if s.verify != nil {
		if err := s.authenticate(&mysqlConn{pc: pc, scramble: scramble, secure: secure}, hr); err != nil {
			_ = pc.writePacket(errPacket(err))
			if s.Logf != nil {
				s.Logf("mysql auth failed: user=%s err=%v", hr.username, err)
			}
			return
		}
		user = hr.username
		if err := pc.writePacket(okPacket(0, 0, statusAutocommit)); err != nil {
			return
		}
	} else {
		if err := pc.writePacket(okPacket(0, 0, statusAutocommit)); err != nil {
			return
		}
	}
	c := &mysqlConn{
		pc:         pc,
		engine:     s.engine,
		user:       user,
		sess:       s.engine.NewSession(),
		stmts:      map[uint32]string{},
		stmtTypes:  map[uint32][]byte{},
		longData:   map[uint32]map[uint16][]byte{},
		autoCommit: true,
		clientCaps: negotiateCaps(hr.capability),
		srv:        s,
	}
	if err := c.serveCommands(); err != nil {
		if s.Logf != nil {
			s.Logf("mysql conn %d closed: %v", id, err)
		}
	}
}
