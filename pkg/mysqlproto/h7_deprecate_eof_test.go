package mysqlproto

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
)

// H7 回归：CLIENT_DEPRECATE_EOF 协商与结果集收尾形态。
// 背景与结论（本机 MySQL 8.0.43 CLI 实测）：
//   - 服务端宣告该能力时，客户端要求"列定义后无 EOF、末尾以 0xfe OK 包收尾"；
//   - 服务端不宣告时，必须发经典形态（列定义后 EOF + 末尾 EOF）。
// 另：客户端请求但服务端未宣告的能力位必须清位（negotiateCaps），否则双方对
// 协议形态理解不一致，会出现 mysql -e 零输出（H7 缺陷）。
// 默认策略：不宣告 DEPRECATE_EOF（经典协议），可由 OPENXDB_WIRE_DEPRECATE_EOF=1 开启。

// TestH7ServerDefaultCapsNoDeprecateEOF 默认不宣告该能力位，且核心能力位未被误删。
func TestH7ServerDefaultCapsNoDeprecateEOF(t *testing.T) {
	if serverCapabilities&capDeprecateEOF != 0 {
		t.Fatalf("默认 serverCapabilities 不应宣告 capDeprecateEOF: 0x%08x", serverCapabilities)
	}
	for _, c := range []struct {
		name string
		bit  uint32
	}{
		{"capProtocol41", capProtocol41},
		{"capSecureConnection", capSecureConnection},
		{"capPluginAuth", capPluginAuth},
		{"capTransactions", capTransactions},
		{"capMultiResults", capMultiResults},
	} {
		if serverCapabilities&c.bit == 0 {
			t.Fatalf("serverCapabilities 缺少 %s: 0x%08x", c.name, serverCapabilities)
		}
	}
}

// TestH7NegotiateCapsDropsUnadvertised 未宣告的能力位在协商后必须被清位。
func TestH7NegotiateCapsDropsUnadvertised(t *testing.T) {
	got := negotiateCaps(capDeprecateEOF | capProtocol41 | capMultiStatements)
	if got&capDeprecateEOF != 0 {
		t.Fatalf("协商结果不应保留未宣告的 capDeprecateEOF: 0x%08x", got)
	}
	if got&capProtocol41 == 0 {
		t.Fatalf("协商结果应保留已宣告的 capProtocol41: 0x%08x", got)
	}
	if got&^serverCapabilities != 0 {
		t.Fatalf("协商结果含超出服务端宣告的能力位: 0x%08x", got)
	}
}

// TestH7HandshakeAuthPluginDataLen 握手包 auth-plugin-data-len 字段须为 len(scramble)+1。
func TestH7HandshakeAuthPluginDataLen(t *testing.T) {
	s := &MySQLServer{}
	scramble, err := genScramble()
	if err != nil {
		t.Fatalf("genScramble: %v", err)
	}
	p := s.handshakeV10(1, scramble)

	off := 1 // protocol version
	for off < len(p) && p[off] != 0 {
		off++ // server version
	}
	off++
	off += 4 // thread id
	off += 8 // auth-plugin-data-part-1
	off++    // filler
	low := binary.LittleEndian.Uint16(p[off : off+2])
	off += 2
	off++    // charset
	off += 2 // status
	high := binary.LittleEndian.Uint16(p[off : off+2])
	off += 2
	gotLen := int(p[off])

	caps := uint32(low) | uint32(high)<<16
	if caps != serverCapabilities {
		t.Fatalf("握手包 capability flags = 0x%08x, want 0x%08x", caps, serverCapabilities)
	}
	if want := len(scramble); gotLen != want {
		t.Fatalf("auth-plugin-data-len = %d, want %d（8 + 12 + 终止符）", gotLen, want)
	}
}

// TestH7EOFOrOKPacketShape 两种模式下的收尾包字节形态。
func TestH7EOFOrOKPacketShape(t *testing.T) {
	dep := &mysqlConn{autoCommit: true, clientCaps: capDeprecateEOF}
	if !dep.deprecateEOF() {
		t.Fatal("deprecateEOF() 应为 true")
	}
	p := dep.eofOrOKPacket()
	st := dep.status()
	want := []byte{0xfe, 0x00, 0x00, byte(st), byte(st >> 8), 0x00, 0x00}
	if !bytes.Equal(p, want) {
		t.Fatalf("deprecate 模式收尾包 = % x, want % x", p, want)
	}

	legacy := &mysqlConn{autoCommit: true}
	if legacy.deprecateEOF() {
		t.Fatal("未协商时 deprecateEOF() 应为 false")
	}
	lp := legacy.eofOrOKPacket()
	if len(lp) != 5 || lp[0] != 0xfe {
		t.Fatalf("传统模式收尾包 = % x, want 5 字节 0xfe EOF", lp)
	}
}

// TestH7TextResultSetNoEOFAfterColumns 端到端包序：
// deprecate 模式 → 列数、列定义、数据行、7 字节 OK（列定义后不得出现 EOF）；
// 传统模式 → 列数、列定义、EOF、数据行、EOF。
func TestH7TextResultSetNoEOFAfterColumns(t *testing.T) {
	rows := [][][]byte{{[]byte("1")}}

	// n 为预期包数：net.Pipe 无缓冲，读端少读一包会导致写端阻塞，故按包数精确读。
	readAll := func(t *testing.T, caps uint32, n int) [][]byte {
		t.Helper()
		srv, cli := net.Pipe()
		defer srv.Close()
		defer cli.Close()

		conn := &mysqlConn{pc: &packetConn{rw: srv}, autoCommit: true, clientCaps: caps}
		done := make(chan error, 1)
		go func() {
			done <- conn.writeResultSetTyped([]string{"1"}, nil, rows)
		}()

		rd := &packetConn{rw: cli}
		out := make([][]byte, 0, n)
		for i := 0; i < n; i++ {
			p, err := rd.readPacket()
			if err != nil {
				t.Fatalf("读第 %d 包失败: %v", i+1, err)
			}
			out = append(out, p)
		}
		if err := <-done; err != nil {
			t.Fatalf("writeResultSetTyped: %v", err)
		}
		return out
	}

	dep := readAll(t, capDeprecateEOF, 4)
	if len(dep) != 4 {
		t.Fatalf("deprecate 模式包数 = %d, want 4（列数/列定义/数据行/OK）: % x", len(dep), dep)
	}
	if dep[0][0] != 0x01 {
		t.Fatalf("首包应为列数 0x01，got % x", dep[0])
	}
	if dep[2][0] != 0x01 || !bytes.Equal(dep[2], []byte{0x01, '1'}) {
		t.Fatalf("第三包应为数据行 0x01 '1'（列定义后不得插 EOF），got % x", dep[2])
	}
	if len(dep[3]) != 7 || dep[3][0] != 0xfe {
		t.Fatalf("末包应为 7 字节 0xfe OK，got % x", dep[3])
	}

	legacy := readAll(t, 0, 5)
	if len(legacy) != 5 {
		t.Fatalf("传统模式包数 = %d, want 5（列数/列定义/EOF/数据行/EOF）: % x", len(legacy), legacy)
	}
	if legacy[2][0] != 0xfe || len(legacy[2]) != 5 {
		t.Fatalf("第三包应为 5 字节 EOF，got % x", legacy[2])
	}
}
