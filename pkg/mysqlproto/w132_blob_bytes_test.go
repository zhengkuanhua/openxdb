package mysqlproto

import (
	"bytes"
	"testing"

	"github.com/zhengkuanhua/openxdb/pkg/sql"
)

// v2.3.0 W13-2（TC-REG-003 转正）：BLOB 在协议层按原始字节下发。
//
// 内部仍以大写 hex 文本承载（"78797A"），但文本/二进制结果集都必须发送真实字节，
// 否则 MySQL 客户端会把 hex 串当成内容（'xyz' 读回变 '78797A'）。二进制载荷
// 无法安全转文本时保留 hex 文本，避免不可逆损伤。
func TestW132BlobProtocolRawBytes(t *testing.T) {
	plain := sql.Value{Kind: "BLOB", S: "78797A"} // 普通字符串 'xyz' 落库后的内部表示
	if got := plain.Bytes(); !bytes.Equal(got, []byte("xyz")) {
		t.Fatalf("Bytes() = %x, want %x", got, []byte("xyz"))
	}

	// 文本协议：行内是 lenenc 字符串 "xyz"
	p := textRow([][]byte{plain.Bytes()})
	want := []byte{0x03, 'x', 'y', 'z'}
	if !bytes.Equal(p, want) {
		t.Fatalf("textRow = %x, want %x", p, want)
	}

	// 二进制协议：header 0x00 + null bitmap 0x00 + lenenc "xyz"
	bp := binaryRow([]sql.Value{plain})
	wantBin := []byte{0x00, 0x00, 0x03, 'x', 'y', 'z'}
	if !bytes.Equal(bp, wantBin) {
		t.Fatalf("binaryRow = %x, want %x", bp, wantBin)
	}

	// 二进制载荷（0A1B）不可安全转文本 → 回落大写 hex，保证可逆。
	binary := sql.Value{Kind: "BLOB", S: "0A1B"}
	if got := binary.Bytes(); !bytes.Equal(got, []byte{0x0A, 0x1B}) {
		t.Fatalf("binary Bytes() = %x, want 0a1b", got)
	}
	if got := binary.OutputText(); got != "0A1B" {
		t.Fatalf("binary OutputText() = %q, want %q", got, "0A1B")
	}
}
