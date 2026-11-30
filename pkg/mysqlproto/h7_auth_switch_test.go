package mysqlproto

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"encoding/pem"
	"net"
	"strings"
	"testing"
)

// H7 认证回归：服务端必须以 AuthSwitchRequest(0xfe + 插件名 + challenge)
// 重新索取凭据，而不是发 0x01 0x03（fast auth success，客户端会直接认为
// 认证结束，5.7/8.0 客户端均报 "Error in server handshake"）。
func TestH7AuthSwitchRequestShape(t *testing.T) {
	srv := &MySQLServer{verify: func(string, string) bool { return true }}
	scramble, err := genScramble()
	if err != nil {
		t.Fatalf("genScramble: %v", err)
	}
	srvSide, cliSide := net.Pipe()
	c := &mysqlConn{pc: &packetConn{rw: srvSide}, scramble: scramble, secure: true}

	done := make(chan error, 1)
	go func() {
		done <- srv.authenticate(c, &handshakeResponse{username: "root", pluginName: authPlugin})
	}()

	cli := &packetConn{rw: cliSide}
	pkt, err := cli.readPacket()
	if err != nil {
		t.Fatalf("read auth switch: %v", err)
	}
	if len(pkt) == 0 || pkt[0] != 0xfe {
		t.Fatalf("auth switch must start with 0xfe, got %#x", pkt)
	}
	rest := pkt[1:]
	name, data, ok := strings.Cut(string(rest), "\x00")
	if !ok {
		t.Fatalf("auth switch missing plugin name terminator: %q", rest)
	}
	if name != authPlugin {
		t.Fatalf("auth switch plugin = %q, want %q", name, authPlugin)
	}
	if got := []byte(data); len(got) != len(scramble) {
		t.Fatalf("auth switch challenge len = %d, want %d", len(got), len(scramble))
	}
	// 客户端回空密码（0 长度包）→ verify 通过，流程结束。
	if err := cli.writePacket(nil); err != nil {
		t.Fatalf("write empty auth response: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("authenticate should accept empty password here: %v", err)
	}
}

// H7 认证回归：明文连接下客户端请求公钥（0x02），服务端下发 PEM 公钥，
// 客户端以 scramble 异或后 RSA 加密密码；服务端必须解密并还原明文再校验。
func TestH7AuthPublicKeyFlow(t *testing.T) {
	kp, err := newRSAKeyPair()
	if err != nil {
		t.Fatalf("newRSAKeyPair: %v", err)
	}
	const want = "s3cret!"
	var gotUser, gotPwd string
	srv := &MySQLServer{
		rsa: kp,
		verify: func(u, p string) bool {
			gotUser, gotPwd = u, p
			return u == "root" && p == want
		},
	}
	scramble, err := genScramble()
	if err != nil {
		t.Fatalf("genScramble: %v", err)
	}
	srvSide, cliSide := net.Pipe()
	c := &mysqlConn{pc: &packetConn{rw: srvSide}, scramble: scramble}

	done := make(chan error, 1)
	go func() {
		done <- srv.authenticate(c, &handshakeResponse{username: "root", pluginName: authPlugin})
	}()

	cli := &packetConn{rw: cliSide}
	if _, err := cli.readPacket(); err != nil { // auth switch
		t.Fatalf("read auth switch: %v", err)
	}
	if err := cli.writePacket([]byte{0x02}); err != nil { // request public key
		t.Fatalf("write public key request: %v", err)
	}
	pemPkt, err := cli.readPacket()
	if err != nil {
		t.Fatalf("read public key: %v", err)
	}
	if len(pemPkt) == 0 || pemPkt[0] != 0x01 {
		t.Fatalf("public key packet must start with 0x01, got %#x", pemPkt)
	}
	blk, _ := pem.Decode(pemPkt[1:])
	if blk == nil {
		t.Fatal("public key packet is not valid PEM")
	}
	pubAny, err := x509.ParsePKIXPublicKey(blk.Bytes)
	if err != nil {
		t.Fatalf("parse public key: %v", err)
	}
	pub, ok := pubAny.(*rsa.PublicKey)
	if !ok {
		t.Fatal("public key is not RSA")
	}

	// 客户端侧：密码 + NUL，与 challenge 逐字节异或后 RSA-OAEP(SHA1) 加密。
	plain := append([]byte(want), 0)
	xored := make([]byte, len(plain))
	for i, b := range plain {
		xored[i] = b ^ scramble[i%20]
	}
	ct, err := rsa.EncryptOAEP(sha1.New(), rand.Reader, pub, xored, nil)
	if err != nil {
		t.Fatalf("encrypt password: %v", err)
	}
	if err := cli.writePacket(ct); err != nil {
		t.Fatalf("write encrypted password: %v", err)
	}

	if err := <-done; err != nil {
		t.Fatalf("authenticate with correct password failed: %v", err)
	}
	if gotUser != "root" || gotPwd != want {
		t.Fatalf("verifier saw user=%q pwd=%q, want root/%q", gotUser, gotPwd, want)
	}
}

// H7 认证回归：密码错误必须被拒（且不得因解密/异或缺陷误放行）。
func TestH7AuthWrongPasswordRejected(t *testing.T) {
	kp, err := newRSAKeyPair()
	if err != nil {
		t.Fatalf("newRSAKeyPair: %v", err)
	}
	srv := &MySQLServer{rsa: kp, verify: func(u, p string) bool { return u == "root" && p == "right" }}
	scramble, err := genScramble()
	if err != nil {
		t.Fatalf("genScramble: %v", err)
	}
	srvSide, cliSide := net.Pipe()
	c := &mysqlConn{pc: &packetConn{rw: srvSide}, scramble: scramble}

	done := make(chan error, 1)
	go func() {
		done <- srv.authenticate(c, &handshakeResponse{username: "root", pluginName: authPlugin})
	}()

	cli := &packetConn{rw: cliSide}
	if _, err := cli.readPacket(); err != nil {
		t.Fatalf("read auth switch: %v", err)
	}
	if err := cli.writePacket([]byte{0x02}); err != nil {
		t.Fatalf("write public key request: %v", err)
	}
	pemPkt, err := cli.readPacket()
	if err != nil {
		t.Fatalf("read public key: %v", err)
	}
	blk, _ := pem.Decode(pemPkt[1:])
	if blk == nil {
		t.Fatal("public key packet is not valid PEM")
	}
	pubAny, err := x509.ParsePKIXPublicKey(blk.Bytes)
	if err != nil {
		t.Fatalf("parse public key: %v", err)
	}
	pub := pubAny.(*rsa.PublicKey)

	plain := append([]byte("wrong"), 0)
	xored := make([]byte, len(plain))
	for i, b := range plain {
		xored[i] = b ^ scramble[i%20]
	}
	ct, err := rsa.EncryptOAEP(sha1.New(), rand.Reader, pub, xored, nil)
	if err != nil {
		t.Fatalf("encrypt password: %v", err)
	}
	if err := cli.writePacket(ct); err != nil {
		t.Fatalf("write encrypted password: %v", err)
	}

	err = <-done
	if err == nil {
		t.Fatal("wrong password must be rejected")
	}
	if !strings.Contains(err.Error(), "access denied") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// H7 security regression: plaintext password on an insecure conn must be rejected
// (caching_sha2_password requires RSA-encrypted password unless the conn is TLS).
func TestH7PlaintextPasswordRejectedOnInsecureConn(t *testing.T) {
	srv := &MySQLServer{verify: func(u, p string) bool { return u == "root" && p == "secret" }}
	scramble, err := genScramble()
	if err != nil {
		t.Fatalf("genScramble: %v", err)
	}
	srvSide, cliSide := net.Pipe()
	c := &mysqlConn{pc: &packetConn{rw: srvSide}, scramble: scramble} // secure=false

	done := make(chan error, 1)
	go func() {
		done <- srv.authenticate(c, &handshakeResponse{username: "root", pluginName: authPlugin})
	}()

	cli := &packetConn{rw: cliSide}
	if _, err := cli.readPacket(); err != nil { // auth switch
		t.Fatalf("read auth switch: %v", err)
	}
	if err := cli.writePacket(append([]byte("secret"), 0)); err != nil {
		t.Fatalf("write plaintext password: %v", err)
	}
	err = <-done
	if err == nil {
		t.Fatal("plaintext password on insecure connection must be rejected")
	}
	if !strings.Contains(err.Error(), "access denied") {
		t.Fatalf("unexpected error: %v", err)
	}
}