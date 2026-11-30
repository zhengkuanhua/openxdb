package mysqlproto

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"encoding/pem"
	"fmt"
)

// caching_sha2_password 认证流程：
//
//	握手声明插件为 caching_sha2_password。客户端 fast-auth 需要服务端保存
//	无盐 SHA-256(password)，而引擎用户目录为加盐 SHA-256（不可推导），故
//	fast-auth 一律判定不可验证 → 发送 AuthSwitchRequest(0xfe + 插件名 +
//	新 challenge) 要求客户端按 full auth 重新提交。
//	full auth 两条路径（按客户端能力自动选择）：
//	  1. TLS 连接：客户端直接发送明文密码 → Engine.AuthenticateUser 校验；
//	  2. 明文连接：客户端请求 RSA 公钥（0x02）→ 服务端下发 PEM 公钥 →
//	     客户端经 scramble 异或后 RSA 加密密码 → 服务端解密并异或还原 → 校验。
//	两种填充（OAEP-SHA1 / PKCS1v15）均尝试，兼容各客户端实现差异。

// sha256 在 fast-auth 计算中需要，但服务端不持有原始密码哈希；
// 此处保留 sha1 import 避免误用（native 协议不支持时提示清晰错误）。

// rsaKeyPair 每次服务启动生成一次临时 RSA 密钥（2048 位）。
type rsaKeyPair struct {
	priv *rsa.PrivateKey
	pem  []byte // PEM 公钥（含结尾 0）
}

// newRSAKeyPair 生成 RSA 密钥对并编码公钥。
func newRSAKeyPair() (*rsaKeyPair, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	if err != nil {
		return nil, err
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	pemBytes = append(pemBytes, 0) // MySQL 协议公钥包以 0x00 结尾
	return &rsaKeyPair{priv: priv, pem: pemBytes}, nil
}

// decryptPassword 解密客户端 RSA 加密的明文密码（先试 OAEP-SHA1，再试 PKCS1v15）。
func (k *rsaKeyPair) decryptPassword(ct []byte) ([]byte, error) {
	if k == nil || k.priv == nil {
		return nil, fmt.Errorf("mysqlproto: no RSA key configured")
	}
	plain, err := rsa.DecryptOAEP(sha1.New(), rand.Reader, k.priv, ct, nil)
	if err == nil {
		return plain, nil
	}
	plain, err = rsa.DecryptPKCS1v15(rand.Reader, k.priv, ct)
	if err != nil {
		return nil, fmt.Errorf("mysqlproto: RSA decrypt password failed")
	}
	return plain, nil
}

// decryptPasswordWithScramble 在纯解密基础上还原 caching_sha2_password 的
// scramble 异或：客户端加密前把密码与 challenge 逐字节异或，服务端解密后
// 必须再异或一次才能得到明文（H7 修复：此前缺失该步骤，--auth 恒失败）。
func (k *rsaKeyPair) decryptPasswordWithScramble(ct, scramble []byte) ([]byte, error) {
	plain, err := k.decryptPassword(ct)
	if err != nil {
		return nil, err
	}
	sc := scramble
	if len(sc) > 20 {
		sc = sc[:20]
	}
	if len(sc) == 0 {
		return plain, nil
	}
	out := make([]byte, len(plain))
	for i := range plain {
		out[i] = plain[i] ^ sc[i%len(sc)]
	}
	return out, nil
}

// authenticate 完成 caching_sha2_password 认证：经 AuthSwitch 要求客户端
// 重新提交凭据，走 full auth 并用 verifier 校验明文密码。返回错误时调用方发送 ERR。
//
// H7 修复要点：握手响应中的 authResp 是 scrambling 摘要，服务端无法校验；
// 必须发 AuthSwitchRequest(0xfe + 插件名 + 新 challenge) 让客户端重算，
// 再由客户端选择"请求公钥"或"TLS 明文"路径回传。此前误发 0x01 0x03
// （fast auth success），客户端直接认为认证结束，导致 5.7/8.0 客户端
// 报 "Error in server handshake"，--auth 模式实际不可用。
//
// verify 由装配方注入（main 传入 Engine.AuthenticateUser 或免鉴权放行）。
func (s *MySQLServer) authenticate(c *mysqlConn, hr *handshakeResponse) error {
	// 免鉴权模式（verify 未装配）：直接返回 OK，不发起 AuthSwitch。
	// 否则客户端会一直等待凭据挑战，连接挂起。
	if s.verify == nil {
		return c.pc.writePacket(okPacket(0, 0, c.status()))
	}
	scramble := c.scramble
	if len(scramble) < 20 {
		fresh, err := genScramble()
		if err != nil {
			return err
		}
		scramble = fresh
	}

	// 1) AuthSwitchRequest：切换/重发 caching_sha2_password challenge。
	sw := make([]byte, 0, 2+len(authPlugin)+len(scramble))
	sw = append(sw, 0xfe)
	sw = append(sw, authPlugin...)
	sw = append(sw, 0)
	sw = append(sw, scramble...) // 含结尾 0，共 21 字节
	if err := c.pc.writePacket(sw); err != nil {
		return err
	}

	// 2) 客户端凭据：0x02 = 请求公钥；空包 = 空密码；其它 = 明文（TLS）。
	resp, err := c.pc.readPacket()
	if err != nil {
		return err
	}
	// 诊断：客户端对 AuthSwitch 的应答形态（0x02=请求公钥 / 明文 / native 摘要）。
	if s.Logf != nil {
		n := len(resp)
		if n > 24 {
			n = 24
		}
		s.Logf("mysql auth: user=%s client-plugin=%s switch-resp len=%d head=%x",
			hr.username, hr.pluginName, len(resp), resp[:n])
	}
	var plain []byte
	if len(resp) == 1 && resp[0] == 0x02 {
		if s.rsa == nil {
			return fmt.Errorf("mysqlproto: RSA public key not available")
		}
		pkt := make([]byte, 0, len(s.rsa.pem)+1)
		pkt = append(pkt, 0x01) // AuthMoreData
		pkt = append(pkt, s.rsa.pem...)
		if err := c.pc.writePacket(pkt); err != nil {
			return err
		}
		ct, err := c.pc.readPacket()
		if err != nil {
			return err
		}
		plain, err = s.rsa.decryptPasswordWithScramble(ct, scramble)
		if err != nil {
			return err
		}
	} else {
		// 明文连接不接受明文密码（caching_sha2_password 协议要求非安全连接
		// 经 RSA 公钥加密）；仅 TLS 安全连接允许直接回传明文。
		if !c.secure {
			return fmt.Errorf("access denied for user '%s' (insecure connection requires RSA public key auth)", hr.username)
		}
		plain = resp
	}
	// 去除尾部 0x00（明文密码终止符）。
	if n := len(plain); n > 0 && plain[n-1] == 0 {
		plain = plain[:n-1]
	}
	if !s.verify(hr.username, string(plain)) {
		return fmt.Errorf("access denied for user '%s'", hr.username)
	}
	return nil
}

// verifyFn 认证校验函数签名：用户 + 明文密码 → 是否通过。
type verifyFn func(user, password string) bool
