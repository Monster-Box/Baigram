package mtp

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1" //nolint:gosec // mtproto用sha1
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
)

// aes-ige infinite garble extension use by握手和消息
// 握手时加解密server_DH_inner_data client_DH_inner_data
// 消息体在算出 msg_key之后也走这个
// C_i = E(P_i xor C_{i-1}) xor P_{i-1}
// P_i = D(C_i xor P_{i-1}) xor C_{i-1}
type IGE struct {
	block cipher.Block
}

// 确保key为32字节
func NewIGE(key []byte) (*IGE, error) {
	if len(key) != 32 { //判定
		return nil, fmt.Errorf("aes-ige: key must be 32 bytes, got %d", len(key)) //回nil
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return &IGE{block: block}, nil
}

// data必须是16的倍数 iv 32字节 前16 后16
func (a *IGE) EncryptIGE(data, iv []byte) ([]byte, error) {
	result := make([]byte, len(data))
	copy(result, data)
	if err := a.EncryptIGEInPlace(result, iv); err != nil {
		return nil, err
	}
	return result, nil
}

// EncryptIGEInPlace encrypts data in place, allocating nothing per block.
func (a *IGE) EncryptIGEInPlace(data, iv []byte) error {
	blockSize := aes.BlockSize
	if len(data)%blockSize != 0 {
		return fmt.Errorf("aes-ige: data length %d not multiple of %d", len(data), blockSize)
	}
	if len(iv) != 2*blockSize {
		return fmt.Errorf("aes-ige: iv must be %d bytes, got %d", 2*blockSize, len(iv))
	}

	previousCipher := iv[:blockSize]
	var previousPlain [aes.BlockSize]byte
	copy(previousPlain[:], iv[blockSize:])
	for offset := 0; offset < len(data); offset += blockSize {
		current := data[offset : offset+blockSize]
		var currentPlain [aes.BlockSize]byte
		copy(currentPlain[:], current)
		for i := range current {
			current[i] ^= previousCipher[i]
		}
		a.block.Encrypt(current, current)
		for i := range current {
			current[i] ^= previousPlain[i]
		}
		previousCipher = current
		previousPlain = currentPlain
	}
	return nil
}

// 解密参数同加密
func (a *IGE) DecryptIGE(data, iv []byte) ([]byte, error) {
	result := make([]byte, len(data))
	copy(result, data)
	if err := a.DecryptIGEInPlace(result, iv); err != nil {
		return nil, err
	}
	return result, nil
}

// DecryptIGEInPlace decrypts data in place, allocating nothing per block.
func (a *IGE) DecryptIGEInPlace(data, iv []byte) error {
	blockSize := aes.BlockSize
	if len(data)%blockSize != 0 {
		return fmt.Errorf("aes-ige: data length %d not multiple of %d", len(data), blockSize)
	}
	if len(iv) != 2*blockSize {
		return fmt.Errorf("aes-ige: iv must be %d bytes, got %d", 2*blockSize, len(iv))
	}

	var previousCipher [aes.BlockSize]byte
	copy(previousCipher[:], iv[:blockSize])
	var previousPlain [aes.BlockSize]byte
	copy(previousPlain[:], iv[blockSize:])
	for offset := 0; offset < len(data); offset += blockSize {
		current := data[offset : offset+blockSize]
		var cipherBlock [aes.BlockSize]byte
		copy(cipherBlock[:], current)
		for i := range current {
			current[i] ^= previousPlain[i]
		}
		a.block.Decrypt(current, current)
		for i := range current {
			current[i] ^= previousCipher[i]
		}
		copy(previousPlain[:], current)
		previousCipher = cipherBlock
	}
	return nil
}

//hash

// sha256摘要
func SHA256Sum(data []byte) []byte {
	h := sha256.Sum256(data)
	return h[:]
}

// sha1摘要
func SHA1Sum(data []byte) []byte {
	h := sha1.Sum(data)
	return h[:]
}

// 流式sha256
func SHA256() hashWrapper { return sha256.New() }

// 包一层hash.Hash
type hashWrapper interface {
	Write(p []byte) (n int, err error)
	Sum(b []byte) []byte
	Reset()
	Size() int
	BlockSize() int
}

//rsa 裸运算没有pkcs padding

// 裸 rsa 解密 m = c^d mod n
// 结果固定 256 字节 大端，左边补0
// req_DH_params 里encrypted_data = key^e mod n
func RSADecrypt(priv *rsa.PrivateKey, c []byte) []byte {
	m := new(big.Int).Exp(new(big.Int).SetBytes(c), priv.D, priv.N)
	out := make([]byte, 256)
	mb := m.Bytes()
	copy(out[256-len(mb):], mb)
	return out
}

// dh 参数 2048bit
// 所有客户端共用
var DH2048P = func() *big.Int {
	p, _ := new(big.Int).SetString(
		"c71caeb9c6b1c9048e6c522f70f13f73980d40238e3e21c14934d037563d930f"+
			"48198a0aa7c14058229493d22530f4dbfa336f6e0ac925139543aed44cce7c37"+
			"20fd51f69458705ac68cd4fe6b6b13abdc9746512969328454f18faf8c595f64"+
			"2477fe96bb2a941d5bcd1d4ac8cc49880708fa9b378e3c4f3a9060bee67cf9a4"+
			"a4a695811051907e162753b56b0f6b410dba74d8a84b2a14b3144e0ef1284754"+
			"fd17ed950d5965b4b9dd46582db1178d169c6bc465b0d6ff9ca3928fef5b9ae4"+
			"e418fc15e83ebea0f87fa9ff5eed70050ded2849f47bf959d956850ce929851f"+
			"0d8115f635b105ee2e4e15d04b2454bf6f4fadf034b10403119cd8e3b92fcc5b", 16)
	return p
}()

// g = 3 不是 2
var DH2048G = big.NewInt(3)

// prime 大端字节
func PrimeBytes() []byte { return DH2048P.Bytes() }

//pq 生成 30bit 素数

// 生成两个 ~30bit 素数 p q 和乘积 pq
// 每次 req_pq 都新生成一对
// 返回大端字节
func NewPQ() (pq, p, q []byte, err error) {
	pInt, err := rand.Prime(rand.Reader, 30)
	if err != nil {
		return nil, nil, nil, err
	}
	qInt, err := rand.Prime(rand.Reader, 30)
	if err != nil {
		return nil, nil, nil, err
	}
	pqInt := new(big.Int).Mul(pInt, qInt)
	return pqInt.Bytes(), pInt.Bytes(), qInt.Bytes(), nil
}

//nonce

// n字节随机数
func RandBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

//bytes or string base

// 按 mtproto wire 格式写 bytes or string
// 短格式 len<=253 1 字节长度 + data + 0-3 padding
// 长格式 len>253 0xfe + 3 字节小端长度 + data + 0-3 padding
func PutBytes(dst, v []byte) []byte {
	l := len(v)
	if l <= 253 {
		dst = append(dst, byte(l))
		dst = append(dst, v...)
		return append(dst, make([]byte, (4-((1+l)%4))%4)...)
	}
	dst = append(dst, 254, byte(l), byte(l>>8), byte(l>>16))
	dst = append(dst, v...)
	return append(dst, make([]byte, (4-((l+4)%4))%4)...)
}

// 字符串版本
func PutString(dst []byte, s string) []byte {
	return PutBytes(dst, []byte(s))
}

//rsa 公钥 fingerprint

// sha1(tl_serialize(rsa_public_key{n,e}))[12:20] 小端 int64
// 跟 gotd 和 gramjs 一致
func KeyFingerprint(pub *rsa.PublicKey) int64 {
	buf := PutBytes(nil, pub.N.Bytes())
	buf = PutBytes(buf, big.NewInt(int64(pub.E)).Bytes())
	sum := sha1.Sum(buf)
	return int64(binary.LittleEndian.Uint64(sum[12:20]))
}

//int128 int256转换

// 16字节转定长数组
func AsInt128(b []byte) [16]byte {
	var v [16]byte
	copy(v[:], b)
	return v
}

// 32字节转定长数组
func AsInt256(b []byte) [32]byte {
	var v [32]byte
	copy(v[:], b)
	return v
}

//错误哨兵

var (
	ErrShortBuffer  = errors.New("mtp: short buffer")
	ErrBadNonce     = errors.New("mtp: nonce mismatch")
	ErrBadMsgKey    = errors.New("mtp: msg_key mismatch")
	ErrBadAuthKeyID = errors.New("mtp: auth_key_id not found")
	ErrDecryptFail  = errors.New("mtp: decryption failed")
)

// AuthKeyIDFromKey returns the wire auth_key_id and its hex form for a 256-byte key.
func AuthKeyIDFromKey(key []byte) (int64, string) {
	if len(key) != 256 {
		return 0, ""
	}
	sum := SHA1Sum(key)
	id := int64(binary.LittleEndian.Uint64(sum[12:20]))
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(id))
	return id, hex.EncodeToString(b)
}
