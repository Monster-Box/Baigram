// mtp implements the mtproto server parser
package mtp

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"sync"
)

//aesCTR is an aes256-ctr stream cipher wrapper
//在64字节报文头握手之后使用
//ctr模式下与密钥流进行异或运算

type aesCTR struct {
	// stream与src异或
	stream cipher.Stream
}

func newAESCTR(key, iv []byte) (*aesCTR, error) {
	if len(key) != 32 { //key must be 32bytes
		return nil, errors.New("key must be 32 bytes :(")
	}
	if len(iv) != 16 { //初始向量iv为64
		return nil, errors.New("iv must be 16 bytes :(")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return &aesCTR{stream: cipher.NewCTR(block, iv)}, nil
}

// 需要原地加密解密
func (a *aesCTR) XORKeyStream(dst, src []byte) {
	a.stream.XORKeyStream(dst, src) //src
}

// 存储了每个连接所对应的read write 的ctr引擎
// nil数据块明文
type obfuscatedCrypto struct {
	decrypt *aesCTR
	encrypt *aesCTR
	mu      sync.Mutex
}

func newObfuscatedCrypto(decrypt, encrypt *aesCTR) *obfuscatedCrypto {
	//decrypt，encrypt由64obfuscated2握手派生出的key or iv初始化完成
	return &obfuscatedCrypto{decrypt: decrypt, encrypt: encrypt}
}

// 对刚从连接中读取出的字节块进行解密
func (c *obfuscatedCrypto) decryptBlock(b []byte) []byte {
	if c == nil || c.decrypt == nil { //nil直接返回输入
		return b
	}
	//用当前 decrypt的密钥流与b异或操作
	//并推进该方向的 CTR 计数器
	c.decrypt.XORKeyStream(b, b)
	return b
}

// 对待写入连接的字节块进行加密
func (c *obfuscatedCrypto) encryptBlock(b []byte) []byte {
	if c == nil || c.encrypt == nil { //支持空值
		return b
	}
	c.mu.Lock() //互斥锁
	defer c.mu.Unlock()
	c.encrypt.XORKeyStream(b, b)
	return b
}

// 可供外部调用
func (c *obfuscatedCrypto) EncryptBlock(b []byte) []byte {
	return c.encryptBlock(b)
}
