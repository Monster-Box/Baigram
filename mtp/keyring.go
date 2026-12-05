package mtp

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
)

//keyring rsa key + dh 参数
//1 rsa-2048 解 req_DH_params.encrypted_data
//2 公钥 fingerprint 塞进 resPQ.fingerprints
//3 2048bit dh prime + generator g=3

// 握手用的 rsa 私钥dh 参数
type Keyring struct {
	Private     *rsa.PrivateKey
	Fingerprint int64
	DHPrime     *big.Int
	DHG         *big.Int
}

// 从已有rsa私钥建keyring
func NewKeyring(priv *rsa.PrivateKey) *Keyring {
	return &Keyring{
		Private:     priv,
		Fingerprint: KeyFingerprint(&priv.PublicKey),
		DHPrime:     DH2048P,
		DHG:         DH2048G,
	}
}

//生成新的rsa-2048
//生成后必须落盘 客户端里硬编码了公钥
func GenKeyring() (*Keyring, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, fmt.Errorf("generate RSA key: %w", err)
	}
	return NewKeyring(priv), nil
}

// dh prime 大端字节
func (k *Keyring) DHPrimeBytes() []byte {
	return k.DHPrime.Bytes()
}

//pem 读写

// 写 rsa 私钥 权限 0600
func SaveKeyPEM(path string, priv *rsa.PrivateKey) error {
	data := x509.MarshalPKCS1PrivateKey(priv)
	block := &pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: data,
	}
	return os.WriteFile(path, pem.EncodeToMemory(block), 0600)
}

// 读 rsa 私钥
func LoadKeyPEM(path string) (*rsa.PrivateKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read key file: %w", err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("invalid PEM data in %s", path)
	}
	if block.Type != "RSA PRIVATE KEY" {
		return nil, fmt.Errorf("expected RSA PRIVATE KEY, got %s", block.Type)
	}
	return x509.ParsePKCS1PrivateKey(block.Bytes)
}

// 有就 load 没有就生成并落盘
func LoadKeyring(path string) (*Keyring, error) {
	priv, err := LoadKeyPEM(path)
	if err != nil {
		//fix:LoadKeyPEM wraps with %w
		if errors.Is(err, os.ErrNotExist) {
			kr, genErr := GenKeyring()
			if genErr != nil {
				return nil, genErr
			}
			if saveErr := SaveKeyPEM(path, kr.Private); saveErr != nil {
				return nil, fmt.Errorf("save generated key: %w", saveErr)
			}
			return kr, nil
		}
		return nil, err
	}
	return NewKeyring(priv), nil
}

//公钥导出 给客户端注入

// 注入客户端需要的参数
type PublicKeyInfo struct {
	Fingerprint int64
	N           string //rsa modulus hex
	E           string //rsa exponent hex
}

// 返回客户端注入用的公钥信息
func (k *Keyring) PublicKeyInfo() PublicKeyInfo {
	return PublicKeyInfo{
		Fingerprint: k.Fingerprint,
		N:           fmt.Sprintf("%x", k.Private.N.Bytes()),
		E:           fmt.Sprintf("%x", big.NewInt(int64(k.Private.E)).Bytes()),
	}
}
