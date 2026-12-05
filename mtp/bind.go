package mtp

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"fmt"

	"github.com/gotd/td/crypto"
)

//bind_auth_key_inner
const CtorBindAuthKeyInner = crypto.BindAuthKeyInnerTypeID

//解密auth.bindTempAuthKey的encrypted_message
//必须用mt1的sha1keysud 返回内层bind_auth_key_inner body
func OpenBind(permKey, data []byte) ([]byte, error) {
	if len(data) < 24 {//判短
		return nil, fmt.Errorf("%w: bind message too short (%d)", ErrShortBuffer, len(data))
	}
	if len(permKey) != 256 {//确认256
		return nil, fmt.Errorf("auth_key must be 256 bytes, got %d", len(permKey))
	}

	msgKey := data[8:24]
	key, iv := bindKeysV1(permKey, msgKey)

	ige, err := NewIGE(key)
	if err != nil {
		return nil, fmt.Errorf("bind decrypt: %w", err)
	}
	padded, err := ige.DecryptIGE(data[24:], iv)
	if err != nil {
		return nil, fmt.Errorf("bind decrypt ige: %w", err)
	}
	if len(padded) < 32 {
		return nil, fmt.Errorf("%w: bind plaintext too short (%d)", ErrShortBuffer, len(padded))
	}

	msgLen := binary.LittleEndian.Uint32(padded[28:32])
	if uint64(msgLen) > uint64(len(padded)-32) {
		return nil, fmt.Errorf("%w: bind body truncated", ErrShortBuffer)
	}

	//msg_key只算未padding的part
	sum := sha1.Sum(padded[:32+msgLen])
	if !bytes.Equal(sum[4:20], msgKey) {
		return nil, fmt.Errorf("%w: bind msg_key mismatch", ErrBadMsgKey)
	}

	return padded[32 : 32+msgLen], nil
}

//bindKeysV1 用mtp1 schedule派生key or iv
//x=0客户端侧
func bindKeysV1(authKey, msgKey []byte) (key, iv []byte) {
	h := sha1.New()

	h.Reset()
	h.Write(msgKey)
	h.Write(authKey[0:32])
	a := h.Sum(nil)

	h.Reset()
	h.Write(authKey[32:48])
	h.Write(msgKey)
	h.Write(authKey[48:64])
	b := h.Sum(nil)

	h.Reset()
	h.Write(authKey[64:96])
	h.Write(msgKey)
	c := h.Sum(nil)

	h.Reset()
	h.Write(msgKey)
	h.Write(authKey[96:128])
	d := h.Sum(nil)

	key = make([]byte, 32)
	copy(key[0:8], a[0:8])
	copy(key[8:20], b[8:20])
	copy(key[20:32], c[4:16])

	iv = make([]byte, 32)
	copy(iv[0:12], a[8:20])
	copy(iv[12:20], b[0:8])
	copy(iv[20:24], c[16:20])
	copy(iv[24:32], d[0:8])

	return key, iv
}
