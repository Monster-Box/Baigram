package mtp

import (
	"bytes"
	"crypto/sha1" //nolint:gosec // mtproto 要求用 sha1
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"
)

//dh 握手状态机
//req_pq -> resPQ
//req_DH_params -> server_DH_params_ok
//set_client_DH_params -> dh_gen_ok

// 一次握手的状态
//max 3
type HandshakeState struct {
	Nonce       []byte //req_pq 的16字节
	ServerNonce []byte //服务端生成16字节
	NewNonce    []byte //p_q_inner_data 的32字节
	Pq          []byte //pq 乘积大端
	P           []byte //因子p大端
	Q           []byte //因子q大端
	A           []byte //服务端 dh 私钥 a 256 字节
	AuthKey     []byte //最终 auth_key 256 字节 dh_gen_ok 之后有
	AuthKeyID   int64  //auth_key_id 8 字节小端
	AuthKeyType int    //perm or temp
	ExpiresIn   int32  //临时 key 用
	ServerSalt  int64  //new_nonce^server_nonce派生 session回包必须用
}

//mang all
type Handshake struct {
	keyring *Keyring
	mu      sync.Mutex
	states  map[uint64]*HandshakeState //connID到state
}

//new
func NewHandshake(keyring *Keyring) *Handshake {
	return &Handshake{
		keyring: keyring,
		states:  make(map[uint64]*HandshakeState),
	}
}

//开握手
func (h *Handshake) Begin(connID uint64) *HandshakeState {
	st := &HandshakeState{}
	h.mu.Lock()
	h.states[connID] = st
	h.mu.Unlock()
	return st
}

//连接状态查询
func (h *Handshake) State(connID uint64) (*HandshakeState, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, ok := h.states[connID]
	return st, ok
}

//删
func (h *Handshake) End(connID uint64) {
	h.mu.Lock()
	delete(h.states, connID)
	h.mu.Unlock()
}

// 拿keyring
func (h *Handshake) Keyring() *Keyring { return h.keyring }

const (
	minTempKeyTTL int32 = 60
	maxTempKeyTTL int32 = 24 * 60 * 60
)

func clampTempTTL(v int32) int32 {
	if v < minTempKeyTTL {
		return minTempKeyTTL
	}
	if v > maxTempKeyTTL {
		return maxTempKeyTTL
	}
	return v
}

//req_pq 到 resPQ
// 处理 req_pq req_pq_multi
// 生成新的 pq 对和 server_nonce 回 resPQ
func (h *Handshake) ReqPQ(st *HandshakeState, nonce []byte) (*TLResPQ, error) {
	if len(nonce) != 16 {
		return nil, fmt.Errorf("%w: req_pq nonce length %d != 16", ErrBadNonce, len(nonce))
	}

	pq, p, q, err := NewPQ()
	if err != nil {
		return nil, fmt.Errorf("req_pq: generate pq: %w", err)
	}

	serverNonce := RandBytes(16)

	st.Nonce = nonce
	st.ServerNonce = serverNonce
	st.Pq = pq
	st.P = p
	st.Q = q

	return &TLResPQ{
		Nonce:                       nonce,
		ServerNonce:                 serverNonce,
		Pq:                          pq,
		ServerPublicKeyFingerprints: []int64{h.keyring.Fingerprint},
	}, nil
}

//req_DH_params 到 server_DH_params_ok
// req_DH_params 解出来的字段
type ReqDHInput struct {
	Nonce                []byte
	ServerNonce          []byte
	P                    []byte
	Q                    []byte
	PublicKeyFingerprint int64
	EncryptedData        []byte
}

// 处理 req_DH_params
//rsa 解 encrypted_data 拿 p_q_inner_data
//跟第一步的状态对齐
//生成服务端 dh 密钥对 a g^a mod p
//用临时 aes key 加密 server_DH_inner_data
//回 server_DH_params_ok
func (h *Handshake) ReqDHParams(st *HandshakeState, req *ReqDHInput) (*TLServerDHParamsOk, []byte, error) {
	//先校验外层
	if !bytes.Equal(req.Nonce, st.Nonce) {
		return nil, nil, fmt.Errorf("%w: req_DH_params nonce mismatch", ErrBadNonce)
	}
	if !bytes.Equal(req.ServerNonce, st.ServerNonce) {
		return nil, nil, fmt.Errorf("%w: req_DH_params server_nonce mismatch", ErrBadNonce)
	}
	if !pqProductValid(st.Pq, req.P, req.Q) {
		return nil, nil, fmt.Errorf("%w: req_DH_params p*q != pq", ErrBadNonce)
	}
	if req.PublicKeyFingerprint != h.keyring.Fingerprint {
		return nil, nil, fmt.Errorf("req_DH_params: fingerprint %d != expected %d", req.PublicKeyFingerprint, h.keyring.Fingerprint)
	}
	if len(req.EncryptedData) != 256 {
		return nil, nil, fmt.Errorf("req_DH_params: encrypted_data len %d != 256", len(req.EncryptedData))
	}

	inner := RSADecrypt(h.keyring.Private, req.EncryptedData)
	if len(inner) != 256 {	//rsa解密
		return nil, nil, fmt.Errorf("req_DH_params: decrypted inner len %d != 256", len(inner))
	}

	//temp_key
	tempKey := inner[:32]
	hash := sha256.Sum256(inner[32:])
	for i := 0; i < 32; i++ {
		tempKey[i] ^= hash[i]
	}

	//aes-ige 解inner[32:]
	aesIGE, err := NewIGE(tempKey)
	if err != nil {
		return nil, nil, fmt.Errorf("req_DH_params: create AES-IGE: %w", err)
	}
	dataWithHash, err := aesIGE.DecryptIGE(inner[32:], make([]byte, 32)) //iv 全 0
	if err != nil {
		return nil, nil, fmt.Errorf("req_DH_params: ige decrypt: %w", err)
	}
	if len(dataWithHash) < 224 {
		return nil, nil, fmt.Errorf("req_DH_params: decrypted data too short: %d", len(dataWithHash))
	}

	//反转拿 data_with_padding和hash
	dataWithPadding := make([]byte, 192)
	for i := 0; i < 192; i++ {
		dataWithPadding[i] = dataWithHash[191-i]
	}

	//校验sha256(temp_key+padding)
	checkInput := append([]byte(nil), tempKey...)
	checkInput = append(checkInput, dataWithPadding...)
	expectedHash := sha256.Sum256(checkInput)
	if !bytes.Equal(expectedHash[:], dataWithHash[192:224]) {
		return nil, nil, fmt.Errorf("req_DH_params: p_q_inner_data hash mismatch")
	}

	//解p_q_inner_data
	pq, p, q, nonce, serverNonce, newNonce, expiresIn, authKeyType, err := decodePQInnerData(dataWithPadding)
	if err != nil {
		return nil, nil, fmt.Errorf("req_DH_params: decode p_q_inner_data: %w", err)
	}
	if !bytes.Equal(pq, st.Pq) {
		return nil, nil, fmt.Errorf("req_DH_params: pq mismatch in inner data")
	}
	if !pqProductValid(st.Pq, p, q) {
		return nil, nil, fmt.Errorf("req_DH_params: p*q mismatch in inner data")
	}
	if !bytes.Equal(nonce, st.Nonce) || !bytes.Equal(serverNonce, st.ServerNonce) {
		return nil, nil, fmt.Errorf("req_DH_params: nonce mismatch in inner data")
	}

	st.NewNonce = newNonce
	st.AuthKeyType = authKeyType
	st.ExpiresIn = expiresIn

	//生成服务端dh密钥对
	st.A = RandBytes(256)
	gA := new(big.Int).Exp(h.keyring.DHG, new(big.Int).SetBytes(st.A), h.keyring.DHPrime)

	//拼并加密server_DH_inner_data
	serverDHInnerData := buildServerDHInnerData(st.Nonce, st.ServerNonce, gA, h.keyring)
	encryptedAnswer := encryptWithTempAESKey(st.NewNonce, st.ServerNonce, serverDHInnerData)

	return &TLServerDHParamsOk{
		Nonce:           st.Nonce,
		ServerNonce:     st.ServerNonce,
		EncryptedAnswer: encryptedAnswer,
	}, st.NewNonce, nil
}

//set_client_DH_params 到 dh_gen_ok

// set_client_DH_params解出来的
type SetDHInput struct {
	Nonce         []byte
	ServerNonce   []byte
	EncryptedData []byte
}

//解 client_DH_inner_data auth_key = g_b^a mod p 算 auth_key_id 回dh_gen_ok
func (h *Handshake) SetClientDHParams(st *HandshakeState, req *SetDHInput) (*TLDhGenOk, error) {
	if !bytes.Equal(req.Nonce, st.Nonce) {
		return nil, fmt.Errorf("%w: set_client_DH_params nonce mismatch", ErrBadNonce)
	}
	if !bytes.Equal(req.ServerNonce, st.ServerNonce) {
		return nil, fmt.Errorf("%w: set_client_DH_params server_nonce mismatch", ErrBadNonce)
	}
	if len(st.NewNonce) != 32 || len(st.A) == 0 {
		return nil, errors.New("set_client_DH_params: handshake not in dh_params state")
	}

	//临时aes解密
	plaintext := decryptWithTempAESKey(st.NewNonce, st.ServerNonce, req.EncryptedData)
	if len(plaintext) <= sha1.Size {
		return nil, errors.New("set_client_DH_params: decrypted data too short")
	}

	//verify sha1
	data := guessDataWithHash(plaintext)
	if data == nil {
		return nil, errors.New("set_client_DH_params: bad sha1 prefix")
	}

	//解 client_DH_inner_data
	clientDH := parseClientDHInnerData(data)
	if clientDH == nil {
		return nil, errors.New("set_client_DH_params: failed to parse client_DH_inner_data")
	}
	if !bytes.Equal(clientDH.Nonce, st.Nonce) || !bytes.Equal(clientDH.ServerNonce, st.ServerNonce) {
		return nil, fmt.Errorf("%w: client_DH_inner_data nonce mismatch", ErrBadNonce)
	}

	//auth_key = g_b^a mod p
	authKeyNum := new(big.Int).Exp(new(big.Int).SetBytes(clientDH.GB), new(big.Int).SetBytes(st.A), h.keyring.DHPrime)
	authKey := make([]byte, 256)
	akb := authKeyNum.Bytes()
	copy(authKey[256-len(akb):], akb)

	st.AuthKey = authKey
	st.AuthKeyID = int64(binary.LittleEndian.Uint64(SHA1Sum(authKey)[12:20]))
	st.ServerSalt = serverSaltFromNonces(st.NewNonce, st.ServerNonce)

	//build dh_gen_ok
	return &TLDhGenOk{
		Nonce:         st.Nonce,
		ServerNonce:   st.ServerNonce,
		NewNonceHash1: calcNewNonceHash(st.NewNonce, authKey, 0x01),
	}, nil
}

//sha1(data)+data+0-15随机padding里找data
func guessDataWithHash(dataWithHash []byte) []byte {
	if len(dataWithHash) <= sha1.Size {
		return nil
	}
	h := dataWithHash[:sha1.Size]
	for i := 0; i < 16; i++ {
		if len(dataWithHash)-i < sha1.Size {
			return nil
		}
		data := dataWithHash[sha1.Size : len(dataWithHash)-i]
		sum := sha1.Sum(data)
		if bytes.Equal(sum[:], h) {
			return data
		}
	}
	return nil
}

//server salt = new_nonce[0:8] xor server_nonce[0:8]
func serverSaltFromNonces(newNonce, serverNonce []byte) int64 {
	if len(newNonce) < 8 || len(serverNonce) < 8 {
		return 0
	}
	var buf [8]byte
	for i := 0; i < 8; i++ {
		buf[i] = newNonce[i] ^ serverNonce[i]
	}
	return int64(binary.LittleEndian.Uint64(buf[:]))
}

//握手 tl 类型

//resPQ
type TLResPQ struct {
	Nonce                       []byte
	ServerNonce                 []byte
	Pq                          []byte
	ServerPublicKeyFingerprints []int64
}

//build resPQ
func (r *TLResPQ) Encode() []byte {
	w := NewTLWriter(64)
	w.WriteUint32(CtorResPQ)    //ctor
	w.WriteBytes(r.Nonce)       //nonce
	w.WriteBytes(r.ServerNonce) //server_nonce
	w.WriteBytesTL(r.Pq)        //pq
	w.WriteVectorHeader(len(r.ServerPublicKeyFingerprints))
	for _, fp := range r.ServerPublicKeyFingerprints {
		w.WriteInt64(fp)
	}
	return w.Bytes()
}

//server_DH_params_ok
type TLServerDHParamsOk struct {
	Nonce           []byte
	ServerNonce     []byte
	EncryptedAnswer []byte
}

//server_DH_params_ok
func (r *TLServerDHParamsOk) Encode() []byte {
	w := NewTLWriter(64)
	w.WriteUint32(CtorServerDHParamsOk)
	w.WriteBytes(r.Nonce)
	w.WriteBytes(r.ServerNonce)
	w.WriteBytesTL(r.EncryptedAnswer)
	return w.Bytes()
}

//dh_gen_ok
type TLDhGenOk struct {
	Nonce         []byte
	ServerNonce   []byte
	NewNonceHash1 []byte
}

//build dh_gen_ok
func (r *TLDhGenOk) Encode() []byte {
	w := NewTLWriter(64)
	w.WriteUint32(CtorDhGenOk)
	w.WriteBytes(r.Nonce)
	w.WriteBytes(r.ServerNonce)
	w.WriteBytes(r.NewNonceHash1)
	return w.Bytes()
}

//dh_gen_retry
type TLDhGenRetry struct {
	Nonce         []byte
	ServerNonce   []byte
	NewNonceHash2 []byte
}

//build dh_gen_retry
func (r *TLDhGenRetry) Encode() []byte {
	w := NewTLWriter(64)
	w.WriteUint32(CtorDhGenRetry)
	w.WriteBytes(r.Nonce)
	w.WriteBytes(r.ServerNonce)
	w.WriteBytes(r.NewNonceHash2)
	return w.Bytes()
}

//p_q_inner_data

// p_q_inner_data 各变体解出来的字段
type pqInnerDataResult struct {
	Pq          []byte
	P           []byte
	Q           []byte
	Nonce       []byte
	ServerNonce []byte
	NewNonce    []byte
	ExpiresIn   int32
	AuthKeyType int
}

// 解 p_q_inner_data 四种变体
// ctor 决定类型 公共字段一样
func decodePQInnerData(body []byte) (pq, p, q, nonce, serverNonce, newNonce []byte, expiresIn int32, authKeyType int, err error) {
	if len(body) < 4 {
		return nil, nil, nil, nil, nil, nil, 0, 0, errors.New("p_q_inner_data too short")
	}
	ctor := binary.LittleEndian.Uint32(body)
	r := NewTLReader(body)

	//ctor
	_, _ = r.ReadUint32()

	//公共字段
	pq, err = r.ReadBytes()
	if err != nil {
		return
	}
	p, err = r.ReadBytes()
	if err != nil {
		return
	}
	q, err = r.ReadBytes()
	if err != nil {
		return
	}
	nonce, err = r.ReadInt128()
	if err != nil {
		return
	}
	serverNonce, err = r.ReadInt128()
	if err != nil {
		return
	}
	newNonce, err = r.ReadInt256()
	if err != nil {
		return
	}

	switch ctor {
	case CtorPQInnerData: //p_q_inner_data
		authKeyType = AuthKeyTypePerm
	case CtorPQInnerDataDc: //p_q_inner_data_dc
		authKeyType = AuthKeyTypePerm
		//dc 在 new_nonce 后面 单 dc 忽略
	case CtorPQInnerDataTemp: //p_q_inner_data_temp
		authKeyType = AuthKeyTypeTemp
		if expiresInVal, e := r.ReadInt32(); e == nil {
			expiresIn = clampTempTTL(expiresInVal)
		}
	case CtorPQInnerDataTempDc: //p_q_inner_data_temp_dc
		//顺序 new_nonce dc expires_in dc 在前
		//dc 负数就是媒体临时 key
		dc, _ := r.ReadInt32()
		if expiresInVal, e := r.ReadInt32(); e == nil {
			expiresIn = clampTempTTL(expiresInVal)
		}
		if dc < 0 {
			authKeyType = AuthKeyTypeMediaTemp
		} else {
			authKeyType = AuthKeyTypeTemp
		}
	default:
		return nil, nil, nil, nil, nil, nil, 0, 0, fmt.Errorf("unknown p_q_inner_data ctor: 0x%08x", ctor)
	}

	return
}

// client_DH_inner_data 解出来的字段
type clientDHInnerDataParsed struct {
	Nonce       []byte
	ServerNonce []byte
	GB          []byte
}

// 解client_DH_inner_data
func parseClientDHInnerData(body []byte) *clientDHInnerDataParsed {
	if len(body) < 4 {
		return nil
	}
	r := NewTLReader(body)
	ctor, err := r.ReadUint32()
	if err != nil || ctor != CtorClientDHInnerData {
		return nil
	}

	nonce, err := r.ReadInt128()
	if err != nil {
		return nil
	}
	serverNonce, err := r.ReadInt128()
	if err != nil {
		return nil
	}
	//retry_id
	_, err = r.ReadInt64()
	if err != nil {
		return nil
	}
	gb, err := r.ReadBytes()
	if err != nil {
		return nil
	}

	return &clientDHInnerDataParsed{
		Nonce:       nonce,
		ServerNonce: serverNonce,
		GB:          gb,
	}
}

//握手加密小工具

//拼server_DH_inner_data
func buildServerDHInnerData(nonce, serverNonce []byte, gA *big.Int, kr *Keyring) []byte {
	w := NewTLWriter(512)
	w.WriteUint32(CtorServerDHInnerData)   //server_DH_inner_data
	w.WriteBytes(nonce)                    //nonce
	w.WriteBytes(serverNonce)              //server_nonce
	w.WriteInt32(3)                        //g
	w.WriteBytesTL(kr.DHPrimeBytes())      //dh_prime
	w.WriteBytesTL(gA.Bytes())             //g_a
	w.WriteInt32(int32(time.Now().Unix())) //server_time
	return w.Bytes()
}

// 用握手 nonce 派生的临时aeskey加密
// 格式 sha1(data)+data 补到 16 字节aes-256-ige
func encryptWithTempAESKey(newNonce, serverNonce, data []byte) []byte {
	tmpKey := deriveTempAESKey(newNonce, serverNonce)

	//sha1(data)+data
	hash := SHA1Sum(data)
	plain := make([]byte, 20+len(data))
	copy(plain, hash)
	copy(plain[20:], data)

	//补到 16
	pad := (16 - len(plain)%16) % 16
	plain = append(plain, make([]byte, pad)...)

	ige, err := NewIGE(tmpKey[:32])
	if err != nil {
		return nil
	}
	encrypted, err := ige.EncryptIGE(plain, tmpKey[32:64])
	if err != nil {
		return nil
	}
	return encrypted
}

// 临时 aes key 解密 返回带 sha1 前缀的明文
func decryptWithTempAESKey(newNonce, serverNonce, data []byte) []byte {
	tmpKey := deriveTempAESKey(newNonce, serverNonce)

	ige, err := NewIGE(tmpKey[:32])
	if err != nil {
		return nil
	}
	decrypted, err := ige.DecryptIGE(data, tmpKey[32:64])
	if err != nil {
		return nil
	}
	return decrypted
}

// 从握手 nonce 派生 64 字节临时 key
// key = sha1(new_nonce+server_nonce)[0:20]
//   - sha1(server_nonce+new_nonce)[0:20]
//   - sha1(new_nonce+new_nonce)[0:20]
//   - new_nonce[0:4]
func deriveTempAESKey(newNonce, serverNonce []byte) []byte {
	out := make([]byte, 64)

	a := SHA1Sum(append(append([]byte(nil), newNonce...), serverNonce...))
	b := SHA1Sum(append(append([]byte(nil), serverNonce...), newNonce...))
	c := SHA1Sum(append(append([]byte(nil), newNonce...), newNonce...))

	copy(out[0:20], a)
	copy(out[20:40], b)
	copy(out[40:60], c)
	copy(out[60:64], newNonce[:4])

	return out
}

// 算 dh_gen_* 的 new_nonce_hash
// sha1(new_nonce+b+sha1(auth_key)+sha1(前 41 字节))[4:20]
// b 0x01 dh_gen_ok 0x02 dh_gen_retry
func calcNewNonceHash(newNonce, authKey []byte, b byte) []byte {
	//new_nonce(32)+b(1)+sha1(auth_key)(20)
	buf := make([]byte, 53)
	copy(buf[:32], newNonce)
	buf[32] = b
	sha1AuthKey := sha1.Sum(authKey)
	copy(buf[33:53], sha1AuthKey[:])

	//前 41 字节的 sha1
	sha1First := sha1.Sum(buf[:41])

	//拼成 73 字节
	buf = append(buf, sha1First[:]...)

	//最后 16 字节
	result := make([]byte, 16)
	copy(result, buf[57:73])
	return result
}

//小工具

// 校验 p*q == pq
func pqProductValid(pq, p, q []byte) bool {
	if len(pq) == 0 || len(p) == 0 || len(q) == 0 {
		return false
	}
	pqInt := new(big.Int).SetBytes(pq)
	prod := new(big.Int).Mul(new(big.Int).SetBytes(p), new(big.Int).SetBytes(q))
	return pqInt.Cmp(prod) == 0
}

//服务端 msg_id 生成
//服务端 %4==1 客户端 %4==0
//msg_id = (unix<<32) | counter 同秒内 counter +4

var (
	msgIDMu   sync.Mutex
	msgIDLast int64
	msgIDSeq  uint32
)

// 生成服务端 msg_id %4==1 同秒内递增
func NewMsgID() int64 {
	msgIDMu.Lock()
	defer msgIDMu.Unlock()

	base := time.Now().Unix() << 32
	if base > msgIDLast {
		msgIDSeq = 1
	}
	msgIDSeq += 4
	id := base | int64(msgIDSeq)
	msgIDLast = id
	return id
}
