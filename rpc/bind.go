package rpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

// authKeyIDBytes renders an auth_key_id as its 8 little-endian wire bytes.
func authKeyIDBytes(id int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(id))
	return b
}

// registerBindTempAuthKeyHandler wires auth.bindTempAuthKey. tdesktop negotiates
// a temp (PFS) key right after the perm key and binds it here; without this
// handler every connection retries the bind forever.
func registerBindTempAuthKeyHandler(d *Dispatcher) {
	err := d.table.Add(layerx.SymAuthBindTempAuthKey, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthBindTempAuthKeyRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		sess := rpcSession(ctx)
		if sess == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if !d.verifyTempAuthKeyBinding(ctx, req.PermAuthKeyID, req.Nonce, req.ExpiresAt, req.EncryptedMessage, sess) {
			return nil, authErr(400, "ENCRYPTED_MESSAGE_INVALID")
		}

		tmpHex := hex.EncodeToString(sess.AuthKeyIDBytes())
		permHex := hex.EncodeToString(authKeyIDBytes(req.PermAuthKeyID))
		d.bindTempKey(ctx, tmpHex, permHex, int64(req.ExpiresAt))
		sess.SetIdentityKeyHex(permHex)

		//fix: the temp session inherits the login from its perm key
		if perm := d.permSessionFor(ctx, sess); perm != nil && perm.UserID() != 0 {
			sess.SetUserID(perm.UserID())
			d.afterTempKeyBound(ctx, sess)
		}

		d.log.Debug("rpc: bind temp auth key", "tmp", tmpHex, "perm", permHex, "expires_at", req.ExpiresAt)
		return &tg.BoolTrue{}, nil
	})
	if err != nil {
		d.log.Warn("rpc: register bindTempAuthKey", "err", err)
	}
}

// verifyTempAuthKeyBinding decrypts the binding message with the permanent key
// and checks the inner bind_auth_key_inner against the request and the session.
// fix: perm key comes from store when no live session exists (revoked devices still bind)
func (d *Dispatcher) verifyTempAuthKeyBinding(ctx context.Context, permID, nonce int64, expiresAt int, encrypted []byte, sess *mtp.Session) bool {
	if permID == 0 || len(encrypted) < 24 {
		return false
	}
	permBytes := authKeyIDBytes(permID)
	if !bytes.Equal(encrypted[:8], permBytes) {
		return false
	}
	permKey, ok := d.permAuthKeyBytes(ctx, permBytes)
	if !ok {
		return false
	}

	inner, err := mtp.OpenBind(permKey, encrypted)
	if err != nil {
		return false
	}
	if len(inner) >= 4 && binary.LittleEndian.Uint32(inner) == mtp.CtorMsgContainer {
		inner = firstContainerBody(inner)
	}

	r := mtp.NewTLReader(inner)
	ctor, err := r.ReadUint32()
	if err != nil || ctor != mtp.CtorBindAuthKeyInner {
		return false
	}
	innerNonce, err := r.ReadInt64()
	if err != nil {
		return false
	}
	innerTemp, err := r.ReadInt64()
	if err != nil {
		return false
	}
	innerPerm, err := r.ReadInt64()
	if err != nil {
		return false
	}
	// temp_session_id + expires_at are informational; nonce/temp/perm must match
	return innerNonce == nonce && innerTemp == sess.AuthKeyID() && innerPerm == permID
}

// permAuthKeyBytes 取永久key: 先内存会话再回查存储, 登录态无关
func (d *Dispatcher) permAuthKeyBytes(ctx context.Context, idBytes []byte) ([]byte, bool) {
	if d.sessions != nil {
		if ps, err := d.sessions.GetSessionByAuthKeyID(idBytes); err == nil && ps.AuthKey != nil &&
			ps.AuthKey.AuthKeyType == mtp.AuthKeyTypePerm {
			return ps.AuthKey.AuthKey, true
		}
	}
	if d.store == nil {
		return nil, false
	}
	rec, found, err := d.store.AuthKeyByIDActive(ctx, hex.EncodeToString(idBytes))
	if err != nil || !found || rec.KeyType != mtp.AuthKeyTypePerm ||
		(rec.ExpiresAt != 0 && rec.ExpiresAt <= time.Now().Unix()) {
		return nil, false
	}
	return rec.AuthKey, true
}

// firstContainerBody returns the body of the first message in a msg_container.
func firstContainerBody(body []byte) []byte {
	r := mtp.NewTLReader(body)
	if _, err := r.ReadUint32(); err != nil {
		return nil
	}
	count, err := r.ReadInt32()
	if err != nil || count <= 0 {
		return nil
	}
	if _, err := r.ReadInt64(); err != nil {
		return nil
	}
	if _, err := r.ReadInt32(); err != nil {
		return nil
	}
	n, err := r.ReadInt32()
	if err != nil || n <= 0 {
		return nil
	}
	b, err := r.ReadNBytes(int(n))
	if err != nil {
		return nil
	}
	return b
}

// permSessionFor resolves the permanent key a temp session was bound to.
// 都是登录态无关的 只要绑定存在 就能找到perm session，即使perm session从未登录过
func (d *Dispatcher) permSessionFor(ctx context.Context, temp *mtp.Session) *mtp.Session {
	if d.sessions == nil || temp == nil || temp.AuthKey == nil {
		return nil
	}
	tmpHex := temp.AuthKey.AuthKeyIDHex()
	permHex, ok := d.lookupTempBinding(tmpHex)
	if !ok && d.store != nil {
		b, found, err := d.store.TempBindingFor(ctx, tmpHex, time.Now().Unix())
		if err == nil && found {
			permHex, ok = b.PermAuthKeyID, true
		}
	}
	if !ok {
		return nil
	}
	permBytes, err := hex.DecodeString(permHex)
	if err != nil {
		return nil
	}
	if perm, err := d.sessions.GetSessionByAuthKeyID(permBytes); err == nil {
		return perm
	}
	if d.store == nil {
		return nil
	}
	rec, found, err := d.store.AuthKeyByIDActive(ctx, permHex)
	if err != nil || !found || rec.KeyType != mtp.AuthKeyTypePerm ||
		(rec.ExpiresAt != 0 && rec.ExpiresAt <= time.Now().Unix()) {
		return nil
	}
    // 注册perm session到内存
	perm, err := d.sessions.RegisterStored(mtp.StoredAuthKey{
		AuthKeyIDHex: rec.AuthKeyIDHex, AuthKey: rec.AuthKey, UserID: rec.UserID,
		KeyType: rec.KeyType, ServerSalt: rec.ServerSalt, ExpiresIn: rec.ExpiresIn,
		ExpiresAt: 0, CreatedAt: rec.CreatedAt,
	})
	if err != nil {
		return nil
	}
	return perm
}
