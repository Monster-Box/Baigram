package rpc

import (
	"context"
	"encoding/hex"
	"errors"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func errAuthTokenInvalid() error         { return authErr(400, "AUTH_TOKEN_INVALID") }
func errAuthTokenExpired() error         { return authErr(400, "AUTH_TOKEN_EXPIRED") }
func errAuthTokenAlreadyAccepted() error { return authErr(400, "AUTH_TOKEN_ALREADY_ACCEPTED") }
func errAuthTokenException() error       { return authErr(400, "AUTH_TOKEN_EXCEPTION") }

func registerQRLoginHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthExportLoginToken, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthExportLoginTokenRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if !d.apiAllowed(ctx, req.APIID, req.APIHash) {
			return nil, authErr(400, "API_ID_INVALID")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		sess := rpcSession(ctx)
		target, auth, err := d.loginTokenTargetFor(ctx, sess)
		if err != nil {
			return nil, err
		}
		// 已存在(等待扫码或已接受)的 token 直接返回状态; 幂等轮询不占用导出配额
		now := time.Now()
		if existing, ok := d.loginTokens.existing(now, target); ok {
			if existing.accepted {
				return d.authLoginTokenSuccess(ctx, st, existing.acceptedUserID)
			}
			return &tg.AuthLoginToken{Expires: int(existing.expires.Unix()), Token: existing.token}, nil
		}
		if err := d.requireLoginTokenTargetUnauthorized(ctx, sess, target); err != nil {
			return nil, err
		}
		ip := ""
		if sess != nil {
			ip = sess.LastIP()
		}
		if err := d.allowLoginTokenExport(ctx, st, target.rawKeyHex, ip); err != nil {
			return nil, err
		}
		result, err := d.loginTokens.export(now, target, auth, req.ExceptIDs)
		if err != nil {
			d.log.Warn("rpc: export login token", "err", err)
			return nil, authErr(500, "INTERNAL")
		}
		if result.accepted {
			return d.authLoginTokenSuccess(ctx, st, result.acceptedUserID)
		}
		return &tg.AuthLoginToken{Expires: int(result.expires.Unix()), Token: result.token}, nil
	}); err != nil {
		d.log.Warn("rpc: register exportLoginToken", "err", err)
	}

	if err := d.table.Add(layerx.SymAuthImportLoginToken, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthImportLoginTokenRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		result, err := d.loginTokens.lookup(time.Now(), req.Token)
		if err != nil {
			return nil, err
		}
		if result.accepted {
			return d.authLoginTokenSuccess(ctx, st, result.acceptedUserID)
		}
		return &tg.AuthLoginToken{Expires: int(result.expires.Unix()), Token: result.token}, nil
	}); err != nil {
		d.log.Warn("rpc: register importLoginToken", "err", err)
	}

	if err := d.table.Add(layerx.SymAuthAcceptLoginToken, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthAcceptLoginTokenRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		scannerUserID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		now := time.Now()
		accept, err := d.loginTokens.beginAccept(now, req.Token, scannerUserID)
		if err != nil {
			return nil, err
		}
		scannerKeyHex := d.sessionIdentityKey(ctx)
		if scannerKeyHex != "" &&
			(scannerKeyHex == accept.target.identityKeyHex || scannerKeyHex == accept.target.rawKeyHex) {
			d.loginTokens.failAccept(req.Token)
			return nil, errAuthTokenException()
		}
		row, existed, err := d.acceptLoginTokenTarget(ctx, st, scannerUserID, accept.target, accept.auth, now)
		if err != nil {
			d.loginTokens.failAccept(req.Token)
			var rpcErr *tgerr.Error
			if errors.As(err, &rpcErr) {
				return nil, err
			}
			d.log.Error("rpc: accept login token", "user_id", scannerUserID, "err", err)
			return nil, authErr(500, "INTERNAL")
		}
		// 先把目标会话绑定到扫码用户再公布 accepted, 避免请求方拿到成功后会话仍未登录
		d.finishLoginTokenTargetBinding(scannerUserID, accept.target, now)
		d.loginTokens.finishAccept(now, req.Token, scannerUserID)
		if !existed {
			u, uerr := st.GetUserByID(ctx, scannerUserID)
			if uerr == nil && u != nil {
				d.registerNewAuthorization(ctx, st, scannerUserID, accept.target.identityKeyHex)
				if nerr := d.sendNewLoginNotice(ctx, st, u, row); nerr != nil {
					d.log.Warn("rpc: send new login notice", "user_id", scannerUserID, "err", nerr)
				}
			}
		}
		out := d.tgAuthorization(row, scannerKeyHex)
		return &out, nil
	}); err != nil {
		d.log.Warn("rpc: register acceptLoginToken", "err", err)
	}
}

func (d *Dispatcher) authLoginTokenSuccess(ctx context.Context, st *database.Store, userID int64) (layerx.Out, error) {
	if userID == 0 {
		return nil, authErr(500, "INTERNAL")
	}
	u, err := st.GetUserByID(ctx, userID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	return &tg.AuthLoginTokenSuccess{Authorization: d.authorizationFor(ctx, st, u)}, nil
}

// requireLoginTokenTargetUnauthorized rejects QR token export from a session
// that is already logged in: if another account accepted such a token, the
// exporter's auth key and live session would be rebound to the scanner.
func (d *Dispatcher) requireLoginTokenTargetUnauthorized(ctx context.Context, sess *mtp.Session, target loginTokenTarget) error {
	if sess.UserID() != 0 {
		return errAuthTokenAlreadyAccepted()
	}
	if d.store != nil {
		if _, found, err := d.store.AuthorizationByKey(ctx, target.identityKeyHex); err != nil {
			return authErr(500, "AUTH_STORE_UNAVAILABLE")
		} else if found {
			return errAuthTokenAlreadyAccepted()
		}
	}
	return nil
}

func (d *Dispatcher) loginTokenTargetFor(ctx context.Context, sess *mtp.Session) (loginTokenTarget, loginTokenAuth, error) {
	if sess == nil || sess.AuthKey == nil {
		return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "INTERNAL")
	}
	rawKeyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	identityKeyHex := d.identityKeyHex(sess)
	if rawKeyHex == "" || identityKeyHex == "" {
		return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "INTERNAL")
	}
	if d.store != nil {
		for _, keyHex := range []string{rawKeyHex, identityKeyHex} {
			revoked, rerr := d.store.IsAuthKeyRevoked(ctx, keyHex)
			if rerr != nil {
				return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "AUTH_STORE_UNAVAILABLE")
			}
			if revoked {
				return loginTokenTarget{}, loginTokenAuth{}, authErr(401, "AUTH_KEY_UNREGISTERED")
			}
		}
	}
	var keyBytes []byte
	var salt int64
	var keyType int
	var expiresIn int
	if rawKeyHex == identityKeyHex && sess.AuthKey.AuthKeyType == mtp.AuthKeyTypePerm {
		keyBytes = append([]byte(nil), sess.AuthKey.AuthKey...)
		salt = sess.ServerSalt()
		keyType = sess.AuthKey.AuthKeyType
		expiresIn = int(sess.AuthKey.ExpiresIn)
	} else if perm := d.permSessionFor(ctx, sess); perm != nil && perm.AuthKey != nil {
		keyBytes = append([]byte(nil), perm.AuthKey.AuthKey...)
		salt = perm.ServerSalt()
		keyType = perm.AuthKey.AuthKeyType
		expiresIn = int(perm.AuthKey.ExpiresIn)
		// The permanent key is what will be persisted, so the identity key id
		// must derive from it rather than from a possibly-evicted temp binding.
		if permKeyHex := normalizeKeyHex(perm.AuthKey.AuthKeyIDHex()); permKeyHex != "" {
			identityKeyHex = permKeyHex
		}
		if d.store != nil {
			revoked, rerr := d.store.IsAuthKeyRevoked(ctx, identityKeyHex)
			if rerr != nil {
				return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "AUTH_STORE_UNAVAILABLE")
			}
			if revoked {
				return loginTokenTarget{}, loginTokenAuth{}, authErr(401, "AUTH_KEY_UNREGISTERED")
			}
		}
	} else if d.store != nil {
		rec, found, err := d.store.AuthKeyByIDActive(ctx, identityKeyHex)
		if err != nil {
			return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "INTERNAL")
		}
		if !found || rec.KeyType != mtp.AuthKeyTypePerm {
			if rawKeyHex != identityKeyHex {
				return loginTokenTarget{}, loginTokenAuth{}, authErr(401, "AUTH_KEY_UNREGISTERED")
			}
			return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "INTERNAL")
		}
		keyBytes = append([]byte(nil), rec.AuthKey...)
		salt = rec.ServerSalt
		keyType = rec.KeyType
		expiresIn = rec.ExpiresIn
	} else {
		return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "INTERNAL")
	}
	if keyType != mtp.AuthKeyTypePerm || len(keyBytes) != 256 {
		return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "INTERNAL")
	}
	// The persisted identity key id must be the id derived from the key bytes
	// itself; a mismatch would write a corrupt auth_keys row.
	if _, derivedHex := mtp.AuthKeyIDFromKey(keyBytes); normalizeKeyHex(derivedHex) != identityKeyHex {
		return loginTokenTarget{}, loginTokenAuth{}, authErr(500, "INTERNAL")
	}
	sessionID := int64(0)
	if meta, ok := presenceMetaFromContext(ctx); ok {
		sessionID = meta.sessionID
	}
	if sessionID == 0 {
		sessionID = sess.LastSessionID()
	}
	if sessionID == 0 {
		sessionID = sess.SessionID()
	}
	deviceModel, systemVersion, appVersion, apiID := sess.DeviceInfo()
	target := loginTokenTarget{rawKeyHex: rawKeyHex, identityKeyHex: identityKeyHex, sessionID: sessionID}
	auth := loginTokenAuth{
		key: keyBytes, salt: salt, keyType: keyType, expiresIn: expiresIn,
		deviceModel: deviceModel, systemVersion: systemVersion, appVersion: appVersion,
		apiID: apiID, layer: int(sess.Layer()), ip: sess.LastIP(),
	}
	return target, auth, nil
}

const (
	loginTokenExportPerKeyPerMinute = 60
	loginTokenExportPerIPPerMinute  = 30
)

// allowLoginTokenExport limits new token creation per auth key and per IP so
// anonymous throwaway keys cannot churn the in-memory registry from one host.
func (d *Dispatcher) allowLoginTokenExport(ctx context.Context, st *database.Store, rawKeyHex, ip string) error {
	if st == nil || st.Redis == nil || rawKeyHex == "" {
		return nil
	}
	if err := allowLoginTokenRate(ctx, st, "auth:export_login_token:"+rawKeyHex, loginTokenExportPerKeyPerMinute); err != nil {
		return err
	}
	if ip != "" {
		if err := allowLoginTokenRate(ctx, st, "auth:export_login_token:ip:"+ip, loginTokenExportPerIPPerMinute); err != nil {
			return err
		}
	}
	return nil
}

func allowLoginTokenRate(ctx context.Context, st *database.Store, key string, limit int64) error {
	n, err := st.Redis.Incr(ctx, key).Result()
	if err != nil {
		return authErr(500, "INTERNAL")
	}
	if n == 1 {
		_ = st.Redis.Expire(ctx, key, time.Minute).Err()
	}
	if n > limit {
		return authErr(429, "FLOOD_WAIT_60")
	}
	return nil
}

// acceptLoginTokenTarget binds the requester's permanent key to userID, stores
// its authorization and auth key, and returns the created authorization row.
func (d *Dispatcher) acceptLoginTokenTarget(ctx context.Context, st *database.Store, userID int64,
	target loginTokenTarget, auth loginTokenAuth, now time.Time) (database.Authorization, bool, error) {
	if target.identityKeyHex == "" || len(auth.key) != 256 || auth.keyType != mtp.AuthKeyTypePerm {
		return database.Authorization{}, false, authErr(500, "INTERNAL")
	}
	row := database.Authorization{
		AuthKeyID:     target.identityKeyHex,
		UserID:        userID,
		Layer:         auth.layer,
		DeviceModel:   sanitizeAuthorizationText(auth.deviceModel, 128),
		Platform:      authorizationPlatform(auth.apiID),
		SystemVersion: sanitizeAuthorizationText(auth.systemVersion, 64),
		APID:          int(auth.apiID),
		AppVersion:    sanitizeAuthorizationText(auth.appVersion, 64),
		IP:            auth.ip,
		TTLDays:       d.defaultTTLDays,
	}
	// 事务内拒绝已吊销/已属于他人的目标 key, 并发 accept 或导出后被吊销都无法改绑
	bound, existed, err := st.BindLoginKey(ctx, row, auth.key, auth.keyType, auth.salt, auth.expiresIn, 0)
	if err != nil {
		switch {
		case errors.Is(err, database.ErrAuthKeyRevoked):
			return database.Authorization{}, false, errAuthTokenExpired()
		case errors.Is(err, database.ErrAuthKeyOwnerConflict):
			return database.Authorization{}, false, errAuthTokenAlreadyAccepted()
		}
		return database.Authorization{}, false, err
	}
	d.putAuthz(target.identityKeyHex, authzEntry{userID: userID, hash: bound.Hash})
	return bound, existed, nil
}

func (d *Dispatcher) finishLoginTokenTargetBinding(userID int64, target loginTokenTarget, now time.Time) {
	if d.sessions != nil {
		setSession := func(keyHex string) {
			raw, err := hex.DecodeString(keyHex)
			if err != nil {
				return
			}
			sess, err := d.sessions.GetSessionByAuthKeyID(raw)
			if err != nil || sess == nil {
				return
			}
			sess.SetIdentityKeyHex(target.identityKeyHex)
			sess.SetUserID(userID)
		}
		setSession(target.rawKeyHex)
		if target.identityKeyHex != target.rawKeyHex {
			setSession(target.identityKeyHex)
		}
	}
	if d.userBinder != nil && target.rawKeyHex != "" {
		d.userBinder(userID, target.rawKeyHex, target.sessionID)
	}
	if d.sessionPush != nil && target.sessionID != 0 {
		upd := &tg.UpdateShort{Update: &tg.UpdateLoginToken{}, Date: int(now.Unix())}
		d.sessionPush(userID, target.rawKeyHex, target.sessionID, upd)
	}
}
