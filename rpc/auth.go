package rpc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/nyaruka/phonenumbers"
	"github.com/redis/go-redis/v9"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

// auth key rpcs
func registerAuthHandlers(d *Dispatcher) {
	registerCountriesHandler(d)         //国家列表
	registerConfigHandler(d)            //help.getConfig
	registerAppConfigHandler(d)         //help.getAppConfig
	registerHelpHandlers(d)             //help.getNearestDC/getTermsOfServiceUpdate/getTimezonesList
	registerSendCodeHandler(d)          //auth.sendCode
	registerResendCodeHandler(d)        //auth.resendCode
	registerCancelCodeHandler(d)        //auth.cancelCode
	registerReportMissingCodeHandler(d) //auth.reportMissingCode
	registerSignInHandler(d)            //auth.signIn
	registerSignUpHandler(d)            //auth.signUp
	registerQRLoginHandlers(d)          //auth.exportLoginToken/importLoginToken/acceptLoginToken
}

const (
	codeChannelSMS    = "sms"
	codeChannelDevice = "device"
)

func authErr(code int, msg string) error { return tgerr.New(code, msg) }

func authStore(d *Dispatcher) (*database.Store, error) {
	if d.store == nil {
		return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	return d.store, nil
}

func normalizePhone(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	var b strings.Builder
	for i, r := range raw {
		switch {
		case r == '+' && i == 0:
			// leading international prefix is optional and stripped from the canonical form
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == ' ' || r == '-' || r == '(' || r == ')' || r == '\t':
			// strip separators
		default:
			return "", false
		}
	}
	digits := b.String()
	if len(digits) < 5 || len(digits) > 20 {
		return "", false
	}
	//手机号验证
	num, err := phonenumbers.Parse("+"+digits, "")      // 解析手机号
	if err != nil || !phonenumbers.IsValidNumber(num) { // 解析失败或无效手机号
		return "", false //返回空字符串和false表示无效手机号
	}
	return strconv.FormatInt(int64(num.GetCountryCode()), 10) + strconv.FormatUint(num.GetNationalNumber(), 10), true // 返回国家代码和国家号码的组合字符串，以及true表示有效手机号
}

func validName(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	n := 0
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
		n++
		if n > 128 {
			return false
		}
	}
	return true
}

func validCodeHash(h string) bool {
	if len(h) != 32 {
		return false
	}
	for _, c := range h {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// auth.sendCode: always SMS, test code goes to the log
func registerSendCodeHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthSendCode, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthSendCodeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if !d.apiAllowed(ctx, req.APIID, req.APIHash) {
			return nil, authErr(400, "API_ID_INVALID")
		}
		phone, ok := normalizePhone(req.PhoneNumber)
		if !ok {
			return nil, authErr(400, "PHONE_NUMBER_INVALID")
		}

		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		ip := ""
		if sess := rpcSession(ctx); sess != nil {
			ip = sess.LastIP()
		}
		if err := st.AllowSendCode(ctx, phone, ip); err != nil {
			if errors.Is(err, database.ErrSendCodeFlood) {
				return nil, authErr(429, "FLOOD_WAIT_60")
			}
			return nil, err
		}
		testMode := testModeEnabled()
		code, hash, err := st.SaveCode(ctx, phone, testMode)
		if err != nil {
			return nil, err
		}
		if testMode {
			//fix: no sms gateway, print the code instead
			d.log.Info("auth: test verification code", "phone", phone, "code", code, "hash", hash)
		}

		sentType := tg.AuthSentCodeTypeClass(&tg.AuthSentCodeTypeSMS{Length: len(code)})
		u, uerr := st.FindUserByPhone(ctx, phone)
		if uerr != nil && !errors.Is(uerr, sql.ErrNoRows) {
			d.rollbackSendCode(ctx, st, hash, phone, ip)
			return nil, uerr
		}
		if uerr == nil && u != nil {
			auths, lerr := st.ListAuthorizations(ctx, u.ID, 1)
			if lerr != nil {
				d.rollbackSendCode(ctx, st, hash, phone, ip)
				return nil, lerr
			}
			if len(auths) > 0 {
				// The account already has a logged-in device: deliver the code
				// through the 777000 service chat instead of SMS.
				if err := d.sendLoginCodeNotice(ctx, st, u.ID, code); err != nil {
					d.log.Error("rpc: send login code notice", "user_id", u.ID, "err", err)
					d.rollbackSendCode(ctx, st, hash, phone, ip)
					return nil, authErr(500, "INTERNAL")
				}
				sentType = &tg.AuthSentCodeTypeApp{Length: len(code)}
			}
		}

		channel := codeChannelSMS
		if _, ok := sentType.(*tg.AuthSentCodeTypeApp); ok {
			channel = codeChannelDevice
		}
		// 验证码已落库并送达, 渠道只用于投递诊断, 写入失败不阻断登录
		if err := st.SetCodeChannel(ctx, hash, channel); err != nil {
			d.log.Warn("rpc: set code channel", "hash", hash, "err", err)
		}

		out := &tg.AuthSentCode{
			Type:          sentType,
			PhoneCodeHash: hash,
		}
		out.SetNextType(&tg.AuthCodeTypeSMS{})
		out.SetTimeout(60)
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register sendCode", "err", err)
	}
}

// canonicalCodePhone returns the canonical phone stored for hash, PHONE_CODE_EXPIRED
// when the hash is unknown or belongs to a different phone.
func canonicalCodePhone(ctx context.Context, st *database.Store, hash, phone string) (string, error) {
	stored, err := st.PhoneForHash(ctx, hash)
	if errors.Is(err, redis.Nil) || errors.Is(err, database.ErrCodeNotFound) {
		return "", errPhoneCodeExpired()
	}
	if err != nil {
		return "", err
	}
	canonical := stored
	if c, ok := normalizePhone(stored); ok {
		canonical = c
	}
	if canonical != phone {
		return "", errPhoneCodeExpired()
	}
	return stored, nil
}

func errPhoneCodeExpired() error { return authErr(400, "PHONE_CODE_EXPIRED") }

// rollbackSendCode discards a code that could not be delivered and refunds the
// send-code cooldown so the client can retry immediately.
func (d *Dispatcher) rollbackSendCode(ctx context.Context, st *database.Store, hash, phone, ip string) {
	if err := st.CancelCode(ctx, hash, phone); err != nil {
		d.log.Warn("rpc: rollback undelivered code", "err", err)
	}
	if err := st.ReleaseSendCode(ctx, phone, ip); err != nil {
		d.log.Warn("rpc: release sendcode cooldown", "err", err)
	}
}

// auth.resendCode: premium accounts resend by SMS, regular accounts can only
// resend through their already logged-in device (777000 service chat).
func registerResendCodeHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthResendCode, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthResendCodeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		phone, ok := normalizePhone(req.PhoneNumber)
		if !ok {
			return nil, authErr(406, "PHONE_NUMBER_INVALID")
		}
		hash := req.PhoneCodeHash
		if hash == "" {
			return nil, authErr(400, "PHONE_CODE_HASH_EMPTY")
		}
		if !validCodeHash(hash) {
			return nil, errPhoneCodeExpired()
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		storedPhone, err := canonicalCodePhone(ctx, st, hash, phone)
		if err != nil {
			return nil, err
		}

		u, uerr := st.FindUserByPhone(ctx, phone)
		if uerr != nil && !errors.Is(uerr, sql.ErrNoRows) {
			return nil, uerr
		}
		premium := uerr == nil && u != nil && u.Premium
		if !premium {
			if uerr != nil || u == nil {
				return nil, authErr(406, "SEND_CODE_UNAVAILABLE")
			}
			auths, aerr := st.ListAuthorizations(ctx, u.ID, 1)
			if aerr != nil {
				return nil, aerr
			}
			if len(auths) == 0 {
				return nil, authErr(406, "SEND_CODE_UNAVAILABLE")
			}
		}

		ip := ""
		if sess := rpcSession(ctx); sess != nil {
			ip = sess.LastIP()
		}
		if err := st.AllowResendCode(ctx, phone, ip); err != nil {
			if errors.Is(err, database.ErrSendCodeFlood) {
				return nil, authErr(429, "FLOOD_WAIT_60")
			}
			return nil, err
		}
		testMode := testModeEnabled()
		resend, err := st.ResendCode(ctx, hash, storedPhone, testMode)
		if err != nil {
			
			if rerr := st.ReleaseResendCode(ctx, phone, ip); rerr != nil {
				d.log.Warn("rpc: release resend cooldown", "err", rerr)
			}
			if errors.Is(err, database.ErrCodeNotFound) {
				return nil, errPhoneCodeExpired()
			}
		//if err != nil {
			return nil, err
		}
		code := resend.Code
		if testMode {
			d.log.Info("auth: test verification code", "phone", phone, "code", code, "hash", hash, "resend", true)
		}

		sentType := tg.AuthSentCodeTypeClass(&tg.AuthSentCodeTypeSMS{Length: len(code)})
		channel := codeChannelSMS
		if !premium {
			channel = codeChannelDevice
			if err := d.sendLoginCodeNotice(ctx, st, u.ID, code); err != nil {
				d.log.Error("rpc: send login code notice", "user_id", u.ID, "err", err)
				// 投递失败: 恢复旧验证码并退还冷却, 避免旧码已失效而新码不可达
				if rerr := st.RestoreResendCode(ctx, hash, resend); rerr != nil {
					d.log.Warn("rpc: restore resend code", "err", rerr)
				}
				if rerr := st.ReleaseResendCode(ctx, phone, ip); rerr != nil {
					d.log.Warn("rpc: release resend cooldown", "err", rerr)
				}
				return nil, authErr(500, "INTERNAL")
			}
			sentType = &tg.AuthSentCodeTypeApp{Length: len(code)}
		}
		if err := st.SetCodeChannel(ctx, hash, channel); err != nil {
			d.log.Warn("rpc: set code channel", "hash", hash, "err", err)
		}

		out := &tg.AuthSentCode{
			Type:          sentType,
			PhoneCodeHash: hash,
		}
		out.SetNextType(&tg.AuthCodeTypeSMS{})
		out.SetTimeout(60)
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register resendCode", "err", err)
	}
}

// auth.cancelCode: invalidate a pending login code.
func registerCancelCodeHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthCancelCode, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthCancelCodeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		phone, ok := normalizePhone(req.PhoneNumber)
		if !ok {
			return nil, authErr(406, "PHONE_NUMBER_INVALID")
		}
		hash := req.PhoneCodeHash
		if !validCodeHash(hash) {
			return nil, errPhoneCodeExpired()
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		storedPhone, err := canonicalCodePhone(ctx, st, hash, phone)
		if err != nil {
			return nil, err
		}
		if err := st.CancelCode(ctx, hash, storedPhone); err != nil {
			if errors.Is(err, database.ErrCodeNotFound) {
				return nil, errPhoneCodeExpired()
			}
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register cancelCode", "err", err)
	}
}

// auth.reportMissingCode: official clients report that the login code SMS was
// not delivered. It only records desensitized delivery diagnostics; it never
// resends the code or mutates the login state.
func registerReportMissingCodeHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthReportMissingCode, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthReportMissingCodeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		phone, ok := normalizePhone(req.PhoneNumber)
		if !ok {
			return nil, authErr(400, "PHONE_NUMBER_INVALID")
		}
		hash := req.PhoneCodeHash
		if !validCodeHash(hash) {
			return nil, authErr(400, "PHONE_CODE_INVALID")
		}
		authKeyHex := ""
		sessionID := int64(0)
		clientType := ""
		if meta, ok := presenceMetaFromContext(ctx); ok {
			authKeyHex = normalizeKeyHex(meta.authKeyHex)
			sessionID = meta.sessionID
		}
		if sess := rpcSession(ctx); sess != nil {
			// 记录永久 key: 临时 key 会话也能与 authorizations.auth_key_id 关联
			if key := d.identityKeyHex(sess); key != "" {
				authKeyHex = key
			}
			if sessionID == 0 {
				sessionID = sess.LastSessionID()
				if sessionID == 0 {
					sessionID = sess.SessionID()
				}
			}
			if _, _, _, apiID := sess.DeviceInfo(); apiID != 0 {
				info := mtp.DeviceInfo{APID: apiID}
				clientType = sanitizeAuthorizationText(info.ClientType(), database.MaxAuthDeliveryClientTypeBytes)
			}
		}
		if authKeyHex == "" || sessionID == 0 {
			return nil, authErr(500, "INTERNAL")
		}
		mnc := strings.TrimSpace(req.Mnc)
		for _, r := range mnc {
			if (r < '0' || r > '9') || len(mnc) > database.MaxAuthDeliveryMNCBytes {
				return nil, authErr(400, "PHONE_CODE_INVALID")
			}
		}

		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		storedPhone, err := st.PhoneForHash(ctx, hash)
		if errors.Is(err, redis.Nil) || errors.Is(err, database.ErrCodeNotFound) {
			return nil, errPhoneCodeExpired()
		}
		if err != nil {
			return nil, err
		}
		canonical := storedPhone
		if c, ok := normalizePhone(storedPhone); ok {
			canonical = c
		}
		if canonical != phone {
			return nil, authErr(400, "PHONE_CODE_INVALID")
		}
		channel, reportable, err := st.CodeReportable(ctx, hash)
		if err != nil {
			d.log.Error("rpc: check reportable code", "err", err)
			return nil, authErr(500, "INTERNAL")
		}
		if !reportable {
			return nil, authErr(400, "PHONE_CODE_INVALID")
		}

		issuedUserID := int64(0)
		u, uerr := st.FindUserByPhone(ctx, phone)
		if uerr == nil && u != nil {
			issuedUserID = u.ID
		} else if uerr != nil && !errors.Is(uerr, sql.ErrNoRows) {
			return nil, uerr
		}
		phoneSum := sha256.Sum256([]byte(phone))
		codeSum := sha256.Sum256([]byte(hash))
		_, _, err = st.CreateAuthDeliveryReport(ctx, database.AuthDeliveryReport{
			AuthKeyID:    authKeyHex,
			SessionID:    sessionID,
			ClientType:   clientType,
			PhoneHash:    hex.EncodeToString(phoneSum[:]),
			CodeHash:     hex.EncodeToString(codeSum[:]),
			IssuedUserID: issuedUserID,
			Channel:      channel,
			MNC:          mnc,
			CreatedAt:    time.Now(),
		})
		switch {
		case err == nil:
			return &tg.BoolTrue{}, nil
		case errors.Is(err, database.ErrAuthDeliveryRateLimited):
			return nil, authErr(429, "FLOOD_WAIT_60")
		case errors.Is(err, database.ErrAuthDeliveryReportInvalid):
			return nil, authErr(400, "PHONE_CODE_INVALID")
		default:
			d.log.Error("rpc: create auth delivery report", "err", err)
			return nil, authErr(500, "INTERNAL")
		}
	}); err != nil {
		d.log.Warn("rpc: register reportMissingCode", "err", err)
	}
}

// auth.signIn: existing phone logs in, new phone gets signUpRequired
func registerSignInHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthSignIn, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthSignInRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if _, ok := normalizePhone(req.PhoneNumber); !ok {
			return nil, authErr(400, "PHONE_NUMBER_INVALID")
		}
		hash := req.PhoneCodeHash
		if !validCodeHash(hash) {
			return nil, authErr(400, "BAD_REQUEST")
		}
		code, hasCode := req.GetPhoneCode()
		if !hasCode || code == "" {
			return nil, authErr(400, "PHONE_CODE_EMPTY")
		}

		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		storedPhone, err := st.PhoneForHash(ctx, hash)
		if errors.Is(err, redis.Nil) || errors.Is(err, database.ErrCodeNotFound) {
			return nil, authErr(400, "PHONE_CODE_EXPIRED")
		}
		if err != nil {
			return nil, err
		}
		// The verified hash remains the identity between sendCode and signIn; normalize its stored
		// value so codes issued before canonicalization still resolve the same account.
		if canonical, ok := normalizePhone(storedPhone); ok {
			storedPhone = canonical
		}
		if err := st.VerifyCode(ctx, hash, code); err != nil {
			switch {
			case errors.Is(err, database.ErrCodeTooManyAttempts):
				return nil, authErr(429, "FLOOD_WAIT_60")
			case errors.Is(err, database.ErrCodeMismatch):
				return nil, authErr(400, "PHONE_CODE_INVALID")
			default:
				return nil, authErr(400, "PHONE_CODE_EXPIRED")
			}
		}

		u, err := st.FindUserByPhone(ctx, storedPhone)
		if errors.Is(err, sql.ErrNoRows) {
			//fix: let signUp prove the verified hash, no long-lived session state
			if err := st.MarkPendingSignup(ctx, hash, storedPhone); err != nil {
				return nil, err
			}
			return &tg.AuthAuthorizationSignUpRequired{}, nil
		}
		if err != nil {
			return nil, err
		}
		if err := d.bindSessionUser(ctx, st, u); err != nil {
			return nil, err
		}
		return d.authorizationFor(ctx, st, u), nil
	}); err != nil {
		d.log.Warn("rpc: register signIn", "err", err)
	}
}

// auth.signUp: new account with first/last name from the client
func registerSignUpHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthSignUp, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthSignUpRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.handleSignUp(ctx, req.PhoneNumber, req.PhoneCodeHash, req.FirstName, req.LastName)
	}); err != nil {
		d.log.Warn("rpc: register signUp", "err", err)
	}
}

// shared by canonical auth.signUp and the d android private alia
func (d *Dispatcher) handleSignUp(ctx context.Context, phoneNumber, phoneCodeHash, firstName, lastName string) (layerx.Out, error) {
	if _, ok := normalizePhone(phoneNumber); !ok {
		return nil, authErr(400, "PHONE_NUMBER_INVALID")
	}
	first := strings.TrimSpace(firstName)
	if !validName(first) {
		return nil, authErr(400, "FIRSTNAME_INVALID")
	}
	last := strings.TrimSpace(lastName)
	if last != "" && !validName(last) {
		return nil, authErr(400, "LASTNAME_INVALID")
	}
	if !validCodeHash(phoneCodeHash) {
		return nil, authErr(400, "BAD_REQUEST")
	}

	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	pending, err := st.TakePendingSignup(ctx, phoneCodeHash)
	if errors.Is(err, database.ErrCodeNotFound) {
		return nil, authErr(400, "PHONE_CODE_EXPIRED")
	}
	if err != nil {
		return nil, err
	}
	// signUp may carry a differently formatted phone; the verified hash phone is canonicalized
	// before lookup/creation so formatting variants cannot create duplicate accounts.
	if canonical, ok := normalizePhone(pending); ok {
		pending = canonical
	}
	u, err := st.FindUserByPhone(ctx, pending)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if u == nil {
		u, err = st.CreateUser(ctx, pending, first, last)
		if err != nil {
			return nil, err
		}
	}
	if err := d.bindSessionUser(ctx, st, u); err != nil {
		return nil, err
	}
	return d.authorizationFor(ctx, st, u), nil
}

// bind the auth key on this session to the user and remember who logged in
func (d *Dispatcher) bindSessionUser(ctx context.Context, st *database.Store, u *database.User) error {
	sess := rpcSession(ctx)
	if sess == nil || sess.AuthKey == nil {
		return authErr(500, "INTERNAL")
	}
	if pack, code, ok := sessionLanguage(ctx); ok && code != "" {
		if pack == "" {
			pack = defaultLangPack
		}
		d.persistUserLanguage(u.ID, pack, code)
	}

	rawKeyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	perm := sess
	//fix: login rides the temp key, persist the perm key it was bound to
	if sess.AuthKey.AuthKeyType != mtp.AuthKeyTypePerm {
		perm = d.permSessionFor(ctx, sess)
		if perm == nil || perm.AuthKey == nil {
			d.log.Warn("rpc: login missing perm session", "session_key", rawKeyHex, "key_type", sess.AuthKey.AuthKeyType)
			return authErr(401, "AUTH_KEY_UNREGISTERED")
		}
	}
	if perm == nil || perm.AuthKey == nil {
		return authErr(500, "INTERNAL")
	}
	permKeyHex := normalizeKeyHex(perm.AuthKey.AuthKeyIDHex())
	// 兜底: 临时 key 已撤销(墓碑)的不允许再登录
	if rawKeyHex != "" && rawKeyHex != permKeyHex {
		revoked, rerr := st.IsAuthKeyRevoked(ctx, rawKeyHex)
		if rerr != nil {
			return authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		if revoked {
			d.log.Warn("rpc: login with revoked auth key", "auth_key_id", rawKeyHex)
			return authErr(401, "AUTH_KEY_UNREGISTERED")
		}
	}
	perm.SetIdentityKeyHex(permKeyHex)
	if sess != perm {
		sess.SetIdentityKeyHex(permKeyHex)
	}
	deviceModel, systemVersion, appVersion, apiID := sess.DeviceInfo()
	// 墓碑/归属校验与写入在同一事务内完成, 登录与并发吊销不会互相覆盖
	bound, existed, err := st.BindLoginKey(ctx, database.Authorization{
		AuthKeyID:     permKeyHex,
		UserID:        u.ID,
		Layer:         int(perm.Layer()),
		DeviceModel:   sanitizeAuthorizationText(deviceModel, 128),
		Platform:      authorizationPlatform(apiID),
		SystemVersion: sanitizeAuthorizationText(systemVersion, 64),
		APID:          int(apiID),
		AppVersion:    sanitizeAuthorizationText(appVersion, 64),
		IP:            sess.LastIP(),
		TTLDays:       d.defaultTTLDays,
	}, perm.AuthKey.AuthKey, perm.AuthKey.AuthKeyType, perm.ServerSalt(),
		int(perm.AuthKey.ExpiresIn), perm.AuthKey.ExpiresAt)
	if err != nil {
		switch {
		case errors.Is(err, database.ErrAuthKeyRevoked):
			d.log.Warn("rpc: login with revoked auth key", "auth_key_id", permKeyHex)
			return authErr(401, "AUTH_KEY_UNREGISTERED")
		case errors.Is(err, database.ErrAuthKeyOwnerConflict):
			d.log.Warn("rpc: login auth key already bound to another user", "auth_key_id", permKeyHex)
			return authErr(401, "AUTH_KEY_UNREGISTERED")
		}
		d.log.Error("rpc: write authorization", "user_id", u.ID, "err", err)
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	hash := bound.Hash
	if !existed {
		d.registerNewAuthorization(ctx, st, u.ID, permKeyHex)
	}
	//fix: 登录缓存以库为准, 防止并发撤销后 putAuthz 把已删授权又写回内存
	switch row, found, lerr := st.AuthorizationByKey(ctx, permKeyHex); {
	case lerr != nil:
		//回读失败不能吞, 用刚写入的 hash 兜底, 否则登录成功后业务 RPC 全 401
		d.log.Warn("rpc: read authorization after login", "user_id", u.ID, "err", lerr)
		d.putAuthz(permKeyHex, authzEntry{userID: u.ID, hash: hash})
	case found && row.UserID == u.ID:
		d.putAuthz(permKeyHex, authzEntry{userID: row.UserID, hash: row.Hash})
	}
	d.log.Debug("rpc: login bound authorization", "user_id", u.ID, "auth_key_id", permKeyHex, "hash", hash,
		"device", sanitizeAuthorizationText(deviceModel, 128), "platform", authorizationPlatform(apiID),
		"app_version", sanitizeAuthorizationText(appVersion, 64), "api_id", apiID)

	perm.SetUserID(u.ID)
	if sess != perm {
		sess.SetUserID(u.ID)
	}
	if !existed {
		notice := database.Authorization{
			AuthKeyID:     permKeyHex,
			UserID:        u.ID,
			Layer:         int(perm.Layer()),
			DeviceModel:   sanitizeAuthorizationText(deviceModel, 128),
			Platform:      authorizationPlatform(apiID),
			SystemVersion: sanitizeAuthorizationText(systemVersion, 64),
			APID:          int(apiID),
			AppVersion:    sanitizeAuthorizationText(appVersion, 64),
			IP:            sess.LastIP(),
			CreatedAt:     time.Now(),
		}
		if err := d.sendNewLoginNotice(ctx, st, u, notice); err != nil {
			d.log.Warn("rpc: send new login notice", "user_id", u.ID, "err", err)
		}
	}
	d.bindPresenceConnUser(ctx, u.ID)
	d.announceSessionOnline(ctx, u.ID)
	return nil
}

// tg.User for auth.authorization
func (d *Dispatcher) authorizationFor(ctx context.Context, st *database.Store, u *database.User) *tg.AuthAuthorization {
	return &tg.AuthAuthorization{User: d.userTLFor(ctx, st, u, u.ID)}
}
