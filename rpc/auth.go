package rpc

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"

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
	registerCountriesHandler(d) //国家列表
	registerConfigHandler(d)    //help.getConfig
	registerAppConfigHandler(d) //help.getAppConfig
	registerHelpHandlers(d)     //help.getNearestDC/getTermsOfServiceUpdate/getTimezonesList
	registerSendCodeHandler(d)  //auth.sendCode
	registerSignInHandler(d)    //auth.signIn
	registerSignUpHandler(d)    //auth.signUp
}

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
	num, err := phonenumbers.Parse("+"+digits, "") // 解析手机号
	if err != nil || !phonenumbers.IsValidNumber(num) {// 解析失败或无效手机号
		return "", false//返回空字符串和false表示无效手机号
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

		out := &tg.AuthSentCode{
			Type:          &tg.AuthSentCodeTypeSMS{Length: len(code)},
			PhoneCodeHash: hash,
		}
		out.SetNextType(&tg.AuthCodeTypeSMS{})
		out.SetTimeout(60)
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register sendCode", "err", err)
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

	perm := sess
	//fix: login rides the temp key, persist the perm key it was bound to
	if sess.AuthKey.AuthKeyType != mtp.AuthKeyTypePerm {
		perm = d.permSessionFor(ctx, sess)
	}
	if perm == nil || perm.AuthKey == nil {
		d.log.Warn("rpc: login missing perm session", "session_key", sess.AuthKey.AuthKeyIDHex(), "key_type", sess.AuthKey.AuthKeyType)
		return authErr(500, "INTERNAL")
	}
	permKeyHex := normalizeKeyHex(perm.AuthKey.AuthKeyIDHex())
	perm.SetIdentityKeyHex(permKeyHex)
	if sess != perm {
		sess.SetIdentityKeyHex(permKeyHex)
	}
	//fix: salt must match the one used to encrypt this session
	if err := st.SaveAuthKey(ctx, permKeyHex, perm.AuthKey.AuthKey,
		u.ID, perm.AuthKey.AuthKeyType, perm.ServerSalt(), int(perm.AuthKey.ExpiresIn), perm.AuthKey.ExpiresAt); err != nil {
		d.log.Warn("rpc: save auth key", "err", err)
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}

	deviceModel, systemVersion, appVersion, apiID := sess.DeviceInfo()
	_, existed, exErr := st.AuthorizationByKey(ctx, permKeyHex)
	if exErr != nil {
		//fix: 预读失败就登录失败, 不能悄悄跳过未确认标记
		d.log.Warn("rpc: read existing authorization", "user_id", u.ID, "err", exErr)
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	hash, err := st.UpsertAuthorization(ctx, database.Authorization{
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
	})
	if err != nil {
		d.log.Error("rpc: write authorization", "user_id", u.ID, "err", err)
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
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
	d.bindPresenceConnUser(ctx, u.ID)
	d.announceSessionOnline(ctx, u.ID)
	return nil
}

// tg.User for auth.authorization
func (d *Dispatcher) authorizationFor(ctx context.Context, st *database.Store, u *database.User) *tg.AuthAuthorization {
	return &tg.AuthAuthorization{User: d.userTLFor(ctx, st, u, u.ID)}
}
