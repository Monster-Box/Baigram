package rpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
	"github.com/Monster-Box/Baigram/otpdelivery"
)

// Two-factor authentication (2FA) over Telegram's SRP protocol.
//
// Recovery email codes (recovery-email confirmation and password recovery) are
// 22222 in test mode and random otherwise. Both require an email sender.

const srpHashSize = 256

var (
	srpBaseSalt1 = []byte{0xEC, 0xF8, 0x73, 0x76, 0x65, 0xBC, 0x77, 0x5A}
	srpBaseSalt2 = []byte{0xBE, 0xDE, 0x48, 0x88, 0x8C, 0x0F, 0x42, 0xAC, 0x34, 0xFF, 0xD1, 0xD4, 0x93, 0x5D, 0x8B, 0x21}
	srpG         = 3
	srpP         = mustDecodeHex("c71caeb9c6b1c9048e6c522f70f13f73980d40238e3e21c14934d037563d930f48198a0aa7c14058229493d22530f4dbfa336f6e0ac925139543aed44cce7c3720fd51f69458705ac68cd4fe6b6b13abdc9746512969328454f18faf8c595f642477fe96bb2a941d5bcd1d4ac8cc49880708fa9b378e3c4f3a9060bee67cf9a4a4a695811051907e162753b56b0f6b410dba74d8a84b2a14b3144e0ef1284754fd17ed950d5965b4b9dd46582db1178d169c6bc465b0d6ff9ca3928fef5b9ae4e418fc15e83ebea0f87fa9ff5eed70050ded2849f47bf959d956850ce929851f0d8115f635b105ee2e4e15d04b2454bf6f4fadf034b10403119cd8e3b92fcc5b")

	defaultSecureSalt   = []byte{0x7D, 0x04, 0xB3, 0x4B, 0x94, 0x82, 0x8C, 0x3D}
	defaultSecureRandom = []byte("baigram-secure-random-0123456789")

	errSRPHashInvalid     = errors.New("srp: password hash invalid")
	errSRPIDInvalid       = errors.New("srp: srp id invalid")
	errSRPPasswordChanged = errors.New("srp: password changed")
	errNewSettingsInvalid = errors.New("srp: new settings invalid")
	errNewSaltInvalid     = errors.New("srp: new salt invalid")
)

func mustDecodeHex(s string) []byte {
	out, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return out
}

func passwordErr(err error) error {
	switch {
	case errors.Is(err, errSRPHashInvalid):
		return authErr(400, "PASSWORD_HASH_INVALID")
	case errors.Is(err, errSRPIDInvalid):
		return authErr(400, "SRP_ID_INVALID")
	case errors.Is(err, errSRPPasswordChanged):
		return authErr(400, "SRP_PASSWORD_CHANGED")
	case errors.Is(err, errNewSettingsInvalid):
		return authErr(400, "NEW_SETTINGS_INVALID")
	case errors.Is(err, errNewSaltInvalid):
		return authErr(400, "NEW_SALT_INVALID")
	default:
		return err
	}
}

func randomSecureRandom() []byte {
	b, err := randomBytes(srpHashSize)
	if err != nil || len(b) == 0 {
		return append([]byte(nil), defaultSecureRandom...)
	}
	return b
}

func newDefaultUserPassword(userID int64) database.UserPassword {
	return database.UserPassword{
		UserID:       userID,
		CurrentSalt1: append([]byte(nil), srpBaseSalt1...),
		CurrentSalt2: append([]byte(nil), srpBaseSalt2...),
		CurrentG:     srpG,
		CurrentP:     append([]byte(nil), srpP...),
		SecureRandom: randomSecureRandom(),
	}
}

func normalizeUserPassword(p *database.UserPassword) {
	if len(p.CurrentP) == 0 || p.CurrentG == 0 {
		p.CurrentSalt1 = append([]byte(nil), srpBaseSalt1...)
		p.CurrentSalt2 = append([]byte(nil), srpBaseSalt2...)
		p.CurrentG = srpG
		p.CurrentP = append([]byte(nil), srpP...)
	}
	if len(p.SecureRandom) == 0 {
		p.SecureRandom = randomSecureRandom()
	}
}

type passwordCheck struct {
	Empty bool
	SRPID int64
	A     []byte
	M1    []byte
}

func passwordCheckFromTL(in tg.InputCheckPasswordSRPClass) passwordCheck {
	if srp, ok := in.(*tg.InputCheckPasswordSRP); ok && srp != nil {
		return passwordCheck{SRPID: srp.SRPID, A: srp.A, M1: srp.M1}
	}
	return passwordCheck{Empty: true}
}

func padSRP(in []byte) []byte {
	if len(in) >= srpHashSize {
		return append([]byte(nil), in[len(in)-srpHashSize:]...)
	}
	out := make([]byte, srpHashSize)
	copy(out[srpHashSize-len(in):], in)
	return out
}

func sha256Bytes(parts ...[]byte) []byte {
	h := sha256.New()
	for _, part := range parts {
		_, _ = h.Write(part)
	}
	return h.Sum(nil)
}

func srpGoodLarge(n, p *big.Int) bool {
	return n.Sign() > 0 && new(big.Int).Sub(p, n).Sign() > 0
}

// calcSRPB computes B = (k*v + g^b) mod p for a fresh secret b.
func calcSRPB(secret, verifier []byte) ([]byte, error) {
	p := new(big.Int).SetBytes(srpP)
	g := big.NewInt(int64(srpG))
	v := new(big.Int).SetBytes(verifier)
	if !srpGoodLarge(v, p) {
		return nil, errSRPHashInvalid
	}
	b := new(big.Int).SetBytes(secret)
	k := new(big.Int).SetBytes(sha256Bytes(padSRP(srpP), padSRP(g.Bytes())))
	kv := new(big.Int).Mul(k, v)
	kv.Mod(kv, p)
	gb := new(big.Int).Exp(g, b, p)
	out := new(big.Int).Add(kv, gb)
	out.Mod(out, p)
	return padSRP(out.Bytes()), nil
}

// calcSRPM1 recomputes the client's M1 proof from the stored SRP verifier and
// the server challenge.
func calcSRPM1(p database.UserPassword, aBytes []byte) ([]byte, error) {
	modulus := new(big.Int).SetBytes(srpP)
	g := big.NewInt(int64(srpG))
	a := new(big.Int).SetBytes(aBytes)
	if !srpGoodLarge(a, modulus) {
		return nil, errSRPHashInvalid
	}
	v := new(big.Int).SetBytes(p.SRPVerifier)
	if !srpGoodLarge(v, modulus) {
		return nil, errSRPHashInvalid
	}
	b := new(big.Int).SetBytes(p.SRPBSecret)
	bForHash := padSRP(p.SRPB)
	aForHash := padSRP(aBytes)
	u := new(big.Int).SetBytes(sha256Bytes(aForHash, bForHash))
	if u.Sign() <= 0 {
		return nil, errSRPHashInvalid
	}
	vu := new(big.Int).Exp(v, u, modulus)
	sBase := new(big.Int).Mul(a, vu)
	sBase.Mod(sBase, modulus)
	s := new(big.Int).Exp(sBase, b, modulus)
	k := sha256Bytes(padSRP(s.Bytes()))
	pHash := sha256Bytes(padSRP(srpP))
	gHash := sha256Bytes(padSRP(g.Bytes()))
	xor := make([]byte, len(pHash))
	for i := range pHash {
		xor[i] = pHash[i] ^ gHash[i]
	}
	return sha256Bytes(
		xor,
		sha256Bytes(p.CurrentSalt1),
		sha256Bytes(p.CurrentSalt2),
		aForHash,
		bForHash,
		k,
	), nil
}

func checkSRP(p database.UserPassword, check passwordCheck) error {
	if check.Empty {
		if p.HasPassword {
			return errSRPHashInvalid
		}
		return nil
	}
	if !p.HasPassword {
		return errSRPHashInvalid
	}
	if p.SRPID == 0 || p.SRPID != check.SRPID {
		return errSRPIDInvalid
	}
	if len(p.SRPVerifier) == 0 || len(p.SRPBSecret) == 0 || len(p.SRPB) == 0 {
		return errSRPPasswordChanged
	}
	got, err := calcSRPM1(p, check.A)
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(got, check.M1) != 1 {
		return errSRPHashInvalid
	}
	return nil
}

func validateNewPasswordSettings(in tg.AccountPasswordInputSettings) (*tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow, []byte, error) {
	hash, _ := in.GetNewPasswordHash()
	newAlgo, ok := in.GetNewAlgo()
	if !ok || len(hash) == 0 {
		return nil, nil, errNewSettingsInvalid
	}
	algo, ok := newAlgo.(*tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow)
	if !ok || algo == nil {
		return nil, nil, errNewSettingsInvalid
	}
	if algo.G != srpG || !bytes.Equal(algo.P, srpP) || !bytes.Equal(algo.Salt2, srpBaseSalt2) {
		return nil, nil, errNewSaltInvalid
	}
	if len(algo.Salt1) != len(srpBaseSalt1)+32 || !bytes.Equal(algo.Salt1[:len(srpBaseSalt1)], srpBaseSalt1) {
		return nil, nil, errNewSaltInvalid
	}
	if h, ok := in.GetHint(); ok && utf8.RuneCountInString(strings.TrimSpace(h)) > 255 {
		return nil, nil, errNewSettingsInvalid
	}
	v := new(big.Int).SetBytes(hash)
	if !srpGoodLarge(v, new(big.Int).SetBytes(srpP)) {
		return nil, nil, errSRPHashInvalid
	}
	return algo, hash, nil
}

func randomBytes(n int) ([]byte, error) {
	out := make([]byte, n)
	if _, err := rand.Read(out); err != nil {
		return nil, err
	}
	return out, nil
}

func randomNonZeroInt64() (int64, error) {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return 0, err
		}
		v := int64(binary.LittleEndian.Uint64(b[:]) & 0x7fffffffffffffff)
		if v != 0 {
			return v, nil
		}
	}
}

func validRecoveryEmail(email string) bool {
	return otpdelivery.ValidEmail(email)
}

// emailPattern masks an email address for the password recovery prompt.
func emailPattern(email string) string {
	email = strings.ToLower(strings.TrimSpace(email))
	at := strings.IndexByte(email, '@')
	if at <= 0 || at >= len(email)-1 {
		return ""
	}
	local := email[:at]
	if len(local) <= 1 {
		return "***" + email[at:]
	}
	return local[:1] + "***" + email[at:]
}

func tgPasswordAlgo(salt1, salt2 []byte, g int, p []byte) tg.PasswordKdfAlgoClass {
	if len(p) == 0 || g == 0 {
		return &tg.PasswordKdfAlgoUnknown{}
	}
	return &tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow{
		Salt1: append([]byte(nil), salt1...),
		Salt2: append([]byte(nil), salt2...),
		G:     g,
		P:     append([]byte(nil), p...),
	}
}

func tgAccountPassword(p database.UserPassword) *tg.AccountPassword {
	out := &tg.AccountPassword{
		NewAlgo:       tgPasswordAlgo(srpBaseSalt1, srpBaseSalt2, srpG, srpP),
		NewSecureAlgo: &tg.SecurePasswordKdfAlgoPBKDF2HMACSHA512iter100000{Salt: append([]byte(nil), defaultSecureSalt...)},
		SecureRandom:  append([]byte(nil), p.SecureRandom...),
	}
	if p.HasPassword {
		out.SetHasPassword(true)
		out.SetCurrentAlgo(tgPasswordAlgo(p.CurrentSalt1, p.CurrentSalt2, p.CurrentG, p.CurrentP))
		out.SetSRPB(append([]byte(nil), p.SRPB...))
		out.SetSRPID(p.SRPID)
	}
	if p.Hint != "" {
		out.SetHint(p.Hint)
	}
	if p.RecoveryEmail != "" && p.EmailConfirmed {
		out.SetHasRecovery(true)
	}
	if p.EmailUnconfirmedPattern != "" {
		out.SetEmailUnconfirmedPattern(p.EmailUnconfirmedPattern)
	}
	if p.PendingResetDate != 0 {
		out.SetPendingResetDate(p.PendingResetDate)
	}
	return out
}

// passwordFlowIdentity resolves the user bound to the current session's auth
// key. It is the only identity source for the 2FA continuation RPCs, which are
// reachable before the session is fully authorized (password_pending).
type passwordFlowIdentity struct {
	UserID  int64
	KeyHex  string
	Pending bool
	Row     database.Authorization
}

func (d *Dispatcher) passwordFlowIdentity(ctx context.Context, st *database.Store) (passwordFlowIdentity, error) {
	sess := rpcSession(ctx)
	if sess == nil || sess.AuthKey == nil {
		return passwordFlowIdentity{}, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	keyHex := d.identityKeyHex(sess)
	if keyHex == "" {
		return passwordFlowIdentity{}, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	row, found, err := st.AuthorizationByKey(ctx, keyHex)
	if err != nil {
		return passwordFlowIdentity{}, err
	}
	if !found || row.UserID == 0 {
		return passwordFlowIdentity{}, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	if uid := sess.UserID(); uid != 0 && uid != row.UserID {
		return passwordFlowIdentity{}, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	if row.PasswordPending && d.authorizationExpired(row, time.Now()) {
		// An abandoned password_pending login is retired lazily after
		// PendingAuthorizationTTL. Only report the incomplete login after the
		// CAS delete actually succeeded (a concurrent promotion must win).
		cutoff := time.Now().Add(-database.PendingAuthorizationTTL)
		if _, deleted, derr := st.DeletePendingAuthorizationByKey(ctx, keyHex, row.UserID, cutoff); derr == nil && deleted {
			d.removeAuthzIfPending(keyHex)
			if sess != nil {
				sess.SetUserID(0)
			}
			if u, uerr := st.GetUserByID(ctx, row.UserID); uerr == nil && u != nil {
				if nerr := d.sendIncompleteLoginNotice(ctx, st, u, row); nerr != nil {
					d.log.Warn("rpc: send incomplete login notice", "user_id", row.UserID, "err", nerr)
				}
			}
		}
		return passwordFlowIdentity{}, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	if row.PasswordPending && row.PendingCancelled {
		// The unfinished login was cancelled by auth.logOut: it stays in the
		// device list as an incomplete login but can no longer be promoted.
		return passwordFlowIdentity{}, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	return passwordFlowIdentity{UserID: row.UserID, KeyHex: keyHex, Pending: row.PasswordPending, Row: row}, nil
}

// authorizationExpired reports whether a authorization exceeded its TTL.
func (d *Dispatcher) authorizationExpired(a database.Authorization, now time.Time) bool {
	if a.PasswordPending {
		// Unfinished 2FA logins expire after a fixed window even when the
		// deployment leaves AUTH_DEFAULT_TTL_DAYS at 0.
		if a.CreatedAt.IsZero() {
			return false
		}
		return !now.Before(a.CreatedAt.Add(database.PendingAuthorizationTTL))
	}
	days := a.TTLDays
	if days <= 0 {
		days = d.defaultTTLDays
	}
	if days <= 0 || a.CreatedAt.IsZero() {
		return false
	}
	return !now.Before(a.CreatedAt.Add(time.Duration(days) * 24 * time.Hour))
}

func registerPasswordHandlers(d *Dispatcher) {
	registerPasswordResetHandlers(d)
	registerAccountDeletionHandlers(d)
	add := func(sym layerx.Sym, fn func(context.Context, *layerx.Mark) (layerx.Out, error)) {
		if err := d.table.Add(sym, fn); err != nil {
			d.log.Warn("rpc: register "+layerx.SymName(sym), "err", err)
		}
	}

	add(layerx.SymAuthCheckPassword, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthCheckPasswordRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAuthCheckPassword(ctx, req.Password)
	})
	add(layerx.SymAccountGetPassword, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AccountGetPasswordRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAccountGetPassword(ctx)
	})
	add(layerx.SymAccountGetPasswordSettings, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountGetPasswordSettingsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAccountGetPasswordSettings(ctx, req.Password)
	})
	add(layerx.SymAccountUpdatePasswordSettings, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountUpdatePasswordSettingsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountUpdatePasswordSettings(ctx, req))
	})
	add(layerx.SymAccountConfirmPasswordEmail, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountConfirmPasswordEmailRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountConfirmPasswordEmail(ctx, req.Code))
	})
	add(layerx.SymAccountResendPasswordEmail, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AccountResendPasswordEmailRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountResendPasswordEmail(ctx))
	})
	add(layerx.SymAccountCancelPasswordEmail, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AccountCancelPasswordEmailRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountCancelPasswordEmail(ctx))
	})
	add(layerx.SymAuthRequestPasswordRecovery, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AuthRequestPasswordRecoveryRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAuthRequestPasswordRecovery(ctx)
	})
	add(layerx.SymAuthCheckRecoveryPassword, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthCheckRecoveryPasswordRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAuthCheckRecoveryPassword(ctx, req.Code))
	})
	add(layerx.SymAuthRecoverPassword, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AuthRecoverPasswordRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAuthRecoverPassword(ctx, req)
	})
}

// allowCheckPassword limits 2FA password attempts for pending logins per auth
// key and per IP so a leaked SMS code cannot brute-force SRP online.
func (d *Dispatcher) allowCheckPassword(ctx context.Context, st *database.Store, ident passwordFlowIdentity) error {
	if st == nil || st.Redis == nil || !ident.Pending {
		return nil
	}
	const limit = int64(10)
	check := func(key string) error {
		n, err := st.Redis.Incr(ctx, key).Result()
		if err != nil {
			return authErr(500, "INTERNAL")
		}
		if n == 1 {
			_ = st.Redis.Expire(ctx, key, 10*time.Minute).Err()
		}
		if n > limit {
			return authErr(429, "FLOOD_WAIT_60")
		}
		return nil
	}
	if err := check("auth:check_password:key:" + ident.KeyHex); err != nil {
		return err
	}
	ip := ident.Row.IP
	if sess := rpcSession(ctx); sess != nil && sess.LastIP() != "" {
		ip = sess.LastIP()
	}
	if ip != "" {
		if err := check("auth:check_password:ip:" + ip); err != nil {
			return err
		}
	}
	return nil
}

func (d *Dispatcher) onAuthCheckPassword(ctx context.Context, in tg.InputCheckPasswordSRPClass) (layerx.Out, error) {
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	ident, err := d.passwordFlowIdentity(ctx, st)
	if err != nil {
		return nil, err
	}
	if err := d.allowCheckPassword(ctx, st, ident); err != nil {
		return nil, err
	}
	p, found, err := st.GetUserPassword(ctx, ident.UserID)
	if err != nil {
		return nil, err
	}
	if !found {
		p = newDefaultUserPassword(ident.UserID)
	}
	normalizeUserPassword(&p)
	if err := checkSRP(p, passwordCheckFromTL(in)); err != nil {
		return nil, passwordErr(err)
	}
	if ident.Pending {
		if err := d.completePasswordSignIn(ctx, st, ident); err != nil {
			return nil, err
		}
		if st.Redis != nil {
			_ = st.Redis.Del(ctx, "auth:check_password:key:"+ident.KeyHex).Err()
		}
	}
	u, err := st.GetUserByID(ctx, ident.UserID)
	if err != nil {
		return nil, err
	}
	return d.authorizationFor(ctx, st, u), nil
}

// completePasswordSignIn clears password_pending after the second factor passed,
// promoting the authorization to a fully authorized session.
func (d *Dispatcher) completePasswordSignIn(ctx context.Context, st *database.Store, ident passwordFlowIdentity) error {
	row, err := st.CompleteAuthorizationPassword(ctx, ident.KeyHex, ident.UserID)
	alreadyPromoted := false
	if err != nil {
		if errors.Is(err, database.ErrAuthorizationNotFound) {
			// A concurrent checkPassword may have already promoted the same
			// pending row for this user; treat that as success instead of
			// clearing the winner's authz cache.
			if existing, found, rerr := st.AuthorizationByKey(ctx, ident.KeyHex); rerr == nil && found &&
				existing.UserID == ident.UserID && !existing.PasswordPending {
				row = existing
				alreadyPromoted = true
			} else {
				// Revoked, expired, cancelled, or taken over by another account.
				d.removeAuthzIfPending(ident.KeyHex)
				return authErr(401, "AUTH_KEY_UNREGISTERED")
			}
		} else {
			return err
		}
	}
	// Revalidate the account after the CAS: it may have been deleted or be a
	// system account.
	u, uerr := st.GetUserByID(ctx, ident.UserID)
	if uerr != nil || u == nil || u.Deleted || u.ID == OfficialUserID {
		if !alreadyPromoted {
			d.removeAuthzIfPending(ident.KeyHex)
		}
		return authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	ident.Row = row
	d.putAuthz(ident.KeyHex, authzEntry{userID: row.UserID, hash: row.Hash})
	sess := rpcSession(ctx)
	if sess != nil {
		sess.SetUserID(ident.UserID)
		sess.SetIdentityKeyHex(ident.KeyHex)
		if sess.AuthKey != nil && sess.AuthKey.AuthKeyType != mtp.AuthKeyTypePerm {
			if perm := d.permSessionFor(ctx, sess); perm != nil {
				perm.SetUserID(ident.UserID)
				perm.SetIdentityKeyHex(ident.KeyHex)
			}
		}
	}
	if alreadyPromoted {
		return nil
	}
	if d.loginTokens != nil {
		d.loginTokens.markPasswordPassed(time.Now(), ident.KeyHex)
	}
	d.registerNewAuthorization(ctx, st, ident.UserID, ident.KeyHex)
	if nerr := d.sendNewLoginNotice(ctx, st, u, ident.Row); nerr != nil {
		d.log.Warn("rpc: send new login notice", "user_id", ident.UserID, "err", nerr)
	}
	d.bindPresenceConnUser(ctx, ident.UserID)
	d.announceSessionOnline(ctx, ident.UserID)
	return nil
}

func (d *Dispatcher) onAccountGetPassword(ctx context.Context) (*tg.AccountPassword, error) {
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	ident, err := d.passwordFlowIdentity(ctx, st)
	if err != nil {
		return nil, err
	}
	p, found, err := st.GetUserPassword(ctx, ident.UserID)
	if err != nil {
		return nil, err
	}
	if !found {
		p = newDefaultUserPassword(ident.UserID)
	}
	normalizeUserPassword(&p)
	if p.HasPassword {
		// Issue a fresh SRP challenge for the next auth.checkPassword.
		secret, err := randomBytes(srpHashSize)
		if err != nil {
			return nil, err
		}
		b, err := calcSRPB(secret, p.SRPVerifier)
		if err != nil {
			return nil, passwordErr(err)
		}
		if p.SRPID == 0 {
			p.SRPID, err = randomNonZeroInt64()
			if err != nil {
				return nil, err
			}
		}
		p.SRPBSecret = secret
		p.SRPB = b
		if err := st.SaveUserPassword(ctx, p); err != nil {
			return nil, err
		}
	}
	out := tgAccountPassword(p)
	if d.email.LoginEnabled {
		email, err := st.LoginEmail(ctx, ident.UserID)
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if email != "" {
			out.SetLoginEmailPattern(emailPattern(email))
		}
	}
	return out, nil
}

func (d *Dispatcher) onAccountGetPasswordSettings(ctx context.Context, check tg.InputCheckPasswordSRPClass) (*tg.AccountPasswordSettings, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	p, found, err := st.GetUserPassword(ctx, userID)
	if err != nil {
		return nil, err
	}
	if !found {
		p = newDefaultUserPassword(userID)
	}
	normalizeUserPassword(&p)
	if err := checkSRP(p, passwordCheckFromTL(check)); err != nil {
		return nil, passwordErr(err)
	}
	out := &tg.AccountPasswordSettings{}
	if p.RecoveryEmail != "" {
		out.SetEmail(p.RecoveryEmail)
	}
	return out, nil
}

func (d *Dispatcher) onAccountUpdatePasswordSettings(ctx context.Context, req *tg.AccountUpdatePasswordSettingsRequest) (bool, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	p, found, err := st.GetUserPassword(ctx, userID)
	if err != nil {
		return false, err
	}
	if !found {
		p = newDefaultUserPassword(userID)
	}
	normalizeUserPassword(&p)
	if err := checkSRP(p, passwordCheckFromTL(req.Password)); err != nil {
		return false, passwordErr(err)
	}

	input := req.NewSettings
	beforeEmailChange := p
	newHash, _ := input.GetNewPasswordHash()
	if !p.HasPassword && len(newHash) == 0 {
		// An account without a 2FA password cannot be left password-less with
		// only a recovery email; a new password is required to enable 2FA.
		return false, authErr(400, "NEW_SETTINGS_EMPTY")
	}
	email, hasEmail := input.GetEmail()
	email = strings.TrimSpace(email)
	hint, hasHint := input.GetHint()
	wasHasPassword := p.HasPassword
	wasEnabledPending := p.TwoStepEnabledPending

	if len(newHash) == 0 && !hasEmail {
		cleared := newDefaultUserPassword(userID)
		if err := st.SaveUserPassword(ctx, cleared); err != nil {
			return false, err
		}
		if err := st.ClearPasswordEmailCode(ctx, userID); err != nil {
			d.log.Warn("rpc: clear password email code", "user_id", userID, "err", err)
		}
		if err := st.ClearPasswordRecoveryCode(ctx, userID); err != nil {
			d.log.Warn("rpc: clear password recovery code", "user_id", userID, "err", err)
		}
		// An enable notice that was never sent (email unconfirmed) must not be
		// followed by a disabled notice.
		if !wasEnabledPending {
			if u, uerr := st.GetUserByID(ctx, userID); uerr == nil && u != nil {
				if nerr := d.sendTwoStepNotice(ctx, st, u, d.currentSessionAuthorization(ctx, st), false); nerr != nil {
					d.log.Warn("rpc: send 2FA disabled notice", "user_id", userID, "err", nerr)
				}
			}
		}
		return true, nil
	}

	unconfirmedEmail := false
	if len(newHash) > 0 {
		algo, verifierHash, err := validateNewPasswordSettings(input)
		if err != nil {
			return false, passwordErr(err)
		}
		verifier := padSRP(verifierHash)
		srpID, err := randomNonZeroInt64()
		if err != nil {
			return false, err
		}
		secret, err := randomBytes(srpHashSize)
		if err != nil {
			return false, err
		}
		b, err := calcSRPB(secret, verifier)
		if err != nil {
			return false, passwordErr(err)
		}
		p.CurrentSalt1 = append([]byte(nil), algo.Salt1...)
		p.CurrentSalt2 = append([]byte(nil), algo.Salt2...)
		p.CurrentG = algo.G
		p.CurrentP = append([]byte(nil), algo.P...)
		p.SRPVerifier = verifier
		p.SRPBSecret = secret
		p.SRPB = b
		p.SRPID = srpID
		p.HasPassword = true
		p.PasswordChangedAt = time.Now().Unix()
		p.SecureRandom = randomSecureRandom()
		if hasHint {
			p.Hint = strings.TrimSpace(hint)
		}
	}
	if hasEmail {
		switch {
		case email == "":
			p.RecoveryEmail = ""
			p.EmailConfirmed = false
			p.EmailUnconfirmedPattern = ""
			if err := st.ClearPasswordEmailCode(ctx, userID); err != nil {
				d.log.Warn("rpc: clear password email code", "user_id", userID, "err", err)
			}
		case !validRecoveryEmail(email):
			return false, authErr(400, "EMAIL_INVALID")
		case email == p.RecoveryEmail && p.EmailConfirmed:
			// Unchanged confirmed recovery email.
		default:
			p.RecoveryEmail = email
			p.EmailConfirmed = false
			p.EmailUnconfirmedPattern = emailPattern(email)
			unconfirmedEmail = true
		}
	}
	// With an unconfirmed recovery email the setup is not finished yet
	// (EMAIL_UNCONFIRMED is returned); the enabled notice is sent once
	// account.confirmPasswordEmail succeeds.
	sendEnabledNotice := false
	if !wasHasPassword && p.HasPassword {
		if unconfirmedEmail {
			p.TwoStepEnabledPending = true
		} else {
			sendEnabledNotice = true
		}
	}
	if unconfirmedEmail {
		sent, err := d.sendPasswordEmail(ctx, p, false)
		if err != nil {
			return false, err
		}
		// A failed delivery must not silently apply a password change.
		if err := st.SavePasswordAfterEmail(ctx, beforeEmailChange, p); err != nil {
			d.discardEmail(ctx, database.PasswordEmailSlot(userID, false), sent)
			return false, authErr(500, "INTERNAL")
		}
		return false, authErr(400, "EMAIL_UNCONFIRMED_"+strconv.Itoa(database.EmailCodeLength))
	}
	if err := st.SaveUserPassword(ctx, p); err != nil {
		return false, err
	}
	if sendEnabledNotice {
		if u, uerr := st.GetUserByID(ctx, userID); uerr == nil && u != nil {
			if nerr := d.sendTwoStepNotice(ctx, st, u, d.currentSessionAuthorization(ctx, st), true); nerr != nil {
				d.log.Warn("rpc: send 2FA enabled notice", "user_id", userID, "err", nerr)
			}
		}
	}
	return true, nil
}

func (d *Dispatcher) onAccountConfirmPasswordEmail(ctx context.Context, code string) (bool, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	p, found, err := st.GetUserPassword(ctx, userID)
	if err != nil {
		return false, err
	}
	if !found || !p.HasPassword || p.RecoveryEmail == "" || p.EmailConfirmed || p.EmailUnconfirmedPattern == "" {
		return false, authErr(400, "EMAIL_HASH_EXPIRED")
	}
	code = strings.TrimSpace(code)
	if code == "" {
		return false, authErr(400, "CODE_INVALID")
	}
	if err := st.VerifyPasswordEmailCode(ctx, userID, code, true); err != nil {
		switch {
		case errors.Is(err, database.ErrCodeMismatch):
			return false, authErr(400, "CODE_INVALID")
		case errors.Is(err, database.ErrCodeNotFound), errors.Is(err, database.ErrCodeTooManyAttempts):
			return false, authErr(400, "EMAIL_HASH_EXPIRED")
		default:
			return false, err
		}
	}
	p.EmailConfirmed = true
	p.EmailUnconfirmedPattern = ""
	sendEnabledNotice := p.TwoStepEnabledPending
	p.TwoStepEnabledPending = false
	if err := st.SaveUserPassword(ctx, p); err != nil {
		return false, err
	}
	if sendEnabledNotice {
		if u, uerr := st.GetUserByID(ctx, userID); uerr == nil && u != nil {
			if nerr := d.sendTwoStepNotice(ctx, st, u, d.currentSessionAuthorization(ctx, st), true); nerr != nil {
				d.log.Warn("rpc: send 2FA enabled notice", "user_id", userID, "err", nerr)
			}
		}
	}
	return true, nil
}

func (d *Dispatcher) onAccountResendPasswordEmail(ctx context.Context) (bool, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	p, found, err := st.GetUserPassword(ctx, userID)
	if err != nil {
		return false, err
	}
	if !found || !p.HasPassword || p.RecoveryEmail == "" || p.EmailConfirmed || p.EmailUnconfirmedPattern == "" {
		return false, authErr(400, "EMAIL_HASH_EXPIRED")
	}
	if _, err := d.sendPasswordEmail(ctx, p, false); err != nil {
		return false, err
	}
	return true, nil
}

func (d *Dispatcher) onAccountCancelPasswordEmail(ctx context.Context) (bool, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	p, found, err := st.GetUserPassword(ctx, userID)
	if err != nil {
		return false, err
	}
	if !found || (p.EmailUnconfirmedPattern == "" && !p.TwoStepEnabledPending) {
		return false, authErr(400, "EMAIL_HASH_EXPIRED")
	}
	sendEnabledNotice := p.TwoStepEnabledPending
	if p.EmailUnconfirmedPattern != "" {
		p.RecoveryEmail = ""
		p.EmailConfirmed = false
		p.EmailUnconfirmedPattern = ""
	}
	p.TwoStepEnabledPending = false
	if err := st.SaveUserPassword(ctx, p); err != nil {
		return false, err
	}
	if err := st.ClearPasswordEmailCode(ctx, userID); err != nil {
		d.log.Warn("rpc: clear password email code", "user_id", userID, "err", err)
	}
	if sendEnabledNotice {
		if u, uerr := st.GetUserByID(ctx, userID); uerr == nil && u != nil {
			if nerr := d.sendTwoStepNotice(ctx, st, u, d.currentSessionAuthorization(ctx, st), true); nerr != nil {
				d.log.Warn("rpc: send 2FA enabled notice", "user_id", userID, "err", nerr)
			}
		}
	}
	return true, nil
}

func (d *Dispatcher) onAuthRequestPasswordRecovery(ctx context.Context) (*tg.AuthPasswordRecovery, error) {
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	ident, err := d.passwordFlowIdentity(ctx, st)
	if err != nil {
		return nil, err
	}
	p, found, err := st.GetUserPassword(ctx, ident.UserID)
	if err != nil {
		return nil, err
	}
	if !found || !p.HasPassword || p.RecoveryEmail == "" || !p.EmailConfirmed || !d.emailAvailable(ctx) {
		return nil, authErr(400, "PASSWORD_RECOVERY_NA")
	}
	ip := ident.Row.IP
	if sess := rpcSession(ctx); sess != nil && sess.LastIP() != "" {
		ip = sess.LastIP()
	}
	if err := st.AllowPasswordRecoveryCode(ctx, ident.UserID, ip); err != nil {
		if errors.Is(err, database.ErrSendCodeFlood) {
			return nil, authErr(429, "FLOOD_WAIT_60")
		}
		d.log.Error("rpc: limit password recovery code", "user_id", ident.UserID, "err", err)
		return nil, authErr(500, "INTERNAL")
	}
	if _, err := d.sendPasswordEmail(ctx, p, true); err != nil {
		return nil, err
	}
	return &tg.AuthPasswordRecovery{EmailPattern: emailPattern(p.RecoveryEmail)}, nil
}

func (d *Dispatcher) onAuthCheckRecoveryPassword(ctx context.Context, code string) (bool, error) {
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	ident, err := d.passwordFlowIdentity(ctx, st)
	if err != nil {
		return false, err
	}
	code = strings.TrimSpace(code)
	if code == "" {
		return false, authErr(400, "CODE_EMPTY")
	}
	p, found, err := st.GetUserPassword(ctx, ident.UserID)
	if err != nil {
		return false, err
	}
	if !found || !p.HasPassword || p.RecoveryEmail == "" || !p.EmailConfirmed {
		return false, authErr(400, "PASSWORD_RECOVERY_EXPIRED")
	}
	if err := st.VerifyPasswordRecoveryCode(ctx, ident.UserID, code, false); err != nil {
		return false, recoveryCodeErr(err)
	}
	return true, nil
}

func recoveryCodeErr(err error) error {
	switch {
	case errors.Is(err, database.ErrCodeMismatch):
		return authErr(400, "CODE_INVALID")
	case errors.Is(err, database.ErrCodeNotFound), errors.Is(err, database.ErrCodeTooManyAttempts):
		return authErr(400, "PASSWORD_RECOVERY_EXPIRED")
	default:
		return err
	}
}

func (d *Dispatcher) onAuthRecoverPassword(ctx context.Context, req *tg.AuthRecoverPasswordRequest) (layerx.Out, error) {
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	ident, err := d.passwordFlowIdentity(ctx, st)
	if err != nil {
		return nil, err
	}
	code := strings.TrimSpace(req.Code)
	if code == "" {
		return nil, authErr(400, "CODE_EMPTY")
	}
	p, found, err := st.GetUserPassword(ctx, ident.UserID)
	if err != nil {
		return nil, err
	}
	if !found || !p.HasPassword || p.RecoveryEmail == "" || !p.EmailConfirmed {
		return nil, authErr(400, "PASSWORD_RECOVERY_EXPIRED")
	}
	normalizeUserPassword(&p)

	input, hasSettings := req.GetNewSettings()
	newHash, _ := input.GetNewPasswordHash()
	if hasSettings && len(newHash) == 0 {
		if _, hasEmail := input.GetEmail(); hasEmail {
			// Email-only settings cannot be applied through recovery and must
			// never silently disable 2FA.
			return nil, authErr(400, "NEW_SETTINGS_INVALID")
		}
	}
	if hasSettings && len(newHash) > 0 {
		algo, verifierHash, err := validateNewPasswordSettings(input)
		if err != nil {
			return nil, passwordErr(err)
		}
		// Reject invalid proofs before doing the comparatively expensive SRP work;
		// the consuming check below still decides the single winner.
		if err := st.VerifyPasswordRecoveryCode(ctx, ident.UserID, code, false); err != nil {
			return nil, recoveryCodeErr(err)
		}
		verifier := padSRP(verifierHash)
		srpID, err := randomNonZeroInt64()
		if err != nil {
			return nil, err
		}
		secret, err := randomBytes(srpHashSize)
		if err != nil {
			return nil, err
		}
		b, err := calcSRPB(secret, verifier)
		if err != nil {
			return nil, passwordErr(err)
		}
		p.CurrentSalt1 = append([]byte(nil), algo.Salt1...)
		p.CurrentSalt2 = append([]byte(nil), algo.Salt2...)
		p.CurrentG = algo.G
		p.CurrentP = append([]byte(nil), algo.P...)
		p.SRPVerifier = verifier
		p.SRPBSecret = secret
		p.SRPB = b
		p.SRPID = srpID
		p.HasPassword = true
		p.PasswordChangedAt = time.Now().Unix()
		p.SecureRandom = randomSecureRandom()
		if hint, ok := input.GetHint(); ok {
			p.Hint = strings.TrimSpace(hint)
		}
		if err := st.VerifyPasswordRecoveryCode(ctx, ident.UserID, code, true); err != nil {
			return nil, recoveryCodeErr(err)
		}
		if err := st.SaveUserPassword(ctx, p); err != nil {
			return nil, err
		}
	} else {
		if err := st.VerifyPasswordRecoveryCode(ctx, ident.UserID, code, true); err != nil {
			return nil, recoveryCodeErr(err)
		}
		cleared := newDefaultUserPassword(ident.UserID)
		if err := st.SaveUserPassword(ctx, cleared); err != nil {
			return nil, err
		}
		if err := st.ClearPasswordEmailCode(ctx, ident.UserID); err != nil {
			d.log.Warn("rpc: clear password email code", "user_id", ident.UserID, "err", err)
		}
		if u, uerr := st.GetUserByID(ctx, ident.UserID); uerr == nil && u != nil {
			if nerr := d.sendTwoStepNotice(ctx, st, u, d.currentSessionAuthorization(ctx, st), false); nerr != nil {
				d.log.Warn("rpc: send 2FA disabled notice", "user_id", ident.UserID, "err", nerr)
			}
		}
	}
	if ident.Pending {
		if err := d.completePasswordSignIn(ctx, st, ident); err != nil {
			return nil, err
		}
		if st.Redis != nil {
			_ = st.Redis.Del(ctx, "auth:check_password:key:"+ident.KeyHex).Err()
		}
	}
	u, err := st.GetUserByID(ctx, ident.UserID)
	if err != nil {
		return nil, err
	}
	return d.authorizationFor(ctx, st, u), nil
}
