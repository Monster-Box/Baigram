package rpc

import (
	"context"
	"strings"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

type authzEntry struct {
	userID          int64
	hash            int64
	passwordPending bool
}

type GeoResolver interface {
	Lookup(ip string) (country, region string)
}

func normalizeKeyHex(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func sanitizeAuthorizationText(s string, max int) string {
	s = strings.TrimSpace(strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s))
	if max > 0 && len([]rune(s)) > max {
		s = string([]rune(s)[:max])
	}
	return s
}

func authorizationPlatform(apiID int32) string {
	if apiID == 0 {
		return ""
	}
	return sanitizeAuthorizationText(mtp.DeviceInfo{APID: apiID}.ClientPlatform(), 64)
}

func (d *Dispatcher) LoadAuthorizations(ctx context.Context) error {
	st, err := authStore(d)
	if err != nil {
		return err
	}
	items, err := st.LoadAllAuthorizations(ctx)
	if err != nil {
		return err
	}
	next := make(map[string]authzEntry, len(items))
	for _, a := range items {
		key := normalizeKeyHex(a.AuthKeyID)
		if key == "" || a.UserID == 0 {
			continue
		}
		next[key] = authzEntry{
			userID:          a.UserID,
			hash:            a.Hash,
			passwordPending: a.PasswordPending,
		}
	}
	d.authzMu.Lock()
	d.authz = next
	d.authzMu.Unlock()
	d.authzReady.Store(true)
	d.log.Info("auth: authorizations loaded", "count", len(next))
	return nil
}

func (d *Dispatcher) ReloadAuthorizations(ctx context.Context) error {
	return d.LoadAuthorizations(ctx)
}

func (d *Dispatcher) putAuthz(keyHex string, e authzEntry) {
	keyHex = normalizeKeyHex(keyHex)
	if keyHex == "" {
		return
	}
	d.authzMu.Lock()
	if d.authz == nil {
		d.authz = make(map[string]authzEntry)
	}
	d.authz[keyHex] = e
	d.authzMu.Unlock()
}

func (d *Dispatcher) removeAuthz(keyHex string) {
	keyHex = normalizeKeyHex(keyHex)
	d.authzMu.Lock()
	delete(d.authz, keyHex)
	d.authzMu.Unlock()
}

// removeAuthzIfPending drops the cached authorization only if it is still
// password_pending, so a concurrent checkPassword promotion is not clobbered.
func (d *Dispatcher) removeAuthzIfPending(keyHex string) {
	keyHex = normalizeKeyHex(keyHex)
	d.authzMu.Lock()
	if e, ok := d.authz[keyHex]; ok && e.passwordPending {
		delete(d.authz, keyHex)
	}
	d.authzMu.Unlock()
}

func (d *Dispatcher) authzFor(keyHex string) (authzEntry, bool) {
	keyHex = normalizeKeyHex(keyHex)
	d.authzMu.RLock()
	e, ok := d.authz[keyHex]
	d.authzMu.RUnlock()
	return e, ok
}

func (d *Dispatcher) identityKeyHex(sess *mtp.Session) string {
	if sess == nil || sess.AuthKey == nil {
		return ""
	}
	if key := normalizeKeyHex(sess.IdentityKeyHex()); key != "" {
		return key
	}
	key := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	if perm, ok := d.lookupTempBinding(key); ok && perm != "" {
		return normalizeKeyHex(perm)
	}
	return key
}

func (d *Dispatcher) sessionIdentityKey(ctx context.Context) string {
	return d.identityKeyHex(rpcSession(ctx))
}

func (d *Dispatcher) authorizedSession(sess *mtp.Session) bool {
	if sess == nil || sess.AuthKey == nil {
		return false
	}
	if !d.authzReady.Load() {
		return false
	}
	userID := sess.UserID()
	if userID == 0 {
		return false
	}
	e, ok := d.authzFor(d.identityKeyHex(sess))
	if !ok || e.userID != userID {
		return false
	}
	if e.passwordPending {
		return false
	}
	return true
}

func (d *Dispatcher) SetAuthorizationLimits(listLimit int, defaultTTLDays int, touchEvery time.Duration, freshWindow time.Duration) {
	if listLimit > 0 {
		d.authorizationListLimit = listLimit
	}
	d.defaultTTLDays = defaultTTLDays
	if touchEvery > 0 {
		d.touchEvery = touchEvery
	}
	d.freshResetWindow = freshWindow
	d.confirmWindow = freshWindow
}

func (d *Dispatcher) SetConnCloser(fn func([]string) int) {
	d.closeConns = fn
}

func (d *Dispatcher) SetGeoResolver(r GeoResolver) {
	d.geoResolver = r
}

func (d *Dispatcher) AdminRevokeAuthorizationByHash(ctx context.Context, userID, hash int64) error {
	if userID <= 0 || hash == 0 {
		return authErr(400, "HASH_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return err
	}
	deleted, found, err := st.DeleteAuthorizationByHash(ctx, userID, hash)
	if err != nil {
		return err
	}
	if found {
		d.onAuthorizationRevoked(ctx, deleted, true)
	}
	return nil
}

func (d *Dispatcher) AdminRevokeAuthorizationsExcept(ctx context.Context, userID int64, keepKeyHex string) error {
	if userID <= 0 {
		return authErr(400, "BAD_REQUEST")
	}
	st, err := authStore(d)
	if err != nil {
		return err
	}
	deleted, err := st.DeleteAuthorizationsExcept(ctx, userID, normalizeKeyHex(keepKeyHex))
	if err != nil {
		return err
	}
	for _, a := range deleted {
		d.onAuthorizationRevoked(ctx, a, true)
	}
	return nil
}

func (d *Dispatcher) SweepAuthorizations(ctx context.Context) (int, error) {
	st, err := authStore(d)
	if err != nil {
		return 0, err
	}
	expired, err := st.ExpireAuthorizations(ctx, 100)
	if err != nil {
		return 0, err
	}
	for _, a := range expired {
		if a.PasswordPending {
			if u, uerr := st.GetUserByID(ctx, a.UserID); uerr == nil && u != nil {
				if nerr := d.sendIncompleteLoginNotice(ctx, st, u, a); nerr != nil {
					d.log.Warn("rpc: send incomplete login notice", "user_id", a.UserID, "err", nerr)
				}
			}
		}
		d.onAuthorizationRevoked(ctx, a, true)
	}
	return len(expired), nil
}

func (d *Dispatcher) shouldTouch(keyHex string) bool {
	every := d.touchEvery
	if every <= 0 {
		every = time.Minute
	}
	now := time.Now()
	d.lastTouchMu.Lock()
	defer d.lastTouchMu.Unlock()
	if d.lastTouch == nil {
		d.lastTouch = make(map[string]time.Time)
	}
	if last, ok := d.lastTouch[keyHex]; ok && now.Sub(last) < every {
		return false
	}
	if len(d.lastTouch) > 10000 {
		for k, t := range d.lastTouch {
			if now.Sub(t) > 10*every {
				delete(d.lastTouch, k)
			}
		}
	}
	d.lastTouch[keyHex] = now
	return true
}

// clearTouch 写库失败时撤销节流记账, 下次请求重试
func (d *Dispatcher) clearTouch(keyHex string) {
	d.lastTouchMu.Lock()
	delete(d.lastTouch, keyHex)
	d.lastTouchMu.Unlock()
}

func (d *Dispatcher) touchAuthorization(_ context.Context, sess *mtp.Session) {
	if d.store == nil || sess == nil {
		return
	}
	keyHex := d.identityKeyHex(sess)
	if keyHex == "" || !d.shouldTouch(keyHex) {
		return
	}
	deviceModel, systemVersion, appVersion, apiID := sess.DeviceInfo()
	info := database.AuthorizationClientInfo{
		DeviceModel:   sanitizeAuthorizationText(deviceModel, 128),
		SystemVersion: sanitizeAuthorizationText(systemVersion, 64),
		AppVersion:    sanitizeAuthorizationText(appVersion, 64),
		APID:          int(apiID),
		IP:            sess.LastIP(),
		Layer:         int(sess.Layer()),
	}
	st := d.store
	go func() {
		writeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := st.RefreshAuthorization(writeCtx, keyHex, info); err != nil {
			d.log.Debug("rpc: refresh authorization", "err", err)
			d.clearTouch(keyHex)
		}
	}()
}

const authorizationLocationUnknown = "Unknown"

const currentDeviceKickDelay = 250 * time.Millisecond

// 撤销后会话保留窗口, 之后回收内存
const revokedSessionRetention = 10 * time.Minute

func (d *Dispatcher) tempHexesFor(ctx context.Context, permHex string) []string {
	permHex = normalizeKeyHex(permHex)
	seen := make(map[string]struct{}, 4)
	out := make([]string, 0, 4)
	add := func(k string) {
		k = normalizeKeyHex(k)
		if k == "" {
			return
		}
		if _, ok := seen[k]; ok {
			return
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}

	d.tempMu.Lock()
	for tmp, binding := range d.tempKeyBindings {
		if normalizeKeyHex(binding.permHex) == permHex {
			add(tmp)
		}
	}
	d.tempMu.Unlock()

	if d.store != nil {
		temps, err := d.store.TempKeysForPerm(ctx, permHex)
		if err != nil {
			d.log.Debug("auth: load temp keys for perm", "err", err)
		}
		for _, tmp := range temps {
			add(tmp)
		}
	}
	return out
}

func (d *Dispatcher) sessionKeysForIdentity(permHex string) []string {
	if d.sessions == nil {
		return nil
	}
	permHex = normalizeKeyHex(permHex)
	out := make([]string, 0, 4)
	for _, sess := range d.sessions.AllSessions() {
		if sess.AuthKey == nil {
			continue
		}
		key := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
		if key == permHex || normalizeKeyHex(sess.IdentityKeyHex()) == permHex {
			out = append(out, key)
		}
	}
	return out
}

func dedupeKeys(keys []string) []string {
	seen := make(map[string]struct{}, len(keys))
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		k = normalizeKeyHex(k)
		if k == "" {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	return out
}

func (d *Dispatcher) clearSessionUser(keys []string) {
	if d.sessions == nil || len(keys) == 0 {
		return
	}
	set := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		set[normalizeKeyHex(key)] = struct{}{}
	}
	for _, sess := range d.sessions.AllSessions() {
		if sess.AuthKey == nil {
			continue
		}
		if _, ok := set[normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())]; ok {
			sess.SetUserID(0)
			sess.SetIdentityKeyHex("")
		}
	}
}

func (d *Dispatcher) onAuthorizationRevoked(ctx context.Context, a database.Authorization, closeNow bool) {
	keyHex := normalizeKeyHex(a.AuthKeyID)
	if keyHex == "" {
		return
	}
	d.removeAuthz(keyHex)
	keys := append([]string{keyHex}, d.tempHexesFor(ctx, keyHex)...)
	keys = append(keys, d.sessionKeysForIdentity(keyHex)...)
	keys = dedupeKeys(keys)
	for _, k := range keys {
		d.removeAuthz(k)
	}
	d.forgetTempBindings(keys...)

	closeFn := func() {
		if d.closeConns != nil {
			d.closeConns(keys)
		}
		d.clearSessionUser(keys)
		if d.presence != nil {
			d.presence.clearSessionsForAuthKeys(keys)
		}
		d.unbindPresenceConns(keys)
		// 撤销即回收, 不保留已撤销会话
		d.removeKeySessions(keys)
	}
	if closeNow {
		closeFn()
	} else {
		d.afterFunc(currentDeviceKickDelay, closeFn)
	}
	d.log.Info("auth: authorization revoked",
		"user_id", a.UserID, "hash", a.Hash, "delayed_close", !closeNow)
}

func authorizationLocationText(s string) string {
	if s = strings.TrimSpace(s); s != "" {
		return s
	}
	return authorizationLocationUnknown
}

func (d *Dispatcher) authorizationLocation(ip string) (string, string) {
	if d.geoResolver == nil || strings.TrimSpace(ip) == "" {
		return "", ""
	}
	return d.geoResolver.Lookup(ip)
}

func (d *Dispatcher) tgAuthorization(a database.Authorization, currentKey string) tg.Authorization {
	platform := authorizationLocationUnknown
	appName := authorizationLocationUnknown
	if a.APID != 0 {
		info := mtp.DeviceInfo{APID: int32(a.APID)}
		platform = sanitizeAuthorizationText(info.ClientPlatform(), 64)
		appName = info.ClientAppName()
	}
	deviceModel := sanitizeAuthorizationText(a.DeviceModel, 128)
	systemVersion := sanitizeAuthorizationText(a.SystemVersion, 64)
	appVersion := sanitizeAuthorizationText(a.AppVersion, 64)
	if deviceModel == "" {
		deviceModel = authorizationLocationUnknown
	}
	if systemVersion == "" {
		systemVersion = authorizationLocationUnknown
	}
	country, region := d.authorizationLocation(a.IP)

	created := int(a.CreatedAt.Unix())
	if created <= 0 {
		created = int(time.Now().Unix())
	}
	active := int(a.ActiveAt.Unix())
	if active <= 0 {
		active = created
	}
	return tg.Authorization{
		Current:                   normalizeKeyHex(a.AuthKeyID) == normalizeKeyHex(currentKey),
		OfficialApp:               mtp.IsOfficialAppID(int32(a.APID)),
		PasswordPending:           a.PasswordPending,
		EncryptedRequestsDisabled: a.EncryptedRequestsOff,
		CallRequestsDisabled:      a.CallRequestsOff,
		Unconfirmed:               a.Unconfirmed,
		Hash:                      a.Hash,
		DeviceModel:               deviceModel,
		Platform:                  platform,
		SystemVersion:             systemVersion,
		APIID:                     a.APID,
		AppName:                   appName,
		AppVersion:                appVersion,
		DateCreated:               created,
		DateActive:                active,
		IP:                        a.IP,
		Country:                   authorizationLocationText(country),
		Region:                    authorizationLocationText(region),
	}
}
