package rpc

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

const (
	lastSeenRecently = 3 * 24 * 3600
	lastSeenWeek     = 7 * 24 * 3600
	lastSeenMonth    = 30 * 24 * 3600

	userOnlineTTL               = 5 * time.Minute
	onlineNotifyRefreshInterval = 2 * time.Minute
	presenceLastSeenDebounce    = 25 * time.Second
	presenceCandidateCacheTTL   = 2 * time.Minute
	lastSeenBatchInterval       = 200 * time.Millisecond
	presenceMaxSessionsPerUser  = 64
	presenceOfflineRetention    = time.Hour
)

var offlineAnnounceGrace = 8 * time.Second

type presencePersistMode uint8

const (
	presencePersistSync presencePersistMode = iota
	presencePersistAsync
)

type presenceKind uint8

const (
	presenceEmpty presenceKind = iota
	presenceOnline
	presenceOffline
	presenceRecently
	presenceLastWeek
	presenceLastMonth
)

type userStatus struct {
	Kind      presenceKind
	Expires   int
	WasOnline int
}

func userStatusTL(st userStatus) tg.UserStatusClass {
	switch st.Kind {
	case presenceOnline:
		return &tg.UserStatusOnline{Expires: st.Expires}
	case presenceOffline:
		return &tg.UserStatusOffline{WasOnline: st.WasOnline}
	case presenceRecently:
		return &tg.UserStatusRecently{}
	case presenceLastWeek:
		return &tg.UserStatusLastWeek{}
	case presenceLastMonth:
		return &tg.UserStatusLastMonth{}
	default:
		return &tg.UserStatusEmpty{}
	}
}

func approximateUserStatus(lastSeenAt, now int) userStatus {
	if lastSeenAt <= 0 || now <= 0 || lastSeenAt >= now {
		return userStatus{Kind: presenceRecently}
	}
	age := now - lastSeenAt
	switch {
	case age <= lastSeenRecently:
		return userStatus{Kind: presenceRecently}
	case age <= lastSeenWeek:
		return userStatus{Kind: presenceLastWeek}
	case age <= lastSeenMonth:
		return userStatus{Kind: presenceLastMonth}
	default:
		return userStatus{Kind: presenceEmpty}
	}
}

type presenceSessionKey struct {
	rawAuthKeyID [8]byte
	sessionID    int64
}

type presenceSessionState struct {
	userID    int64
	status    userStatus
	updatedAt int64
}

type presenceTracker struct {
	mu            sync.RWMutex
	bySession     map[presenceSessionKey]presenceSessionState
	byUser        map[int64]map[presenceSessionKey]userStatus
	offlineTimers map[int64]*time.Timer
	offlineGen    map[int64]uint64
	closed        bool
}

func newPresenceTracker() *presenceTracker {
	return &presenceTracker{
		bySession:     make(map[presenceSessionKey]presenceSessionState),
		byUser:        make(map[int64]map[presenceSessionKey]userStatus),
		offlineTimers: make(map[int64]*time.Timer),
		offlineGen:    make(map[int64]uint64),
	}
}

func (p *presenceTracker) armOfflineTimer(userID int64, d time.Duration, fire func(gen uint64)) {
	if p == nil || userID == 0 {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	if p.offlineTimers == nil {
		p.offlineTimers = make(map[int64]*time.Timer)
	}
	if p.offlineGen == nil {
		p.offlineGen = make(map[int64]uint64)
	}
	if old := p.offlineTimers[userID]; old != nil {
		old.Stop()
	}
	p.offlineGen[userID]++
	gen := p.offlineGen[userID]
	var timer *time.Timer
	timer = time.AfterFunc(d, func() {
		p.mu.Lock()
		if p.closed || p.offlineTimers[userID] != timer || p.offlineGen[userID] != gen {
			p.mu.Unlock()
			return
		}
		delete(p.offlineTimers, userID)
		p.mu.Unlock()
		fire(gen)
	})
	p.offlineTimers[userID] = timer
	p.mu.Unlock()
}

func (p *presenceTracker) cancelOfflineTimer(userID int64) {
	if p == nil || userID == 0 {
		return
	}
	p.mu.Lock()
	if p.offlineGen == nil {
		p.offlineGen = make(map[int64]uint64)
	}
	p.offlineGen[userID]++
	if t := p.offlineTimers[userID]; t != nil {
		t.Stop()
		delete(p.offlineTimers, userID)
	}
	p.mu.Unlock()
}

func (p *presenceTracker) offlineGenCurrent(userID int64, gen uint64) bool {
	if p == nil || userID == 0 {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return !p.closed && p.offlineGen[userID] == gen
}

func (p *presenceTracker) close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.closed = true
	for id, t := range p.offlineTimers {
		t.Stop()
		delete(p.offlineTimers, id)
	}
	for id := range p.offlineGen {
		p.offlineGen[id]++
	}
	p.mu.Unlock()
}

func (p *presenceTracker) setSessionStatus(key presenceSessionKey, userID int64, status userStatus) bool {
	if p == nil || userID == 0 {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	old, hadOld := p.bySession[key]
	if hadOld {
		p.removeSessionLocked(key, old.userID)
	}
	p.bySession[key] = presenceSessionState{userID: userID, status: status, updatedAt: time.Now().Unix()}
	sessions := p.byUser[userID]
	if sessions == nil {
		sessions = make(map[presenceSessionKey]userStatus)
		p.byUser[userID] = sessions
	}
	sessions[key] = status
	if len(sessions) > presenceMaxSessionsPerUser {
		p.evictOldOfflineLocked(userID)
	}
	if hadOld && old.userID == userID &&
		old.status.Kind == presenceOnline && status.Kind == presenceOnline &&
		old.status.Expires-status.WasOnline > int((userOnlineTTL-onlineNotifyRefreshInterval)/time.Second) {
		return false
	}
	return true
}

func (p *presenceTracker) evictOldOfflineLocked(userID int64) {
	sessions := p.byUser[userID]
	for len(sessions) > presenceMaxSessionsPerUser {
		var victim presenceSessionKey
		var oldest int64
		found := false
		for k := range sessions {
			st, ok := p.bySession[k]
			if !ok || st.status.Kind == presenceOnline {
				continue
			}
			if !found || st.updatedAt < oldest {
				found = true
				oldest = st.updatedAt
				victim = k
			}
		}
		if !found {
			for k := range sessions {
				st, ok := p.bySession[k]
				if !ok {
					continue
				}
				if !found || st.updatedAt < oldest {
					found = true
					oldest = st.updatedAt
					victim = k
				}
			}
		}
		if !found {
			return
		}
		p.removeSessionLocked(victim, userID)
		sessions = p.byUser[userID]
	}
}

func (p *presenceTracker) clearSessionsForAuthKeys(keys []string) {
	if p == nil || len(keys) == 0 {
		return
	}
	rawSet := make(map[[8]byte]struct{}, len(keys))
	for _, h := range keys {
		raw, err := hex.DecodeString(normalizeKeyHex(h))
		if err != nil || len(raw) != 8 {
			continue
		}
		var id [8]byte
		copy(id[:], raw)
		rawSet[id] = struct{}{}
	}
	if len(rawSet) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for key, st := range p.bySession {
		if _, ok := rawSet[key.rawAuthKeyID]; ok {
			p.removeSessionLocked(key, st.userID)
		}
	}
}

func (p *presenceTracker) clearSession(key presenceSessionKey) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if old, ok := p.bySession[key]; ok {
		p.removeSessionLocked(key, old.userID)
	}
}

func (p *presenceTracker) clearUser(userID int64) {
	if p == nil || userID == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if sessions := p.byUser[userID]; len(sessions) > 0 {
		for key := range sessions {
			delete(p.bySession, key)
		}
		delete(p.byUser, userID)
	}
}

func (p *presenceTracker) removeSessionLocked(key presenceSessionKey, userID int64) {
	delete(p.bySession, key)
	sessions := p.byUser[userID]
	delete(sessions, key)
	if len(sessions) == 0 {
		delete(p.byUser, userID)
	}
}

func (p *presenceTracker) expireOnline(now int) []int64 {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var users []int64
	seen := map[int64]struct{}{}
	for key, st := range p.bySession {
		if st.status.Kind != presenceOnline {
			if st.updatedAt > 0 && int64(now)-st.updatedAt >= int64(presenceOfflineRetention/time.Second) {
				p.removeSessionLocked(key, st.userID)
			}
			continue
		}
		if st.status.Expires > now {
			continue
		}
		offline := normalizePresenceStatus(st.status, now)
		p.bySession[key] = presenceSessionState{userID: st.userID, status: offline, updatedAt: int64(now)}
		if sessions := p.byUser[st.userID]; sessions != nil {
			sessions[key] = offline
		}
		if _, dup := seen[st.userID]; !dup {
			seen[st.userID] = struct{}{}
			users = append(users, st.userID)
		}
	}
	return users
}

func (p *presenceTracker) statusFor(userID int64, now int) (userStatus, bool) {
	if p == nil || userID == 0 {
		return userStatus{}, false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	sessions := p.byUser[userID]
	if len(sessions) == 0 {
		return userStatus{}, false
	}
	known := false
	var bestOnline, bestOffline userStatus
	for _, status := range sessions {
		status = normalizePresenceStatus(status, now)
		switch status.Kind {
		case presenceOnline:
			if bestOnline.Expires == 0 || status.Expires > bestOnline.Expires {
				bestOnline = status
			}
			known = true
		case presenceOffline:
			if bestOffline.WasOnline == 0 || status.WasOnline > bestOffline.WasOnline {
				bestOffline = status
			}
			known = true
		case presenceRecently, presenceLastWeek, presenceLastMonth, presenceEmpty:
			if !known {
				bestOffline = status
				known = true
			}
		}
	}
	if bestOnline.Kind == presenceOnline {
		return bestOnline, true
	}
	if known {
		return bestOffline, true
	}
	return userStatus{}, false
}

func normalizePresenceStatus(status userStatus, now int) userStatus {
	if status.Kind == presenceOnline && status.Expires <= now {
		wasOnline := status.WasOnline
		if wasOnline == 0 || wasOnline > status.Expires {
			wasOnline = status.Expires
		}
		return userStatus{Kind: presenceOffline, WasOnline: wasOnline}
	}
	return status
}

type presenceContextKey struct{}

type presenceSessionMeta struct {
	rawAuthKeyID [8]byte
	sessionID    int64
	authKeyHex   string
}

func withPresenceSession(ctx context.Context, sess *mtp.Session, env *mtp.Envelope) context.Context {
	var raw [8]byte
	var authHex string
	if sess != nil && sess.AuthKey != nil {
		copy(raw[:], sess.AuthKey.AuthKeyIDBytes())
		authHex = normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	} else if sess != nil {
		binary.LittleEndian.PutUint64(raw[:], uint64(sess.UserID()))
	}
	var sid int64
	if env != nil {
		sid = env.SessionID
	}
	return context.WithValue(ctx, presenceContextKey{}, presenceSessionMeta{
		rawAuthKeyID: raw,
		sessionID:    sid,
		authKeyHex:   authHex,
	})
}

func presenceMetaFromContext(ctx context.Context) (presenceSessionMeta, bool) {
	if ctx == nil {
		return presenceSessionMeta{}, false
	}
	meta, ok := ctx.Value(presenceContextKey{}).(presenceSessionMeta)
	return meta, ok
}

func presenceSessionKeyFromContext(ctx context.Context) (presenceSessionKey, bool) {
	if meta, ok := presenceMetaFromContext(ctx); ok {
		return presenceSessionKey{rawAuthKeyID: meta.rawAuthKeyID, sessionID: meta.sessionID}, true
	}
	if sess := rpcSession(ctx); sess != nil {
		var raw [8]byte
		if sess.AuthKey != nil {
			copy(raw[:], sess.AuthKey.AuthKeyIDBytes())
		} else {
			binary.LittleEndian.PutUint64(raw[:], uint64(sess.UserID()))
		}
		return presenceSessionKey{rawAuthKeyID: raw}, true
	}
	return presenceSessionKey{}, false
}

func presenceBackgroundContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	bg, cancel := context.WithTimeout(context.Background(), timeout)
	if sess := rpcSession(ctx); sess != nil {
		bg = withRPCSession(bg, sess)
	}
	if meta, ok := presenceMetaFromContext(ctx); ok {
		bg = context.WithValue(bg, presenceContextKey{}, meta)
	}
	return bg, cancel
}

func (d *Dispatcher) SetLiveConn(fn func(userID int64) bool) { d.liveConn = fn }

func (d *Dispatcher) SetOnlineUsers(fn func(candidateIDs []int64, limit int) []int64) {
	d.onlineUsers = fn
}

func (d *Dispatcher) SetSessionPusher(fn func(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int) {
	d.sessionPush = fn
}

func (d *Dispatcher) SetSessionUserBinder(fn func(userID int64, authKeyIDHex string, sessionID int64) int) {
	d.userBinder = fn
}

func (d *Dispatcher) afterTempKeyBound(ctx context.Context, sess *mtp.Session) {
	if sess == nil || sess.UserID() == 0 {
		return
	}
	d.bindPresenceConnUser(ctx, sess.UserID())
	d.announceSessionOnline(ctx, sess.UserID())
}

func (d *Dispatcher) unbindPresenceConns(keys []string) {
	if d.userBinder == nil {
		return
	}
	for _, keyHex := range keys {
		d.userBinder(0, normalizeKeyHex(keyHex), -1)
	}
}

func (d *Dispatcher) bindPresenceConnUser(ctx context.Context, userID int64) {
	if d.userBinder == nil {
		return
	}
	if meta, ok := presenceMetaFromContext(ctx); ok && meta.authKeyHex != "" {
		d.userBinder(userID, meta.authKeyHex, meta.sessionID)
		return
	}
	if sess := rpcSession(ctx); sess != nil && sess.AuthKey != nil {
		d.userBinder(userID, normalizeKeyHex(sess.AuthKey.AuthKeyIDHex()), 0)
	}
}

func (d *Dispatcher) pushToCurrentSession(ctx context.Context, userID int64, obj bin.Object) int {
	if meta, ok := presenceMetaFromContext(ctx); ok && meta.authKeyHex != "" && d.sessionPush != nil {
		return d.sessionPush(userID, meta.authKeyHex, meta.sessionID, obj)
	}
	return 0
}

func (d *Dispatcher) userPresenceStatus(u *database.User) userStatus {
	if u == nil || u.ID == 0 {
		return userStatus{Kind: presenceRecently}
	}
	now := int(time.Now().Unix())
	if st, ok := d.presence.statusFor(u.ID, now); ok {
		return st
	}
	if d.liveConn != nil && d.liveConn(u.ID) {
		return userStatus{Kind: presenceOnline, Expires: now + int(userOnlineTTL/time.Second), WasOnline: now}
	}
	if u.LastSeenAt > 0 {
		return userStatus{Kind: presenceOffline, WasOnline: int(u.LastSeenAt)}
	}
	return userStatus{Kind: presenceRecently}
}

func (d *Dispatcher) setPresenceFromContext(ctx context.Context, st *database.Store, userID int64, offline bool, mode presencePersistMode) (userStatus, bool) {
	now := int(time.Now().Unix())
	status := userStatus{Kind: presenceOffline, WasOnline: now}
	if !offline {
		status = userStatus{Kind: presenceOnline, Expires: now + int(userOnlineTTL/time.Second), WasOnline: now}
		d.presence.cancelOfflineTimer(userID)
	}
	notify := true
	if key, ok := presenceSessionKeyFromContext(ctx); ok {
		notify = d.presence.setSessionStatus(key, userID, status)
	}
	if st != nil {
		if mode == presencePersistAsync {
			d.persistLastSeenAsync(ctx, st, userID, now, !offline)
		} else {
			d.persistLastSeenSync(ctx, st, userID, now, !offline)
		}
	}
	return d.userPresenceStatus(&database.User{ID: userID, LastSeenAt: int64(now)}), notify
}

func skipPresenceAnnounce(sym layerx.Sym) bool {
	switch sym {
	case layerx.SymAccountUpdateStatus, layerx.SymAuthLogOut:
		return true
	}
	return false
}

func (d *Dispatcher) announceSessionOnline(ctx context.Context, userID int64) {
	if userID == 0 {
		return
	}
	status, notify := d.setPresenceFromContext(ctx, d.store, userID, false, presencePersistAsync)
	if !notify {
		return
	}
	d.goPresence(func() {
		defer func() {
			if rec := recover(); rec != nil {
				d.log.Error("rpc: push presence online panic", "user_id", userID, "panic", rec)
			}
		}()
		pushCtx, cancel := presenceBackgroundContext(ctx, 10*time.Second)
		defer cancel()
		d.pushUserStatus(pushCtx, d.store, userID, status)
		d.pushOnlinePeerStatusesToCurrentSession(pushCtx, userID)
	})
}

func (d *Dispatcher) reserveLastSeenPersist(userID int64, debounce bool) bool {
	if userID == 0 {
		return false
	}
	now := time.Now().Unix()
	d.lastSeenMu.Lock()
	defer d.lastSeenMu.Unlock()
	if d.lastSeenStamp == nil {
		d.lastSeenStamp = make(map[int64]int64)
	}
	if debounce {
		if last, ok := d.lastSeenStamp[userID]; ok && now-last < int64(presenceLastSeenDebounce/time.Second) {
			return false
		}
	}
	d.lastSeenStamp[userID] = now
	return true
}

func (d *Dispatcher) persistLastSeenSync(ctx context.Context, st *database.Store, userID int64, lastSeenAt int, debounce bool) {
	if st == nil || !d.reserveLastSeenPersist(userID, debounce) {
		return
	}
	if err := st.UpdateLastSeen(ctx, userID, lastSeenAt); err != nil {
		d.log.Warn("rpc: update last seen", "user_id", userID, "last_seen_at", lastSeenAt, "err", err)
	}
}

func (d *Dispatcher) persistLastSeenAsync(ctx context.Context, st *database.Store, userID int64, lastSeenAt int, debounce bool) {
	if st == nil || !d.reserveLastSeenPersist(userID, debounce) {
		return
	}
	d.lastSeenMu.Lock()
	if d.lastSeenPending == nil {
		d.lastSeenPending = make(map[int64]int)
	}
	d.lastSeenPending[userID] = lastSeenAt
	d.lastSeenMu.Unlock()
	select {
	case d.lastSeenWake <- struct{}{}:
	default:
	}
}

func (d *Dispatcher) StartPresenceWorkers(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	workerCtx, cancel := context.WithCancel(ctx)
	d.presenceCancel = cancel
	d.timerWG.Add(2)
	go func() {
		defer d.timerWG.Done()
		d.runPresenceLastSeenBatch(workerCtx)
	}()
	go func() {
		defer d.timerWG.Done()
		d.RunPresenceSweeper(workerCtx, time.Minute)
	}()
}

func (d *Dispatcher) runPresenceLastSeenBatch(ctx context.Context) {
	ticker := time.NewTicker(lastSeenBatchInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			d.flushLastSeenFinal()
			return
		case <-d.lastSeenWake:
		case <-ticker.C:
		}
		d.flushLastSeen()
	}
}

func (d *Dispatcher) flushLastSeen() {
	d.flushLastSeenOnce(false)
}

func (d *Dispatcher) flushLastSeenFinal() {
	d.flushLastSeenOnce(true)
}

func (d *Dispatcher) flushLastSeenOnce(force bool) {
	d.lastSeenMu.Lock()
	if !force && time.Now().Before(d.lastSeenFailUntil) {
		d.lastSeenMu.Unlock()
		return
	}
	if len(d.lastSeenPending) == 0 {
		d.lastSeenMu.Unlock()
		return
	}
	batch := make([]database.LastSeenUpdate, 0, len(d.lastSeenPending))
	for userID, at := range d.lastSeenPending {
		batch = append(batch, database.LastSeenUpdate{UserID: userID, LastSeenAt: at})
	}
	d.lastSeenPending = make(map[int64]int)
	d.lastSeenMu.Unlock()
	st := d.store
	if st == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := st.UpdateLastSeenBatch(ctx, batch); err != nil {
		d.log.Warn("rpc: batch update last seen", "count", len(batch), "err", err)
		d.lastSeenMu.Lock()
		d.lastSeenFailUntil = time.Now().Add(5 * time.Second)
		if d.lastSeenPending == nil {
			d.lastSeenPending = make(map[int64]int)
		}
		for _, item := range batch {
			if item.LastSeenAt > d.lastSeenPending[item.UserID] {
				d.lastSeenPending[item.UserID] = item.LastSeenAt
			}
		}
		d.lastSeenMu.Unlock()
		return
	}
	d.lastSeenMu.Lock()
	d.lastSeenFailUntil = time.Time{}
	d.lastSeenMu.Unlock()
}

func (d *Dispatcher) pushUserStatus(ctx context.Context, st *database.Store, userID int64, status userStatus) {
	if userID == 0 {
		return
	}
	update := &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdateUserStatus{UserID: userID, Status: userStatusTL(status)}},
		Date:    int(time.Now().Unix()),
	}
	d.pushToUser(userID, update)
	if st == nil {
		return
	}
	recipients := d.onlineRelevantPeerIDs(ctx, st, userID)
	if len(recipients) == 0 {
		return
	}
	visible := d.statusTimestampVisibleToViewers(ctx, st, userID, recipients)
	for _, recipientID := range recipients {
		if recipientID == userID || !visible[recipientID] {
			continue
		}
		d.pushToUser(recipientID, update)
	}
}

func (d *Dispatcher) pushOnlinePeerStatusesToCurrentSession(ctx context.Context, userID int64) {
	st := d.store
	if st == nil {
		return
	}
	peerIDs := d.onlineRelevantPeerIDs(ctx, st, userID)
	if len(peerIDs) == 0 {
		return
	}
	now := int(time.Now().Unix())
	visible := d.statusTimestampVisibleToViewer(ctx, st, peerIDs, userID)
	updates := make([]tg.UpdateClass, 0, len(peerIDs))
	for _, peerID := range peerIDs {
		if !visible[peerID] {
			continue
		}
		status, ok := d.presence.statusFor(peerID, now)
		if !ok || status.Kind != presenceOnline {
			if d.liveConn != nil && d.liveConn(peerID) {
				status = userStatus{Kind: presenceOnline, Expires: now + int(userOnlineTTL/time.Second), WasOnline: now}
			} else {
				continue
			}
		}
		updates = append(updates, &tg.UpdateUserStatus{UserID: peerID, Status: userStatusTL(status)})
	}
	if len(updates) == 0 {
		return
	}
	d.pushToCurrentSession(ctx, userID, &tg.Updates{Updates: updates, Date: now})
}

func (d *Dispatcher) statusTimestampVisibleToViewer(ctx context.Context, st *database.Store, ownerUserIDs []int64, viewerUserID int64) map[int64]bool {
	out := make(map[int64]bool, len(ownerUserIDs))
	if st == nil {
		return out
	}
	for _, ownerID := range ownerUserIDs {
		allowed, err := d.canViewPrivacy(ctx, st, ownerID, viewerUserID, database.PrivacyKeyStatusTimestamp)
		out[ownerID] = err == nil && allowed
	}
	return out
}

func (d *Dispatcher) statusTimestampVisibleToViewers(ctx context.Context, st *database.Store, ownerUserID int64, viewerUserIDs []int64) map[int64]bool {
	out := make(map[int64]bool, len(viewerUserIDs))
	if st == nil {
		return out
	}
	for _, viewerID := range viewerUserIDs {
		if viewerID == ownerUserID {
			out[viewerID] = true
			continue
		}
		allowed, err := d.canViewPrivacy(ctx, st, ownerUserID, viewerID, database.PrivacyKeyStatusTimestamp)
		out[viewerID] = err == nil && allowed
	}
	return out
}

func (d *Dispatcher) pushStatusPrivacyRefresh(ctx context.Context, st *database.Store, ownerUserID int64) {
	if st == nil || ownerUserID == 0 {
		return
	}
	now := int(time.Now().Unix())
	recipients := d.onlineRelevantPeerIDs(ctx, st, ownerUserID)
	if len(recipients) == 0 {
		return
	}
	visible := d.statusTimestampVisibleToViewers(ctx, st, ownerUserID, recipients)
	owner, err := st.GetUserByID(ctx, ownerUserID)
	if err != nil || owner == nil {
		owner = &database.User{ID: ownerUserID}
	}
	exact := d.userPresenceStatus(owner)
	coarse := approximateUserStatus(exact.WasOnline, now)
	for _, recipientID := range recipients {
		if recipientID == 0 || recipientID == ownerUserID {
			continue
		}
		status := coarse
		if visible[recipientID] {
			status = exact
		}
		d.pushToUser(recipientID, &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateUserStatus{UserID: ownerUserID, Status: userStatusTL(status)}},
			Date:    now,
		})
	}
}

func (d *Dispatcher) presenceFanoutCandidates(ctx context.Context, st *database.Store, userID int64) []int64 {
	now := time.Now()
	d.candidateMu.Lock()
	if cached, ok := d.candidateCache[userID]; ok && cached.expireAt.After(now) {
		ids := cached.ids
		d.candidateMu.Unlock()
		return ids
	}
	d.candidateMu.Unlock()

	seen := make(map[int64]struct{})
	candidates := make([]int64, 0)
	add := func(id int64) {
		if id == 0 || id == userID {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		candidates = append(candidates, id)
	}
	failed := false
	if ids, err := st.ContactIDs(ctx, userID); err == nil {
		for _, id := range ids {
			add(id)
		}
	} else {
		failed = true
	}
	if ids, err := st.ConversationPeers(ctx, userID); err == nil {
		for _, id := range ids {
			add(id)
		}
	} else {
		failed = true
	}
	if !failed {
		d.candidateMu.Lock()
		d.candidateCache[userID] = presenceCandidateEntry{ids: candidates, expireAt: now.Add(presenceCandidateCacheTTL)}
		d.candidateMu.Unlock()
	}
	return candidates
}

type presenceCandidateEntry struct {
	ids      []int64
	expireAt time.Time
}

func (d *Dispatcher) onlineRelevantPeerIDs(ctx context.Context, st *database.Store, userID int64) []int64 {
	if st == nil || userID == 0 {
		return nil
	}
	candidates := d.presenceFanoutCandidates(ctx, st, userID)
	if len(candidates) == 0 {
		return nil
	}
	if d.onlineUsers == nil {
		return nil
	}
	return d.onlineUsers(candidates, 0)
}

func (d *Dispatcher) invalidatePresence(userID int64) {
	d.candidateMu.Lock()
	delete(d.candidateCache, userID)
	d.candidateMu.Unlock()
}

func (d *Dispatcher) SessionOffline(userID int64, rawAuthKeyID [8]byte, sessionID int64, lastForUser bool) {
	d.sessionOfflineAt(userID, rawAuthKeyID, sessionID, lastForUser, int(time.Now().Unix()))
}

func (d *Dispatcher) sessionOfflineAt(userID int64, rawAuthKeyID [8]byte, sessionID int64, lastForUser bool, disconnectedAt int) {
	if userID == 0 {
		return
	}
	d.presence.clearSession(presenceSessionKey{rawAuthKeyID: rawAuthKeyID, sessionID: sessionID})
	if !lastForUser {
		return
	}
	if disconnectedAt <= 0 {
		disconnectedAt = int(time.Now().Unix())
	}
	d.presence.armOfflineTimer(userID, offlineAnnounceGrace, func(gen uint64) {
		d.goPresence(func() {
			d.announceUserOfflineIfStillGone(userID, disconnectedAt, gen)
		})
	})
}

func (d *Dispatcher) announceUserOfflineIfStillGone(userID int64, disconnectedAt int, gen uint64) {
	defer func() {
		if rec := recover(); rec != nil {
			d.log.Error("rpc: announce offline panic", "user_id", userID, "panic", rec)
		}
	}()
	if !d.presence.offlineGenCurrent(userID, gen) {
		return
	}
	if d.liveConn != nil && d.liveConn(userID) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	status := userStatus{Kind: presenceOffline, WasOnline: disconnectedAt}
	if !d.presence.offlineGenCurrent(userID, gen) {
		return
	}
	d.persistLastSeenAsync(ctx, d.store, userID, disconnectedAt, false)
	if !d.presence.offlineGenCurrent(userID, gen) || (d.liveConn != nil && d.liveConn(userID)) {
		return
	}
	d.pushUserStatus(ctx, d.store, userID, status)
}

func (d *Dispatcher) RunPresenceSweeper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		d.sweepExpiredPresence(ctx)
	}
}

func (d *Dispatcher) sweepExpiredPresence(ctx context.Context) {
	now := int(time.Now().Unix())
	for _, userID := range d.presence.expireOnline(now) {
		status, ok := d.presence.statusFor(userID, now)
		if ok && status.Kind == presenceOnline {
			continue
		}
		if !ok {
			status = userStatus{Kind: presenceOffline, WasOnline: now}
		}
		pushCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		d.pushUserStatus(pushCtx, d.store, userID, status)
		cancel()
	}
}
