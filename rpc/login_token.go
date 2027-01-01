package rpc

import (
	"container/list"
	"crypto/rand"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	loginTokenTTL = 30 * time.Second
	// loginTokenAcceptedRetention keeps an accepted record (and its token)
	// resolvable after acceptance, so a requester that polls late still learns
	// the login succeeded instead of getting an expiry/conflict error.
	loginTokenAcceptedRetention = 5 * time.Minute
	loginTokenBytes             = 32
	loginTokenMaxRecords        = 2048
)

type loginTokenTarget struct {
	rawKeyHex      string
	identityKeyHex string
	sessionID      int64
}

// loginTokenTargetKey identifies the exporting auth key without its session id:
// several connections sharing one auth key share a single token, and a token
// accepted on one connection is visible to all of them.
type loginTokenTargetKey struct {
	rawKeyHex      string
	identityKeyHex string
}

func (t loginTokenTarget) key() loginTokenTargetKey {
	return loginTokenTargetKey{rawKeyHex: t.rawKeyHex, identityKeyHex: t.identityKeyHex}
}

// loginTokenAuth is the snapshot of the requester's permanent auth key and
// device metadata captured when the token is exported. It lets acceptLoginToken
// persist the login even if the requester connection briefly reconnects.
type loginTokenAuth struct {
	key           []byte
	salt          int64
	keyType       int
	expiresIn     int
	deviceModel   string
	systemVersion string
	appVersion    string
	apiID         int32
	layer         int
	ip            string
}

type loginTokenExport struct {
	token           []byte
	expires         time.Time
	accepted        bool
	acceptedPending bool
	acceptedUserID  int64
}

type loginTokenAcceptStart struct {
	target loginTokenTarget
	auth   loginTokenAuth
}

type loginTokenRecord struct {
	token           []byte
	expires         time.Time
	target          loginTokenTarget
	auth            loginTokenAuth
	exceptIDs       map[int64]struct{}
	accepting       bool
	accepted        bool
	acceptedPending bool
	acceptedUserID  int64
	acceptedAt      time.Time
	elem            *list.Element
}

type loginTokenRegistry struct {
	mu       sync.Mutex
	byToken  map[string]*loginTokenRecord
	byTarget map[loginTokenTargetKey]*loginTokenRecord
	// order lists records from oldest (front, expires earliest) to newest.
	order *list.List
}

func newLoginTokenRegistry() *loginTokenRegistry {
	return &loginTokenRegistry{
		byToken:  make(map[string]*loginTokenRecord),
		byTarget: make(map[loginTokenTargetKey]*loginTokenRecord),
		order:    list.New(),
	}
}

func (r *loginTokenRegistry) export(now time.Time, target loginTokenTarget, auth loginTokenAuth, exceptIDs []int64) (loginTokenExport, error) {
	if r == nil {
		return loginTokenExport{}, fmt.Errorf("login token registry is nil")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanupExpiredLocked(now)

	if rec := r.byTarget[target.key()]; rec != nil && rec.expires.After(now) {
		if rec.accepted {
			return loginTokenExport{accepted: true, acceptedPending: rec.acceptedPending, acceptedUserID: rec.acceptedUserID}, nil
		}
		return loginTokenExport{token: append([]byte(nil), rec.token...), expires: rec.expires}, nil
	}
	// Oldest-first eviction keeps the registry bounded; a legitimate requester
	// whose token was evicted simply receives a fresh token on its next poll.
	// Tokens being accepted or already accepted are never evicted if any other
	// record can go first, so a fill attack cannot turn a completed login into
	// an error for the requester.
	for len(r.byToken) >= loginTokenMaxRecords {
		if !r.evictLocked() {
			break
		}
	}

	token, err := randomLoginTokenLocked(r.byToken)
	if err != nil {
		return loginTokenExport{}, err
	}
	rec := &loginTokenRecord{
		token:     token,
		expires:   now.Add(loginTokenTTL),
		target:    target,
		auth:      cloneLoginTokenAuth(auth),
		exceptIDs: loginTokenExceptSet(exceptIDs),
	}
	rec.elem = r.order.PushBack(rec)
	r.byToken[string(token)] = rec
	r.byTarget[target.key()] = rec
	return loginTokenExport{token: append([]byte(nil), token...), expires: rec.expires}, nil
}

// existing returns the live pending or accepted record for target, if any,
// without creating a new token.
func (r *loginTokenRegistry) existing(now time.Time, target loginTokenTarget) (loginTokenExport, bool) {
	if r == nil {
		return loginTokenExport{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byTarget[target.key()]
	if rec == nil || !rec.expires.After(now) {
		return loginTokenExport{}, false
	}
	if rec.accepted {
		return loginTokenExport{accepted: true, acceptedPending: rec.acceptedPending, acceptedUserID: rec.acceptedUserID}, true
	}
	return loginTokenExport{token: append([]byte(nil), rec.token...), expires: rec.expires}, true
}

func (r *loginTokenRegistry) lookup(now time.Time, token []byte) (loginTokenExport, error) {
	if r == nil || len(token) == 0 {
		return loginTokenExport{}, errAuthTokenInvalid()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byToken[string(token)]
	if rec == nil {
		r.cleanupExpiredLocked(now)
		return loginTokenExport{}, errAuthTokenInvalid()
	}
	if rec.accepted {
		// An accepted token stays resolvable for its retention window so the
		// requester always receives the success even if it polls late.
		if !rec.expires.After(now) {
			r.deleteLocked(rec)
			return loginTokenExport{}, errAuthTokenExpired()
		}
		r.cleanupExpiredLocked(now)
		return loginTokenExport{accepted: true, acceptedPending: rec.acceptedPending, acceptedUserID: rec.acceptedUserID}, nil
	}
	if !rec.expires.After(now) {
		r.deleteLocked(rec)
		return loginTokenExport{}, errAuthTokenExpired()
	}
	r.cleanupExpiredLocked(now)
	return loginTokenExport{token: append([]byte(nil), rec.token...), expires: rec.expires}, nil
}

func (r *loginTokenRegistry) beginAccept(now time.Time, token []byte, userID int64) (loginTokenAcceptStart, error) {
	if r == nil || len(token) == 0 {
		return loginTokenAcceptStart{}, errAuthTokenInvalid()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byToken[string(token)]
	if rec == nil {
		r.cleanupExpiredLocked(now)
		return loginTokenAcceptStart{}, errAuthTokenInvalid()
	}
	if !rec.expires.After(now) {
		r.deleteLocked(rec)
		return loginTokenAcceptStart{}, errAuthTokenExpired()
	}
	r.cleanupExpiredLocked(now)
	if rec.accepted || rec.accepting {
		return loginTokenAcceptStart{}, errAuthTokenAlreadyAccepted()
	}
	if _, denied := rec.exceptIDs[userID]; denied {
		return loginTokenAcceptStart{}, errAuthTokenAlreadyAccepted()
	}
	rec.accepting = true
	return loginTokenAcceptStart{target: rec.target, auth: cloneLoginTokenAuth(rec.auth)}, nil
}

func (r *loginTokenRegistry) finishAccept(now time.Time, token []byte, userID int64, passwordPending ...bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byToken[string(token)]
	if rec == nil {
		return
	}
	rec.accepting = false
	rec.accepted = true
	rec.acceptedPending = len(passwordPending) > 0 && passwordPending[0]
	rec.acceptedUserID = userID
	rec.acceptedAt = now
	// Extend the record so a requester polling right after acceptance (or
	// after a missed UpdateLoginToken push) still gets AuthLoginTokenSuccess.
	rec.expires = now.Add(loginTokenAcceptedRetention)
	if rec.elem != nil {
		r.order.Remove(rec.elem)
		rec.elem = r.order.PushBack(rec)
	}
}

// clearIdentity drops any login-token record for the given permanent key
// (used when a pending QR login is cancelled by auth.logOut).
func (r *loginTokenRegistry) clearIdentity(identityKeyHex string) {
	if r == nil || identityKeyHex == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, rec := range r.byTarget {
		if strings.EqualFold(key.identityKeyHex, identityKeyHex) {
			r.deleteLocked(rec)
		}
	}
}

// markPasswordPassed clears the pending-2FA flag of accepted QR logins for the
// given permanent key once auth.checkPassword completes.
func (r *loginTokenRegistry) markPasswordPassed(now time.Time, identityKeyHex string) {
	if r == nil || identityKeyHex == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, rec := range r.byTarget {
		if !strings.EqualFold(key.identityKeyHex, identityKeyHex) || !rec.accepted {
			continue
		}
		rec.acceptedPending = false
		rec.expires = now.Add(loginTokenAcceptedRetention)
	}
}

func (r *loginTokenRegistry) failAccept(token []byte) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec := r.byToken[string(token)]; rec != nil {
		rec.accepting = false
	}
}

// cleanupExpiredLocked drops expired records from the oldest end of the list.
// Records share the same TTL and are appended in export order, so expiry order
// matches list order and the common case touches only the front.
func (r *loginTokenRegistry) cleanupExpiredLocked(now time.Time) {
	for {
		front := r.order.Front()
		if front == nil {
			return
		}
		rec := front.Value.(*loginTokenRecord)
		if rec.expires.After(now) {
			return
		}
		r.deleteLocked(rec)
	}
}

// evictLocked removes one record to make room: the oldest evictable record
// (not accepting and not accepted), falling back to the oldest record only if
// every record is in the middle of or has completed acceptance.
func (r *loginTokenRegistry) evictLocked() bool {
	var fallback *loginTokenRecord
	for e := r.order.Front(); e != nil; e = e.Next() {
		rec := e.Value.(*loginTokenRecord)
		if fallback == nil {
			fallback = rec
		}
		if !rec.accepting && !rec.accepted {
			r.deleteLocked(rec)
			return true
		}
	}
	if fallback == nil {
		return false
	}
	r.deleteLocked(fallback)
	return true
}

func (r *loginTokenRegistry) deleteLocked(rec *loginTokenRecord) {
	delete(r.byToken, string(rec.token))
	if key := rec.target.key(); r.byTarget[key] == rec {
		delete(r.byTarget, key)
	}
	if rec.elem != nil {
		r.order.Remove(rec.elem)
		rec.elem = nil
	}
}

// reset clears all records; used by tests.
func (r *loginTokenRegistry) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byToken = make(map[string]*loginTokenRecord)
	r.byTarget = make(map[loginTokenTargetKey]*loginTokenRecord)
	r.order = list.New()
}

func randomLoginTokenLocked(existing map[string]*loginTokenRecord) ([]byte, error) {
	for i := 0; i < 4; i++ {
		token := make([]byte, loginTokenBytes)
		if _, err := rand.Read(token); err != nil {
			return nil, fmt.Errorf("generate login token: %w", err)
		}
		if existing[string(token)] == nil {
			return token, nil
		}
	}
	return nil, fmt.Errorf("generate login token: collision")
}

func loginTokenExceptSet(ids []int64) map[int64]struct{} {
	if len(ids) == 0 {
		return nil
	}
	out := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if id != 0 {
			out[id] = struct{}{}
		}
	}
	return out
}

func cloneLoginTokenAuth(a loginTokenAuth) loginTokenAuth {
	a.key = append([]byte(nil), a.key...)
	return a
}
