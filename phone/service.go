package phone

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

type CallState string

const (
	StateRequested CallState = "requested"
	StateRinging   CallState = "ringing"
	StateAccepted  CallState = "accepted"
	StateConfirmed CallState = "confirmed"
	StateDiscarded CallState = "discarded"
)

type DiscardReason string

const (
	DiscardReasonMissed            DiscardReason = "missed"
	DiscardReasonDisconnect        DiscardReason = "disconnect"
	DiscardReasonHangup            DiscardReason = "hangup"
	DiscardReasonBusy              DiscardReason = "busy"
	DiscardReasonMigrateConference DiscardReason = "migrate_conference"
)

type Protocol struct {
	UDPP2P          bool
	UDPReflector    bool
	MinLayer        int
	MaxLayer        int
	LibraryVersions []string
}

type SessionRef struct {
	RawAuthKeyID [8]byte
	SessionID    int64
}

func (s SessionRef) Zero() bool {
	return s == SessionRef{}
}

type Connection struct {
	ID       int64
	IP       string
	Port     int
	Username string
	Password string
	Stun     bool
	Turn     bool
}

type CallRequest struct {
	CalleeID          int64
	RandomID          int64
	GAHash            []byte
	Video             bool
	Protocol          Protocol
	CallerDevice      SessionRef
	PrivacyP2P        bool
	CallerConnections []Connection
	CalleeConnections []Connection
}

type Call struct {
	ID                int64
	AccessHash        int64
	AdminID           int64
	ParticipantID     int64
	Video             bool
	State             CallState
	Date              int
	ReceiveDate       int
	StartDate         int
	DiscardedAt       int
	GAHash            []byte
	GB                []byte
	GA                []byte
	KeyFingerprint    int64
	Protocol          Protocol
	CallerProtocol    Protocol
	CalleeProtocol    Protocol
	P2PAllowed        bool
	DiscardReason     DiscardReason
	DiscardSlug       string
	Duration          int
	PrivacyP2P        bool
	CallerConnections []Connection
	CalleeConnections []Connection
	RandomID          int64
	CallerDevice      SessionRef
	CalleeDevice      SessionRef
}

func (c Call) Ended() bool {
	return c.State == StateDiscarded
}

func (c Call) Counterpart(userID int64) int64 {
	switch userID {
	case c.AdminID:
		return c.ParticipantID
	case c.ParticipantID:
		return c.AdminID
	default:
		return 0
	}
}

func (c Call) Involves(userID int64) bool {
	return userID != 0 && (userID == c.AdminID || userID == c.ParticipantID)
}

var (
	ErrInvalidPeer    = errors.New("call: invalid peer")
	ErrCallAccepted   = errors.New("call: already accepted")
	ErrCallEnded      = errors.New("call: already ended")
	ErrTooManyCalls   = errors.New("call: active limit reached")
	ErrLayerRange     = errors.New("call: layer range invalid")
	ErrLayerNoOverlap = errors.New("call: no common layer")
	ErrBadProtocol    = errors.New("call: bad protocol")
	ErrCommitMismatch = errors.New("call: g_a hash mismatch")
)

const minCallLayer = 65

const (
	gaHashLen   = sha256.Size
	dhPubKeyLen = 256
)

type Config struct {
	RingWindow        time.Duration
	TombstoneLife     time.Duration
	CallDurationLimit time.Duration
	UserCallLimit     int
	RegistryCapacity  int
	SignalRateLimit   int
	SignalByteLimit   int
}

func (c Config) normalized() Config {
	if c.RingWindow <= 0 {
		c.RingWindow = 90 * time.Second
	}
	if c.TombstoneLife <= 0 {
		c.TombstoneLife = 60 * time.Second
	}
	if c.CallDurationLimit <= 0 {
		c.CallDurationLimit = 6 * time.Hour
	}
	if c.UserCallLimit <= 0 {
		c.UserCallLimit = 4
	}
	if c.RegistryCapacity <= 0 {
		c.RegistryCapacity = 10_000
	}
	if c.SignalRateLimit <= 0 {
		c.SignalRateLimit = 50
	}
	if c.SignalByteLimit <= 0 {
		c.SignalByteLimit = 512 << 10
	}
	return c
}

type Service struct {
	cfg   Config
	book  *callBook
	clk   func() time.Time
	relay *Relay
}

type ServiceOption func(*Service)

func UseClock(clk func() time.Time) ServiceOption {
	return func(s *Service) { s.clk = clk }
}

func UseRelay(r *Relay) ServiceOption {
	return func(s *Service) {
		if r != nil {
			s.relay = r
		}
	}
}

func NewCallService(cfg Config, opts ...ServiceOption) *Service {
	s := &Service{cfg: cfg.normalized(), clk: time.Now, book: newCallBook()}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *Service) RelayConnections(userID int64) []Connection {
	if s == nil || s.relay == nil {
		return nil
	}
	return s.relay.iceConnections(userID)
}

func (s *Service) Shutdown() error {
	if s == nil || s.relay == nil {
		return nil
	}
	return s.relay.Stop()
}

type callBook struct {
	lock       sync.Mutex
	calls      map[int64]*callRecord
	dedup      map[dedupKey]int64
	userCounts map[int64]int
}

type dedupKey struct {
	callerID int64
	randomID int64
}

type signalWindow struct {
	second    int64
	sent      int
	byteTotal int
}

type callRecord struct {
	snap          Call
	signalMu      sync.Mutex
	signalWindows map[int64]*signalWindow
}

func newCallBook() *callBook {
	return &callBook{
		calls:      make(map[int64]*callRecord),
		dedup:      make(map[dedupKey]int64),
		userCounts: make(map[int64]int),
	}
}

func (r *callBook) purgeTombstonesLocked(nowUnix, tombstoneTTLSec int64) {
	for id, e := range r.calls {
		if e.snap.Ended() && nowUnix-int64(e.snap.DiscardedAt) > tombstoneTTLSec {
			r.dropRecordLocked(id, e, false)
		}
	}
}

func (r *callBook) dropRecordLocked(id int64, e *callRecord, wasActive bool) {
	delete(r.calls, id)
	key := dedupKey{callerID: e.snap.AdminID, randomID: e.snap.RandomID}
	if indexedID, ok := r.dedup[key]; ok && indexedID == id {
		delete(r.dedup, key)
	}
	if wasActive {
		r.decUserCountLocked(e.snap.AdminID)
	}
}

func (r *callBook) decUserCountLocked(userID int64) {
	if n := r.userCounts[userID]; n <= 1 {
		delete(r.userCounts, userID)
	} else {
		r.userCounts[userID] = n - 1
	}
}

func (r *callBook) closeRecordLocked(e *callRecord, reason DiscardReason, duration, nowUnix int) {
	if e.snap.Ended() {
		return
	}
	e.snap.State = StateDiscarded
	e.snap.DiscardReason = reason
	e.snap.Duration = duration
	e.snap.DiscardedAt = nowUnix
	r.decUserCountLocked(e.snap.AdminID)
}

func (r *callBook) nextIDLocked() (int64, error) {
	for i := 0; i < 32; i++ {
		id, err := randomPositiveID()
		if err != nil {
			return 0, err
		}
		if _, exists := r.calls[id]; !exists {
			return id, nil
		}
	}
	return 0, fmt.Errorf("call: id allocation exhausted")
}

func randomPositiveID() (int64, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, fmt.Errorf("call: random id: %w", err)
	}
	v := int64(binary.BigEndian.Uint64(buf[:]) >> 1)
	if v == 0 {
		v = 1
	}
	return v, nil
}

func (s *Service) clockNow() time.Time {
	if s != nil && s.clk != nil {
		return s.clk()
	}
	return time.Now()
}

func (s *Service) StartCall(ctx context.Context, callerID int64, in CallRequest) (Call, bool, error) {
	if err := checkProtocol(in.Protocol); err != nil {
		return Call{}, false, err
	}
	if len(in.GAHash) != gaHashLen {
		return Call{}, false, ErrBadProtocol
	}
	nowUnix := s.clockNow().Unix()

	s.book.lock.Lock()
	defer s.book.lock.Unlock()
	s.book.purgeTombstonesLocked(nowUnix, int64(s.cfg.TombstoneLife/time.Second))

	key := dedupKey{callerID: callerID, randomID: in.RandomID}
	if id, ok := s.book.dedup[key]; ok {
		if e, ok := s.book.calls[id]; ok && !e.snap.Ended() {
			return e.snap, false, nil
		}
	}
	if len(s.book.calls) >= s.cfg.RegistryCapacity {
		return Call{}, false, ErrTooManyCalls
	}
	if s.book.userCounts[callerID] >= s.cfg.UserCallLimit {
		return Call{}, false, ErrTooManyCalls
	}

	id, err := s.book.nextIDLocked()
	if err != nil {
		return Call{}, false, err
	}
	accessHash, err := randomPositiveID()
	if err != nil {
		return Call{}, false, err
	}
	call := Call{
		ID:                id,
		AccessHash:        accessHash,
		AdminID:           callerID,
		ParticipantID:     in.CalleeID,
		Video:             in.Video,
		State:             StateRequested,
		Date:              int(nowUnix),
		GAHash:            append([]byte(nil), in.GAHash...),
		CallerProtocol:    in.Protocol,
		Protocol:          in.Protocol,
		RandomID:          in.RandomID,
		CallerDevice:      in.CallerDevice,
		PrivacyP2P:        in.PrivacyP2P,
		CallerConnections: append([]Connection(nil), in.CallerConnections...),
		CalleeConnections: append([]Connection(nil), in.CalleeConnections...),
	}
	s.book.calls[id] = &callRecord{snap: call}
	s.book.dedup[key] = id
	s.book.userCounts[callerID]++
	return call, true, nil
}

func (s *Service) MarkRinging(ctx context.Context, userID, callID, accessHash int64) (Call, bool, error) {
	s.book.lock.Lock()
	defer s.book.lock.Unlock()
	e, err := s.findLocked(callID, accessHash)
	if err != nil {
		return Call{}, false, err
	}
	if userID != e.snap.ParticipantID {
		return Call{}, false, ErrInvalidPeer
	}
	if e.snap.State == StateRequested {
		e.snap.State = StateRinging
		e.snap.ReceiveDate = int(s.clockNow().Unix())
		return e.snap, true, nil
	}
	return e.snap, false, nil
}

func (s *Service) AnswerCall(ctx context.Context, userID, callID, accessHash int64, gb []byte, proto Protocol, device SessionRef) (Call, error) {
	if err := checkProtocol(proto); err != nil {
		return Call{}, err
	}
	if len(gb) != dhPubKeyLen || isZero(gb) {
		return Call{}, ErrBadProtocol
	}
	s.book.lock.Lock()
	defer s.book.lock.Unlock()
	e, err := s.findLocked(callID, accessHash)
	if err != nil {
		return Call{}, err
	}
	if userID != e.snap.ParticipantID {
		return Call{}, ErrInvalidPeer
	}
	switch e.snap.State {
	case StateRequested, StateRinging:
	case StateAccepted, StateConfirmed:
		return Call{}, ErrCallAccepted
	case StateDiscarded:
		return Call{}, ErrCallEnded
	}
	negotiated, err := agreeProtocol(e.snap.CallerProtocol, proto)
	if err != nil {
		return Call{}, err
	}
	e.snap.GB = append([]byte(nil), gb...)
	e.snap.CalleeProtocol = proto
	e.snap.Protocol = negotiated
	e.snap.CalleeDevice = device
	e.snap.State = StateAccepted
	return e.snap, nil
}

func (s *Service) FinishHandshake(ctx context.Context, userID, callID, accessHash int64, ga []byte, keyFingerprint int64, proto Protocol, privacyP2P bool) (Call, bool, error) {
	e, err := s.recordFor(callID, accessHash)
	if err != nil {
		return Call{}, false, err
	}
	e.signalMu.Lock()
	defer e.signalMu.Unlock()
	s.book.lock.Lock()
	defer s.book.lock.Unlock()
	current, err := s.findLocked(callID, accessHash)
	if err != nil || current != e {
		return Call{}, false, ErrInvalidPeer
	}
	if userID != e.snap.AdminID {
		return Call{}, false, ErrInvalidPeer
	}
	switch e.snap.State {
	case StateAccepted:
	case StateConfirmed:
		return Call{}, false, ErrCallAccepted
	case StateDiscarded:
		return Call{}, false, ErrCallEnded
	default:
		return Call{}, false, ErrInvalidPeer
	}
	if err := checkProtocol(proto); err != nil {
		return Call{}, false, err
	}
	if len(ga) != dhPubKeyLen || hashMismatch(ga, e.snap.GAHash) {
		now := int(s.clockNow().Unix())
		s.book.closeRecordLocked(e, DiscardReasonDisconnect, 0, now)
		return e.snap, true, ErrCommitMismatch
	}
	e.snap.GA = append([]byte(nil), ga...)
	e.snap.KeyFingerprint = keyFingerprint
	e.snap.StartDate = int(s.clockNow().Unix())
	e.snap.PrivacyP2P = privacyP2P
	e.snap.P2PAllowed = e.snap.CallerProtocol.UDPP2P && e.snap.CalleeProtocol.UDPP2P && privacyP2P
	e.snap.State = StateConfirmed
	return e.snap, false, nil
}

func (s *Service) Hangup(ctx context.Context, userID, callID, accessHash int64, reason DiscardReason, duration int) (Call, bool, error) {
	return s.HangupWithSlug(ctx, userID, callID, accessHash, reason, "", duration)
}

// HangupWithSlug terminates a call and carries the conference slug for the
// migrate_conference discard reason.
func (s *Service) HangupWithSlug(ctx context.Context, userID, callID, accessHash int64, reason DiscardReason, slug string, duration int) (Call, bool, error) {
	e, err := s.recordFor(callID, accessHash)
	if err != nil {
		return Call{}, false, err
	}
	e.signalMu.Lock()
	defer e.signalMu.Unlock()
	s.book.lock.Lock()
	defer s.book.lock.Unlock()
	current, err := s.findLocked(callID, accessHash)
	if err != nil || current != e {
		return Call{}, false, ErrInvalidPeer
	}
	if !e.snap.Involves(userID) {
		return Call{}, false, ErrInvalidPeer
	}
	if e.snap.Ended() {
		return e.snap, true, nil
	}
	if reason == "" {
		reason = DiscardReasonHangup
	}
	if e.snap.StartDate == 0 || duration < 0 {
		duration = 0
	} else if maxDur := int(s.cfg.CallDurationLimit / time.Second); maxDur > 0 && duration > maxDur {
		duration = maxDur
	}
	s.book.closeRecordLocked(e, reason, duration, int(s.clockNow().Unix()))
	e.snap.DiscardSlug = slug
	return e.snap, false, nil
}

func (s *Service) ExpireCalls(ctx context.Context, now time.Time) []Call {
	nowUnix := now.Unix()
	s.book.lock.Lock()
	candidates := make([]*callRecord, 0)
	for _, e := range s.book.calls {
		if _, due := s.expiryReasonLocked(e.snap, nowUnix); due {
			candidates = append(candidates, e)
		}
	}
	s.book.lock.Unlock()

	expired := make([]Call, 0, len(candidates))
	for _, e := range candidates {
		e.signalMu.Lock()
		s.book.lock.Lock()
		if s.book.calls[e.snap.ID] != e {
			s.book.lock.Unlock()
			e.signalMu.Unlock()
			continue
		}
		if reason, due := s.expiryReasonLocked(e.snap, nowUnix); due {
			s.book.closeRecordLocked(e, reason, 0, int(nowUnix))
			expired = append(expired, e.snap)
		}
		s.book.lock.Unlock()
		e.signalMu.Unlock()
	}
	s.book.lock.Lock()
	s.book.purgeTombstonesLocked(nowUnix, int64(s.cfg.TombstoneLife/time.Second))
	s.book.lock.Unlock()
	return expired
}

func (s *Service) expiryReasonLocked(c Call, nowUnix int64) (DiscardReason, bool) {
	if c.Ended() {
		return "", false
	}
	ringSec := int64(s.cfg.RingWindow / time.Second)
	switch c.State {
	case StateRequested, StateRinging:
		if nowUnix-int64(c.Date) > ringSec {
			return DiscardReasonMissed, true
		}
	case StateAccepted:
		if nowUnix-int64(c.Date) > ringSec {
			return DiscardReasonDisconnect, true
		}
	case StateConfirmed:
		maxDurationSec := int64(s.cfg.CallDurationLimit / time.Second)
		if maxDurationSec <= 0 {
			return "", false
		}
		start := c.StartDate
		if start <= 0 {
			start = c.Date
		}
		if nowUnix-int64(start) > maxDurationSec {
			return DiscardReasonDisconnect, true
		}
	}
	return "", false
}

func (s *Service) ForwardSignal(ctx context.Context, userID, callID, accessHash int64, payloadBytes int, forward func(peerUserID int64, peerDevice SessionRef)) (drop bool, err error) {
	e, lookupErr := s.recordFor(callID, accessHash)
	if lookupErr != nil {
		return false, lookupErr
	}
	e.signalMu.Lock()
	defer e.signalMu.Unlock()
	s.book.lock.Lock()
	current, err := s.findLocked(callID, accessHash)
	if err != nil || current != e {
		s.book.lock.Unlock()
		return true, nil
	}
	if !e.snap.Involves(userID) {
		s.book.lock.Unlock()
		return false, ErrInvalidPeer
	}
	state := e.snap.State
	peer := e.snap.Counterpart(userID)
	peerDevice := e.snap.CalleeDevice
	if peer == e.snap.AdminID {
		peerDevice = e.snap.CallerDevice
	}
	s.book.lock.Unlock()

	switch state {
	case StateAccepted, StateConfirmed:
	case StateDiscarded:
		return true, nil
	default:
		return false, ErrInvalidPeer
	}

	nowSec := s.clockNow().Unix()
	if e.signalWindows == nil {
		e.signalWindows = make(map[int64]*signalWindow, 2)
	}
	window := e.signalWindows[userID]
	if window == nil {
		window = &signalWindow{second: nowSec}
		e.signalWindows[userID] = window
	}
	if window.second != nowSec {
		window.second = nowSec
		window.sent = 0
		window.byteTotal = 0
	}
	if payloadBytes < 0 {
		payloadBytes = 0
	}
	if window.sent >= s.cfg.SignalRateLimit {
		return true, nil
	}
	if payloadBytes > 0 && window.byteTotal+payloadBytes > s.cfg.SignalByteLimit {
		return true, nil
	}
	window.sent++
	window.byteTotal += payloadBytes
	forward(peer, peerDevice)
	return false, nil
}

func (s *Service) recordFor(callID, accessHash int64) (*callRecord, error) {
	s.book.lock.Lock()
	defer s.book.lock.Unlock()
	return s.findLocked(callID, accessHash)
}

func (s *Service) Snapshot(ctx context.Context, callID, accessHash int64) (Call, bool) {
	s.book.lock.Lock()
	defer s.book.lock.Unlock()
	e, err := s.findLocked(callID, accessHash)
	if err != nil {
		return Call{}, false
	}
	return e.snap, true
}

func (s *Service) findLocked(callID, accessHash int64) (*callRecord, error) {
	e, ok := s.book.calls[callID]
	if !ok || e.snap.AccessHash != accessHash {
		return nil, ErrInvalidPeer
	}
	return e, nil
}

func checkProtocol(p Protocol) error {
	if p.MinLayer > p.MaxLayer {
		return ErrLayerRange
	}
	if p.MaxLayer < minCallLayer {
		return ErrLayerNoOverlap
	}
	if !p.UDPP2P && !p.UDPReflector {
		return ErrBadProtocol
	}
	if len(p.LibraryVersions) == 0 {
		return ErrBadProtocol
	}
	return nil
}

func agreeProtocol(caller, callee Protocol) (Protocol, error) {
	out := Protocol{
		UDPP2P:       caller.UDPP2P && callee.UDPP2P,
		UDPReflector: caller.UDPReflector || callee.UDPReflector,
		MinLayer:     max(caller.MinLayer, callee.MinLayer),
		MaxLayer:     min(caller.MaxLayer, callee.MaxLayer),
	}
	if out.MinLayer > out.MaxLayer {
		return Protocol{}, ErrLayerNoOverlap
	}
	if best, ok := pickVersion(caller.LibraryVersions, callee.LibraryVersions); ok {
		out.LibraryVersions = []string{best}
	} else {
		out.LibraryVersions = append([]string(nil), callee.LibraryVersions...)
	}
	return out, nil
}

var versionOrder = []string{"9.0.0", "8.0.0", "7.0.0"}

func pickVersion(a, b []string) (string, bool) {
	inB := make(map[string]struct{}, len(b))
	for _, v := range b {
		inB[v] = struct{}{}
	}
	inBoth := make(map[string]struct{}, len(a))
	for _, v := range a {
		if _, ok := inB[v]; ok {
			inBoth[v] = struct{}{}
		}
	}
	for _, v := range versionOrder {
		if _, ok := inBoth[v]; ok {
			return v, true
		}
	}
	best, found := "", false
	for v := range inBoth {
		if !found || compareVersionParts(v, best) > 0 {
			best, found = v, true
		}
	}
	return best, found
}

func compareVersionParts(a, b string) int {
	as, bs := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < len(as) || i < len(bs); i++ {
		var av, bv string
		if i < len(as) {
			av = as[i]
		}
		if i < len(bs) {
			bv = bs[i]
		}
		an, aerr := strconv.Atoi(av)
		bn, berr := strconv.Atoi(bv)
		switch {
		case aerr == nil && berr == nil:
			if an != bn {
				return an - bn
			}
		default:
			if c := strings.Compare(av, bv); c != 0 {
				return c
			}
		}
	}
	return 0
}

func hashMismatch(data, want []byte) bool {
	got := sha256.Sum256(data)
	return !bytes.Equal(got[:], want)
}

func isZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
