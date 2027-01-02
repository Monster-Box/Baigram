package rpc

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/clientcompat"
	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
	"github.com/Monster-Box/Baigram/mtp"
	"github.com/Monster-Box/Baigram/phone"
	"github.com/Monster-Box/Baigram/sfu"
)

// default layer when client did not declare one
const defaultLayer = layerx.L228

const (
	rpcHandlerTimeout = 30 * time.Second
	maxConcurrentRPCs = 1024
)

// layerMaxBody bounds gzip-expanded request bodies
const layerMaxBody = 1 << 20

type Dispatcher struct {
	table  *layerx.Table
	log    *slog.Logger
	compat *clientcompat.Engine
	//apiValid checks api_id/api_hash pair, set by main before Start
	apiValid func(int32, string) bool
	//knownApp checks api_id only, set by main before Start
	knownApp func(int32) bool
	//apiStore validates api credentials against the database app list
	apiStore *database.Store
	// Authentication code delivery, configured before accepting traffic.
	email           EmailDelivery
	localTestSMSLog bool
	//store backs auth handlers
	store          *database.Store
	photos         *photoCache
	userPhotos     *userPhotoCache
	documents      *documentCache
	blobs          *blobCache
	webPreviews    *webPreviewResolver
	webPreviewRate webPreviewRateLimiter
	geoRate        geoRateLimiter
	history        *historyCache
	dialogs        *dialogsCache
	pins           *pinCache
	contacts       *contactsCache
	privacy        *privacyRulesCache
	media          *media.Store
	thumbnailer    media.Thumbnailer
	gifTranscoder  media.GIFTranscoder
	//sessions resolves perm auth keys for auth.bindTempAuthKey
	sessions *mtp.SessionManager
	//loginTokens stores short-lived QR login tokens
	loginTokens *loginTokenRegistry
	//fix: temp auth_key hex -> perm auth_key hex (PFS binding)
	tempMu            sync.Mutex
	tempKeyBindings   map[string]tempKeyBinding
	rpcSlots          chan struct{}
	push              func(userID int64, obj bin.Object) int
	pushKeys          func(userID int64, keys []string, obj bin.Object) int
	sessionPush       func(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int
	sessionPushExcept func(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int
	sessionPushAny    func(authKeyIDHex string, sessionID int64, obj bin.Object) int
	// selfPhotoEchoPushDelay delays echoing avatar updates back to the current session so DrKLO's
	// RPC response callback cannot overwrite the pushed has_video/stripped_thumb projection.
	// <= 0 pushes synchronously (used by tests).
	selfPhotoEchoPushDelay time.Duration
	userBinder             func(userID int64, authKeyIDHex string, sessionID int64) int
	pushLanes              []chan func()
	pushAsync              atomic.Bool
	pushLaneOnce           sync.Once
	liveConn               func(userID int64) bool
	onlineUsers            func(candidateIDs []int64, limit int) []int64
	presence               *presenceTracker
	candidateMu            sync.Mutex
	candidateCache         map[int64]presenceCandidateEntry
	lastSeenMu             sync.Mutex
	lastSeenStamp          map[int64]int64
	lastSeenPending        map[int64]int
	lastSeenWake           chan struct{}
	lastSeenFailUntil      time.Time
	onlineSweepMu          sync.Mutex
	onlineSweepCursor      int64

	//业务 rpc 的准入门：perm key hex -> 授权行
	authzMu    sync.RWMutex
	authz      map[string]authzEntry
	authzReady atomic.Bool

	lastTouchMu sync.Mutex
	lastTouch   map[string]time.Time
	touchEvery  time.Duration

	authorizationListLimit int
	defaultTTLDays         int
	freshResetWindow       time.Duration
	confirmWindow          time.Duration

	closeConns  func([]string) int
	geoResolver GeoResolver

	//fix: 撤销定时器统一管理, 退出时可取消
	timerCtx        context.Context
	timerCancel     context.CancelFunc
	timerWG         sync.WaitGroup
	presenceCancel  context.CancelFunc
	presenceGoMu    sync.Mutex
	presenceClosing bool
	presenceWG      sync.WaitGroup

	calls                 *phone.Service
	callForceRelay        bool
	callSignalingMaxBytes int
	callNow               func() time.Time
	callRateMu            sync.Mutex
	callRate              map[int64]callRateWindow
	callRateLastSweep     time.Time
	callRequestLimit      int
	callRequestWindow     time.Duration

	sfu                      sfu.Service
	liveStreams              liveStreamsService
	groupCallMaxParticipants int
	rtmpIngestAddr           string
	groupCallStreamDCID      int
	groupCallNow             func() time.Time
}

// afterFunc 受 Dispatcher 生命周期约束的延时任务
func (d *Dispatcher) afterFunc(delay time.Duration, fn func()) {
	d.timerWG.Add(1)
	go func() {
		defer d.timerWG.Done()
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-d.timerCtx.Done():
			return
		case <-t.C:
			fn()
		}
	}()
}

// Close 取消所有待执行的延时任务
func (d *Dispatcher) goPresence(fn func()) {
	d.presenceGoMu.Lock()
	if d.presenceClosing {
		d.presenceGoMu.Unlock()
		return
	}
	d.presenceWG.Add(1)
	d.presenceGoMu.Unlock()
	go func() {
		defer d.presenceWG.Done()
		fn()
	}()
}

func (d *Dispatcher) Close() {
	d.presenceGoMu.Lock()
	d.presenceClosing = true
	d.presenceGoMu.Unlock()
	if d.presenceCancel != nil {
		d.presenceCancel()
	}
	if d.timerCancel != nil {
		d.timerCancel()
	}
	d.presence.close()
	d.timerWG.Wait()
	d.presenceWG.Wait()
	if d.calls != nil {
		if err := d.calls.Shutdown(); err != nil {
			d.log.Warn("phone shutdown", "err", err)
		}
	}
}

func NewDispatcher(log *slog.Logger) *Dispatcher {
	if log == nil {
		log = slog.Default()
	}
	d := &Dispatcher{
		table:                  layerx.NewTable(),
		log:                    log,
		compat:                 clientcompat.NewDefaultEngine(),
		tempKeyBindings:        make(map[string]tempKeyBinding),
		rpcSlots:               make(chan struct{}, maxConcurrentRPCs),
		photos:                 newPhotoCache(),
		userPhotos:             newUserPhotoCache(),
		documents:              newDocumentCache(),
		blobs:                  newBlobCache(),
		webPreviews:            newWebPreviewResolver(false),
		history:                newHistoryCache(),
		dialogs:                newDialogsCache(),
		pins:                   newPinCache(),
		contacts:               newContactsCache(),
		privacy:                newPrivacyRulesCache(),
		presence:               newPresenceTracker(),
		candidateCache:         make(map[int64]presenceCandidateEntry),
		lastSeenStamp:          make(map[int64]int64),
		lastSeenPending:        make(map[int64]int),
		lastSeenWake:           make(chan struct{}, 1),
		authz:                  make(map[string]authzEntry),
		lastTouch:              make(map[string]time.Time),
		touchEvery:             time.Minute,
		authorizationListLimit: 200,
		confirmWindow:          authorizationConfirmWindow,
		loginTokens:            newLoginTokenRegistry(),
		calls:                  phone.NewCallService(phone.Config{}),
		callSignalingMaxBytes:  65536,
		callNow:                time.Now,
		callRate:               make(map[int64]callRateWindow),
		callRequestLimit:       defaultCallRequestLimit,
		callRequestWindow:      defaultCallRequestWindow,
		selfPhotoEchoPushDelay: defaultSelfPhotoEchoPushDelay,
		sfu:                    sfu.Disabled(),
		groupCallStreamDCID:    serverDC,
	}
	d.timerCtx, d.timerCancel = context.WithCancel(context.Background())
	registerAuthHandlers(d)
	registerAuthSessionHandlers(d)
	registerAuthorizationHandlers(d)
	registerBindTempAuthKeyHandler(d)
	registerProfileHandler(d)
	registerFullUserHandler(d)
	registerSavedMusicHandlers(d)
	registerSearchHandlers(d)
	registerInlineVenueHandlers(d)
	registerContactsHandlers(d)
	registerContactSuggestHandlers(d)
	registerMessageHandlers(d)
	registerMessageLinkHandlers(d)
	registerBasicGroupHandlers(d)
	registerForwardHandler(d)
	registerReadDateHandlers(d)
	registerReadParticipantsHandler(d)
	registerSendMediaHandlers(d)
	registerScheduledHandlers(d)
	registerPinHandlers(d)
	registerDialogMetaHandlers(d)
	registerDialogFilterHandlers(d)
	registerGlobalPrivacyHandlers(d)
	registerHistoryTTLHandlers(d) //history ttl
	registerDeleteMessagesHandler(d)
	registerSearchMessagesHandler(d)
	registerStatusHandlers(d)
	registerTypingHandlers(d)
	registerEmojiSetHandlers(d)
	registerWallPaperHandlers(d)
	registerThemeHandlers(d)
	registerPrivacyHandlers(d)
	registerUsernameHandler(d)
	registerCheckUsernameHandler(d)
	registerBirthdayHandler(d)
	registerPhotoHandlers(d)
	registerUploadHandlers(d)
	registerEmptyDialogsHandlers(d)
	registerLangPackHandlers(d)
	registerPeerColorsHandlers(d) //help.getPeerColors/getPeerProfileColors
	registerTranslateHandler(d)
	registerPhoneHandlers(d)
	registerPhoneCallHistoryHandlers(d)
	registerGroupCallHandlers(d)
	d.initPushLanes()
	return d
}

// replaces the client compatibility engine used for request
func (d *Dispatcher) SetCompat(e *clientcompat.Engine) {
	if e != nil {
		d.compat = e
	}
}

// SetStore injects the MySQL/Redis store used by auth handlers.
func (d *Dispatcher) SetStore(st *database.Store) { d.store = st }

// SetAPIAppStore enables database-backed api_id/api_hash validation.
func (d *Dispatcher) SetAPIAppStore(st *database.Store) { d.apiStore = st }

func (d *Dispatcher) SetMedia(ms *media.Store) { d.media = ms }

func (d *Dispatcher) SetThumbnailer(t media.Thumbnailer) { d.thumbnailer = t }

func (d *Dispatcher) SetGIFTranscoder(t media.GIFTranscoder) { d.gifTranscoder = t }

// SetSessions injects the shared session manager used to resolve perm keys.
func (d *Dispatcher) SetSessions(m *mtp.SessionManager) { d.sessions = m }

// SetPusher installs the gateway hook used to push updates to a user's sessions.
func (d *Dispatcher) SetPusher(p func(userID int64, obj bin.Object) int) { d.push = p }

// SetKeyPusher installs the gateway hook that targets specific auth keys of a user.
func (d *Dispatcher) SetKeyPusher(p func(userID int64, keys []string, obj bin.Object) int) {
	d.pushKeys = p
}

func (d *Dispatcher) SetSessionExcluder(p func(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int) {
	d.sessionPushExcept = p
}

// SetSessionPusherAny installs a pusher that targets a session by auth key and
// session id without requiring a user binding (pending QR logins).
func (d *Dispatcher) SetSessionPusherAny(p func(authKeyIDHex string, sessionID int64, obj bin.Object) int) {
	d.sessionPushAny = p
}

func (d *Dispatcher) SetPhoneService(s *phone.Service) {
	if s != nil {
		d.calls = s
	}
}

func (d *Dispatcher) SetCallForceRelay(v bool) { d.callForceRelay = v }

func (d *Dispatcher) SetPhoneClock(fn func() time.Time) {
	if fn != nil {
		d.callNow = fn
	}
}

func (d *Dispatcher) SetCallSignalingMaxBytes(n int) {
	if n > 0 {
		d.callSignalingMaxBytes = n
	}
}

func (d *Dispatcher) pushToUser(userID int64, obj bin.Object) int {
	if d.push == nil || obj == nil {
		return 0
	}
	if d.asyncPushEnabled() {
		// All pushes share the per-user lane so seq_no ordering per session is
		// preserved and encryption/fanout stays off the RPC handler goroutine.
		d.asyncPush(userID, func() { d.push(userID, obj) })
		return 1
	}
	return d.push(userID, obj)
}

type sessionContextKey struct{}

// withRPCSession carries the mtp session into layerx handlers.
func withRPCSession(ctx context.Context, sess *mtp.Session) context.Context {
	if sess == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionContextKey{}, sess)
}

// rpcSession returns the session bound to this request, if any.
func rpcSession(ctx context.Context) *mtp.Session {
	s, _ := ctx.Value(sessionContextKey{}).(*mtp.Session)
	return s
}

func normalizeSessionLayer(raw int32) layerx.Layer {
	if raw <= 0 {
		return defaultLayer
	}
	if raw > int32(layerx.Canon) {
		return layerx.Canon
	}
	l := layerx.Layer(raw)
	if layerx.Known(l) {
		return l
	}
	return defaultLayer
}

func unzipLimited(data []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, layerMaxBody+1))
	if err != nil {
		return nil, err
	}
	if len(out) > layerMaxBody {
		return nil, errors.New("rpc: gzip payload too large")
	}
	return out, nil
}

// Handle implements gateway.RPCDispatcher.
// body is already wrapper-stripped by gateway's UnwrapWithBudget; layerx sees the raw ctor.
func (d *Dispatcher) Handle(ctx context.Context, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error) {
	return d.HandleAtLayer(ctx, sess, rawSessionLayer(sess), env, msgID, ctor, body)
}

func rawSessionLayer(sess *mtp.Session) int32 {
	if sess == nil {
		return 0
	}
	return sess.Layer()
}

func (d *Dispatcher) HandleAtLayer(ctx context.Context, sess *mtp.Session, rawLayer int32, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error) {
	return d.handleAtLayer(ctx, sess, normalizeSessionLayer(rawLayer), env, msgID, ctor, body)
}

func (d *Dispatcher) handleAtLayer(ctx context.Context, sess *mtp.Session, layer layerx.Layer, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcHandlerTimeout)
	defer cancel()
	ctx = withPresenceSession(ctx, sess, env)
	select {
	case d.rpcSlots <- struct{}{}:
		defer func() { <-d.rpcSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	taken, err := d.table.TakeOpt(layer, &bin.Buffer{Buf: body}, layerx.Opts{Unzip: unzipLimited})
	if err != nil {
		//fix: log every take failure so we can see which ctor the client sends
		d.log.Debug("rpc: take failed", "ctor", fmt.Sprintf("0x%08x", ctor), "layer", layer, "err", err)
		return nil, nil // not migrated, gateway falls back to 404
	}

	requestSym := taken.Mark().Sym()
	profile := clientcompat.ProfileFromSession(sess, layer)
	compat := d.compat
	if compat == nil {
		compat = clientcompat.NewDefaultEngine()
	}
	adapted, ok, adaptErr := compat.AdaptRequest(profile, layer, taken, d.table.Has)
	if adaptErr != nil {
		if !isPreLogin(requestSym) && (sess == nil || sess.AuthKey == nil || !d.authorizedSession(sess)) {
			d.log.Debug("rpc: unauthorized", "sym", layerx.SymName(requestSym), "layer", layer)
			return mtp.RPCResult(msgID, mtp.RPCError(401, "AUTH_KEY_UNREGISTERED")), nil
		}
		if sess != nil {
			for _, w := range taken.Wraps() {
				if w.Sym == layerx.SymInvokeWithLayer {
					sess.SetLayer(int32(w.Layer))
				}
			}
		}
		d.log.Debug("rpc: adapt client-private request failed", "ctor", fmt.Sprintf("0x%08x", ctor), "layer", layer, "err", adaptErr)
		return mtp.RPCResult(msgID, mtp.RPCError(400, "BAD_REQUEST")), nil
	}
	if !ok {
		d.log.Debug("rpc: unsupported client-private request", "ctor", fmt.Sprintf("0x%08x", ctor), "layer", layer)
		return nil, nil
	}
	if adapted == nil || adapted.Mark() == nil {
		d.log.Debug("rpc: adapt client-private request returned nil", "ctor", fmt.Sprintf("0x%08x", ctor), "layer", layer)
		return mtp.RPCResult(msgID, mtp.RPCError(400, "BAD_REQUEST")), nil
	}
	taken = adapted

	sym := taken.Mark().Sym()
	d.log.Debug("rpc: request", "sym", layerx.SymName(sym), "layer", layer, "ctor", ctor)

	if !isPreLogin(sym) && !isLoginEmailSetup(taken.Mark()) {
		if sess == nil || sess.AuthKey == nil || !d.authorizedSession(sess) {
			d.log.Debug("rpc: unauthorized", "sym", layerx.SymName(sym), "layer", layer)
			return mtp.RPCResult(msgID, mtp.RPCError(401, "AUTH_KEY_UNREGISTERED")), nil
		}
		d.touchAuthorization(ctx, sess)
	}

	//capture layer from invokeWithLayer wrapper if present
	if sess != nil {
		for _, w := range taken.Wraps() {
			if w.Sym == layerx.SymInvokeWithLayer {
				sess.SetLayer(int32(w.Layer))
			}
		}
	}

	serveCtx := withRPCSession(ctx, sess)
	if key := d.identityKeyHex(sess); key != "" {
		serveCtx = database.WithMessageAuthKey(serveCtx, key)
	}
	out, err := d.table.Serve(serveCtx, taken)
	if err != nil {
		var rpcErr *tgerr.Error
		if errors.As(err, &rpcErr) {
			return mtp.RPCResult(msgID, mtp.RPCError(int32(rpcErr.Code), rpcErr.Message)), nil
		}
		d.log.Debug("rpc: handler error", "sym", layerx.SymName(taken.Mark().Sym()), "err", err)
		return mtp.RPCResult(msgID, mtp.RPCError(500, "INTERNAL")), nil
	}
	if out == nil {
		return nil, nil // handler wrote its own response
	}
	out, err = compat.AdaptResult(profile, taken.Mark(), out)
	if err != nil {
		d.log.Debug("rpc: adapt client result failed", "sym", layerx.SymName(sym), "layer", layer, "err", err)
		return nil, err
	}
	if out == nil {
		return nil, nil
	}

	var b bin.Buffer
	resultLayer := taken.Mark().Layer()
	if vr, ok := out.(interface {
		EncodeVectorAt(*bin.Buffer, layerx.Layer) error
	}); ok {
		if vv, ok := out.(interface{ ValidateResult(*layerx.Mark) error }); ok {
			if err := vv.ValidateResult(taken.Mark()); err != nil {
				d.log.Debug("rpc: invalid vector result", "sym", layerx.SymName(sym), "layer", layer, "err", err)
				return nil, err
			}
		}
		if err := vr.EncodeVectorAt(&b, resultLayer); err != nil {
			return nil, err
		}
	} else if vr, ok := out.(interface{ EncodeVector(*bin.Buffer) error }); ok {
		if err := vr.EncodeVector(&b); err != nil {
			return nil, err
		}
	} else if err := taken.Mark().PutRes(&b, out); err != nil {
		return nil, err
	}
	return mtp.RPCResult(msgID, b.Buf), nil
}
