package gateway

import (
	"context" //add context
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/mt"

	"github.com/Monster-Box/Baigram/clientcompat"
	"github.com/Monster-Box/Baigram/mtp"
)

const (
	// size and nesting caps, all attacker-controlled
	maxMessagesPerContainer    = 1024
	maxMessageNestingDepth     = 4
	maxPqRequestsPerHandshake  = 8
	maxDhRequestsPerHandshake  = 4
	maxHandshakeCompatFrames   = 8
	maxHandshakesPerConnection = 5
	maxHandshakeDuration       = 30 * time.Second
	maxMessageStateIdentifiers = 1024

	maxMessagesPerFrame = 4096
	maxAckedIDsPerBatch = 1024
	maxQueuedRPCBytes   = 16 << 20

	//bad_msg_notification call
	errorCodeMessageIdTooLow      = 16
	errorCodeMessageIdTooHigh     = 17
	errorCodeMessageIdInvalidBits = 18
	errorCodeSequenceNotEven      = 34
	errorCodeSequenceNotOdd       = 35

	// one frame, all gzip siblings together
	maxDecompressedBytesPerFrame = 32 << 20
)

var (
	errHandshakeExpired      = errors.New("gateway: handshake too slow")
	errHandshakeExceeded     = errors.New("gateway: handshake request flood")
	errPlaintextAfterSession = errors.New("gateway: plaintext frame after handshake")
	errMessageNestingTooDeep = errors.New("gateway: dispatch nesting too deep")
	errMessageBudgetExceeded = errors.New("gateway: frame message budget exceeded")
	errAuthKeyNotFound       = errors.New("gateway: auth key not found")
)

// Dispatch is the seam for the future rpc layer.
type Dispatch interface {
	OnUnencrypted(c *Conn, msgID int64, body []byte) error
	OnEncrypted(c *Conn, authKeyID []byte, encrypted []byte, needAck bool) error
	OnClose(c *Conn)
	HTTPTransport(body []byte) ([]byte, error)
}

// 处理rpc encoded
type RPCDispatcher interface {
	Handle(ctx context.Context, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error)
}

// layerx更新了
type layeredRPCDispatcher interface {
	HandleAtLayer(ctx context.Context, sess *mtp.Session, layer int32, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error)
}

// v1Dispatch does handshake, ping, ack and container/gzip only.
// real methods get a 500 inside rpc_result until the rpc layer lands.
type sessionKey struct {
	AuthKeyID string
	SessionID int64
}

type v1Dispatch struct {
	handshake *mtp.Handshake
	sessions  *mtp.SessionManager
	binding   *mtp.ConnectionBinding
	rpc       RPCDispatcher
	compat    *clientcompat.Engine
	ctx       context.Context
	log       *slog.Logger
	sched     *rpcScheduler
	metrics   *Metrics

	ownerMu sync.Mutex
	owners  map[sessionKey]*Conn

	userConns map[int64]map[uint64]*Conn
	connUser  map[uint64]int64

	onUserOnline     func(userID int64)
	onSessionOffline func(userID int64, rawAuthKeyID [8]byte, sessionID int64, lastForUser bool)

	httpHSMu sync.Mutex
	httpHS   map[string]*httpHandshakeState

	bulkSched *rpcScheduler

	authPendingMu sync.Mutex
	authPending   map[int64]int
}

func newV1Dispatch(
	handshake *mtp.Handshake,
	sessions *mtp.SessionManager,
	binding *mtp.ConnectionBinding,
	rpc RPCDispatcher,
	ctx context.Context,
	log *slog.Logger,
) *v1Dispatch {
	if log == nil {
		log = slog.Default()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d := &v1Dispatch{
		handshake: handshake,
		sessions:  sessions,
		binding:   binding,
		rpc:       rpc,
		compat:    clientcompat.NewDefaultEngine(),
		ctx:       ctx,
		log:       log,
		owners:    make(map[sessionKey]*Conn),
		userConns: make(map[int64]map[uint64]*Conn),
		connUser:  make(map[uint64]int64),
		metrics:   NewMetrics(),
		httpHS:    make(map[string]*httpHandshakeState),
	}
	budget := newRPCBudget(defaultRPCGlobalBytes)
	d.sched = newRPCSchedulerWithBudget(ctx, defaultRPCWorkers, budget, log, d.runRPC)
	d.bulkSched = newRPCSchedulerWithBudget(ctx, defaultRPCBulkWorkers, budget, log, d.runRPC)
	d.authPending = make(map[int64]int)
	return d
}

// handshakeAlive stops an attacker from keeping a half-open handshake alive.
func handshakeAlive(c *Conn) error {
	start := c.hsStart.Load()
	if start == 0 {
		c.hsStart.CompareAndSwap(0, time.Now().UnixNano())
		return nil
	}
	if time.Since(time.Unix(0, start)) > maxHandshakeDuration {
		return errHandshakeExpired
	}
	return nil
}

func (d *v1Dispatch) handleHandshakeCompat(ctor uint32, transport clientcompat.Transport, hasState bool) (bool, error) {
	if d.compat == nil {
		return false, nil
	}
	decision, err := d.compat.Handshake(clientcompat.HandshakeEvent{Ctor: ctor, Transport: transport, HasState: hasState})
	if err != nil {
		return false, err
	}
	switch decision {
	case clientcompat.HandshakeIgnore:
		return true, nil
	case clientcompat.HandshakeReject:
		return false, fmt.Errorf("gateway: handshake ctor 0x%08x rejected by client compat", ctor)
	default:
		return false, nil
	}
}

// OnUnencrypted handles the three handshake steps.
func (d *v1Dispatch) OnUnencrypted(c *Conn, msgID int64, body []byte) error {
	if len(body) < 4 {
		return errors.New("gateway: plaintext body too short")
	}
	if d.binding != nil && d.binding.Session(c.ID()) != nil && c.encryptedFrame.Load() {
		return errPlaintextAfterSession
	}
	ctor := binary.LittleEndian.Uint32(body)
	if err := handshakeAlive(c); err != nil {
		return err
	}
	hasState := false
	if d.handshake != nil {
		_, hasState = d.handshake.State(c.ID())
	}
	ignored, err := d.handleHandshakeCompat(ctor, clientcompat.TransportStream, hasState)
	if err != nil {
		return err
	}
	if ignored {
		if c.hsCompat.Add(1) > maxHandshakeCompatFrames {
			return errHandshakeExceeded
		}
		d.log.Debug("gateway: handshake frame ignored by client compat", "conn", c.ID(), "ctor", fmt.Sprintf("0x%08x", ctor), "msg_id", msgID)
		return nil
	}

	b := bin.Buffer{Buf: body}

	switch ctor {
	case mt.ReqPqMultiRequestTypeID, mt.ReqPqRequestTypeID:
		if c.hsDone.Load() >= maxHandshakesPerConnection {
			return errHandshakeExceeded
		}
		if c.hsPQ.Add(1) > maxPqRequestsPerHandshake {
			return errHandshakeExceeded
		}
		//fix: always start a fresh state; reuse breaks tdesktop's 2nd req_pq
		st := d.handshake.Begin(c.ID())

		var nonce []byte
		if ctor == mt.ReqPqMultiRequestTypeID {
			var req mt.ReqPqMultiRequest
			if err := req.Decode(&b); err != nil {
				return err
			}
			nonce = req.Nonce[:]
		} else {
			var req mt.ReqPqRequest
			if err := req.Decode(&b); err != nil {
				return err
			}
			nonce = req.Nonce[:]
		}

		res, err := d.handshake.ReqPQ(st, nonce)
		if err != nil {
			return err
		}
		d.log.Debug("gateway: handshake req_pq", "conn", c.ID(), "ctor", fmt.Sprintf("0x%08x", ctor), "msg_id", msgID, "body_len", len(body))
		return c.Send(mtp.WritePlainFrame(mtp.NewMsgID(), res.Encode()))

	case mt.ReqDHParamsRequestTypeID:
		if c.hsDH.Add(1) > maxDhRequestsPerHandshake {
			return errHandshakeExceeded
		}
		st, ok := d.handshake.State(c.ID())
		if !ok {
			return errors.New("gateway: req_DH_params without req_pq")
		}
		var req mt.ReqDHParamsRequest
		if err := req.Decode(&b); err != nil {
			return err
		}
		res, _, err := d.handshake.ReqDHParams(st, &mtp.ReqDHInput{
			Nonce:                req.Nonce[:],
			ServerNonce:          req.ServerNonce[:],
			P:                    req.P,
			Q:                    req.Q,
			PublicKeyFingerprint: req.PublicKeyFingerprint,
			EncryptedData:        req.EncryptedData,
		})
		if err != nil {
			return err
		}
		d.log.Debug("gateway: handshake req_DH_params", "conn", c.ID())
		return c.Send(mtp.WritePlainFrame(mtp.NewMsgID(), res.Encode()))

	case mt.SetClientDHParamsRequestTypeID:
		if c.hsDHFin.Add(1) > maxDhRequestsPerHandshake {
			return errHandshakeExceeded
		}
		st, ok := d.handshake.State(c.ID())
		if !ok {
			return errors.New("gateway: set_client_DH_params without req_pq")
		}
		var req mt.SetClientDHParamsRequest
		if err := req.Decode(&b); err != nil {
			return err
		}
		res, err := d.handshake.SetClientDHParams(st, &mtp.SetDHInput{
			Nonce:         req.Nonce[:],
			ServerNonce:   req.ServerNonce[:],
			EncryptedData: req.EncryptedData,
		})
		if err != nil {
			return err
		}

		info := mtp.NewAuthKeyInfoWithSalt(st.AuthKeyID, st.AuthKey, st.AuthKeyType, st.ServerSalt)
		if info == nil {
			return errors.New("gateway: handshake produced a bad auth key")
		}
		if info.AuthKeyType != mtp.AuthKeyTypePerm && info.ExpiresIn > 0 {
			info.ExpiresAt = time.Now().Unix() + int64(info.ExpiresIn)
		}
		sess, regErr := d.sessions.RegisterAuthKey(info)
		if regErr != nil {
			sess, regErr = d.sessions.GetSessionByAuthKeyIDInt(st.AuthKeyID)
			if regErr != nil {
				return regErr
			}
		}
		d.binding.Bind(c.ID(), sess)
		d.handshake.End(c.ID())
		c.hsDone.Add(1)
		c.hsStart.Store(0)
		c.hsPQ.Store(0)
		c.hsDH.Store(0)
		c.hsDHFin.Store(0)
		c.hsCompat.Store(0)
		d.metrics.HandshakesOK.Add(1)
		d.log.Debug("gateway: handshake done", "conn", c.ID(), "msg_id", msgID, "auth_key_id", st.AuthKeyID, "key_type", info.AuthKeyType, "hash1", fmt.Sprintf("%x", res.NewNonceHash1))

		return c.Send(mtp.WritePlainFrame(mtp.NewMsgID(), res.Encode()))

	default:
		return fmt.Errorf("gateway: unexpected plaintext ctor 0x%08x", ctor)
	}
}

// OnEncrypted decrypts one frame and routes it.
func (d *v1Dispatch) OnEncrypted(c *Conn, authKeyID []byte, encrypted []byte, needAck bool) error {
	c.encryptedFrame.Store(true)
	d.log.Debug("gateway: encrypted frame", "conn", c.ID(), "auth_key_id", fmt.Sprintf("%x", authKeyID), "bytes", len(encrypted))
	sess, err := d.sessions.GetSessionByAuthKeyID(authKeyID)
	if err != nil {
		if errors.Is(err, mtp.ErrBadAuthKeyID) {
			d.log.Debug("gateway: unknown auth_key_id, reply -404",
				"conn", c.ID(), "auth_key_id", fmt.Sprintf("%x", authKeyID))
			d.metrics.AuthKeyNotFound.Add(1)
			_ = c.SendTerminal(mtp.ProtoError(404))
			return errAuthKeyNotFound
		}
		return err
	}
	if sess.AuthKey != nil && sess.AuthKey.Unavailable(time.Now()) {
		d.log.Debug("gateway: expired auth_key_id, reply -404",
			"conn", c.ID(), "auth_key_id", fmt.Sprintf("%x", authKeyID))
		d.metrics.AuthKeyNotFound.Add(1)
		d.sessions.RemoveSession(authKeyID)
		_ = c.SendTerminal(mtp.ProtoError(404))
		return errAuthKeyNotFound
	}
	sess.SetLastIP(remoteIP(c.w.RemoteAddr())) //ip
	//复用旧key重连不走握手
	if d.binding != nil && d.binding.Session(c.ID()) == nil {
		d.binding.Bind(c.ID(), sess)
	}

	env, padded, scratch, err := sess.DecryptIncomingFrameInto(encrypted, c.plainBuf)
	c.plainBuf = scratch
	if env != nil {
		d.claimSession(c, sess, env.SessionID)
	}
	if err != nil {
		if errors.Is(err, mtp.ErrBadServerSalt) {
			if env == nil {
				return err
			}
			var b bin.Buffer
			(&mt.BadServerSalt{
				BadMsgID:      env.MsgID,
				BadMsgSeqno:   int(env.SeqNo),
				ErrorCode:     48,
				NewServerSalt: sess.ServerSalt(),
			}).Encode(&b)
			enc, encErr := sess.EncryptResponse(env, b.Buf)
			if encErr != nil {
				return encErr
			}
			return c.SendControl(enc)
		}
		if errors.Is(err, mtp.ErrDuplicateMsgID) {
			if env == nil {
				return err
			}
			budget := int64(maxDecompressedBytesPerFrame)
			ctor, body, uerr := mtp.UnwrapWithBudget(env.Body, &budget)
			if uerr == nil && ctor == mt.MsgContainerTypeID {
				if ids := containerMsgIDs(body[4:]); len(ids) > 0 {
					if len(ids) > maxAckedIDsPerBatch {
						ids = ids[:maxAckedIDsPerBatch]
					}
					d.resendCachedResults(c, sess, env, ids)
					return d.queueAcknowledgements(c, sess, env, ids)
				}
			}
			d.resendCachedResults(c, sess, env, []int64{env.MsgID})
			return d.queueAcknowledgement(c, sess, env, env.MsgID)
		}
		if env != nil && errors.Is(err, mtp.ErrMsgIDParity) {
			return d.queueBadMessageNotice(c, sess, env, errorCodeMessageIdInvalidBits)
		}
		if env != nil && errors.Is(err, mtp.ErrMsgIDMonotonic) {
			budget := int64(maxDecompressedBytesPerFrame)
			ctor, body, uerr := mtp.UnwrapWithBudget(env.Body, &budget)
			if uerr == nil && ctor == mt.MsgContainerTypeID {
				if ids := containerMsgIDs(body[4:]); len(ids) > 0 {
					if len(ids) > maxAckedIDsPerBatch {
						ids = ids[:maxAckedIDsPerBatch]
					}
					if d.resendCachedResults(c, sess, env, ids) {
						return d.queueAcknowledgements(c, sess, env, ids)
					}
				}
			} else if d.resendCachedResults(c, sess, env, []int64{env.MsgID}) {
				return d.queueAcknowledgement(c, sess, env, env.MsgID)
			}
			return d.queueBadMessageNotice(c, sess, env, errorCodeMessageIdTooLow)
		}
		return err
	}

	// strip gzip / invokeWithLayer / initConnection for every frame, not just gzip
	// one shared budget for the whole frame, including every container inner
	budget := int64(maxDecompressedBytesPerFrame)
	ctor, declaredLayer, body, initInfo, haveInit, err := mtp.UnwrapWithBudgetLayerInit(env.Body, &budget)
	if err != nil {
		return err
	}
	if haveInit {
		sess.SetDeviceInfo(initInfo)
	}
	if declaredLayer > 0 && sess != nil {
		sess.SetLayer(declaredLayer)
	}
	if code := checkIncomingMessageShape(time.Now(), env.MsgID, env.SeqNo, ctor); code != 0 {
		return d.queueBadMessageNotice(c, sess, env, code)
	}

	// desktop waits for this before it trusts the session
	if c.markNewSessionSent() {
		//fix: first_msg_id is the lowest logical id in the first frame
		probeBudget := int64(maxDecompressedBytesPerFrame)
		firstID := logicalMinID(env.MsgID, ctor, body, &probeBudget, 0)
		body := mtp.SessionCreated(firstID, mtp.NewSalt(), sess.ServerSalt())
		enc, encErr := sess.EncryptResponse(env, body)
		if encErr != nil {
			return encErr
		}
		if err := c.SendControl(enc); err != nil {
			return err
		}
	}

	if needAck {
		// token hashes the padded plaintext, not the wire bytes
		if err := c.QueueQuickAck(mtp.QuickAckToken(sess.AuthKey.AuthKey, padded)); err != nil {
			return err
		}
	}

	// a container is acked by its inner ids, never by the outer id
	if mtp.IsContent(env.SeqNo) && ctor != mt.MsgContainerTypeID {
		if err := d.queueAcknowledgement(c, sess, env, env.MsgID); err != nil {
			return err
		}
	}
	msgBudget := maxMessagesPerFrame
	return d.handleBody(c, sess, env, env.MsgID, ctor, body, 0, &budget, &msgBudget)
}

func (d *v1Dispatch) handleBody(
	c *Conn,
	sess *mtp.Session,
	env *mtp.Envelope,
	msgID int64,
	ctor uint32,
	body []byte,
	depth int,
	budget *int64,
	msgBudget *int,
) error {
	if depth > maxMessageNestingDepth {
		return fmt.Errorf("%w: %d", errMessageNestingTooDeep, depth)
	}
	if msgBudget != nil {
		*msgBudget--
		if *msgBudget < 0 {
			return errMessageBudgetExceeded
		}
	}
	if len(body) < 4 {
		return errors.New("gateway: body too short")
	}

	switch ctor {
	case mt.MsgContainerTypeID:
		return d.handleContainer(c, sess, env, body[4:], depth, budget, msgBudget)

	case mt.PingRequestTypeID, mt.PingDelayDisconnectRequestTypeID:
		var pingID int64
		if ctor == mt.PingRequestTypeID {
			var req mt.PingRequest
			if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
				return err
			}
			pingID = req.PingID
		} else {
			var req mt.PingDelayDisconnectRequest
			if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
				return err
			}
			pingID = req.PingID
		}
		var b bin.Buffer
		(&mt.Pong{MsgID: msgID, PingID: pingID}).Encode(&b)
		enc, err := sess.EncryptResponse(env, b.Buf)
		if err != nil {
			return err
		}
		return c.SendControl(enc)

	case mt.MsgsAckTypeID:
		var req mt.MsgsAck
		if err := req.Decode(&bin.Buffer{Buf: body}); err == nil && len(req.MsgIDs) <= maxMessageStateIdentifiers {
			c.ackSentFrames(req.MsgIDs)
		}
		return nil

	case mt.MsgResendReqTypeID:
		return d.handleMsgsResendReq(c, body)

	case mt.MsgsStateReqTypeID:
		return d.handleMsgsStateReq(c, sess, env, msgID, body)

	case mt.GetFutureSaltsRequestTypeID:
		return d.handleGetFutureSalts(c, sess, env, msgID, body)

	default:
		//layerx rpc seam
		if d.rpc != nil {
			cached, inflight, owner := sess.BeginRPC(env.SessionID, msgID)
			if !owner {
				if cached != nil {
					d.metrics.ReplayHits.Add(1)
					enc, err := sess.EncryptResponse(env, cached)
					if err != nil {
						return err
					}
					return c.Send(enc)
				}
				if inflight {
					d.metrics.ReplayMisses.Add(1)
					return nil
				}
			}
			if err := d.enqueueRPC(c, sess, env, msgID, ctor, body); err != nil {
				sess.AbortRPC(env.SessionID, msgID)
				return err
			}
			return nil
		}
		// an rpc answer must always be rpc_result{req_msg_id, result}
		enc, err := sess.EncryptResponse(env,
			mtp.RPCResult(msgID, mtp.RPCError(404, "NOT_FOUND")))
		if err != nil {
			return err
		}
		return c.Send(enc)
	}
}

func (d *v1Dispatch) claimSession(c *Conn, sess *mtp.Session, sessionID int64) {
	d.syncConnUser(c, sess.UserID())
	if c.ownerSet.Load() && c.ownerSessionID.Load() == sessionID {
		return
	}
	key := sessionKey{AuthKeyID: sess.AuthKey.AuthKeyIDHex(), SessionID: sessionID}

	d.ownerMu.Lock()
	if c.ownerSet.Load() && c.ownerSessionID.Load() == sessionID {
		d.ownerMu.Unlock()
		return
	}
	prevKey := c.ownerKey
	old := d.owners[key]
	if old == c {
		c.ownerKey = key
		c.ownerSessionID.Store(sessionID)
		c.ownerSet.Store(true)
		d.ownerMu.Unlock()
		return
	}
	if prevKey != (sessionKey{}) && d.owners[prevKey] == c {
		delete(d.owners, prevKey)
	}
	d.owners[key] = c
	c.ownerKey = key
	c.ownerSessionID.Store(sessionID)
	c.ownerSet.Store(true)
	d.ownerMu.Unlock()

	if old != nil {
		d.metrics.SessionTakeovers.Add(1)
		d.log.Debug("gateway: session takeover", "old", old.ID(), "new", c.ID(), "session", sessionID)
		_ = old.Close()
	}
}

func (d *v1Dispatch) hasUserConn(userID int64) bool {
	d.ownerMu.Lock()
	defer d.ownerMu.Unlock()
	return len(d.userConns[userID]) > 0
}

// encrypts body for every live session owned by userID
func (d *v1Dispatch) pushToUser(userID int64, obj bin.Object) int {
	return d.pushToUserKeys(userID, nil, obj)
}

// pushToUserKeys encrypts obj for the listed auth keys of userID; nil keys means every session.
func (d *v1Dispatch) pushToUserKeys(userID int64, keys []string, obj bin.Object) int {
	return d.pushTargets(userID, keys, nil, nil, obj)
}

func (d *v1Dispatch) pushToSession(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int {
	return d.pushTargets(userID, []string{authKeyIDHex}, &sessionID, nil, obj)
}

func (d *v1Dispatch) pushToUserExceptSession(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int {
	exclude := &sessionKey{AuthKeyID: strings.ToLower(strings.TrimSpace(authKeyIDHex)), SessionID: sessionID}
	if exclude.AuthKeyID == "" || exclude.SessionID == 0 {
		return d.pushToUser(userID, obj)
	}
	return d.pushTargets(userID, nil, nil, exclude, obj)
}

type pushTarget struct {
	conn      *Conn
	authKeyID string
	sessionID int64
}

func (d *v1Dispatch) pushTargets(userID int64, keys []string, sessionFilter *int64, exclude *sessionKey, obj bin.Object) int {
	if obj == nil {
		return 0
	}
	var filter map[string]struct{}
	if keys != nil {
		filter = make(map[string]struct{}, len(keys))
		for _, k := range keys {
			if k = strings.ToLower(strings.TrimSpace(k)); k != "" {
				filter[k] = struct{}{}
			}
		}
		if len(filter) == 0 {
			return 0
		}
	}
	d.ownerMu.Lock()
	targets := make([]pushTarget, 0, 4)
	for _, conn := range d.userConns[userID] {
		key := conn.ownerKey
		if key == (sessionKey{}) {
			continue
		}
		if sessionFilter != nil && key.SessionID != *sessionFilter {
			continue
		}
		targets = append(targets, pushTarget{conn: conn, authKeyID: key.AuthKeyID, sessionID: key.SessionID})
	}
	d.ownerMu.Unlock()
	return d.sendPushTargets(userID, targets, filter, exclude, obj, true)
}

// pushToSessionKey sends obj to one session identified by its auth key and
// session id regardless of the session's user binding (used for pending QR
// logins that must be notified before 2FA completes).
func (d *v1Dispatch) pushToSessionKey(authKeyIDHex string, sessionID int64, obj bin.Object) int {
	key := sessionKey{AuthKeyID: strings.ToLower(strings.TrimSpace(authKeyIDHex)), SessionID: sessionID}
	if key.AuthKeyID == "" || obj == nil {
		return 0
	}
	d.ownerMu.Lock()
	conn := d.owners[key]
	d.ownerMu.Unlock()
	if conn == nil {
		return 0
	}
	return d.sendPushTargets(0, []pushTarget{{conn: conn, authKeyID: key.AuthKeyID, sessionID: sessionID}}, nil, nil, obj, false)
}

func (d *v1Dispatch) sendPushTargets(userID int64, targets []pushTarget, filter map[string]struct{}, exclude *sessionKey, obj bin.Object, requireUser bool) int {
	if obj == nil || len(targets) == 0 {
		return 0
	}
	encoded := make(map[layerx.Layer][]byte, 2)
	sent := 0
	for _, t := range targets {
		raw, err := hex.DecodeString(t.authKeyID)
		if err != nil {
			continue
		}
		sess, err := d.sessions.GetSessionByAuthKeyID(raw)
		if err != nil || sess == nil {
			continue
		}
		if requireUser && sess.UserID() != userID {
			continue
		}
		if exclude != nil && t.sessionID == exclude.SessionID {
			if strings.EqualFold(t.authKeyID, exclude.AuthKeyID) || strings.EqualFold(strings.TrimSpace(sess.IdentityKeyHex()), exclude.AuthKeyID) {
				continue
			}
		}
		if filter != nil {
			_, byKey := filter[strings.ToLower(t.authKeyID)]
			_, byIdentity := filter[strings.ToLower(strings.TrimSpace(sess.IdentityKeyHex()))]
			if !byKey && !byIdentity {
				continue
			}
		}
		rawLayer := sess.Layer()
		layer := layerx.L228
		switch {
		case rawLayer > int32(layerx.Canon):
			layer = layerx.Canon
		case rawLayer > 0 && layerx.Known(layerx.Layer(rawLayer)):
			layer = layerx.Layer(rawLayer)
		}
		body, ok := encoded[layer]
		if !ok {
			var b bin.Buffer
			if err := layerx.Put(&b, layer, obj); err != nil {
				d.log.Debug("gateway: encode push", "layer", layer, "err", err)
				continue
			}
			body = b.Buf
			encoded[layer] = body
		}
		salt := sess.LastSalt()
		if salt == 0 {
			salt = sess.ServerSalt()
		}
		frame, err := sess.EncryptPush(salt, t.sessionID, mtp.NewMsgID(), sess.NextSeqNo(t.sessionID), body)
		if err != nil {
			continue
		}
		if err := t.conn.Send(frame); err == nil {
			sent++
		}
	}
	return sent
}

func (d *v1Dispatch) syncConnUser(c *Conn, userID int64) {
	if c.indexedUser.Load() == userID {
		return
	}
	d.ownerMu.Lock()
	old := d.connUser[c.ID()]
	if old == userID {
		d.ownerMu.Unlock()
		c.indexedUser.Store(userID)
		return
	}
	if old != 0 {
		if set := d.userConns[old]; set != nil {
			delete(set, c.ID())
			if len(set) == 0 {
				delete(d.userConns, old)
			}
		}
	}
	if userID == 0 {
		delete(d.connUser, c.ID())
	} else {
		d.connUser[c.ID()] = userID
	}
	first := false
	if userID != 0 {
		set := d.userConns[userID]
		first = len(set) == 0
		if set == nil {
			set = make(map[uint64]*Conn)
			d.userConns[userID] = set
		}
		set[c.ID()] = c
	}
	d.ownerMu.Unlock()
	c.indexedUser.Store(userID)
	if first && d.onUserOnline != nil {
		d.onUserOnline(userID)
	}
}

func (d *v1Dispatch) bindSessionUser(userID int64, authKeyIDHex string, sessionID int64) int {
	authKeyIDHex = strings.ToLower(strings.TrimSpace(authKeyIDHex))
	if sessionID == -1 && userID == 0 {
		d.ownerMu.Lock()
		conns := make([]*Conn, 0, 4)
		for key, conn := range d.owners {
			if key.AuthKeyID == authKeyIDHex && conn != nil {
				conns = append(conns, conn)
			}
		}
		d.ownerMu.Unlock()
		for _, conn := range conns {
			d.syncConnUser(conn, 0)
		}
		return len(conns)
	}
	key := sessionKey{AuthKeyID: authKeyIDHex, SessionID: sessionID}
	d.ownerMu.Lock()
	conn := d.owners[key]
	d.ownerMu.Unlock()
	if conn == nil {
		return 0
	}
	d.syncConnUser(conn, userID)
	return 1
}

func (d *v1Dispatch) onlineUserIDsForCandidates(ids []int64, limit int) []int64 {
	if len(ids) == 0 {
		return nil
	}
	d.ownerMu.Lock()
	defer d.ownerMu.Unlock()
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id == 0 || len(d.userConns[id]) == 0 {
			continue
		}
		out = append(out, id)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

// OnClose drops per-connection state, session itself survives.
func (d *v1Dispatch) OnClose(c *Conn) {
	d.ownerMu.Lock()
	key := c.ownerKey
	replaced := false
	if key != (sessionKey{}) {
		if d.owners[key] == c {
			delete(d.owners, key)
		} else if d.owners[key] != nil {
			replaced = true
		}
	}
	var uid, gone int64
	uid = d.connUser[c.ID()]
	if uid != 0 {
		if set := d.userConns[uid]; set != nil {
			delete(set, c.ID())
			if len(set) == 0 {
				delete(d.userConns, uid)
				gone = uid
			}
		}
		delete(d.connUser, c.ID())
	}
	d.ownerMu.Unlock()
	if uid != 0 && !replaced && d.onSessionOffline != nil {
		var rawID [8]byte
		if raw, err := hex.DecodeString(key.AuthKeyID); err == nil && len(raw) == 8 {
			copy(rawID[:], raw)
		}
		d.onSessionOffline(uid, rawID, key.SessionID, gone == uid)
	}
	c.indexedUser.Store(0)
	d.binding.Unbind(c.ID())
	d.handshake.End(c.ID())
}
