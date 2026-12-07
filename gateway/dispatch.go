package gateway

import (
	"bytes"
	"context"//add context
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/proto"

	"github.com/Monster-Box/Baigram/mtp"
)

const (
	// size and nesting caps, all attacker-controlled
	maxMessagesPerContainer    = 1024
	maxMessageNestingDepth     = 4
	maxPqRequestsPerHandshake  = 8
	maxDhRequestsPerHandshake  = 4
	maxHandshakeDuration       = 30 * time.Second
	maxMessageStateIdentifiers = 1024

	maxMessagesPerFrame = 4096
	maxAckedIDsPerBatch = 1024
	maxQueuedRPCBytes = 16 << 20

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

//处理rpc encoded
type RPCDispatcher interface {
	Handle(ctx context.Context, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error)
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
	ctx       context.Context
	log       *slog.Logger
	sched     *rpcScheduler
	metrics   *Metrics

	ownerMu sync.Mutex
	owners  map[sessionKey]*Conn

	httpHSMu sync.Mutex
	httpHS   map[string]*httpHandshakeState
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
		ctx:       ctx,
		log:       log,
		owners:    make(map[sessionKey]*Conn),
		metrics:   NewMetrics(),
		httpHS:    make(map[string]*httpHandshakeState),
	}
	d.sched = newRPCScheduler(ctx, defaultRPCWorkers, defaultRPCGlobalBytes, log, d.runRPC)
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

// OnUnencrypted handles the three handshake steps.
func (d *v1Dispatch) OnUnencrypted(c *Conn, msgID int64, body []byte) error {
	if len(body) < 4 {
		return errors.New("gateway: plaintext body too short")
	}
	ctor := binary.LittleEndian.Uint32(body)
	if err := handshakeAlive(c); err != nil {
		return err
	}

	b := bin.Buffer{Buf: body}

	switch ctor {
	case mt.ReqPqMultiRequestTypeID, mt.ReqPqRequestTypeID:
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
		c.hsStart.Store(0)
		c.hsPQ.Store(0)
		c.hsDH.Store(0)
		c.hsDHFin.Store(0)
		d.metrics.HandshakesOK.Add(1)
		d.log.Debug("gateway: handshake done", "conn", c.ID(), "msg_id", msgID, "auth_key_id", st.AuthKeyID, "hash1", fmt.Sprintf("%x", res.NewNonceHash1))

		return c.Send(mtp.WritePlainFrame(mtp.NewMsgID(), res.Encode()))

	default:
		return fmt.Errorf("gateway: unexpected plaintext ctor 0x%08x", ctor)
	}
}

// OnEncrypted decrypts one frame and routes it.
func (d *v1Dispatch) OnEncrypted(c *Conn, authKeyID []byte, encrypted []byte, needAck bool) error {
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
	sess.SetLastIP(remoteIP(c.w.RemoteAddr()))//ip

	env, padded, err := sess.DecryptIncomingFrame(encrypted)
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
	ctor, body, err := mtp.UnwrapWithBudget(env.Body, &budget)
	if err != nil {
		return err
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

func (d *v1Dispatch) queueBadMessageNotice(c *Conn, sess *mtp.Session, env *mtp.Envelope, code int) error {
	enc, err := sess.EncryptResponse(env, mtp.BadMsg(env.MsgID, env.SeqNo, int32(code)))
	if err != nil {
		return err
	}
	return c.SendControl(enc)
}

func checkIncomingMessageShape(now time.Time, msgID int64, seqNo int32, ctor uint32) int {
	if msgID <= 0 || uint32(msgID) == 0 || proto.MessageID(msgID).Type() != proto.MessageFromClient {
		return errorCodeMessageIdInvalidBits
	}
	t := proto.MessageID(msgID).Time()
	if t.Before(now.Add(-300 * time.Second)) {
		return errorCodeMessageIdTooLow
	}
	if t.After(now.Add(30 * time.Second)) {
		return errorCodeMessageIdTooHigh
	}
	switch ctor {
	case mt.MsgContainerTypeID, mt.MsgsAckTypeID, mt.MsgCopyTypeID:
		if seqNo%2 != 0 {
			return errorCodeSequenceNotEven
		}
	case mt.PingRequestTypeID, mt.PingDelayDisconnectRequestTypeID,
		mt.GetFutureSaltsRequestTypeID, mt.MsgsStateReqTypeID,
		mt.MsgResendReqTypeID, mt.MsgsAllInfoTypeID, mt.MsgsStateInfoTypeID,
		mt.DestroySessionRequestTypeID, mt.HTTPWaitRequestTypeID,
		mt.RPCDropAnswerRequestTypeID, mt.BadMsgNotificationTypeID,
		mt.BadServerSaltTypeID, mt.MsgDetailedInfoTypeID,
		mt.MsgNewDetailedInfoTypeID:
		//fix: these may be content or service, both seqno parities are legal
	default:
		// rpc calls are content related; clients must use odd seqno
		if seqNo%2 == 0 {
			return errorCodeSequenceNotOdd
		}
	}
	return 0
}

// logicalMinID returns the smallest logical msg id in a frame.
func logicalMinID(fallback int64, ctor uint32, body []byte, budget *int64, depth int) int64 {
	if ctor != mt.MsgContainerTypeID || depth > maxMessageNestingDepth || len(body) < 4 {
		return fallback
	}
	r := mtp.NewTLReader(body[4:])
	count, err := r.ReadInt32()
	if err != nil || count < 0 || count > maxMessagesPerContainer {
		return fallback
	}
	minID := fallback
	seen := false
	for i := int32(0); i < count; i++ {
		id, err := r.ReadInt64()
		if err != nil {
			break
		}
		if _, err := r.ReadInt32(); err != nil {
			break
		}
		n, err := r.ReadInt32()
		if err != nil || n < 0 {
			break
		}
		inner, err := r.ReadNBytes(int(n))
		if err != nil {
			break
		}
		ic, ib, err := mtp.UnwrapWithBudget(inner, budget)
		if err != nil {
			break
		}
		candidate := id
		if ic == mt.MsgContainerTypeID {
			candidate = logicalMinID(id, ic, ib, budget, depth+1)
		}
		if !seen || candidate < minID {
			minID = candidate
			seen = true
		}
	}
	return minID
}

func (d *v1Dispatch) queueAcknowledgement(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64) error {
	return d.queueAcknowledgements(c, sess, env, []int64{msgID})
}

func (d *v1Dispatch) queueAcknowledgements(c *Conn, sess *mtp.Session, env *mtp.Envelope, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	var b bin.Buffer
	(&mt.MsgsAck{MsgIDs: ids}).Encode(&b)

	seq := sess.NextSeqNoNonContent(env.SessionID)
	enc, err := sess.EncryptPush(sess.ServerSalt(), env.SessionID, mtp.NewMsgID(), seq, b.Buf)
	if err != nil {
		return err
	}
	return c.SendControl(enc)
}

// handleBody routes one already unwrapped body. ctor comes from mtp.Unwrap.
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
			mtp.RPCResult(msgID, mtp.RPCError(500, "NOT_IMPLEMENTED")))
		if err != nil {
			return err
		}
		return c.Send(enc)
	}
}

// handleContainer acks inner ids only, one msgs_ack for the whole batch.
func (d *v1Dispatch) handleContainer(c *Conn, sess *mtp.Session, env *mtp.Envelope, data []byte, depth int, budget *int64, msgBudget *int) error {
	r := mtp.NewTLReader(data)
	count, err := r.ReadInt32()
	if err != nil {
		return err
	}
	if count < 0 || count > maxMessagesPerContainer {
		return fmt.Errorf("gateway: bad container count %d", count)
	}
	// each entry needs at least 16 bytes of header, ignore a lying count
	if maxBySize := int32(len(data) / 16); count > maxBySize {
		count = maxBySize
	}

	var acked []int64
	flushAcks := func() error {
		if len(acked) == 0 {
			return nil
		}
		if err := d.queueAcknowledgements(c, sess, env, acked); err != nil {
			return err
		}
		acked = acked[:0]
		return nil
	}
	for i := int32(0); i < count; i++ {
		innerMsgID, err := r.ReadInt64()
		if err != nil {
			break
		}
		innerSeq, err := r.ReadInt32()
		if err != nil {
			break
		}
		n, err := r.ReadInt32()
		if err != nil || n < 0 {
			break
		}
		inner, err := r.ReadNBytes(int(n))
		if err != nil {
			break
		}

		innerCtor, innerBody, err := mtp.UnwrapWithBudget(inner, budget)
		if err != nil {
			return err
		}
		if code := checkIncomingMessageShape(time.Now(), innerMsgID, innerSeq, innerCtor); code != 0 {
			return d.queueBadMessageNotice(c, sess, env, code)
		}
		if innerCtor != mt.MsgsAckTypeID {
			acked = append(acked, innerMsgID)
			if len(acked) >= maxAckedIDsPerBatch {
				if err := flushAcks(); err != nil {
					return err
				}
			}
		}
		// rpc_result inside the container must name the inner msg id
		if err := d.handleBody(c, sess, env, innerMsgID, innerCtor, innerBody, depth+1, budget, msgBudget); err != nil {
			return err
		}
	}
	return flushAcks()
}

func containerMsgIDs(data []byte) []int64 {
	r := mtp.NewTLReader(data)
	count, err := r.ReadInt32()
	if err != nil || count < 0 || count > maxMessagesPerContainer {
		return nil
	}
	if maxBySize := int32(len(data) / 16); count > maxBySize {
		count = maxBySize
	}
	ids := make([]int64, 0, count)
	for i := int32(0); i < count; i++ {
		id, err := r.ReadInt64()
		if err != nil {
			break
		}
		if _, err := r.ReadInt32(); err != nil {
			break
		}
		n, err := r.ReadInt32()
		if err != nil || n < 0 {
			break
		}
		inner, err := r.ReadNBytes(int(n))
		if err != nil {
			break
		}
		if len(inner) >= 4 && binary.LittleEndian.Uint32(inner) == mt.MsgsAckTypeID {
			continue
		}
		ids = append(ids, id)
	}
	return ids
}

// handleGetFutureSalts answers the query gotd sends right after key exchange.
func (d *v1Dispatch) handleGetFutureSalts(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64, body []byte) error {
	var req mt.GetFutureSaltsRequest
	if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
		return err
	}
	//fix: gotd dedups by salt value, one long-lived salt is enough
	now := int(time.Now().Unix())
	salts := []mt.FutureSalt{{
		ValidSince: now - 300,
		ValidUntil: now + 24*60*60,
		Salt:       sess.ServerSalt(),
	}}
	var b bin.Buffer
	if err := (&mt.FutureSalts{ReqMsgID: msgID, Now: now, Salts: salts}).Encode(&b); err != nil {
		return err
	}
	enc, err := sess.EncryptResponse(env, mtp.RPCResult(msgID, b.Buf))
	if err != nil {
		return err
	}
	return c.Send(enc)
}

// handleMsgsStateReq keeps desktop from retransmitting everything.
func (d *v1Dispatch) handleMsgsStateReq(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64, body []byte) error {
	var req mt.MsgsStateReq
	if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
		return err
	}
	if len(req.MsgIDs) > maxMessageStateIdentifiers {
		return fmt.Errorf("gateway: too many msgs_state ids %d", len(req.MsgIDs))
	}
	//msgStateReceived = 4
	info := bytes.Repeat([]byte{4}, len(req.MsgIDs))
	var b bin.Buffer
	if err := (&mt.MsgsStateInfo{ReqMsgID: msgID, Info: info}).Encode(&b); err != nil {
		return err
	}
	enc, err := sess.EncryptResponse(env, b.Buf)
	if err != nil {
		return err
	}
	return c.Send(enc)
}

type rpcJob struct {
	sess  *mtp.Session
	env   *mtp.Envelope
	msgID int64
	ctor  uint32
	body  []byte
}

func (d *v1Dispatch) enqueueRPC(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) error {
	job := rpcJob{sess: sess, env: env, msgID: msgID, ctor: ctor, body: body}
	n := int64(len(body))
	c.setScheduler(d.sched)
	if !d.sched.reserveBytes(n) {
		d.metrics.RPCQueueRejected.Add(1)
		d.runRPC(c.rpcCtx, c, job)
		return nil
	}
	schedule, ok, closed := c.pushRPC(job, n)
	if !ok {
		d.metrics.RPCQueueRejected.Add(1)
		d.sched.releaseBytes(n)
		if closed {
			sess.AbortRPC(env.SessionID, msgID)
			return ErrConnectionClosed
		}
		d.runRPC(c.rpcCtx, c, job)
		return nil
	}
	d.metrics.RPCQueued.Add(1)
	if schedule {
		d.sched.ensureStarted()
		d.sched.enqueue(c)
	}
	return nil
}

func (d *v1Dispatch) runRPC(ctx context.Context, c *Conn, job rpcJob) {
	d.metrics.RPCRunning.Add(1)
	defer d.metrics.RPCRunning.Add(-1)
	defer func() {
		if r := recover(); r != nil {
			d.metrics.RPCPanics.Add(1)
			job.sess.AbortRPC(job.env.SessionID, job.msgID)
			d.log.Error("rpc: handler panic", "conn", c.ID(),
				"ctor", fmt.Sprintf("0x%08x", job.ctor), "panic", r, "stack", string(debug.Stack()))
			d.sendRPCResult(c, job, mtp.RPCResult(job.msgID, mtp.RPCError(500, "INTERNAL_SERVER_ERROR")))
		}
	}()
	result, err := d.rpc.Handle(ctx, job.sess, job.env, job.msgID, job.ctor, job.body)
	if err != nil {
		d.metrics.RPCFailed.Add(1)
		job.sess.AbortRPC(job.env.SessionID, job.msgID)
		d.log.Debug("rpc: handle error", "conn", c.ID(),
			"ctor", fmt.Sprintf("0x%08x", job.ctor), "err", err)
		result = mtp.RPCResult(job.msgID, mtp.RPCError(500, "INTERNAL_SERVER_ERROR"))
	} else {
		if result == nil {
			d.metrics.RPCFailed.Add(1)
			result = mtp.RPCResult(job.msgID, mtp.RPCError(500, "NOT_IMPLEMENTED"))
		} else {
			d.metrics.RPCCompleted.Add(1)
		}
		job.sess.FinishRPC(job.env.SessionID, job.msgID, result)
	}
	d.sendRPCResult(c, job, result)
}

func (d *v1Dispatch) resendCachedResults(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgIDs []int64) bool {
	sent := false
	for _, id := range msgIDs {
		cached := sess.LookupRPCResult(env.SessionID, id)
		if cached == nil {
			continue
		}
		d.metrics.ReplayHits.Add(1)
		enc, err := sess.EncryptResponse(env, cached)
		if err != nil {
			d.log.Debug("gateway: resend cached result", "conn", c.ID(), "msg_id", id, "err", err)
			continue
		}
		if err := c.Send(enc); err == nil {
			sent = true
		}
	}
	return sent
}

func (d *v1Dispatch) sendRPCResult(c *Conn, job rpcJob, result []byte) {
	enc, msgID, err := job.sess.EncryptResponseWithID(job.env, result)
	if err != nil {
		return
	}
	c.trackSentFrame(msgID, enc)
	if err := c.Send(enc); err != nil {
		c.ackSentFrames([]int64{msgID})
		return
	}
}

func (d *v1Dispatch) handleMsgsResendReq(c *Conn, body []byte) error {
	var req mt.MsgResendReq
	if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
		return err
	}
	if len(req.MsgIDs) > maxMessageStateIdentifiers {
		return fmt.Errorf("gateway: too many msgs_resend ids %d", len(req.MsgIDs))
	}
	for _, id := range req.MsgIDs {
		enc := c.sentFrame(id)
		if enc == nil {
			continue
		}
		if err := c.Send(enc); err != nil {
			return err
		}
	}
	return nil
}

func (d *v1Dispatch) claimSession(c *Conn, sess *mtp.Session, sessionID int64) {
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

// OnClose drops per-connection state, session itself survives.
func (d *v1Dispatch) OnClose(c *Conn) {
	d.ownerMu.Lock()
	if c.ownerKey != (sessionKey{}) && d.owners[c.ownerKey] == c {
		delete(d.owners, c.ownerKey)
	}
	d.ownerMu.Unlock()
	d.binding.Unbind(c.ID())
	d.handshake.End(c.ID())
}
